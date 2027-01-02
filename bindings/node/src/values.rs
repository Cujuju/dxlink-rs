//! Create JS values only on the Node thread.
use super::{Delivery, FeedEvent};
use napi::{
    Env, Error, JsValue, Result,
    bindgen_prelude::{Float64ArraySlice, Null, Object, ToNapiValue, Uint32ArraySlice, Unknown},
    check_status, sys,
};
use serde_json::Value;
use std::ptr;

pub(super) fn same_layout(a: &FeedEvent, b: &FeedEvent) -> bool {
    // COMPACT rows normally share names. Distinct allocations can still match.
    if a.event_type() != b.event_type() {
        return false;
    }
    let left = a.field_names();
    let right = b.field_names();
    (ptr::eq(left.as_ptr(), right.as_ptr()) && left.len() == right.len()) || left == right
}

// NUL-free strings cross as a constant or one joined column. All other values
// retain the original JSON representation, including strings containing NUL.
const SEPARATOR: &str = "\0";
// Avoid sparse-overlay object overhead on tiny batches.
const SPARSE_MIN_ROWS: usize = 16;
// Demote a sparse numeric column to Other once more than 1/4 of rows are non-numeric.
const SPARSE_MAX_DENOM: usize = 4;

enum Names {
    Joined(String),
    List(Vec<String>),
}

enum Column {
    Numeric(Vec<f64>),
    SparseNumeric {
        values: Vec<f64>,
        indices: Vec<u32>,
        overrides: Vec<Value>,
    },
    Constant(String),
    Strings(String),
    Other(Vec<Value>),
}

impl Column {
    fn first(value: &Value, len: usize) -> Self {
        match value {
            Value::Number(n) if n.as_f64().is_some() => {
                let mut values = Vec::with_capacity(len);
                values.push(n.as_f64().unwrap());
                Self::Numeric(values)
            }
            Value::String(s) if !s.contains(SEPARATOR) => Self::Constant(s.clone()),
            _ => {
                let mut items = Vec::with_capacity(len);
                items.push(value.clone());
                Self::Other(items)
            }
        }
    }

    fn push(&mut self, index: usize, value: &Value, len: usize) {
        match self {
            Self::Numeric(values) => {
                if let Some(n) = value.as_f64() {
                    values.push(n);
                } else if len >= SPARSE_MIN_ROWS {
                    let mut values = std::mem::take(values);
                    values.push(0.0);
                    *self = Self::SparseNumeric {
                        values,
                        indices: vec![index as u32],
                        overrides: vec![value.clone()],
                    };
                } else {
                    let mut items = Vec::with_capacity(len);
                    for v in std::mem::take(values) {
                        items.push(Value::from(v));
                    }
                    items.push(value.clone());
                    *self = Self::Other(items);
                }
            }
            Self::SparseNumeric {
                values,
                indices,
                overrides,
            } => {
                if let Some(n) = value.as_f64() {
                    values.push(n);
                } else if indices.len() + 1 > len / SPARSE_MAX_DENOM {
                    let mut items = Vec::with_capacity(len);
                    for v in std::mem::take(values) {
                        items.push(Value::from(v));
                    }
                    for (idx, val) in std::mem::take(indices)
                        .into_iter()
                        .zip(std::mem::take(overrides))
                    {
                        items[idx as usize] = val;
                    }
                    items.push(value.clone());
                    *self = Self::Other(items);
                } else {
                    values.push(0.0);
                    indices.push(index as u32);
                    overrides.push(value.clone());
                }
            }
            Self::Constant(first) => match value {
                Value::String(s) if first == s => (),
                Value::String(s) if !s.contains(SEPARATOR) => {
                    let mut joined = String::with_capacity((first.len() + SEPARATOR.len()) * len);
                    for i in 0..index {
                        if i != 0 {
                            joined.push_str(SEPARATOR);
                        }
                        joined.push_str(first);
                    }
                    joined.push_str(SEPARATOR);
                    joined.push_str(s);
                    *self = Self::Strings(joined);
                }
                Value::Number(n)
                    if n.as_f64().is_some()
                        && len >= SPARSE_MIN_ROWS
                        && index <= len / SPARSE_MAX_DENOM =>
                {
                    let first = std::mem::take(first);
                    let mut values = Vec::with_capacity(len);
                    values.resize(index, 0.0);
                    values.push(n.as_f64().unwrap());
                    let indices = (0..index as u32).collect();
                    let overrides = vec![Value::String(first); index];
                    *self = Self::SparseNumeric {
                        values,
                        indices,
                        overrides,
                    };
                }
                _ => {
                    let mut items = Vec::with_capacity(len);
                    let first = Value::String(std::mem::take(first));
                    items.resize(index, first);
                    items.push(value.clone());
                    *self = Self::Other(items);
                }
            },
            Self::Strings(joined) => match value {
                Value::String(s) if !s.contains(SEPARATOR) => {
                    joined.push_str(SEPARATOR);
                    joined.push_str(s);
                }
                _ => {
                    let joined = std::mem::take(joined);
                    let mut items = Vec::with_capacity(len);
                    items.extend(joined.split(SEPARATOR).map(|s| Value::String(s.to_owned())));
                    items.push(value.clone());
                    *self = Self::Other(items);
                }
            },
            Self::Other(items) => {
                if let Some(n) = value.as_f64()
                    && len >= SPARSE_MIN_ROWS
                    && index <= len / SPARSE_MAX_DENOM
                    && items.len() == index
                {
                    let overrides = std::mem::take(items);
                    let mut values = Vec::with_capacity(len);
                    values.resize(index, 0.0);
                    values.push(n);
                    let indices = (0..index as u32).collect();
                    *self = Self::SparseNumeric {
                        values,
                        indices,
                        overrides,
                    };
                } else {
                    items.push(value.clone());
                }
            }
        }
    }
}

pub(super) struct Packed {
    kind: String,
    fields: Names,
    columns: Vec<Column>,
    values: Vec<f64>,
    len: usize,
}

impl Packed {
    pub(super) fn new(rows: &[FeedEvent], row_major: bool) -> Self {
        let len = rows.len();
        let first = &rows[0];
        let names = first.field_names();
        let fields = if names.is_empty() || names.iter().any(|s| s.contains(SEPARATOR)) {
            Names::List(names.to_vec())
        } else {
            Names::Joined(names.join(SEPARATOR))
        };
        let mut columns: Vec<Column> = first
            .values()
            .map(|value| Column::first(value, len))
            .collect();
        for (index, row) in rows.iter().enumerate().skip(1) {
            for (column, value) in columns.iter_mut().zip(row.values()) {
                column.push(index, value, len);
            }
        }
        let values = if row_major || len < SPARSE_MIN_ROWS {
            let numeric_cols: Vec<Vec<f64>> = columns
                .iter_mut()
                .filter_map(|c| match c {
                    Column::Numeric(v) => Some(std::mem::take(v)),
                    _ => None,
                })
                .collect();
            let width = numeric_cols.len();
            if width == 1 {
                numeric_cols.into_iter().next().unwrap()
            } else if width > 1 {
                let mut out = Vec::with_capacity(width * len);
                for row in 0..len {
                    for col in &numeric_cols {
                        out.push(col[row]);
                    }
                }
                out
            } else {
                Vec::new()
            }
        } else {
            Vec::new()
        };
        Self {
            kind: first.event_type().into(),
            fields,
            columns,
            values,
            len,
        }
    }
}

// Define own properties for all wire names, including "__proto__" and embedded NULs.
fn define(env: &Env, obj: &Object, key: &str, value: Unknown) -> Result<()> {
    use sys::PropertyAttributes as attr;
    let mut name = ptr::null_mut();
    // SAFETY: the key is copied synchronously. All handles belong to this Node callback.
    unsafe {
        check_status!(sys::node_api_create_property_key_utf8(
            env.raw(),
            key.as_ptr().cast(),
            key.len() as isize,
            &mut name
        ))?;
        let descriptor = sys::napi_property_descriptor {
            name,
            utf8name: ptr::null(),
            method: None,
            getter: None,
            setter: None,
            value: value.raw(),
            attributes: attr::writable | attr::enumerable | attr::configurable,
            data: ptr::null_mut(),
        };
        check_status!(sys::napi_define_properties(
            env.raw(),
            obj.raw(),
            1,
            &descriptor
        ))
    }
}

fn array<'e, T>(
    env: &'e Env,
    items: &[T],
    convert: impl Fn(&T) -> Result<Unknown<'e>>,
) -> Result<Unknown<'e>> {
    let len = u32::try_from(items.len()).map_err(|_| Error::from_reason("Array too large"))?;
    let mut array = env.create_array(len)?;
    for (index, item) in items.iter().enumerate() {
        array.set(index as u32, convert(item)?)?;
    }
    Ok(array.to_unknown())
}

fn field<'e>(env: &'e Env, value: &Value) -> Result<Unknown<'e>> {
    match value {
        Value::Number(n) => n
            .as_f64()
            .ok_or_else(|| Error::from_reason("Invalid number"))?
            .into_unknown(env),
        Value::String(s) => s.as_str().into_unknown(env),
        Value::Bool(b) => b.into_unknown(env),
        Value::Null => Null.into_unknown(env),
        Value::Array(items) => array(env, items, |v| field(env, v)),
        Value::Object(map) => {
            let obj = Object::new(env)?;
            for (key, v) in map {
                define(env, &obj, key, field(env, v)?)?;
            }
            Ok(obj.to_unknown())
        }
    }
}

fn event<'e>(env: &'e Env, event: &FeedEvent) -> Result<Unknown<'e>> {
    let obj = Object::new(env)?;
    if event.get_str("eventType").is_none() {
        define(
            env,
            &obj,
            "eventType",
            event.event_type().into_unknown(env)?,
        )?;
    }
    for (key, value) in event.iter() {
        if key != "eventType" || value.is_string() {
            define(env, &obj, key, field(env, value)?)?;
        }
    }
    Ok(obj.to_unknown())
}

impl Packed {
    fn into_js(self, env: &Env, shared: bool) -> Result<Unknown<'_>> {
        // Header: event type, row count, field names, numeric buffer.
        const HEADER: u32 = 4;
        let slots = u32::try_from(self.columns.len())
            .ok()
            .and_then(|n| n.checked_add(HEADER))
            .ok_or_else(|| Error::from_reason("Too many fields"))?;
        let mut group = env.create_array(slots)?;
        group.set(0, self.kind)?;
        group.set(1, self.len as f64)?;
        match self.fields {
            Names::Joined(names) => group.set(2, names)?,
            Names::List(names) => group.set(2, names)?,
        }
        let values = if shared && !self.values.is_empty() {
            let original = self.values.as_ptr();
            let view = Float64ArraySlice::from_data(env, self.values)?;
            // napi-rs falls back to a copy on runtimes that forbid external buffers.
            if view.as_ptr() != original {
                return Err(Error::from_reason(
                    "External buffers unavailable. Use packed mode.",
                ));
            }
            view
        } else {
            Float64ArraySlice::copy_from(env, self.values)?
        };
        group.set(3, values)?;
        for (i, column) in self.columns.into_iter().enumerate() {
            let slot = HEADER + i as u32;
            match column {
                Column::Numeric(values) if values.is_empty() => (),
                Column::Numeric(values) => {
                    group.set(slot, Float64ArraySlice::copy_from(env, values)?)?;
                }
                Column::SparseNumeric {
                    values,
                    indices,
                    overrides,
                } => {
                    let mut obj = Object::new(env)?;
                    obj.set("f", Float64ArraySlice::copy_from(env, values)?)?;
                    obj.set("i", Uint32ArraySlice::copy_from(env, indices)?)?;
                    obj.set("o", array(env, &overrides, |v| field(env, v))?)?;
                    group.set(slot, obj)?;
                }
                Column::Constant(s) | Column::Strings(s) => group.set(slot, s)?,
                Column::Other(items) => group.set(slot, array(env, &items, |v| field(env, v))?)?,
            }
        }
        Ok(group.to_unknown())
    }
}

impl ToNapiValue for Delivery {
    unsafe fn to_napi_value(raw: sys::napi_env, delivery: Self) -> Result<sys::napi_value> {
        let env = Env::from_raw(raw);
        match delivery {
            Delivery::Row(row) => Ok(event(&env, &row)?.raw()),
            Delivery::Group(group, shared) => Ok(group.into_js(&env, shared)?.raw()),
            Delivery::Signal(value) => unsafe { String::to_napi_value(raw, value) },
            Delivery::Batch(id, groups) => {
                let mut frame = env.create_array(0)?;
                if let Some(id) = id {
                    frame.insert(id)?;
                }
                for group in groups {
                    frame.insert(group.into_js(&env, false)?)?;
                }
                Ok(frame.raw())
            }
            Delivery::Error(message) => Err(Error::from_reason(message)),
        }
    }
}
