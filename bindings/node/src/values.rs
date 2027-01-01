//! Create JS values only on the Node thread.
use super::{Delivery, FeedEvent};
use napi::{
    Env, Error, JsValue, Result,
    bindgen_prelude::{Float64ArraySlice, Null, Object, ToNapiValue, Unknown},
    check_status, sys,
};
use serde_json::Value;
use std::ptr;

pub(super) fn same_layout(a: &FeedEvent, b: &FeedEvent) -> bool {
    // COMPACT rows normally share names. Distinct allocations can still match.
    if a.event_type() != b.event_type() {
        return false;
    }
    let mut right = b.iter();
    for (left, _) in a.iter() {
        let Some((name, _)) = right.next() else {
            return false;
        };
        if !ptr::eq(left, name) && left != name {
            return false;
        }
    }
    right.next().is_none()
}

// NUL-free strings cross as a constant or one joined column. All other values
// retain the original JSON representation, including strings containing NUL.
const SEPARATOR: &str = "\0";

enum Names {
    Joined(String),
    List(Vec<String>),
}

enum Column {
    Numeric,
    Constant(String),
    Strings(String),
    Other(Vec<Value>),
}

impl Column {
    fn classify(&mut self, value: &Value, len: usize) {
        match (&*self, value) {
            (Self::Other(_), _) | (Self::Numeric, Value::Number(_)) => (),
            (Self::Constant(first), Value::String(s)) if first == s => (),
            (Self::Strings(_), Value::String(s)) if !s.contains(SEPARATOR) => (),
            (Self::Constant(_), Value::String(s)) if !s.contains(SEPARATOR) => {
                *self = Self::Strings(String::new());
            }
            _ => *self = Self::Other(Vec::with_capacity(len)),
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
    pub(super) fn new(rows: &[FeedEvent]) -> Self {
        let first = &rows[0];
        let mut fields = Vec::new();
        let mut columns = Vec::new();
        for (key, value) in first.iter() {
            fields.push(key);
            columns.push(match value {
                Value::Number(_) => Column::Numeric,
                Value::String(s) if !s.contains(SEPARATOR) => Column::Constant(s.clone()),
                _ => Column::Other(Vec::with_capacity(rows.len())),
            });
        }
        let fields = if fields.is_empty() || fields.iter().any(|s| s.contains(SEPARATOR)) {
            Names::List(fields.into_iter().map(str::to_owned).collect())
        } else {
            Names::Joined(fields.join(SEPARATOR))
        };
        // Mixed columns retain all values, including null and special strings.
        for row in &rows[1..] {
            for (column, (_, value)) in columns.iter_mut().zip(row.iter()) {
                column.classify(value, rows.len());
            }
        }
        let width = columns
            .iter()
            .filter(|c| matches!(c, Column::Numeric))
            .count();
        let mut values = Vec::with_capacity(width * rows.len());
        for (index, row) in rows.iter().enumerate() {
            for (column, (_, value)) in columns.iter_mut().zip(row.iter()) {
                match column {
                    Column::Numeric => values.push(value.as_f64().unwrap()),
                    Column::Constant(_) => (),
                    Column::Strings(joined) => {
                        if index != 0 {
                            joined.push_str(SEPARATOR);
                        }
                        joined.push_str(value.as_str().unwrap());
                    }
                    Column::Other(items) => items.push(value.clone()),
                }
            }
        }
        Self {
            kind: first.event_type().into(),
            fields,
            columns,
            values,
            len: rows.len(),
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
                Column::Numeric => (),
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
