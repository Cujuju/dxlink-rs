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
    a.event_type() == b.event_type() && a.iter().map(|(k, _)| k).eq(b.iter().map(|(k, _)| k))
}

pub(super) struct Packed {
    kind: String,
    fields: Vec<String>,
    columns: Vec<(String, Vec<Value>)>,
    values: Vec<f64>,
    len: usize,
}

impl Packed {
    pub(super) fn new(rows: &[FeedEvent]) -> Self {
        let first = &rows[0];
        let kind = first.event_type();
        // Mixed columns (including "NaN" strings) retain every original value.
        let mut numeric: Vec<_> = first.iter().map(|(_, v)| v.is_number()).collect();
        for row in &rows[1..] {
            for (flag, (_, value)) in numeric.iter_mut().zip(row.iter()) {
                *flag &= value.is_number();
            }
        }
        let mut fields = Vec::new();
        let mut columns = Vec::new();
        for ((key, _), &number) in first.iter().zip(&numeric) {
            if number {
                fields.push(key.to_owned());
            } else {
                columns.push((key.to_owned(), Vec::with_capacity(rows.len())));
            }
        }
        let mut values = Vec::with_capacity(fields.len() * rows.len());
        for row in rows {
            let mut text = columns.iter_mut();
            for ((_, value), &number) in row.iter().zip(&numeric) {
                if number {
                    values.push(value.as_f64().unwrap());
                } else {
                    text.next().unwrap().1.push(value.clone());
                }
            }
        }
        Self {
            kind: kind.into(),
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
        let mut obj = Object::new(env)?;
        obj.set("eventType", self.kind)?;
        obj.set("length", self.len as f64)?;
        obj.set("fields", self.fields)?;
        let columns = Object::new(env)?;
        for (key, items) in self.columns {
            define(
                env,
                &columns,
                &key,
                array(env, &items, |item| field(env, item))?,
            )?;
        }
        obj.set("columns", columns)?;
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
        obj.set("values", values)?;
        Ok(obj.to_unknown())
    }
}

impl ToNapiValue for Delivery {
    unsafe fn to_napi_value(raw: sys::napi_env, delivery: Self) -> Result<sys::napi_value> {
        let env = Env::from_raw(raw);
        let value = match delivery {
            Delivery::Single(row) => event(&env, &row)?,
            Delivery::Batch(rows) => array(&env, &rows, |row| event(&env, row))?,
            Delivery::Packed(group, shared) => group.into_js(&env, shared)?,
            Delivery::Error(message) => return Err(Error::from_reason(message)),
        };
        Ok(value.raw())
    }
}
