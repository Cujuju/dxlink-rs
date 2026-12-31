//! Create JS values only on the Node thread.
use super::{Delivery, FeedEvent, Packet};
use serde_json::Value;
use std::ffi::c_void;
use std::ptr::{self, NonNull};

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

type Raw = *mut c_void;
type Js = NonNull<c_void>;
struct Env(Raw);

unsafe extern "C" {
    fn dx_string(env: Raw, bytes: *const u8, len: usize) -> Raw;
    fn dx_key(env: Raw, bytes: *const u8, len: usize) -> Raw;
    fn dx_number(env: Raw, n: f64) -> Raw;
    fn dx_scalar(env: Raw, value: i32) -> Raw;
    fn dx_object(env: Raw) -> Raw;
    fn dx_array(env: Raw, len: usize) -> Raw;
    fn dx_define(env: Raw, obj: Js, key: Js, value: Js) -> bool;
    fn dx_index(env: Raw, obj: Js, index: u32, value: Js) -> bool;
    fn dx_floats(env: Raw, data: *mut f64, len: usize, owner: Raw) -> Raw;
}

impl Env {
    // SAFETY: the shim consumes all borrowed strings synchronously. All handles
    // come from this callback's scope. A null result propagates conversion failure.
    fn string(&self, s: &str) -> Option<Js> {
        Js::new(unsafe { dx_string(self.0, s.as_ptr(), s.len()) })
    }

    fn number(&self, n: f64) -> Option<Js> {
        Js::new(unsafe { dx_number(self.0, n) })
    }

    fn object(&self) -> Option<Js> {
        Js::new(unsafe { dx_object(self.0) })
    }

    fn set(&self, obj: Js, key: &str, value: Js) -> Option<()> {
        let key = Js::new(unsafe { dx_key(self.0, key.as_ptr(), key.len()) })?;
        unsafe { dx_define(self.0, obj, key, value) }.then_some(())
    }

    fn array<T>(&self, items: &[T], convert: impl Fn(&T) -> Option<Js>) -> Option<Js> {
        let array = Js::new(unsafe { dx_array(self.0, items.len()) })?;
        for (index, item) in items.iter().enumerate() {
            let index = u32::try_from(index).ok()?;
            unsafe { dx_index(self.0, array, index, convert(item)?) }.then_some(())?;
        }
        Some(array)
    }

    fn value(&self, v: &Value) -> Option<Js> {
        match v {
            Value::Number(n) => self.number(n.as_f64()?),
            Value::String(s) => self.string(s),
            Value::Bool(b) => Js::new(unsafe { dx_scalar(self.0, i32::from(*b)) }),
            Value::Null => Js::new(unsafe { dx_scalar(self.0, -1) }),
            Value::Array(items) => self.array(items, |v| self.value(v)),
            Value::Object(map) => {
                let obj = self.object()?;
                for (key, v) in map {
                    self.set(obj, key, self.value(v)?)?;
                }
                Some(obj)
            }
        }
    }

    fn event(&self, event: &FeedEvent) -> Option<Js> {
        let obj = self.object()?;
        if event.get_str("eventType").is_none() {
            self.set(obj, "eventType", self.string(event.event_type())?)?;
        }
        for (key, value) in event.iter() {
            if key != "eventType" || value.is_string() {
                self.set(obj, key, self.value(value)?)?;
            }
        }
        Some(obj)
    }

    fn packed(&self, group: &mut Packed, shared: bool) -> Option<Js> {
        let obj = self.object()?;
        self.set(obj, "eventType", self.string(&group.kind)?)?;
        self.set(obj, "length", self.number(group.len as f64)?)?;
        self.set(
            obj,
            "fields",
            self.array(&group.fields, |s| self.string(s))?,
        )?;
        let columns = self.object()?;
        for (key, items) in &group.columns {
            self.set(columns, key, self.array(items, |v| self.value(v))?)?;
        }
        self.set(obj, "columns", columns)?;
        let data = group.values.as_mut_ptr();
        let len = group.values.len();
        // No Rust references survive transfer. Empty arrays have no backing to share.
        let owner = if shared && len != 0 {
            Box::into_raw(Box::new(std::mem::take(&mut group.values))).cast()
        } else {
            ptr::null_mut()
        };
        let values = Js::new(unsafe { dx_floats(self.0, data, len, owner) })?;
        self.set(obj, "values", values)?;
        Some(obj)
    }
}

// SAFETY: the shim releases a transferred vector once, on failure or finalization.
#[unsafe(no_mangle)]
unsafe extern "C" fn dx_free_values(owner: Raw) {
    drop(unsafe { Box::from_raw(owner.cast::<Vec<f64>>()) });
}

// SAFETY: Node returns every accepted packet once, including during environment teardown.
#[unsafe(no_mangle)]
unsafe extern "C" fn dx_convert(env: Raw, data: *mut Packet, error: *mut bool) -> Raw {
    let mut packet = unsafe { Box::from_raw(data) };
    if env.is_null() || packet.capacity.pending.lock().unwrap().is_none() {
        return ptr::null_mut();
    }
    let env = Env(env);
    let value = match &mut packet.delivery {
        Delivery::Error(message) => {
            unsafe {
                *error = true;
            }
            env.string(message)
        }
        Delivery::Single(event) => env.event(event),
        Delivery::Batch(events) => env.array(events, |e| env.event(e)),
        Delivery::Packed(group, shared) => env.packed(group, *shared),
    };
    value.map_or(ptr::null_mut(), Js::as_ptr)
}
