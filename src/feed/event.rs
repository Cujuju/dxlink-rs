//! Untyped feed event.

use std::sync::Arc;

use serde_json::{Map, Value};

/// Largest integer magnitude represented exactly by IEEE 754 `f64` (2^53).
const MAX_EXACT_FLOAT_INT: f64 = (1_i64 << f64::MANTISSA_DIGITS) as f64;

/// One market event as received. Events of a COMPACT batch share their field names.
#[derive(Clone, Debug, PartialEq)]
pub struct FeedEvent {
    event_type: Arc<str>,
    names: Arc<[String]>,
    values: Vec<Value>,
}

impl FeedEvent {
    /// Creates an event from parallel `names` and `values`.
    pub fn new(event_type: Arc<str>, names: Arc<[String]>, values: Vec<Value>) -> Self {
        Self {
            event_type,
            names,
            values,
        }
    }

    /// Adjacent FULL rows often have the same schema. Compare keys in iteration
    /// order so values stay aligned even with serde_json's preserve_order feature.
    pub(super) fn from_full(map: &Map<String, Value>, previous: Option<&Self>) -> Self {
        let kind = map.get("eventType").and_then(Value::as_str).unwrap_or("");
        let event_type = match previous {
            Some(prev) if prev.event_type() == kind => Arc::clone(&prev.event_type),
            _ => Arc::from(kind),
        };
        let names = match previous {
            Some(prev) if prev.names.len() == map.len() && prev.names.iter().eq(map.keys()) => {
                Arc::clone(&prev.names)
            }
            _ => map.keys().cloned().collect(),
        };
        Self::new(event_type, names, map.values().cloned().collect())
    }

    /// Returns the event type.
    pub fn event_type(&self) -> &str {
        &self.event_type
    }

    /// Returns the `eventSymbol` field when present and a string.
    pub fn event_symbol(&self) -> Option<&str> {
        self.get_str("eventSymbol")
    }

    /// Returns a field by its wire name.
    pub fn get(&self, name: &str) -> Option<&Value> {
        let position = self.names.iter().position(|n| n == name)?;
        self.values.get(position)
    }

    /// Returns a field as `f64`, accepting JSON numbers and `"NaN"`, `"Infinity"`, `"-Infinity"`.
    pub fn get_f64(&self, name: &str) -> Option<f64> {
        self.get(name).and_then(value_as_f64)
    }

    /// Returns a field as an exact `i64`, accepting JSON integers and integral floats within `±2^53`.
    pub fn get_i64(&self, name: &str) -> Option<i64> {
        self.get(name).and_then(value_as_i64)
    }

    /// Returns a field as a string slice.
    pub fn get_str(&self, name: &str) -> Option<&str> {
        self.get(name).and_then(Value::as_str)
    }

    /// Returns a field as a boolean.
    pub fn get_bool(&self, name: &str) -> Option<bool> {
        self.get(name).and_then(Value::as_bool)
    }

    /// Iterates over the received fields in wire order.
    pub fn iter(&self) -> impl Iterator<Item = (&str, &Value)> {
        self.names.iter().map(String::as_str).zip(&self.values)
    }
}

/// Converts a JSON value to `f64`, supporting special dxLink double strings.
pub(crate) fn value_as_f64(value: &Value) -> Option<f64> {
    match value {
        Value::Number(n) => n.as_f64(),
        Value::String(s) => match s.as_str() {
            "NaN" => Some(f64::NAN),
            "Infinity" => Some(f64::INFINITY),
            "-Infinity" => Some(f64::NEG_INFINITY),
            _ => None,
        },
        _ => None,
    }
}

/// Converts a JSON value to an exact `i64`.
pub(crate) fn value_as_i64(value: &Value) -> Option<i64> {
    let Value::Number(n) = value else {
        return None;
    };
    if let Some(i) = n.as_i64() {
        return Some(i);
    }
    if n.is_u64() {
        return None;
    }
    let f = n.as_f64()?;
    if f.is_finite() && f.fract() == 0.0 && f.abs() <= MAX_EXACT_FLOAT_INT {
        Some(f as i64)
    } else {
        None
    }
}

impl From<Map<String, Value>> for FeedEvent {
    /// Converts a FULL-format event object. A missing `eventType` becomes an empty type.
    fn from(map: Map<String, Value>) -> Self {
        let event_type = map.get("eventType").and_then(Value::as_str).unwrap_or("");
        let event_type = Arc::from(event_type);
        let (names, values): (Vec<String>, Vec<Value>) = map.into_iter().unzip();
        Self::new(event_type, names.into(), values)
    }
}
