//! Decode minified FEED_DATA containing flat COMPACT arrays or FULL objects.

use super::WireMessage;
use serde_json::{Map, Number, Value};

#[derive(Default)]
pub(super) struct Decoder {
    previous_len: usize,
}

impl Decoder {
    pub(super) fn decode(&mut self, raw: &str) -> serde_json::Result<WireMessage> {
        // With arbitrary_precision, Number keeps the original token as a String.
        if !std::mem::needs_drop::<Number>()
            && let Some(message) = self.feed(raw)
        {
            return Ok(message);
        }
        serde_json::from_str(raw)
    }

    fn feed(&mut self, raw: &str) -> Option<WireMessage> {
        let (rest, tail) = if let Some(rest) = raw.strip_prefix(r#"{"type":"FEED_DATA","channel":"#)
        {
            (rest, r#","data":["#)
        } else {
            (
                raw.strip_prefix(r#"{"channel":"#)?,
                r#","type":"FEED_DATA","data":["#,
            )
        };
        if !rest.ends_with("]}") {
            return None;
        }
        let mut input = Input(rest);
        let channel = input.unsigned()?;
        input.consume(tail)?;
        let data = if input.0.starts_with('{') {
            input.full()?
        } else {
            let (data, len) = input.compact(self.previous_len)?;
            // Match Serde's cautious preallocation limit for untrusted size hints.
            const MAX_PREALLOC_BYTES: usize = 1024 * 1024;
            self.previous_len = len.min(MAX_PREALLOC_BYTES / size_of::<Value>());
            data
        };
        let mut payload = Map::new();
        payload.insert("data".into(), Value::Array(data));
        Some(WireMessage::new("FEED_DATA", channel, payload))
    }
}

struct Input<'a>(&'a str);

impl Input<'_> {
    fn consume(&mut self, literal: &str) -> Option<()> {
        self.0 = self.0.strip_prefix(literal)?;
        Some(())
    }

    fn full(mut self) -> Option<Vec<Value>> {
        let mut rows = Vec::new();
        loop {
            self.consume("{")?;
            let mut row = Map::new();
            loop {
                // Serde can assign special meaning to reserved object keys.
                let key = self.string()?;
                if key.starts_with('$') {
                    return None;
                }
                self.consume(":")?;
                row.insert(key, self.scalar()?);
                if self.0.starts_with('}') {
                    self.0 = &self.0[1..];
                    break;
                }
                self.consume(",")?;
            }
            rows.push(Value::Object(row));
            if self.0 == "]}" {
                return Some(rows);
            }
            self.consume(",")?;
        }
    }

    fn compact(mut self, previous_len: usize) -> Option<(Vec<Value>, usize)> {
        let mut data = Vec::with_capacity(2); // One type and its flat array.
        let mut first_len = 0;
        loop {
            let first = data.is_empty();
            data.push(Value::String(self.string()?));
            self.consume(",[")?;
            // A scalar and its delimiter take at least two bytes. Reserve only
            // for the first pair, so extra pairs cannot multiply the hint.
            let capacity = if first {
                previous_len.min(self.0.len() / 2)
            } else {
                0
            };
            let mut values = Vec::with_capacity(capacity);
            loop {
                values.push(self.scalar()?);
                if self.0.starts_with(']') {
                    self.0 = &self.0[1..];
                    break;
                }
                self.consume(",")?;
            }
            if first {
                first_len = values.len();
            }
            data.push(Value::Array(values));
            if self.0 == "]}" {
                break;
            }
            self.consume(",")?;
        }
        Some((data, first_len))
    }

    #[inline]
    fn scalar(&mut self) -> Option<Value> {
        match self.0.as_bytes().first()? {
            b'"' => self.string().map(Value::String),
            b'n' => self.consume("null").map(|_| Value::Null),
            b't' => self.consume("true").map(|_| Value::Bool(true)),
            b'f' => self.consume("false").map(|_| Value::Bool(false)),
            b'0'..=b'9' | b'-' => self.number(),
            _ => None,
        }
    }

    fn string(&mut self) -> Option<String> {
        let rest = self.0.strip_prefix('"')?;
        for (end, byte) in rest.bytes().enumerate() {
            match byte {
                b'"' => {
                    self.0 = &rest[end + 1..];
                    return Some(rest[..end].to_owned());
                }
                b'\\' | 0..=31 => return None,
                _ => {}
            }
        }
        None
    }

    fn unsigned(&mut self) -> Option<u64> {
        let (value, len) = digits(self.0, 0, 0)?;
        if len > 1 && self.0.starts_with('0') {
            return None;
        }
        self.0 = &self.0[len..];
        Some(value)
    }

    #[inline]
    fn number(&mut self) -> Option<Value> {
        let start = self.0;
        if let Some(value) = self.simple_number()
            && matches!(self.0.as_bytes().first(), Some(b',' | b']' | b'}'))
        {
            return Some(value);
        }
        // Keep long decimals, negative zero and exponents on Serde's numeric path.
        let end = start.find([',', ']', '}'])?;
        let value = serde_json::from_str::<Number>(&start[..end]).ok()?;
        self.0 = &start[end..];
        Some(Value::Number(value))
    }

    #[inline]
    fn simple_number(&mut self) -> Option<Value> {
        let negative = self.0.starts_with('-');
        if negative {
            self.0 = &self.0[1..];
        }
        let start_len = self.0.len();
        let whole = self.unsigned()?;
        if let Some(rest) = self.0.strip_prefix('.') {
            let (significand, count) = digits(rest, whole, start_len - self.0.len())?;
            // Both operands of the division must be exactly representable.
            const EXACT_LIMIT: u64 = 1 << f64::MANTISSA_DIGITS;
            const SCALES: usize = f64::DIGITS as usize + 1;
            const POWERS: [u64; SCALES] = {
                let mut powers = [1; SCALES];
                let mut i = 1;
                while i < powers.len() {
                    powers[i] = powers[i - 1] * 10;
                    i += 1;
                }
                powers
            };
            if significand > EXACT_LIMIT {
                return None;
            }
            self.0 = &rest[count..];
            let value = significand as f64 / *POWERS.get(count)? as f64;
            return Number::from_f64(if negative { -value } else { value }).map(Value::Number);
        }
        if negative {
            if whole == 0 {
                return None;
            }
            return Some(Value::from(-i64::try_from(whole).ok()?));
        }
        Some(Value::from(whole))
    }
}

#[inline]
fn digits(text: &str, mut value: u64, prior: usize) -> Option<(u64, usize)> {
    let mut count = 0;
    for byte in text.bytes() {
        let digit = byte.wrapping_sub(b'0');
        if digit > 9 {
            break;
        }
        value = value.wrapping_mul(10).wrapping_add(u64::from(digit));
        count += 1;
    }
    // Every integer of at most 19 decimal digits fits in u64. Discard
    // longer accumulations, including any that wrapped, before using them.
    const SAFE_DIGITS: usize = u64::MAX.ilog10() as usize;
    (count != 0 && count + prior <= SAFE_DIGITS).then_some((value, count))
}
