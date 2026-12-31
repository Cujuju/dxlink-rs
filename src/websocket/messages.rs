//! Wire message envelope.

use serde::de::{Error, MapAccess, Visitor};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{Map, Value};

/// One dxLink frame: `type`, `channel`, and the remaining members.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct WireMessage {
    /// Wire `type` member.
    #[serde(rename = "type")]
    pub message_type: String,
    /// Channel id; 0 is the connection itself.
    pub channel: u64,
    /// Remaining members.
    #[serde(flatten)]
    pub payload: Map<String, Value>,
}

impl WireMessage {
    /// Creates a message from its parts.
    pub fn new(message_type: impl Into<String>, channel: u64, payload: Map<String, Value>) -> Self {
        Self {
            message_type: message_type.into(),
            channel,
            payload,
        }
    }
}

#[derive(Deserialize)]
#[serde(field_identifier, rename_all = "lowercase")]
enum Field {
    Type,
    Channel,
    Payload(String),
}

// Serde's flatten decoder buffers the entire payload before constructing Values.
// Read the envelope and each payload entry directly from the same map instead.
impl<'de> Deserialize<'de> for WireMessage {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Envelope;
        impl<'de> Visitor<'de> for Envelope {
            type Value = WireMessage;

            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("struct WireMessage")
            }

            fn visit_map<M: MapAccess<'de>>(self, mut map: M) -> Result<WireMessage, M::Error> {
                let mut message_type = None;
                let mut channel = None;
                let mut payload = Map::new();
                while let Some(field) = map.next_key()? {
                    match field {
                        Field::Type => {
                            if message_type.is_some() {
                                return Err(M::Error::duplicate_field("type"));
                            }
                            message_type = Some(map.next_value()?);
                        }
                        Field::Channel => {
                            if channel.is_some() {
                                return Err(M::Error::duplicate_field("channel"));
                            }
                            channel = Some(map.next_value()?);
                        }
                        Field::Payload(key) => {
                            payload.insert(key, map.next_value()?);
                        }
                    }
                }
                Ok(WireMessage {
                    message_type: message_type.ok_or_else(|| M::Error::missing_field("type"))?,
                    channel: channel.ok_or_else(|| M::Error::missing_field("channel"))?,
                    payload,
                })
            }
        }
        deserializer.deserialize_map(Envelope)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // The former derived decoder is the reference for envelope and payload semantics.
    #[derive(Deserialize, Serialize)]
    struct Flattened {
        #[serde(rename = "type")]
        kind: String,
        channel: u64,
        #[serde(flatten)]
        payload: Map<String, Value>,
    }

    #[test]
    fn direct_decode_matches_flatten_for_arbitrary_envelope_order_and_duplicates() {
        for raw in [
            r#"{"unknown":{"data":[null,"NaN",9007199254740993]},"channel":18446744073709551615,"type":"TEST"}"#,
            r#"{"type":"A","payload":1,"channel":0,"payload":[false,true],"data":"α"}"#,
            r#"{"channel":0,"ty\u0070e":"A","value":-0.0,"data":[1.5,-99]}"#,
            r#"{"type":"A","channel":0,"type":"B"}"#,
            r#"{"type":"A","channel":0,"channel":1}"#,
            r#"{"type":null,"channel":0}"#,
            r#"{"type":"A","channel":-1}"#,
            r#"{"type":"A","channel":1.0}"#,
            r#"{"channel":1}"#,
            r#"{"type":"A"}"#,
            r#"["A",0,{}]"#,
        ] {
            let before =
                serde_json::from_str::<Flattened>(raw).map(|m| serde_json::to_string(&m).unwrap());
            let after = serde_json::from_str::<WireMessage>(raw)
                .map(|m| serde_json::to_string(&m).unwrap());
            assert_eq!(after.ok(), before.ok(), "{raw}");
        }
    }
}
