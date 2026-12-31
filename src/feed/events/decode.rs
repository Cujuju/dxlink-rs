//! Decoding helpers, error types, and the event definition macro.

use std::fmt;

use serde_json::Value;

use crate::feed::FeedEvent;
pub(super) use crate::feed::event::{value_as_f64, value_as_i64};

/// Error returned when parsing an unknown [`EventType`](super::EventType) wire name.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ParseEventTypeError(pub String);

impl fmt::Display for ParseEventTypeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "unknown event type: {}", self.0)
    }
}

impl std::error::Error for ParseEventTypeError {}

/// Failure when decoding a [`FeedEvent`] into a typed market event.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum EventDecodeError {
    /// Event type is not one of the known market event types.
    UnknownType(String),
    /// A required field is missing or a field has an incompatible JSON value.
    InvalidField {
        /// Event type being decoded.
        event_type: String,
        /// Wire name of the offending field.
        field: &'static str,
        /// Expected value kind.
        expected: &'static str,
    },
}

impl fmt::Display for EventDecodeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnknownType(name) => write!(f, "unknown event type: {name}"),
            Self::InvalidField {
                event_type,
                field,
                expected,
            } => write!(f, "{event_type}.{field}: expected {expected}"),
        }
    }
}

impl std::error::Error for EventDecodeError {}

pub(super) fn check_event_type(
    event: &FeedEvent,
    expected: &'static str,
) -> Result<(), EventDecodeError> {
    if event.event_type() == expected {
        Ok(())
    } else {
        Err(EventDecodeError::InvalidField {
            event_type: event.event_type().to_owned(),
            field: "eventType",
            expected,
        })
    }
}

#[cold]
fn invalid_field(
    event_type: &str,
    field: &'static str,
    expected: &'static str,
) -> EventDecodeError {
    EventDecodeError::InvalidField {
        event_type: event_type.to_owned(),
        field,
        expected,
    }
}

#[inline]
pub(super) fn decode_opt<T>(
    field: Option<(&'static str, &Value)>,
    event_type: &'static str,
    expected: &'static str,
    parse: impl FnOnce(&Value) -> Option<T>,
) -> Result<Option<T>, EventDecodeError> {
    let Some((wire, value)) = field else {
        return Ok(None);
    };
    parse(value)
        .map(Some)
        .ok_or_else(|| invalid_field(event_type, wire, expected))
}

/// Defines a typed market event struct, its wire field list, and its `TryFrom<&FeedEvent>` decoder.
macro_rules! define_event {
    (
        $(#[$meta:meta])*
        pub struct $name:ident ($event_type:literal) {
            $(
                $(#[$fmeta:meta])*
                $field:ident : $kind:ident => $wire:literal $(| $alias:literal)*
            ),* $(,)?
        }
    ) => {
        $(#[$meta])*
        #[derive(Clone, Debug, PartialEq, Default)]
        pub struct $name {
            /// Symbol identifying the instrument for this event.
            pub event_symbol: String,
            $(
                $(#[$fmeta])*
                pub $field: define_event!(@ty $kind),
            )*
        }

        impl $name {
            /// Wire field names for this event type.
            pub const FIELDS: &'static [&'static str] = &[
                "eventType",
                "eventSymbol",
                $($wire $(, $alias)*),*
            ];
        }

        impl TryFrom<&crate::feed::FeedEvent> for $name {
            type Error = crate::feed::events::EventDecodeError;

            fn try_from(event: &crate::feed::FeedEvent) -> Result<Self, Self::Error> {
                use crate::feed::events::decode;
                decode::check_event_type(event, $event_type)?;
                let [symbol, $($field,)*] = event.typed_values(&["eventSymbol", $($wire),*])
                    .unwrap_or_else(|| {
                        let mut symbol = None;
                        $(let mut $field = None;)*
                        // First occurrence wins, even for nulls. Validate in declaration order.
                        for (key, value) in event.iter() {
                            match key {
                                "eventSymbol" => { symbol.get_or_insert(value); }
                                $($wire => { $field.get_or_insert(value); })*
                                _ => {}
                            }
                        }
                        [symbol, $($field,)*]
                    });
                Ok(Self {
                    event_symbol: symbol.and_then(|v| v.as_str()).ok_or_else(||
                        decode::EventDecodeError::InvalidField {
                            event_type: $event_type.to_owned(),
                            field: "eventSymbol",
                            expected: "string",
                        }
                    )?.to_owned(),
                    $(
                        $field: define_event!(@decode $kind, $event_type,
                            $field.filter(|v| !v.is_null()).map(|v| ($wire, v))
                            $(.or_else(|| event.get($alias).filter(|v| !v.is_null()).map(|v| ($alias, v))))*
                        )?,
                    )*
                })
            }
        }
    };

    (@ty f64) => { Option<f64> };
    (@ty i64) => { Option<i64> };
    (@ty str) => { Option<String> };
    (@ty bool) => { Option<bool> };
    (@ty value) => { Option<serde_json::Value> };

    (@decode f64, $et:expr, $field:expr) => {
        decode::decode_opt($field, $et, "f64", decode::value_as_f64)
    };
    (@decode i64, $et:expr, $field:expr) => {
        decode::decode_opt($field, $et, "i64", decode::value_as_i64)
    };
    (@decode str, $et:expr, $field:expr) => {
        decode::decode_opt($field, $et, "string", |v| v.as_str().map(str::to_owned))
    };
    (@decode bool, $et:expr, $field:expr) => {
        decode::decode_opt($field, $et, "bool", |v| v.as_bool())
    };
    (@decode value, $et:expr, $field:expr) => {
        decode::decode_opt($field, $et, "value", |v| Some(v.clone()))
    };
}

pub(super) use define_event;
