use std::fmt;

use serde_json::{Map, Value};

/// Transport connection lifecycle state.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ConnectionState {
    /// Not connected and not attempting to connect.
    NotConnected,
    /// Establishing or re-establishing the connection.
    Connecting,
    /// Connected and ready for protocol traffic.
    Connected,
}

/// Session authorization state.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum AuthState {
    /// Not authorized.
    Unauthorized,
    /// Authorization token sent and awaiting server confirmation.
    Authorizing,
    /// Authorized by the server.
    Authorized,
}

/// Channel lifecycle state.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ChannelState {
    /// Channel requested and waiting for server confirmation.
    Requested,
    /// Channel open for messages.
    Opened,
    /// Channel closed.
    Closed,
}

/// Classification of a protocol or client-side DXLink error.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum ErrorType {
    /// Unspecified protocol error.
    Unknown,
    /// Server rejected the protocol version.
    UnsupportedProtocol,
    /// Operation or keepalive timed out.
    Timeout,
    /// Authorization failed or was rejected.
    Unauthorized,
    /// Malformed or unexpected protocol message.
    InvalidMessage,
    /// Action is not permitted in the current state.
    BadAction,
    /// Client-side failure to establish a connection.
    ConnectFailed,
    /// Client-side loss of an established connection.
    ConnectionLost,
    /// Protocol error type not known to this library version.
    Other(String),
}

impl ErrorType {
    /// Returns the wire string representation of this error type.
    pub fn as_str(&self) -> &str {
        match self {
            Self::Unknown => "UNKNOWN",
            Self::UnsupportedProtocol => "UNSUPPORTED_PROTOCOL",
            Self::Timeout => "TIMEOUT",
            Self::Unauthorized => "UNAUTHORIZED",
            Self::InvalidMessage => "INVALID_MESSAGE",
            Self::BadAction => "BAD_ACTION",
            Self::ConnectFailed => "CONNECT_FAILED",
            Self::ConnectionLost => "CONNECTION_LOST",
            Self::Other(s) => s.as_str(),
        }
    }

    /// Parses a wire error type string into an `ErrorType`.
    pub fn from_wire(s: &str) -> Self {
        match s {
            "UNKNOWN" => Self::Unknown,
            "UNSUPPORTED_PROTOCOL" => Self::UnsupportedProtocol,
            "TIMEOUT" => Self::Timeout,
            "UNAUTHORIZED" => Self::Unauthorized,
            "INVALID_MESSAGE" => Self::InvalidMessage,
            "BAD_ACTION" => Self::BadAction,
            other => Self::Other(other.to_owned()),
        }
    }

    /// Returns `true` if this error type is generated locally and must not be sent on the wire.
    pub fn is_client_side(&self) -> bool {
        matches!(self, Self::ConnectFailed | Self::ConnectionLost)
    }
}

impl fmt::Display for ErrorType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Error reported by a DXLink client or channel.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DXLinkError {
    /// Error category.
    pub error_type: ErrorType,
    /// Human-readable error message.
    pub message: String,
    /// WebSocket close code, if the error came from a transport close.
    pub close_code: Option<u16>,
    /// Whether the client stopped attempting to connect until `connect()` is called again.
    pub is_final: bool,
}

impl fmt::Display for DXLinkError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.message.is_empty() {
            write!(f, "{}", self.error_type)
        } else {
            write!(f, "{}: {}", self.error_type, self.message)
        }
    }
}

impl std::error::Error for DXLinkError {}

/// Negotiated protocol version and keepalive parameters for a connection.
#[derive(Clone, Debug, PartialEq)]
pub struct ConnectionDetails {
    /// DXLink protocol version.
    pub protocol_version: String,
    /// Client library version string.
    pub client_version: String,
    /// Server version reported in `SETUP`, if received.
    pub server_version: Option<String>,
    /// Client keepalive timeout in seconds.
    pub client_keepalive_timeout: Option<f64>,
    /// Server keepalive timeout in seconds.
    pub server_keepalive_timeout: Option<f64>,
}

/// Message exchanged over a DXLink channel.
#[derive(Clone, Debug, PartialEq)]
pub struct ChannelMessage {
    /// Wire message `type` field.
    pub message_type: String,
    /// JSON object payload fields.
    pub payload: Map<String, Value>,
}

impl ChannelMessage {
    /// Decode a typed payload directly from the borrowed channel message.
    pub(crate) fn parse_payload<T: serde::de::DeserializeOwned>(
        &self,
        logger: &super::Logger,
    ) -> Option<T> {
        match T::deserialize(&self.payload) {
            Ok(value) => Some(value),
            Err(err) => {
                logger.warn(format!(
                    "failed to parse {} message: {err}",
                    self.message_type
                ));
                None
            }
        }
    }

    /// Creates a channel message from a wire type and JSON object payload.
    pub fn new(message_type: impl Into<String>, payload: Map<String, Value>) -> Self {
        Self {
            message_type: message_type.into(),
            payload,
        }
    }
}

/// Returned when a channel operation requires the `Opened` state.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ChannelNotReady;

impl fmt::Display for ChannelNotReady {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("channel is not opened")
    }
}

impl std::error::Error for ChannelNotReady {}

/// Failure returned by [`super::DXLinkChannel::send_error`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SendErrorFailure {
    /// The channel is not in the `Opened` state.
    NotReady,
    /// The error type is client-side only and cannot be sent on the wire.
    ClientSideErrorType(ErrorType),
}

impl fmt::Display for SendErrorFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotReady => f.write_str("channel is not opened"),
            Self::ClientSideErrorType(t) => {
                write!(f, "error type {t} is client-side only and cannot be sent")
            }
        }
    }
}

impl std::error::Error for SendErrorFailure {}

impl From<ChannelNotReady> for SendErrorFailure {
    fn from(_: ChannelNotReady) -> Self {
        Self::NotReady
    }
}

/// Options controlling channel lifecycle behavior.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ChannelOptions {
    /// Whether the channel is automatically re-requested after a reconnect.
    pub reconnect: bool,
}

impl Default for ChannelOptions {
    fn default() -> Self {
        Self { reconnect: true }
    }
}

#[test]
fn borrowed_payload_preserves_nested_unknown_fields_and_rejects_invalid_numbers() {
    use crate::dom::DomOrder;
    use serde_json::json;
    let logger = super::Logger::new("test", super::LogLevel::Warn);
    let mut msg = ChannelMessage::new(
        "order",
        Map::from_iter([
            ("price".to_owned(), json!("NaN")),
            ("size".to_owned(), Value::Null),
            (
                "custom".to_owned(),
                json!({"values":[null,9007199254740993_i64]}),
            ),
        ]),
    );
    let order: DomOrder = msg.parse_payload(&logger).unwrap();
    assert!(order.price.unwrap().is_nan());
    assert!(order.size.is_none());
    assert_eq!(order.extra["custom"], msg.payload["custom"]);
    msg.payload.insert("price".to_owned(), json!(false));
    assert!(msg.parse_payload::<DomOrder>(&logger).is_none());
}
