//! Transport abstraction used by the client.

use super::WireMessage;

/// Called when the transport opens.
pub type OpenListener = Box<dyn Fn() + Send + Sync>;

/// Called when the transport closes, with `(reason, is_error, close_code)`.
pub type CloseListener = Box<dyn Fn(&str, bool, Option<u16>) + Send + Sync>;

/// Called for each inbound message.
pub type MessageListener = Box<dyn Fn(WireMessage) + Send + Sync>;

/// Transport that carries dxLink messages for one URL. It can be started again after a stop.
pub trait WebSocketConnector: Send + Sync {
    /// Returns the URL this connector was built for.
    fn url(&self) -> &str;

    /// Starts connecting. `Err` means the attempt was refused outright, e.g. an invalid URL.
    fn start(&self) -> Result<(), String>;

    /// Closes the transport after flushing queued messages. No listener fires once it returns.
    fn stop(&self);

    /// Queues a message; dropped unless the transport is open.
    fn send_message(&self, message: &WireMessage);

    /// Replaces the open listener.
    fn set_open_listener(&self, listener: OpenListener);

    /// Replaces the close listener.
    fn set_close_listener(&self, listener: CloseListener);

    /// Replaces the message listener.
    fn set_message_listener(&self, listener: MessageListener);

    /// Returns `true` while inbound reads are intentionally paused for local backpressure.
    fn is_inbound_paused(&self) -> bool {
        false
    }
}
