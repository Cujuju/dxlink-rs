//! WebSocket transport connector, channel, and client.

mod channel;
mod client;
mod config;
mod connector;
mod default_connector;
mod feed_json;
mod messages;
#[cfg(test)]
mod tests;

pub use channel::DXLinkWebSocketChannel;
pub use client::DXLinkWebSocketClient;
pub use config::{ClientConfig, ConnectorFactory};
pub use connector::{CloseListener, MessageListener, OpenListener, WebSocketConnector};
pub use default_connector::{
    ConnectorOptions, DefaultWebSocketConnector, FrameDirection, FrameListener, TransportError,
    TransportErrorListener,
};
pub use messages::WireMessage;
