use super::black_box;
use dxlink_rs::core::Scheduler;
use dxlink_rs::websocket::*;
use dxlink_rs::{ConnectionState, DXLinkClient};
use serde_json::Value;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

type Callback = Box<dyn FnOnce() + Send>;

#[derive(Default)]
pub(super) struct Wire {
    open: OnceLock<OpenListener>,
    receive: OnceLock<MessageListener>,
    batch: Mutex<Option<Callback>>,
    pub channel: AtomicU64,
}

impl WebSocketConnector for Wire {
    fn url(&self) -> &str {
        "wss://example.invalid/feed"
    }
    fn start(&self) -> Result<(), String> {
        Ok(())
    }
    fn stop(&self) {}
    fn send_message(&self, msg: &WireMessage) {
        if msg.message_type == "CHANNEL_REQUEST" {
            self.channel.store(msg.channel, Ordering::Relaxed);
        }
        black_box(serde_json::to_string(msg).unwrap());
    }
    fn set_message_listener(&self, listener: MessageListener) {
        assert!(self.receive.set(listener).is_ok());
    }
    fn set_open_listener(&self, listener: OpenListener) {
        assert!(self.open.set(listener).is_ok());
    }
    fn set_close_listener(&self, _: CloseListener) {}
}

// Only the subscription timer fires during the measured exchanges.
impl Scheduler for Wire {
    fn schedule(&self, cb: Callback, _: Duration, key: &str) {
        if key.ends_with(":batch") {
            *self.batch.lock().unwrap() = Some(cb);
        }
    }
    fn cancel(&self, key: &str) {
        if key.ends_with(":batch") {
            self.clear();
        }
    }
    fn clear(&self) {
        self.batch.lock().unwrap().take();
    }
    fn has(&self, key: &str) -> bool {
        key.ends_with(":batch") && self.batch.lock().unwrap().is_some()
    }
}

impl Wire {
    pub fn flush(&self) {
        let callback = self.batch.lock().unwrap().take().unwrap();
        callback();
    }
    pub fn deliver(&self, msg: WireMessage) {
        self.receive.get().unwrap()(msg);
    }
    pub fn read(&self, raw: &str) {
        self.deliver(serde_json::from_str(black_box(raw)).unwrap());
    }
    pub fn opened(&self, id: u64) {
        self.deliver(WireMessage::new("CHANNEL_OPENED", id, Default::default()));
    }
    pub fn frame(kind: &str, channel: u64, payload: Value) -> String {
        let Value::Object(map) = payload else {
            unreachable!()
        };
        serde_json::to_string(&WireMessage::new(kind, channel, map)).unwrap()
    }
}

pub(super) fn connect() -> (Arc<DXLinkWebSocketClient>, Arc<Wire>) {
    let wire = Arc::new(Wire::default());
    let connector = wire.clone();
    let client = Arc::new(DXLinkWebSocketClient::new(ClientConfig {
        scheduler: Some(wire.clone()),
        connector_factory: Arc::new(move |_| connector.clone()),
        ..Default::default()
    }));
    client.connect(wire.url());
    wire.open.get().unwrap()();
    wire.read(r#"{"type":"SETUP","channel":0,"version":"0.1","keepaliveTimeout":60}"#);
    wire.read(r#"{"type":"AUTH_STATE","channel":0,"state":"AUTHORIZED"}"#);
    assert_eq!(client.connection_state(), ConnectionState::Connected);
    (client, wire)
}
