//! Scripted fake connector and test harness for WebSocket client tests.

mod channels_lifecycle;
mod edge_cases;
mod errors_reconnect;
mod guarantees;
mod handshake;
mod inbound;
mod server_close;

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

use serde_json::{Map, Value, json};

use crate::core::testing::ManualScheduler;
use crate::core::{
    AuthState, ChannelOptions, ConnectionState, DXLinkChannel, DXLinkClient, DXLinkError, LogLevel,
    Scheduler,
};
use crate::websocket::{
    ClientConfig, CloseListener, DXLinkWebSocketClient, MessageListener, OpenListener,
    WebSocketConnector, WireMessage,
};

type OnStartHook = Box<dyn FnMut(&FakeConnector) -> Result<(), String> + Send>;
type OnSendHook = Box<dyn FnMut(&FakeConnector, &WireMessage) + Send>;

#[derive(Default)]
struct FakeConnectorState {
    starts: usize,
    stops: usize,
    sent: Vec<WireMessage>,
    open_listener: Option<Arc<OpenListener>>,
    close_listener: Option<Arc<CloseListener>>,
    message_listener: Option<Arc<MessageListener>>,
    start_results: VecDeque<Result<(), String>>,
    on_start: Option<OnStartHook>,
    on_send: Option<OnSendHook>,
}

/// Scripted [`WebSocketConnector`] for deterministic client tests.
pub(super) struct FakeConnector {
    url: String,
    state: Mutex<FakeConnectorState>,
}

impl FakeConnector {
    pub(super) fn new(url: &str) -> Arc<Self> {
        Arc::new(Self {
            url: url.to_owned(),
            state: Mutex::new(FakeConnectorState::default()),
        })
    }
    pub(super) fn push_start_result(&self, res: Result<(), String>) {
        self.state.lock().unwrap().start_results.push_back(res);
    }
    pub(super) fn set_on_start(&self, hook: OnStartHook) {
        self.state.lock().unwrap().on_start = Some(hook);
    }
    pub(super) fn set_on_send(&self, hook: OnSendHook) {
        self.state.lock().unwrap().on_send = Some(hook);
    }
    pub(super) fn starts(&self) -> usize {
        self.state.lock().unwrap().starts
    }
    pub(super) fn stops(&self) -> usize {
        self.state.lock().unwrap().stops
    }
    pub(super) fn take_sent(&self) -> Vec<WireMessage> {
        std::mem::take(&mut self.state.lock().unwrap().sent)
    }
    pub(super) fn open_listener_snapshot(&self) -> Option<Arc<OpenListener>> {
        self.state.lock().unwrap().open_listener.clone()
    }
    pub(super) fn close_listener_snapshot(&self) -> Option<Arc<CloseListener>> {
        self.state.lock().unwrap().close_listener.clone()
    }
    pub(super) fn message_listener_snapshot(&self) -> Option<Arc<MessageListener>> {
        self.state.lock().unwrap().message_listener.clone()
    }
    pub(super) fn fire_open(&self) {
        if let Some(l) = self.open_listener_snapshot() {
            l();
        }
    }
    pub(super) fn fire_close(&self, reason: &str, is_error: bool, code: Option<u16>) {
        if let Some(l) = self.close_listener_snapshot() {
            l(reason, is_error, code);
        }
    }
    pub(super) fn fire_message(&self, msg: WireMessage) {
        if let Some(l) = self.message_listener_snapshot() {
            l(msg);
        }
    }
}

impl WebSocketConnector for FakeConnector {
    fn url(&self) -> &str {
        &self.url
    }

    fn start(&self) -> Result<(), String> {
        let (result, mut hook) = {
            let mut s = self.state.lock().unwrap();
            s.starts += 1;
            let res = s.start_results.pop_front().unwrap_or(Ok(()));
            let hook = s.on_start.take();
            (res, hook)
        };
        if let Some(ref mut f) = hook {
            let hook_res = f(self);
            self.state.lock().unwrap().on_start = hook;
            return hook_res;
        }
        result
    }

    fn stop(&self) {
        self.state.lock().unwrap().stops += 1;
    }

    fn send_message(&self, message: &WireMessage) {
        let mut hook = {
            let mut s = self.state.lock().unwrap();
            s.sent.push(message.clone());
            s.on_send.take()
        };
        if let Some(ref mut f) = hook {
            f(self, message);
            self.state.lock().unwrap().on_send = hook;
        }
    }

    fn set_open_listener(&self, listener: OpenListener) {
        self.state.lock().unwrap().open_listener = Some(Arc::new(listener));
    }

    fn set_close_listener(&self, listener: CloseListener) {
        self.state.lock().unwrap().close_listener = Some(Arc::new(listener));
    }

    fn set_message_listener(&self, listener: MessageListener) {
        self.state.lock().unwrap().message_listener = Some(Arc::new(listener));
    }
}

pub(super) struct Harness {
    pub(super) client: DXLinkWebSocketClient,
    pub(super) scheduler: Arc<ManualScheduler>,
    pub(super) connectors: Arc<Mutex<Vec<Arc<FakeConnector>>>>,
    pub(super) conn_states: Arc<Mutex<Vec<(ConnectionState, ConnectionState)>>>,
    pub(super) auth_states: Arc<Mutex<Vec<(AuthState, AuthState)>>>,
    pub(super) errors: Arc<Mutex<Vec<DXLinkError>>>,
}

impl Harness {
    pub(super) fn new() -> Self {
        Self::with_config(|_| {})
    }

    pub(super) fn with_config(configure: impl FnOnce(&mut ClientConfig)) -> Self {
        let scheduler = Arc::new(ManualScheduler::new());
        let connectors: Arc<Mutex<Vec<Arc<FakeConnector>>>> = Arc::new(Mutex::new(Vec::new()));
        let connectors_clone = Arc::clone(&connectors);

        let mut config = ClientConfig {
            log_level: LogLevel::Debug,
            scheduler: Some(Arc::clone(&scheduler) as Arc<dyn Scheduler>),
            connector_factory: Arc::new(move |url| {
                let c = FakeConnector::new(url);
                connectors_clone.lock().unwrap().push(Arc::clone(&c));
                c as Arc<dyn WebSocketConnector>
            }),
            ..ClientConfig::default()
        };
        configure(&mut config);

        let sched_clock = Arc::clone(&scheduler);
        let client = DXLinkWebSocketClient::with_clock(config, Arc::new(move || sched_clock.now()));

        let conn_states = Arc::new(Mutex::new(Vec::new()));
        let cs = Arc::clone(&conn_states);
        client.add_connection_state_change_listener(Box::new(move |new, prev| {
            cs.lock().unwrap().push((new, prev));
        }));

        let auth_states = Arc::new(Mutex::new(Vec::new()));
        let au = Arc::clone(&auth_states);
        client.add_auth_state_change_listener(Box::new(move |new, prev| {
            au.lock().unwrap().push((new, prev));
        }));

        let errors = Arc::new(Mutex::new(Vec::new()));
        let er = Arc::clone(&errors);
        client.add_error_listener(Box::new(move |err| {
            er.lock().unwrap().push(err.clone());
        }));

        Self {
            client,
            scheduler,
            connectors,
            conn_states,
            auth_states,
            errors,
        }
    }

    pub(super) fn connector(&self) -> Arc<FakeConnector> {
        self.connectors
            .lock()
            .unwrap()
            .last()
            .expect("no connector created")
            .clone()
    }

    pub(super) fn connector_count(&self) -> usize {
        self.connectors.lock().unwrap().len()
    }

    pub(super) fn take_errors(&self) -> Vec<DXLinkError> {
        std::mem::take(&mut *self.errors.lock().unwrap())
    }
    pub(super) fn take_conn_states(&self) -> Vec<(ConnectionState, ConnectionState)> {
        std::mem::take(&mut *self.conn_states.lock().unwrap())
    }
    pub(super) fn take_auth_states(&self) -> Vec<(AuthState, AuthState)> {
        std::mem::take(&mut *self.auth_states.lock().unwrap())
    }
    pub(super) fn complete_handshake(&self, url: &str) -> Arc<FakeConnector> {
        self.client.connect(url);
        let conn = self.connector();
        conn.fire_open();
        conn.fire_message(setup_msg("0.1-server", Some(60.0)));
        conn.fire_message(auth_state_msg("AUTHORIZED"));
        conn
    }
    pub(super) fn open_ch(&self, service: &str, reconnect: bool) -> Arc<dyn DXLinkChannel> {
        self.client
            .open_channel(service, Map::new(), ChannelOptions { reconnect })
    }
}

pub(super) fn setup_msg(version: &str, keepalive_timeout: Option<f64>) -> WireMessage {
    let mut payload = Map::from_iter([("version".to_owned(), Value::String(version.to_owned()))]);
    if let Some(t) = keepalive_timeout {
        payload.insert("keepaliveTimeout".to_owned(), json!(t));
    }
    WireMessage::new("SETUP", 0, payload)
}

pub(super) fn auth_state_msg(state: &str) -> WireMessage {
    let payload = Map::from_iter([("state".to_owned(), Value::String(state.to_owned()))]);
    WireMessage::new("AUTH_STATE", 0, payload)
}

pub(super) fn error_msg(channel: u64, error: &str, message: &str) -> WireMessage {
    let payload = Map::from_iter([
        ("error".to_owned(), Value::String(error.to_owned())),
        ("message".to_owned(), Value::String(message.to_owned())),
    ]);
    WireMessage::new("ERROR", channel, payload)
}

pub(super) fn keepalive_msg() -> WireMessage {
    WireMessage::new("KEEPALIVE", 0, Map::new())
}
pub(super) fn opened_msg(channel: u64) -> WireMessage {
    WireMessage::new("CHANNEL_OPENED", channel, Map::new())
}
pub(super) fn empty_msg(kind: &str, channel: u64) -> WireMessage {
    WireMessage::new(kind, channel, Map::new())
}
pub(super) fn has_timeout_error(sent: &[WireMessage]) -> bool {
    sent.iter().any(|m| {
        m.message_type == "ERROR"
            && m.channel == 0
            && m.payload.get("error") == Some(&json!("TIMEOUT"))
    })
}
