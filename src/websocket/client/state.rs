//! Internal client state, channel entries, and state transition helpers.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use serde_json::{Map, Value};

use crate::core::{
    AuthState, ChannelMessage, ChannelOptions, ChannelState, ConnectionDetails, ConnectionState,
    DXLinkError, Effects, Listeners,
};
use crate::websocket::WebSocketConnector;
use crate::websocket::config::DEFAULT_KEEPALIVE_TIMEOUT;

use super::ClientInner;

pub(crate) const PROTOCOL_VERSION: &str = "0.1";
pub(crate) const CLIENT_VERSION: &str = concat!("0.1-dxlink-rs/", env!("CARGO_PKG_VERSION"));
pub(crate) const MIN_DEAD_PEER_CHECK_DELAY: Duration = Duration::from_millis(200);

const REDACTED: &str = "<redacted>";
pub(crate) const TIMER_HANDSHAKE: &str = "handshake";
pub(crate) const TIMER_KEEPALIVE: &str = "keepalive";
pub(crate) const TIMER_DEAD_PEER: &str = "dead_peer";
pub(crate) const TIMER_RECONNECT: &str = "reconnect";

pub(crate) type ConnStateListenerFn = dyn Fn(ConnectionState, ConnectionState) + Send + Sync;
pub(crate) type AuthStateListenerFn = dyn Fn(AuthState, AuthState) + Send + Sync;
pub(crate) type ErrorListenerFn = dyn Fn(&DXLinkError) + Send + Sync;
pub(crate) type ChannelMessageListenerFn = dyn Fn(&ChannelMessage) + Send + Sync;
pub(crate) type ChannelStateListenerFn = dyn Fn(ChannelState, ChannelState) + Send + Sync;

pub(crate) struct ChannelEntry {
    pub(crate) id: u64,
    pub(crate) service: String,
    pub(crate) parameters: Map<String, Value>,
    pub(crate) options: ChannelOptions,
    /// Set by `open()`. Until then connection changes do not affect the channel.
    pub(crate) opened_by_owner: bool,
    pub(crate) state: ChannelState,
    pub(crate) requested_on_epoch: Option<u64>,
    pub(crate) message_listeners: Listeners<ChannelMessageListenerFn>,
    pub(crate) state_listeners: Listeners<ChannelStateListenerFn>,
    pub(crate) error_listeners: Listeners<ErrorListenerFn>,
}

impl ChannelEntry {
    pub(crate) fn is_active(&self) -> bool {
        self.opened_by_owner && self.state != ChannelState::Closed
    }
}

pub(crate) struct ClientState {
    pub(crate) epoch: u64,
    pub(crate) connection_state: ConnectionState,
    pub(crate) auth_state: AuthState,
    pub(crate) connection_details: ConnectionDetails,
    pub(crate) connector: Option<Arc<dyn WebSocketConnector>>,
    pub(crate) last_loggable_url: Option<String>,
    pub(crate) auth_token: Option<String>,
    /// Tokens sent on this connection, kept after a rejection so server text can be redacted.
    pub(crate) sent_tokens: Vec<String>,

    // Per-connection protocol state.
    pub(crate) setup_received: bool,
    pub(crate) first_auth_state_received: bool,
    pub(crate) requires_auth: bool,
    pub(crate) established: bool,
    pub(crate) last_sent_at: Option<Duration>,
    pub(crate) last_received_at: Option<Duration>,
    pub(crate) server_keepalive_timeout: Duration,

    // Reconnect and error state.
    pub(crate) reconnect_attempts: u32,
    pub(crate) last_error: Option<DXLinkError>,
    pub(crate) terminal_error: Option<DXLinkError>,
    pub(crate) last_protocol_error_message: Option<String>,

    // Channels and listeners.
    pub(crate) next_channel_id: u64,
    pub(crate) channels: BTreeMap<u64, ChannelEntry>,
    pub(crate) connection_state_listeners: Listeners<ConnStateListenerFn>,
    pub(crate) auth_state_listeners: Listeners<AuthStateListenerFn>,
    pub(crate) error_listeners: Listeners<ErrorListenerFn>,
}

impl ClientState {
    /// Server text with every sent auth token masked, in case the server echoes one back.
    pub(crate) fn redact(&self, text: &str) -> String {
        let mut redacted = String::with_capacity(text.len());
        let mut masked_until = 0;
        // Match against the original text, so overlapping tokens are masked as one span.
        for (start, ch) in text.char_indices() {
            let match_end = self
                .sent_tokens
                .iter()
                .filter(|token| !token.is_empty() && text[start..].starts_with(token.as_str()))
                .map(|token| start + token.len())
                .max();
            if let Some(end) = match_end {
                if start >= masked_until {
                    redacted.push_str(REDACTED);
                }
                masked_until = masked_until.max(end);
            }
            if start >= masked_until {
                redacted.push(ch);
            }
        }
        redacted
    }

    /// Whether the server has authorized this connection, so channels can be requested.
    pub(crate) fn can_request_channels(&self) -> bool {
        self.established
            && self.connection_state == ConnectionState::Connected
            && self.auth_state == AuthState::Authorized
    }

    pub(crate) fn new() -> Self {
        Self {
            epoch: 0,
            connection_state: ConnectionState::NotConnected,
            auth_state: AuthState::Unauthorized,
            connection_details: ConnectionDetails {
                protocol_version: PROTOCOL_VERSION.to_owned(),
                client_version: CLIENT_VERSION.to_owned(),
                server_version: None,
                client_keepalive_timeout: None,
                server_keepalive_timeout: None,
            },
            connector: None,
            last_loggable_url: None,
            auth_token: None,
            sent_tokens: Vec::new(),
            setup_received: false,
            first_auth_state_received: false,
            requires_auth: false,
            established: false,
            last_sent_at: None,
            last_received_at: None,
            server_keepalive_timeout: DEFAULT_KEEPALIVE_TIMEOUT,
            reconnect_attempts: 0,
            last_error: None,
            terminal_error: None,
            last_protocol_error_message: None,
            next_channel_id: 1,
            channels: BTreeMap::new(),
            connection_state_listeners: Listeners::new(),
            auth_state_listeners: Listeners::new(),
            error_listeners: Listeners::new(),
        }
    }

    pub(crate) fn reset_per_connection(&mut self) {
        self.sent_tokens.clear();
        self.setup_received = false;
        self.first_auth_state_received = false;
        self.requires_auth = false;
        self.established = false;
        self.last_sent_at = None;
        self.last_received_at = None;
        self.server_keepalive_timeout = DEFAULT_KEEPALIVE_TIMEOUT;
        self.terminal_error = None;
        self.last_protocol_error_message = None;
        self.connection_details.server_version = None;
        self.connection_details.client_keepalive_timeout = None;
        self.connection_details.server_keepalive_timeout = None;
    }
}

pub(crate) fn set_connection_state(
    s: &mut ClientState,
    effects: &mut Effects,
    inner: &Arc<ClientInner>,
    new_state: ConnectionState,
) {
    let prev = s.connection_state;
    if prev == new_state {
        return;
    }
    s.connection_state = new_state;
    for id in s.connection_state_listeners.ids() {
        let weak = Arc::downgrade(inner);
        effects.push(move || {
            let Some(inner) = weak.upgrade() else { return };
            let listener = inner
                .dispatcher
                .read(|s| s.connection_state_listeners.get(id));
            if let Some(l) = listener {
                l(new_state, prev);
            }
        });
    }
}

pub(crate) fn set_auth_state(
    s: &mut ClientState,
    effects: &mut Effects,
    inner: &Arc<ClientInner>,
    new_state: AuthState,
    force_notify: bool,
) {
    let prev = s.auth_state;
    if !force_notify && prev == new_state {
        return;
    }
    s.auth_state = new_state;
    for id in s.auth_state_listeners.ids() {
        let weak = Arc::downgrade(inner);
        effects.push(move || {
            let Some(inner) = weak.upgrade() else { return };
            let listener = inner.dispatcher.read(|s| s.auth_state_listeners.get(id));
            if let Some(l) = listener {
                l(new_state, prev);
            }
        });
    }
}

pub(crate) fn set_channel_state(
    s: &mut ClientState,
    effects: &mut Effects,
    inner: &Arc<ClientInner>,
    channel_id: u64,
    new_state: ChannelState,
) {
    let Some(ch) = s.channels.get_mut(&channel_id) else {
        return;
    };
    let prev = ch.state;
    if prev == new_state {
        return;
    }
    ch.state = new_state;
    for id in ch.state_listeners.ids() {
        let weak = Arc::downgrade(inner);
        effects.push(move || {
            let Some(inner) = weak.upgrade() else { return };
            let listener = inner.dispatcher.read(|s| {
                s.channels
                    .get(&channel_id)
                    .and_then(|ch| ch.state_listeners.get(id))
            });
            if let Some(l) = listener {
                l(new_state, prev);
            }
        });
    }
}

/// Closes a channel for its owner. Queued messages are no longer delivered.
/// Returns `false` if the channel was absent or already closed.
pub(crate) fn close_channel_entry(
    s: &mut ClientState,
    effects: &mut Effects,
    inner: &Arc<ClientInner>,
    channel_id: u64,
) -> bool {
    let Some(ch) = s.channels.get_mut(&channel_id) else {
        return false;
    };
    ch.message_listeners.clear(effects);
    if ch.state == ChannelState::Closed {
        return false;
    }
    set_channel_state(s, effects, inner, channel_id, ChannelState::Closed);
    let weak = Arc::downgrade(inner);
    effects.push(move || {
        let Some(inner) = weak.upgrade() else { return };
        inner.dispatcher.transact(|s, effects| {
            if let Some(ch) = s.channels.get_mut(&channel_id) {
                ch.state_listeners.clear(effects);
            }
        });
    });
    true
}

/// Ends a channel the server closed or a lost connection took down. Messages received before the
/// end are delivered first; then the entry is removed.
pub(crate) fn end_channel(
    s: &mut ClientState,
    effects: &mut Effects,
    inner: &Arc<ClientInner>,
    channel_id: u64,
) {
    set_channel_state(s, effects, inner, channel_id, ChannelState::Closed);
    remove_channel_entry(effects, inner, channel_id);
}

/// Removes a closed channel's entry once the effects queued so far have run.
pub(crate) fn remove_channel_entry(
    effects: &mut Effects,
    inner: &Arc<ClientInner>,
    channel_id: u64,
) {
    let weak = Arc::downgrade(inner);
    effects.push(move || {
        let Some(inner) = weak.upgrade() else { return };
        let removed = inner
            .dispatcher
            .transact(|s, _| s.channels.remove(&channel_id));
        drop(removed);
    });
}
