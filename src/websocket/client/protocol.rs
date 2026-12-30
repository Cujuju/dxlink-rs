//! Inbound dxLink protocol frame handlers for channel 0 and service channels.

use std::sync::Arc;
use std::time::Duration;

use serde_json::{Map, Value};

use crate::core::{
    AuthState, ChannelMessage, ChannelState, ConnectionState, DXLinkError, Effects, ErrorType,
};
use crate::websocket::WireMessage;
use crate::websocket::config::DEFAULT_KEEPALIVE_TIMEOUT;

use super::ClientInner;
use super::effects::{
    cancel_timer, publish_channel_error, publish_client_error, schedule_timer, send_channel_request,
};
use super::handlers::on_dead_peer_timeout;
use super::state::{
    ClientState, TIMER_DEAD_PEER, TIMER_HANDSHAKE, end_channel, remove_channel_entry,
    set_auth_state, set_channel_state, set_connection_state,
};

pub(crate) fn handle_setup(
    s: &mut ClientState,
    effects: &mut Effects,
    inner: &Arc<ClientInner>,
    epoch: u64,
    payload: &Map<String, Value>,
) {
    s.setup_received = true;
    if s.first_auth_state_received {
        cancel_timer(effects, inner, TIMER_HANDSHAKE);
    }

    s.connection_details.server_version = payload
        .get("version")
        .and_then(Value::as_str)
        .map(str::to_owned);
    let server_timeout_secs = payload.get("keepaliveTimeout").and_then(Value::as_f64);
    s.connection_details.client_keepalive_timeout =
        Some(inner.config.keepalive_timeout.as_secs_f64());
    s.connection_details.server_keepalive_timeout = server_timeout_secs;

    let dead_peer_timeout = server_timeout_secs
        .filter(|secs| *secs > 0.0)
        .and_then(|secs| Duration::try_from_secs_f64(secs).ok())
        .unwrap_or(DEFAULT_KEEPALIVE_TIMEOUT);
    s.server_keepalive_timeout = dead_peer_timeout;

    if s.auth_token.is_none() {
        set_connection_state(s, effects, inner, ConnectionState::Connected);
    }

    let weak = Arc::downgrade(inner);
    schedule_timer(
        effects,
        inner,
        epoch,
        dead_peer_timeout,
        TIMER_DEAD_PEER,
        move || {
            on_dead_peer_timeout(&weak, epoch);
        },
    );
}

pub(crate) fn handle_auth_state(
    s: &mut ClientState,
    effects: &mut Effects,
    inner: &Arc<ClientInner>,
    payload: &Map<String, Value>,
) {
    let Some(state_str) = payload.get("state").and_then(Value::as_str) else {
        inner.logger.warn("AUTH_STATE message missing state field");
        return;
    };
    let new_state = match state_str {
        "UNAUTHORIZED" => AuthState::Unauthorized,
        "AUTHORIZED" => AuthState::Authorized,
        other => {
            inner
                .logger
                .warn(format!("unknown AUTH_STATE value: {}", s.redact(other)));
            return;
        }
    };

    let is_first = !s.first_auth_state_received;
    s.first_auth_state_received = true;
    if s.setup_received {
        cancel_timer(effects, inner, TIMER_HANDSHAKE);
    }

    match new_state {
        AuthState::Unauthorized => {
            set_auth_state(s, effects, inner, AuthState::Unauthorized, true);
            s.requires_auth = true;
            if !is_first {
                s.auth_token = None;
                let message = match s.last_protocol_error_message.as_deref() {
                    Some(reason) if !reason.is_empty() => {
                        format!("Authorization refused by the server: {reason}")
                    }
                    _ => "Authorization refused by the server".to_owned(),
                };
                s.terminal_error = Some(DXLinkError {
                    error_type: ErrorType::Unauthorized,
                    message,
                    close_code: None,
                    is_final: true,
                });
            }
        }
        AuthState::Authorized => {
            s.requires_auth = false;
            s.established = true;
            s.reconnect_attempts = 0;
            s.last_error = None;
            s.terminal_error = None;
            s.last_protocol_error_message = None;
            set_connection_state(s, effects, inner, ConnectionState::Connected);

            let closed_ids: Vec<u64> = s
                .channels
                .iter()
                .filter(|(_, ch)| ch.state == ChannelState::Closed)
                .map(|(&id, _)| id)
                .collect();
            for id in closed_ids {
                remove_channel_entry(effects, inner, id);
            }
            let to_request: Vec<u64> = s
                .channels
                .values()
                .filter(|ch| ch.is_active() && ch.requested_on_epoch != Some(s.epoch))
                .map(|ch| ch.id)
                .collect();
            for id in to_request {
                set_channel_state(s, effects, inner, id, ChannelState::Requested);
                send_channel_request(s, effects, inner, id);
            }
            set_auth_state(s, effects, inner, AuthState::Authorized, true);
        }
        AuthState::Authorizing => {}
    }
}

pub(crate) fn handle_channel_zero_error(
    s: &mut ClientState,
    effects: &mut Effects,
    inner: &Arc<ClientInner>,
    payload: &Map<String, Value>,
) {
    let err = parse_wire_error(s, payload);
    s.last_error = Some(err.clone());
    if !err.message.is_empty() {
        s.last_protocol_error_message = Some(err.message.clone());
    }

    let is_terminal = err.error_type == ErrorType::UnsupportedProtocol
        || (err.error_type == ErrorType::Unauthorized && s.auth_state != AuthState::Authorized)
        || (err.error_type == ErrorType::BadAction && !s.setup_received);
    if is_terminal {
        let message = if err.error_type == ErrorType::Unauthorized {
            if err.message.is_empty() {
                "Authorization refused by the server".to_owned()
            } else {
                format!("Authorization refused by the server: {}", err.message)
            }
        } else {
            err.message.clone()
        };
        s.terminal_error = Some(DXLinkError {
            message,
            is_final: true,
            ..err.clone()
        });
    }

    publish_client_error(s, effects, inner, err);
}

pub(crate) fn handle_channel_message(
    s: &mut ClientState,
    effects: &mut Effects,
    inner: &Arc<ClientInner>,
    msg: WireMessage,
) {
    let channel_id = msg.channel;
    if !s.channels.contains_key(&channel_id) {
        inner.logger.warn(format!(
            "ignoring {} for unknown channel {channel_id}",
            msg.message_type
        ));
        return;
    }

    match msg.message_type.as_str() {
        "CHANNEL_OPENED" => {
            let is_closed = s
                .channels
                .get(&channel_id)
                .is_some_and(|ch| ch.state == ChannelState::Closed);
            if !is_closed {
                set_channel_state(s, effects, inner, channel_id, ChannelState::Opened);
            }
        }
        "CHANNEL_CLOSED" => {
            end_channel(s, effects, inner, channel_id);
        }
        "ERROR" => {
            let err = parse_wire_error(s, &msg.payload);
            publish_channel_error(s, effects, inner, channel_id, err, None);
        }
        _ => {
            let Some(ch) = s.channels.get(&channel_id) else {
                return;
            };
            if ch.state == ChannelState::Closed {
                return;
            }
            let ch_msg = Arc::new(ChannelMessage::new(msg.message_type, msg.payload));
            for listener_id in ch.message_listeners.ids() {
                let weak = Arc::downgrade(inner);
                let ch_msg = Arc::clone(&ch_msg);
                effects.push(move || {
                    let Some(inner) = weak.upgrade() else { return };
                    let listener = inner.dispatcher.read(|s| {
                        s.channels
                            .get(&channel_id)
                            .and_then(|ch| ch.message_listeners.get(listener_id))
                    });
                    if let Some(l) = listener {
                        l(&ch_msg);
                    }
                });
            }
        }
    }
}

fn parse_wire_error(s: &ClientState, payload: &Map<String, Value>) -> DXLinkError {
    let error_type = payload
        .get("error")
        .and_then(Value::as_str)
        .map(|error| match ErrorType::from_wire(error) {
            ErrorType::Other(code) => ErrorType::Other(s.redact(&code)),
            known => known,
        })
        .unwrap_or(ErrorType::Unknown);
    let message = payload
        .get("message")
        .and_then(Value::as_str)
        .unwrap_or_default();
    DXLinkError {
        error_type,
        message: s.redact(message),
        close_code: None,
        is_final: false,
    }
}
