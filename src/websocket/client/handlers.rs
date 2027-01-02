//! Connector callbacks and timer callbacks.

use std::sync::{Arc, Weak};
use std::time::Duration;

use serde_json::{Map, Value};

use crate::core::{AuthState, DXLinkError, Effects, ErrorType};
use crate::websocket::{WebSocketConnector, WireMessage};

use super::ClientInner;
use super::effects::{
    duration_to_wire_secs, publish_client_error, schedule_timer, send_error_frame, send_frame,
};
use super::lifecycle::{do_reconnect, do_stop_connecting, queue_connector_start};
use super::protocol::{
    handle_auth_state, handle_channel_message, handle_channel_zero_error, handle_setup,
};
use super::state::{
    CLIENT_VERSION, ClientState, MIN_DEAD_PEER_CHECK_DELAY, TIMER_DEAD_PEER, TIMER_HANDSHAKE,
    set_auth_state,
};

pub(crate) fn bind_connector_listeners(
    connector: &Arc<dyn WebSocketConnector>,
    weak: &Weak<ClientInner>,
    epoch: u64,
) {
    let w_open = Weak::clone(weak);
    connector.set_open_listener(Box::new(move || on_open(&w_open, epoch)));

    let w_close = Weak::clone(weak);
    connector.set_close_listener(Box::new(move |reason, is_error, code| {
        on_close(&w_close, epoch, reason, is_error, code);
    }));

    let w_msg = Weak::clone(weak);
    connector.set_message_listener(Box::new(move |msg| on_message(&w_msg, epoch, msg)));
}

fn on_open(weak: &Weak<ClientInner>, epoch: u64) {
    let Some(inner) = weak.upgrade() else { return };
    inner.dispatcher.transact(|s, effects| {
        if s.epoch != epoch {
            return;
        }

        let mut setup_payload = Map::new();
        setup_payload.insert(
            "version".to_owned(),
            Value::String(CLIENT_VERSION.to_owned()),
        );
        setup_payload.insert(
            "keepaliveTimeout".to_owned(),
            duration_to_wire_secs(inner.config.keepalive_timeout),
        );
        setup_payload.insert(
            "acceptKeepaliveTimeout".to_owned(),
            duration_to_wire_secs(inner.config.accept_keepalive_timeout),
        );
        send_frame(
            s,
            effects,
            &inner,
            WireMessage::new("SETUP", 0, setup_payload),
        );

        if let Some(token) = s.auth_token.clone() {
            set_auth_state(s, effects, &inner, AuthState::Authorizing, false);
            s.sent_tokens.push(token.clone());
            let mut auth_payload = Map::new();
            auth_payload.insert("token".to_owned(), Value::String(token));
            send_frame(
                s,
                effects,
                &inner,
                WireMessage::new("AUTH", 0, auth_payload),
            );
        }

        let weak = Arc::downgrade(&inner);
        schedule_timer(
            effects,
            &inner,
            epoch,
            inner.config.action_timeout,
            TIMER_HANDSHAKE,
            move || on_handshake_timeout(&weak, epoch),
        );
    });
}

fn on_message(weak: &Weak<ClientInner>, epoch: u64, msg: WireMessage) {
    let Some(inner) = weak.upgrade() else { return };
    inner.dispatcher.transact(|s, effects| {
        if s.epoch != epoch {
            return;
        }
        let now = (inner.clock)();
        s.last_received_at = Some(now);

        if s.last_sent_at
            .is_some_and(|sent| now.saturating_sub(sent) >= inner.config.keepalive_interval)
        {
            send_frame(
                s,
                effects,
                &inner,
                WireMessage::new("KEEPALIVE", 0, Map::new()),
            );
        }

        if msg.channel == 0 {
            match msg.message_type.as_str() {
                "SETUP" => handle_setup(s, effects, &inner, epoch, &msg.payload),
                "AUTH_STATE" => handle_auth_state(s, effects, &inner, &msg.payload),
                "KEEPALIVE" => {}
                "ERROR" => handle_channel_zero_error(s, effects, &inner, &msg.payload),
                other => {
                    inner
                        .logger
                        .warn(format!("unknown connection message type: {other}"));
                }
            }
        } else {
            handle_channel_message(s, effects, &inner, msg);
        }
    });
}

fn on_close(
    weak: &Weak<ClientInner>,
    epoch: u64,
    reason: &str,
    is_error: bool,
    close_code: Option<u16>,
) {
    let Some(inner) = weak.upgrade() else { return };
    inner.dispatcher.transact(|s, effects| {
        if s.epoch != epoch {
            return;
        }
        if let Some(terminal) = s.terminal_error.take() {
            do_stop_connecting(s, effects, &inner, terminal);
            return;
        }

        let clean_established_no_reason = !is_error && reason.is_empty() && s.established;
        if !clean_established_no_reason {
            let error_type = if s.established {
                ErrorType::ConnectionLost
            } else {
                ErrorType::ConnectFailed
            };
            let base = if reason.is_empty() {
                "Connection closed".to_owned()
            } else {
                s.redact(reason)
            };
            let message = match close_code {
                Some(code) => format!("{base} (code {code})"),
                None => base,
            };
            let err = DXLinkError {
                error_type,
                message,
                close_code,
                is_final: false,
            };
            s.last_error = Some(err.clone());
            publish_client_error(s, effects, &inner, err);
        }

        if !is_error && s.requires_auth && s.auth_token.is_none() {
            do_stop_connecting(
                s,
                effects,
                &inner,
                DXLinkError {
                    error_type: ErrorType::Unauthorized,
                    message: "Authorization is required, but no token is set".to_owned(),
                    close_code: None,
                    is_final: true,
                },
            );
            return;
        }

        do_reconnect(s, effects, &inner);
    });
}

/// SETUP and the first AUTH_STATE share one deadline; a missing SETUP is reported first.
fn on_handshake_timeout(weak: &Weak<ClientInner>, epoch: u64) {
    let Some(inner) = weak.upgrade() else { return };
    inner.dispatcher.transact(|s, effects| {
        if s.epoch != epoch {
            return;
        }
        let missing = if !s.setup_received {
            "setup"
        } else if !s.first_auth_state_received {
            "auth state"
        } else {
            return;
        };
        let secs = inner.config.action_timeout.as_secs_f64();
        let message = format!("No {missing} message received for {secs}s");
        timeout_and_reconnect(
            s,
            effects,
            &inner,
            &message,
            &format!("{message} from server"),
        );
    });
}

pub(crate) fn on_keepalive_timeout(weak: &Weak<ClientInner>, epoch: u64) {
    let Some(inner) = weak.upgrade() else { return };
    inner.dispatcher.transact(|s, effects| {
        if s.epoch != epoch || s.connector.is_none() {
            return;
        }
        send_frame(
            s,
            effects,
            &inner,
            WireMessage::new("KEEPALIVE", 0, Map::new()),
        );
    });
}

pub(crate) fn on_dead_peer_timeout(weak: &Weak<ClientInner>, epoch: u64) {
    let Some(inner) = weak.upgrade() else { return };
    inner.dispatcher.transact(|s, effects| {
        let Some(connector) = s.connector.as_ref() else {
            return;
        };
        if s.epoch != epoch {
            return;
        }
        let now = (inner.clock)();
        if connector.is_inbound_paused() {
            // Inbound reads are paused for local backpressure; do not count paused time
            // as peer silence and allow a full timeout window after resuming.
            s.last_received_at = Some(now);
            let remaining = s.server_keepalive_timeout.max(MIN_DEAD_PEER_CHECK_DELAY);
            let weak = Arc::downgrade(&inner);
            schedule_timer(
                effects,
                &inner,
                epoch,
                remaining,
                TIMER_DEAD_PEER,
                move || {
                    on_dead_peer_timeout(&weak, epoch);
                },
            );
            return;
        }
        let elapsed = s
            .last_received_at
            .map_or(Duration::ZERO, |t| now.saturating_sub(t));
        if elapsed >= s.server_keepalive_timeout {
            let ms = elapsed.as_millis();
            timeout_and_reconnect(
                s,
                effects,
                &inner,
                &format!("No keepalive received for {ms}ms"),
                &format!("No keepalive received for {ms}ms from server"),
            );
        } else {
            let remaining = s
                .server_keepalive_timeout
                .saturating_sub(elapsed)
                .max(MIN_DEAD_PEER_CHECK_DELAY);
            let weak = Arc::downgrade(&inner);
            schedule_timer(
                effects,
                &inner,
                epoch,
                remaining,
                TIMER_DEAD_PEER,
                move || {
                    on_dead_peer_timeout(&weak, epoch);
                },
            );
        }
    });
}

pub(crate) fn on_reconnect_timeout(weak: &Weak<ClientInner>, epoch: u64) {
    let Some(inner) = weak.upgrade() else { return };
    inner.dispatcher.transact(|s, effects| {
        if s.epoch != epoch {
            return;
        }
        let Some(connector) = s.connector.clone() else {
            return;
        };
        queue_connector_start(effects, &inner, connector, epoch);
    });
}

fn timeout_and_reconnect(
    s: &mut ClientState,
    effects: &mut Effects,
    inner: &Arc<ClientInner>,
    wire_message: &str,
    client_message: &str,
) {
    send_error_frame(s, effects, inner, 0, ErrorType::Timeout, wire_message);
    let err = DXLinkError {
        error_type: ErrorType::Timeout,
        message: client_message.to_owned(),
        close_code: None,
        is_final: false,
    };
    s.last_error = Some(err.clone());
    publish_client_error(s, effects, inner, err);
    do_reconnect(s, effects, inner);
}
