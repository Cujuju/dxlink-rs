//! Effect queueing helpers for errors, timers, and outbound wire frames.

use std::sync::Arc;
use std::time::Duration;

use serde_json::{Map, Value};

use crate::core::{DXLinkError, Effects, ErrorType};
use crate::websocket::WireMessage;

use super::ClientInner;
use super::handlers::on_keepalive_timeout;
use super::state::{ClientState, TIMER_KEEPALIVE};

pub(crate) fn publish_client_error(
    s: &ClientState,
    effects: &mut Effects,
    inner: &Arc<ClientInner>,
    error: DXLinkError,
) {
    let ids = s.error_listeners.ids();
    if ids.len() == 0 {
        let url = s
            .last_loggable_url
            .clone()
            .unwrap_or_else(|| "<disconnected>".to_owned());
        let logger = inner.logger.clone();
        effects.push(move || {
            logger.error(format!("unhandled client error ({url}): {error}"));
        });
        return;
    }
    let err = Arc::new(error);
    for id in ids {
        let weak = Arc::downgrade(inner);
        let err = Arc::clone(&err);
        effects.push(move || {
            let Some(inner) = weak.upgrade() else { return };
            let listener = inner.dispatcher.read(|s| s.error_listeners.get(id));
            if let Some(l) = listener {
                l(&err);
            }
        });
    }
}

pub(crate) fn publish_channel_error(
    s: &ClientState,
    effects: &mut Effects,
    inner: &Arc<ClientInner>,
    channel_id: u64,
    error: DXLinkError,
    stop_epoch: Option<u64>,
) {
    let Some(ch) = s.channels.get(&channel_id) else {
        return;
    };
    let ids = ch.error_listeners.ids();
    if ids.len() == 0 {
        let url = s
            .last_loggable_url
            .clone()
            .unwrap_or_else(|| "<disconnected>".to_owned());
        let weak = Arc::downgrade(inner);
        effects.push(move || {
            let Some(inner) = weak.upgrade() else { return };
            if let Some(expected) = stop_epoch
                && inner.dispatcher.read(|s| s.epoch != expected)
            {
                return;
            }
            inner.logger.error(format!(
                "unhandled channel {channel_id} error ({url}): {error}"
            ));
        });
        return;
    }
    let err = Arc::new(error);
    for id in ids {
        let weak = Arc::downgrade(inner);
        let err = Arc::clone(&err);
        effects.push(move || {
            let Some(inner) = weak.upgrade() else { return };
            let listener = inner.dispatcher.read(|s| {
                if let Some(expected) = stop_epoch
                    && s.epoch != expected
                {
                    return None;
                }
                s.channels
                    .get(&channel_id)
                    .and_then(|ch| ch.error_listeners.get(id))
            });
            if let Some(l) = listener {
                l(&err);
            }
        });
    }
}

pub(crate) fn schedule_timer<F>(
    effects: &mut Effects,
    inner: &Arc<ClientInner>,
    epoch: u64,
    delay: Duration,
    key: &'static str,
    callback: F,
) where
    F: FnOnce() + Send + 'static,
{
    let weak = Arc::downgrade(inner);
    effects.push(move || {
        let Some(inner) = weak.upgrade() else { return };
        if inner.dispatcher.read(|s| s.epoch != epoch) {
            return;
        }
        inner.scheduler.schedule(Box::new(callback), delay, key);
    });
}

pub(crate) fn cancel_timer(effects: &mut Effects, inner: &Arc<ClientInner>, key: &'static str) {
    let scheduler = Arc::clone(&inner.scheduler);
    effects.push(move || scheduler.cancel(key));
}

pub(crate) fn clear_timers(effects: &mut Effects, inner: &Arc<ClientInner>) {
    let scheduler = Arc::clone(&inner.scheduler);
    effects.push(move || scheduler.clear());
}

pub(crate) fn send_frame(
    s: &mut ClientState,
    effects: &mut Effects,
    inner: &Arc<ClientInner>,
    message: WireMessage,
) {
    let Some(connector) = s.connector.clone() else {
        return;
    };
    let epoch = s.epoch;
    s.last_sent_at = Some((inner.clock)());
    effects.push(move || connector.send_message(&message));

    let weak = Arc::downgrade(inner);
    schedule_timer(
        effects,
        inner,
        epoch,
        inner.config.keepalive_interval,
        TIMER_KEEPALIVE,
        move || on_keepalive_timeout(&weak, epoch),
    );
}

pub(crate) fn send_error_frame(
    s: &mut ClientState,
    effects: &mut Effects,
    inner: &Arc<ClientInner>,
    channel: u64,
    error_type: ErrorType,
    message: &str,
) {
    let mut payload = Map::new();
    payload.insert(
        "error".to_owned(),
        Value::String(error_type.as_str().to_owned()),
    );
    payload.insert("message".to_owned(), Value::String(message.to_owned()));
    send_frame(
        s,
        effects,
        inner,
        WireMessage::new("ERROR", channel, payload),
    );
}

pub(crate) fn send_channel_request(
    s: &mut ClientState,
    effects: &mut Effects,
    inner: &Arc<ClientInner>,
    channel_id: u64,
) {
    let Some(ch) = s.channels.get_mut(&channel_id) else {
        return;
    };
    ch.requested_on_epoch = Some(s.epoch);
    let mut payload = Map::new();
    payload.insert("service".to_owned(), Value::String(ch.service.clone()));
    payload.insert(
        "parameters".to_owned(),
        Value::Object(ch.parameters.clone()),
    );
    send_frame(
        s,
        effects,
        inner,
        WireMessage::new("CHANNEL_REQUEST", channel_id, payload),
    );
}

pub(crate) fn duration_to_wire_secs(d: Duration) -> Value {
    if d.subsec_nanos() == 0 {
        Value::from(d.as_secs())
    } else {
        Value::from(d.as_secs_f64())
    }
}
