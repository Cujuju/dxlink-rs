use std::sync::Arc;

use serde::de::Error as _;
use serde_json::{Map, Value};
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;

use crate::core::{
    ChannelMessage, ChannelState, DXLinkChannel, DXLinkError, Dispatcher, Effects, ListenerId,
    Logger,
};

use super::RpcError;

pub(super) const CHANNEL_DATA: &str = "CHANNEL_DATA";
pub(super) const PARAM_METHOD_NAME: &str = "methodName";
const FIELD_PAYLOAD: &str = "payload";

pub(super) enum Event {
    Data(Value),
    Error(RpcError),
    Closed,
}

pub(super) struct CallState {
    pub(super) state: ChannelState,
    pub(super) ended: bool,
}

pub(super) struct CallShared {
    pub(super) channel: Arc<dyn DXLinkChannel>,
    pub(super) single_payload: Option<Value>,
    pub(super) output_tx: mpsc::UnboundedSender<Event>,
    pub(super) state_tx: Option<Arc<watch::Sender<ChannelState>>>,
    pub(super) logger: Arc<Logger>,
    pub(super) dispatcher: Dispatcher<CallState>,
}

impl CallShared {
    pub(super) fn on_state_change(&self, new_state: ChannelState) {
        self.dispatcher
            .transact(|s, effects| self.apply_channel_state(s, new_state, effects));
    }

    fn apply_channel_state(
        &self,
        s: &mut CallState,
        new_state: ChannelState,
        effects: &mut Effects,
    ) {
        if s.ended || s.state == new_state {
            return;
        }
        s.state = new_state;

        if let Some(tx) = &self.state_tx {
            let tx = Arc::clone(tx);
            effects.push(move || {
                let _ = tx.send(new_state);
            });
        }

        match new_state {
            ChannelState::Opened => {
                if let Some(payload) = self.single_payload.clone() {
                    let channel = Arc::clone(&self.channel);
                    let logger = Arc::clone(&self.logger);
                    effects.push(move || {
                        if channel.send(make_channel_data(payload)).is_err() {
                            logger.debug("RPC request send skipped: channel no longer opened");
                        }
                    });
                }
            }
            ChannelState::Requested => {}
            ChannelState::Closed => {
                s.ended = true;
                let output_tx = self.output_tx.clone();
                effects.push(move || {
                    let _ = output_tx.send(Event::Closed);
                });
            }
        }
    }

    pub(super) fn on_message(&self, msg: &ChannelMessage) {
        if msg.message_type != CHANNEL_DATA {
            self.logger
                .warn(format!("unexpected RPC message type: {}", msg.message_type));
            return;
        }

        let Some(payload) = msg.payload.get(FIELD_PAYLOAD).cloned() else {
            let err = serde_json::Error::custom("CHANNEL_DATA message missing payload");
            self.fail_and_close(RpcError::Decode(err));
            return;
        };

        self.dispatcher.transact(|s, effects| {
            if s.ended {
                return;
            }
            let output_tx = self.output_tx.clone();
            effects.push(move || {
                let _ = output_tx.send(Event::Data(payload));
            });
        });
    }

    pub(super) fn on_channel_error(&self, err: &DXLinkError) {
        let mut already_ended = false;
        self.dispatcher.transact(|s, effects| {
            if s.ended {
                already_ended = true;
                return;
            }
            self.apply_fail(s, RpcError::Channel(err.clone()), effects);
        });
        if already_ended {
            self.logger
                .warn(format!("RPC channel error after close: {err}"));
        }
    }

    pub(super) fn fail_and_close(&self, err: RpcError) {
        let mut err = Some(err);
        self.dispatcher.transact(|s, effects| {
            if s.ended {
                return;
            }
            if let Some(err) = err.take() {
                self.apply_fail(s, err, effects);
            }
        });
        drop(err);
    }

    fn apply_fail(&self, s: &mut CallState, err: RpcError, effects: &mut Effects) {
        s.ended = true;
        s.state = ChannelState::Closed;
        if let Some(tx) = &self.state_tx {
            let tx = Arc::clone(tx);
            effects.push(move || {
                let _ = tx.send(ChannelState::Closed);
            });
        }
        let output_tx = self.output_tx.clone();
        effects.push(move || {
            let _ = output_tx.send(Event::Error(err));
        });
        let channel = Arc::clone(&self.channel);
        effects.push(move || {
            if channel.state() != ChannelState::Closed {
                channel.close();
            }
        });
    }
}

pub(super) struct ActiveCall {
    pub(super) shared: Arc<CallShared>,
    pub(super) rx: mpsc::UnboundedReceiver<Event>,
    pub(super) msg_listener: ListenerId,
    pub(super) state_listener: ListenerId,
    pub(super) error_listener: ListenerId,
    pub(super) input_task: Option<JoinHandle<()>>,
}

impl ActiveCall {
    pub(super) fn shutdown(self) {
        if let Some(task) = self.input_task {
            task.abort();
        }
        self.shared.dispatcher.transact(|s, effects| {
            s.ended = true;
            s.state = ChannelState::Closed;
            if let Some(tx) = &self.shared.state_tx {
                let tx = Arc::clone(tx);
                effects.push(move || {
                    let _ = tx.send(ChannelState::Closed);
                });
            }
        });
        let ch = &self.shared.channel;
        ch.remove_message_listener(self.msg_listener);
        ch.remove_state_change_listener(self.state_listener);
        ch.remove_error_listener(self.error_listener);
        if ch.state() != ChannelState::Closed {
            ch.close();
        }
    }
}

pub(super) fn make_channel_data(payload: Value) -> ChannelMessage {
    let mut map = Map::with_capacity(1);
    map.insert(FIELD_PAYLOAD.to_owned(), payload);
    ChannelMessage::new(CHANNEL_DATA, map)
}
