use std::pin::Pin;
use std::sync::{Arc, Weak};
use std::task::{Context, Poll};

use futures_util::{Stream, StreamExt};
use serde_json::{Map, Value};
use tokio::runtime::Handle;
use tokio::sync::{mpsc, watch};

use crate::core::{ChannelOptions, ChannelState, DXLinkClient, Dispatcher, Logger};

use super::RpcError;
use super::call::{ActiveCall, CallShared, CallState, Event, PARAM_METHOD_NAME, make_channel_data};

pub(super) type ValueInputStream = Pin<Box<dyn Stream<Item = Result<Value, RpcError>> + Send>>;

pub(super) enum CallInput {
    Single(Value),
    Stream(ValueInputStream),
}

pub(super) struct ColdCall {
    pub(super) client: Arc<dyn DXLinkClient>,
    pub(super) service: Arc<str>,
    pub(super) method: String,
    pub(super) retry: bool,
    pub(super) input: CallInput,
    pub(super) logger: Arc<Logger>,
}

impl ColdCall {
    fn start(self) -> ActiveCall {
        let mut params = Map::with_capacity(1);
        params.insert(PARAM_METHOD_NAME.to_owned(), Value::String(self.method));
        let channel = self.client.prepare_channel(
            &self.service,
            params,
            ChannelOptions {
                reconnect: self.retry,
            },
        );

        let (output_tx, rx) = mpsc::unbounded_channel();
        let (single_payload, stream_input, state_tx, state_rx) = match self.input {
            CallInput::Single(val) => (Some(val), None, None, None),
            CallInput::Stream(input) => {
                let (tx, rx) = watch::channel(ChannelState::Requested);
                (None, Some(input), Some(Arc::new(tx)), Some(rx))
            }
        };

        let shared = Arc::new(CallShared {
            channel: Arc::clone(&channel),
            single_payload,
            output_tx,
            state_tx,
            logger: self.logger,
            dispatcher: Dispatcher::new(CallState {
                state: ChannelState::Requested,
                ended: false,
            }),
        });

        let msg_weak: Weak<CallShared> = Arc::downgrade(&shared);
        let msg_listener = channel.add_message_listener(Box::new(move |msg| {
            if let Some(s) = msg_weak.upgrade() {
                s.on_message(msg);
            }
        }));

        let err_weak = Arc::downgrade(&shared);
        let error_listener = channel.add_error_listener(Box::new(move |err| {
            if let Some(s) = err_weak.upgrade() {
                s.on_channel_error(err);
            }
        }));

        let state_weak = Arc::downgrade(&shared);
        let state_listener = channel.add_state_change_listener(Box::new(move |new_state, _| {
            if let Some(s) = state_weak.upgrade() {
                s.on_state_change(new_state);
            }
        }));

        let input_task = match (stream_input, state_rx) {
            (Some(input), Some(state_rx)) => match Handle::try_current() {
                Ok(handle) => {
                    let task_shared = Arc::clone(&shared);
                    Some(handle.spawn(run_input_task(input, state_rx, task_shared)))
                }
                Err(err) => {
                    shared.fail_and_close(RpcError::Input(Box::new(err)));
                    None
                }
            },
            _ => None,
        };
        channel.open();

        ActiveCall {
            shared,
            rx,
            msg_listener,
            state_listener,
            error_listener,
            input_task,
        }
    }
}

async fn run_input_task(
    mut input: ValueInputStream,
    mut state_rx: watch::Receiver<ChannelState>,
    shared: Arc<CallShared>,
) {
    loop {
        loop {
            let state = *state_rx.borrow_and_update();
            match state {
                ChannelState::Opened => break,
                ChannelState::Closed => return,
                ChannelState::Requested => {
                    if state_rx.changed().await.is_err() {
                        return;
                    }
                }
            }
        }

        let next_item = tokio::select! {
            biased;
            res = state_rx.changed() => {
                if res.is_err() {
                    return;
                }
                continue;
            }
            item = input.next() => item,
        };

        let Some(item) = next_item else {
            return;
        };

        match item {
            Ok(payload) => {
                let msg = make_channel_data(payload);
                if shared.channel.send(msg).is_err() {
                    shared.fail_and_close(RpcError::NotReady);
                    return;
                }
            }
            Err(err) => {
                shared.fail_and_close(err);
                return;
            }
        }
    }
}

enum RawState {
    Cold(Option<ColdCall>),
    ImmediateError(Option<RpcError>),
    Active(ActiveCall),
    Done,
}

pub(super) struct RawRpcStream {
    state: RawState,
}

impl RawRpcStream {
    pub(super) fn cold(call: ColdCall) -> Self {
        Self {
            state: RawState::Cold(Some(call)),
        }
    }

    pub(super) fn immediate_error(err: RpcError) -> Self {
        Self {
            state: RawState::ImmediateError(Some(err)),
        }
    }

    pub(super) fn close(&mut self) {
        if let RawState::Active(active) = std::mem::replace(&mut self.state, RawState::Done) {
            active.shutdown();
        }
    }
}

impl Drop for RawRpcStream {
    fn drop(&mut self) {
        self.close();
    }
}

impl Stream for RawRpcStream {
    type Item = Result<Value, RpcError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        loop {
            match &mut self.state {
                RawState::Done => return Poll::Ready(None),
                RawState::ImmediateError(err) => {
                    let err = err.take();
                    self.state = RawState::Done;
                    return match err {
                        Some(e) => Poll::Ready(Some(Err(e))),
                        None => Poll::Ready(None),
                    };
                }
                RawState::Cold(cold) => {
                    let Some(cold) = cold.take() else {
                        self.state = RawState::Done;
                        return Poll::Ready(None);
                    };
                    self.state = RawState::Active(cold.start());
                }
                RawState::Active(active) => match active.rx.poll_recv(cx) {
                    Poll::Pending => return Poll::Pending,
                    Poll::Ready(Some(Event::Data(val))) => return Poll::Ready(Some(Ok(val))),
                    Poll::Ready(Some(Event::Error(err))) => {
                        self.close();
                        return Poll::Ready(Some(Err(err)));
                    }
                    Poll::Ready(Some(Event::Closed)) | Poll::Ready(None) => {
                        self.close();
                        return Poll::Ready(None);
                    }
                },
            }
        }
    }
}
