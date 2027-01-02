//! Default connector over tokio-tungstenite.

mod request;
mod task;
#[cfg(test)]
mod tests;

use std::fmt;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::{Arc, Mutex, MutexGuard};

use tokio::sync::{Semaphore, mpsc, oneshot};

use super::{CloseListener, MessageListener, OpenListener, WebSocketConnector, WireMessage};
use crate::core::loggable_url;

/// Direction of a raw WebSocket text frame observed by [`ConnectorOptions::frame_listener`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum FrameDirection {
    /// Text frame received from the peer.
    Inbound,
    /// Text frame about to be written to the peer.
    Outbound,
}

/// Underlying transport failure details reported before the close listener runs.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TransportError {
    /// Human-readable error description from the transport layer.
    pub message: String,
    /// Underlying I/O error kind when available.
    pub io_kind: Option<std::io::ErrorKind>,
    /// Raw operating system error code when available.
    pub os_code: Option<i32>,
}

/// Callback invoked for each raw text frame in both directions.
pub type FrameListener = Arc<dyn Fn(FrameDirection, &str) + Send + Sync>;

/// Callback invoked with underlying transport error details.
pub type TransportErrorListener = Arc<dyn Fn(&TransportError) + Send + Sync>;

/// Configuration options for [`DefaultWebSocketConnector`].
#[derive(Clone, Default)]
pub struct ConnectorOptions {
    /// Subprotocols sent in the `Sec-WebSocket-Protocol` handshake header.
    pub protocols: Vec<String>,
    /// Extra HTTP headers added to the WebSocket upgrade request.
    pub headers: Vec<(String, String)>,
    /// Observer invoked for each raw text frame in both directions.
    pub frame_listener: Option<FrameListener>,
    /// Observer invoked when connecting or the socket fails, before the close listener.
    pub transport_error_listener: Option<TransportErrorListener>,
}

impl fmt::Debug for ConnectorOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let header_names: Vec<&str> = self.headers.iter().map(|(k, _)| k.as_str()).collect();
        f.debug_struct("ConnectorOptions")
            .field("protocols", &self.protocols)
            .field("header_names", &header_names)
            .field("frame_listener", &self.frame_listener.is_some())
            .field(
                "transport_error_listener",
                &self.transport_error_listener.is_some(),
            )
            .finish()
    }
}

pub(crate) struct ActiveSession {
    pub(crate) generation: u64,
    pub(crate) is_open: bool,
    pub(crate) tx: mpsc::UnboundedSender<String>,
    pub(crate) stop_tx: Option<oneshot::Sender<()>>,
}

type SharedOpenListener = Arc<dyn Fn() + Send + Sync>;
type SharedCloseListener = Arc<dyn Fn(&str, bool, Option<u16>) + Send + Sync>;
type SharedMessageListener = Arc<dyn Fn(WireMessage) + Send + Sync>;

#[derive(Default)]
pub(crate) struct ConnectorState {
    pub(crate) next_generation: u64,
    pub(crate) active: Option<ActiveSession>,
    pub(crate) open_listener: Option<SharedOpenListener>,
    pub(crate) close_listener: Option<SharedCloseListener>,
    pub(crate) message_listener: Option<SharedMessageListener>,
}

pub(crate) struct ConnectorInner {
    pub(crate) url: String,
    pub(crate) options: ConnectorOptions,
    pub(crate) inbound_permits: Option<Arc<Semaphore>>,
    pub(crate) state: Mutex<ConnectorState>,
}

impl ConnectorInner {
    pub(crate) fn lock_state(&self) -> MutexGuard<'_, ConnectorState> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub(crate) fn mark_open(&self, generation: u64) -> Option<Option<SharedOpenListener>> {
        let mut state = self.lock_state();
        let session = state.active.as_mut()?;
        if session.generation != generation {
            return None;
        }
        session.is_open = true;
        Some(state.open_listener.clone())
    }

    pub(crate) fn is_active(&self, generation: u64) -> bool {
        let state = self.lock_state();
        state
            .active
            .as_ref()
            .is_some_and(|session| session.generation == generation)
    }

    pub(crate) fn emit_frame(&self, generation: u64, direction: FrameDirection, text: &str) {
        let Some(listener) = self.options.frame_listener.as_ref() else {
            return;
        };
        if !self.is_active(generation) {
            return;
        }
        invoke_listener(|| listener(direction, text));
    }

    pub(crate) fn emit_message(&self, generation: u64, message: WireMessage) {
        let listener = {
            let state = self.lock_state();
            if state
                .active
                .as_ref()
                .is_none_or(|session| session.generation != generation)
            {
                return;
            }
            state.message_listener.clone()
        };
        if let Some(listener) = listener {
            invoke_listener(|| listener(message));
        }
    }

    pub(crate) fn emit_transport_error(&self, generation: u64, error: &TransportError) {
        let Some(listener) = self.options.transport_error_listener.as_ref() else {
            return;
        };
        if !self.is_active(generation) {
            return;
        }
        invoke_listener(|| listener(error));
    }

    pub(crate) fn finish_with_close(
        &self,
        generation: u64,
        reason: &str,
        is_error: bool,
        code: Option<u16>,
    ) {
        let listener = {
            let mut state = self.lock_state();
            let matches = state
                .active
                .as_ref()
                .is_some_and(|session| session.generation == generation);
            if !matches {
                return;
            }
            state.active = None;
            state.close_listener.clone()
        };
        if let Some(listener) = listener {
            invoke_listener(|| listener(reason, is_error, code));
        }
    }
}

pub(crate) fn invoke_listener(f: impl FnOnce()) {
    if catch_unwind(AssertUnwindSafe(f)).is_err() {
        tracing::error!("panic in websocket connector listener");
    }
}

/// Default [`WebSocketConnector`] implementation backed by `tokio-tungstenite`.
pub struct DefaultWebSocketConnector {
    handle: Option<tokio::runtime::Handle>,
    inner: Arc<ConnectorInner>,
}

impl DefaultWebSocketConnector {
    /// Creates a connector for `url` with default options.
    pub fn new(url: impl Into<String>) -> Self {
        Self::with_options(url, ConnectorOptions::default())
    }

    /// Creates a connector for `url` with the given [`ConnectorOptions`].
    pub fn with_options(url: impl Into<String>, options: ConnectorOptions) -> Self {
        Self {
            handle: tokio::runtime::Handle::try_current().ok(),
            inner: Arc::new(ConnectorInner {
                url: url.into(),
                options,
                inbound_permits: None,
                state: Mutex::new(ConnectorState::default()),
            }),
        }
    }

    /// Pauses inbound socket reads when `permits` has zero available permits, while
    /// continuing to flush outbound frames and handle shutdown.
    pub fn with_inbound_permits(mut self, permits: Arc<Semaphore>) -> Self {
        Arc::get_mut(&mut self.inner)
            .expect("connector is not shared before start")
            .inbound_permits = Some(permits);
        self
    }
}

impl Drop for DefaultWebSocketConnector {
    fn drop(&mut self) {
        self.stop();
    }
}

impl WebSocketConnector for DefaultWebSocketConnector {
    fn url(&self) -> &str {
        &self.inner.url
    }

    fn start(&self) -> Result<(), String> {
        {
            let state = self.inner.lock_state();
            if state.active.is_some() {
                return Ok(());
            }
        }

        let handle = self
            .handle
            .clone()
            .or_else(|| tokio::runtime::Handle::try_current().ok())
            .ok_or_else(|| "no tokio runtime available".to_owned())?;

        let request = request::build_request(&self.inner.url, &self.inner.options)?;

        let (tx, rx) = mpsc::unbounded_channel();
        let (stop_tx, stop_rx) = oneshot::channel();

        let generation = {
            let mut state = self.inner.lock_state();
            if state.active.is_some() {
                return Ok(());
            }
            state.next_generation = state.next_generation.wrapping_add(1);
            let generation = state.next_generation;
            state.active = Some(ActiveSession {
                generation,
                is_open: false,
                tx,
                stop_tx: Some(stop_tx),
            });
            generation
        };

        tracing::debug!(
            "starting websocket connector for {}",
            loggable_url(&self.inner.url)
        );
        let inner = Arc::clone(&self.inner);
        handle.spawn(task::run_attempt(inner, generation, request, rx, stop_rx));
        Ok(())
    }

    fn stop(&self) {
        let session = {
            let mut state = self.inner.lock_state();
            state.active.take()
        };
        if let Some(mut session) = session {
            // Drop `tx` before signaling `stop_tx` so the task sees the channel closed
            // once all messages queued before `stop()` have been drained.
            drop(session.tx);
            if let Some(stop_tx) = session.stop_tx.take() {
                let _ = stop_tx.send(());
            }
        }
    }

    fn send_message(&self, message: &WireMessage) {
        let json = match serde_json::to_string(message) {
            Ok(json) => json,
            Err(err) => {
                tracing::error!("failed to serialize outbound message: {err}");
                return;
            }
        };

        let state = self.inner.lock_state();
        if let Some(session) = state.active.as_ref()
            && session.is_open
        {
            let _ = session.tx.send(json);
        }
    }

    fn set_open_listener(&self, listener: OpenListener) {
        let mut state = self.inner.lock_state();
        state.open_listener = Some(Arc::from(listener));
    }

    fn set_close_listener(&self, listener: CloseListener) {
        let mut state = self.inner.lock_state();
        state.close_listener = Some(Arc::from(listener));
    }

    fn set_message_listener(&self, listener: MessageListener) {
        let mut state = self.inner.lock_state();
        state.message_listener = Some(Arc::from(listener));
    }

    fn is_inbound_paused(&self) -> bool {
        self.inner
            .inbound_permits
            .as_ref()
            .is_some_and(|permits| permits.available_permits() == 0)
    }
}
