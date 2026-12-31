//! WebSocket implementation of [`crate::core::DXLinkClient`].

pub(crate) mod backoff;
pub(crate) mod effects;
pub(crate) mod handlers;
pub(crate) mod lifecycle;
pub(crate) mod protocol;
mod redaction;
pub(crate) mod state;

use std::sync::Arc;
use std::time::Duration;

use serde_json::{Map, Value};

use crate::core::{
    AuthState, ChannelOptions, ChannelState, ConnectionDetails, ConnectionState, DXLinkChannel,
    DXLinkClient, DXLinkError, DefaultScheduler, Dispatcher, ListenerId, Listeners, Logger,
    Scheduler, loggable_url,
};

use super::WireMessage;
use super::channel::DXLinkWebSocketChannel;
use super::config::ClientConfig;
use effects::send_frame;
use lifecycle::{do_disconnect, do_reconnect, queue_connector_start};
use state::{ChannelEntry, ClientState, set_auth_state, set_connection_state};

pub(crate) type Clock = Arc<dyn Fn() -> Duration + Send + Sync>;

pub(crate) struct ClientInner {
    pub(crate) dispatcher: Dispatcher<ClientState>,
    pub(crate) config: ClientConfig,
    pub(crate) scheduler: Arc<dyn Scheduler>,
    pub(crate) clock: Clock,
    pub(crate) logger: Logger,
}

impl Drop for ClientInner {
    fn drop(&mut self) {
        let connector = self.dispatcher.read(|s| s.connector.clone());
        if let Some(c) = connector {
            c.stop();
        }
        self.scheduler.clear();
    }
}

/// WebSocket-backed dxLink client. Cheap to clone; dropping the last handle
/// (including its channels) disconnects it.
#[derive(Clone)]
pub struct DXLinkWebSocketClient {
    inner: Arc<ClientInner>,
}

impl DXLinkWebSocketClient {
    /// Creates a new client with the given configuration.
    pub fn new(config: ClientConfig) -> Self {
        Self::with_clock(config, default_clock())
    }

    pub(crate) fn with_clock(config: ClientConfig, clock: Clock) -> Self {
        let logger = Logger::new("DXLinkWebSocketClient", config.log_level);
        let scheduler = config
            .scheduler
            .clone()
            .unwrap_or_else(|| Arc::new(DefaultScheduler::new()));
        Self {
            inner: Arc::new(ClientInner {
                dispatcher: Dispatcher::new(ClientState::new()),
                config,
                scheduler,
                clock,
                logger,
            }),
        }
    }
}

fn default_clock() -> Clock {
    let origin = tokio::time::Instant::now();
    Arc::new(move || tokio::time::Instant::now().saturating_duration_since(origin))
}

impl DXLinkClient for DXLinkWebSocketClient {
    fn connect(&self, url: &str) {
        let same_url = self
            .inner
            .dispatcher
            .read(|s| s.connector.as_ref().is_some_and(|c| c.url() == url));
        if same_url {
            return;
        }

        let new_connector = (self.inner.config.connector_factory)(url);
        let safe_url = loggable_url(url);

        self.inner.dispatcher.transact(|s, effects| {
            if s.connector.as_ref().is_some_and(|c| c.url() == url) {
                return;
            }
            if s.connector.is_some() || s.connection_state != ConnectionState::NotConnected {
                do_disconnect(s, effects, &self.inner);
            }

            s.epoch = s.epoch.wrapping_add(1);
            let epoch = s.epoch;
            s.reset_per_connection();
            s.last_loggable_url = Some(safe_url);
            if let Some(old) = s.connector.replace(Arc::clone(&new_connector)) {
                effects.push(move || drop(old));
            }
            set_connection_state(s, effects, &self.inner, ConnectionState::Connecting);
            queue_connector_start(effects, &self.inner, new_connector, epoch);
        });
    }

    fn reconnect(&self) {
        self.inner
            .dispatcher
            .transact(|s, effects| do_reconnect(s, effects, &self.inner));
    }

    fn disconnect(&self) {
        self.inner
            .dispatcher
            .transact(|s, effects| do_disconnect(s, effects, &self.inner));
    }

    fn close(&self) {
        self.disconnect();
    }

    fn connection_details(&self) -> ConnectionDetails {
        self.inner.dispatcher.read(|s| s.connection_details.clone())
    }

    fn connection_state(&self) -> ConnectionState {
        self.inner.dispatcher.read(|s| s.connection_state)
    }

    fn auth_state(&self) -> AuthState {
        self.inner.dispatcher.read(|s| s.auth_state)
    }

    fn scheduler(&self) -> Arc<dyn Scheduler> {
        Arc::clone(&self.inner.scheduler)
    }

    fn set_auth_token(&self, token: &str) {
        self.inner.dispatcher.transact(|s, effects| {
            s.auth_token = Some(token.to_owned());
            if s.connection_state == ConnectionState::Connected {
                set_auth_state(s, effects, &self.inner, AuthState::Authorizing, false);
                s.sent_tokens.push(token.to_owned());
                let mut payload = Map::new();
                payload.insert("token".to_owned(), Value::String(token.to_owned()));
                send_frame(
                    s,
                    effects,
                    &self.inner,
                    WireMessage::new("AUTH", 0, payload),
                );
            }
        });
    }

    fn prepare_channel(
        &self,
        service: &str,
        parameters: Map<String, Value>,
        options: ChannelOptions,
    ) -> Arc<dyn DXLinkChannel> {
        let id = self.inner.dispatcher.transact(|s, _| {
            let id = s.next_channel_id;
            s.next_channel_id = s.next_channel_id.saturating_add(2);
            s.channels.insert(
                id,
                ChannelEntry {
                    id,
                    service: service.to_owned(),
                    parameters: parameters.clone(),
                    options,
                    opened_by_owner: false,
                    state: ChannelState::Requested,
                    requested_on_epoch: None,
                    message_listeners: Listeners::new(),
                    state_listeners: Listeners::new(),
                    error_listeners: Listeners::new(),
                },
            );

            id
        });

        Arc::new(DXLinkWebSocketChannel::new(
            id,
            service.to_owned(),
            parameters,
            Arc::clone(&self.inner),
        ))
    }

    fn add_connection_state_change_listener(
        &self,
        listener: Box<dyn Fn(ConnectionState, ConnectionState) + Send + Sync>,
    ) -> ListenerId {
        self.inner
            .dispatcher
            .transact(|s, _| s.connection_state_listeners.add(listener))
    }

    fn remove_connection_state_change_listener(&self, id: ListenerId) {
        self.inner.dispatcher.transact(|s, effects| {
            s.connection_state_listeners.remove(id, effects);
        });
    }

    fn add_auth_state_change_listener(
        &self,
        listener: Box<dyn Fn(AuthState, AuthState) + Send + Sync>,
    ) -> ListenerId {
        self.inner
            .dispatcher
            .transact(|s, _| s.auth_state_listeners.add(listener))
    }

    fn remove_auth_state_change_listener(&self, id: ListenerId) {
        self.inner.dispatcher.transact(|s, effects| {
            s.auth_state_listeners.remove(id, effects);
        });
    }

    fn add_error_listener(&self, listener: Box<dyn Fn(&DXLinkError) + Send + Sync>) -> ListenerId {
        self.inner
            .dispatcher
            .transact(|s, _| s.error_listeners.add(listener))
    }

    fn remove_error_listener(&self, id: ListenerId) {
        self.inner.dispatcher.transact(|s, effects| {
            s.error_listeners.remove(id, effects);
        });
    }
}
