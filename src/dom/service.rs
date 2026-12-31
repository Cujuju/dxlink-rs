use std::sync::Arc;

use serde_json::{Map, Value};

use crate::core::{
    ChannelMessage, ChannelOptions, ChannelState, DXLinkChannel, DXLinkClient, Dispatcher, Effects,
    ListenerId, Listeners, Logger, push_send,
};

use super::types::{
    DomAcceptConfig, DomConfig, DomConfigMessage, DomOptions, DomOrder, DomParameters,
    DomSnapshotMessage,
};

type StateListenerFn = dyn Fn(ChannelState, ChannelState) + Send + Sync;
type ConfigListenerFn = dyn Fn(&DomConfig) + Send + Sync;
type SnapshotListenerFn = dyn Fn(i64, &[DomOrder], &[DomOrder]) + Send + Sync;

struct DomState {
    channel_state: ChannelState,
    accept_config: DomAcceptConfig,
    config: DomConfig,
    state_listeners: Listeners<StateListenerFn>,
    config_listeners: Listeners<ConfigListenerFn>,
    snapshot_listeners: Listeners<SnapshotListenerFn>,
}

struct Inner {
    channel: Arc<dyn DXLinkChannel>,
    logger: Logger,
    dispatcher: Dispatcher<DomState>,
}

struct Handle {
    inner: Arc<Inner>,
}

impl Drop for Handle {
    fn drop(&mut self) {
        self.inner.close();
    }
}

macro_rules! dom_listeners {
    ($add:ident, $remove:ident, $field:ident, $ty:ty, $add_doc:literal, $rem_doc:literal) => {
        #[doc = $add_doc]
        pub fn $add(&self, listener: Box<$ty>) -> ListenerId {
            self.handle
                .inner
                .dispatcher
                .transact(|s, _| s.$field.add(listener))
        }
        #[doc = $rem_doc]
        pub fn $remove(&self, id: ListenerId) {
            self.handle.inner.dispatcher.transact(|s, effects| {
                s.$field.remove(id, effects);
            });
        }
    };
}

/// Depth of Market (`DOM`) service handle.
///
/// Cheap to clone. Dropping the last handle closes the underlying channel.
#[derive(Clone)]
pub struct DXLinkDepthOfMarket {
    handle: Arc<Handle>,
}

impl DXLinkDepthOfMarket {
    /// Opens a `DOM` channel on `client` for the given symbol, sources, and options.
    pub fn new(client: &dyn DXLinkClient, parameters: DomParameters, options: DomOptions) -> Self {
        let mut params = Map::new();
        params.insert("symbol".to_owned(), Value::String(parameters.symbol));
        params.insert(
            "sources".to_owned(),
            Value::Array(parameters.sources.into_iter().map(Value::String).collect()),
        );
        if let Some(space) = options.space {
            params.insert("space".to_owned(), Value::String(space));
        }
        if let Some(feed) = options.feed {
            params.insert("feed".to_owned(), Value::String(feed));
        }

        let channel = client.prepare_channel("DOM", params, ChannelOptions::default());
        let logger = Logger::new(format!("DOM#{}", channel.id()), options.log_level);

        let inner = Arc::new(Inner {
            channel: Arc::clone(&channel),
            logger,
            dispatcher: Dispatcher::new(DomState {
                channel_state: ChannelState::Requested,
                accept_config: DomAcceptConfig::default(),
                config: DomConfig::default(),
                state_listeners: Listeners::new(),
                config_listeners: Listeners::new(),
                snapshot_listeners: Listeners::new(),
            }),
        });

        let weak_state = Arc::downgrade(&inner);
        channel.add_state_change_listener(Box::new(move |new_state, _| {
            if let Some(inner) = weak_state.upgrade() {
                inner.on_channel_state_change(new_state);
            }
        }));

        let weak_msg = Arc::downgrade(&inner);
        channel.add_message_listener(Box::new(move |msg| {
            if let Some(inner) = weak_msg.upgrade() {
                inner.on_channel_message(msg);
            }
        }));

        channel.open();

        Self {
            handle: Arc::new(Handle { inner }),
        }
    }

    /// Returns the underlying channel identifier.
    pub fn id(&self) -> u64 {
        self.handle.inner.channel.id()
    }

    /// Returns the underlying channel handle.
    pub fn channel(&self) -> Arc<dyn DXLinkChannel> {
        Arc::clone(&self.handle.inner.channel)
    }

    /// Returns the current channel state.
    pub fn state(&self) -> ChannelState {
        self.handle.inner.channel.state()
    }

    /// Returns the latest merged server configuration.
    pub fn config(&self) -> DomConfig {
        self.handle.inner.dispatcher.read(|s| s.config.clone())
    }

    /// Stores the accepted configuration and sends `DOM_SETUP` if the channel is open.
    pub fn configure(&self, config: DomAcceptConfig) {
        let inner = &self.handle.inner;
        inner.dispatcher.transact(|s, effects| {
            s.accept_config = config;
            if s.channel_state == ChannelState::Opened {
                push_send(
                    effects,
                    &inner.channel,
                    &inner.logger,
                    s.accept_config.to_setup_message(),
                );
            }
        });
    }

    /// Closes the DOM channel and drops all service listeners.
    pub fn close(&self) {
        self.handle.inner.close();
    }

    dom_listeners! { add_state_change_listener, remove_state_change_listener, state_listeners, StateListenerFn, "Registers a listener for channel state changes `(new_state, prev_state)`.", "Removes a previously registered state change listener." }
    dom_listeners! { add_config_change_listener, remove_config_change_listener, config_listeners, ConfigListenerFn, "Registers a listener for merged `DOM_CONFIG` updates.", "Removes a previously registered config change listener." }
    dom_listeners! { add_snapshot_listener, remove_snapshot_listener, snapshot_listeners, SnapshotListenerFn, "Registers a listener for `DOM_SNAPSHOT` deliveries `(time, bids, asks)`.", "Removes a previously registered snapshot listener." }
}

impl Inner {
    fn close(self: &Arc<Self>) {
        self.dispatcher
            .transact(|s, effects| self.apply_close(s, true, effects));
    }

    fn on_channel_state_change(self: &Arc<Self>, new_state: ChannelState) {
        self.dispatcher
            .transact(|s, effects| self.apply_channel_state(s, new_state, effects));
    }

    fn apply_channel_state(
        self: &Arc<Self>,
        s: &mut DomState,
        new_state: ChannelState,
        effects: &mut Effects,
    ) {
        let prev = s.channel_state;
        if prev == ChannelState::Closed || prev == new_state {
            return;
        }
        if new_state == ChannelState::Closed {
            self.apply_close(s, false, effects);
            return;
        }
        s.channel_state = new_state;
        if new_state == ChannelState::Opened {
            push_send(
                effects,
                &self.channel,
                &self.logger,
                s.accept_config.to_setup_message(),
            );
        }
        self.queue_state_listeners(s, new_state, prev, effects);
    }

    fn apply_close(self: &Arc<Self>, s: &mut DomState, close_channel: bool, effects: &mut Effects) {
        if close_channel {
            s.config_listeners.clear(effects);
            s.snapshot_listeners.clear(effects);
        }
        let prev = s.channel_state;
        if prev == ChannelState::Closed {
            return;
        }
        s.channel_state = ChannelState::Closed;
        if close_channel {
            let channel = Arc::clone(&self.channel);
            effects.push(move || channel.close());
        }
        self.queue_state_listeners(s, ChannelState::Closed, prev, effects);
        let inner = Arc::clone(self);
        effects.push(move || {
            // After a server close, data received before it has been delivered by now.
            inner.dispatcher.transact(|s, effects| {
                s.config_listeners.clear(effects);
                s.snapshot_listeners.clear(effects);
                s.state_listeners.clear(effects);
            });
        });
    }

    fn queue_state_listeners(
        self: &Arc<Self>,
        s: &DomState,
        new_state: ChannelState,
        prev: ChannelState,
        effects: &mut Effects,
    ) {
        for id in s.state_listeners.ids() {
            let inner = Arc::clone(self);
            effects.push(move || {
                if let Some(l) = inner.dispatcher.read(|s| s.state_listeners.get(id)) {
                    l(new_state, prev);
                }
            });
        }
    }

    fn on_channel_message(self: &Arc<Self>, msg: &ChannelMessage) {
        match msg.message_type.as_str() {
            "DOM_CONFIG" => self.handle_config(msg),
            "DOM_SNAPSHOT" => self.handle_snapshot(msg),
            other => {
                self.logger
                    .warn(format!("ignoring unknown DOM message type: {other}"));
            }
        }
    }

    fn handle_config(self: &Arc<Self>, msg: &ChannelMessage) {
        let Some(parsed): Option<DomConfigMessage> = msg.parse_payload(&self.logger) else {
            return;
        };
        self.dispatcher.transact(|s, effects| {
            if s.channel_state == ChannelState::Closed {
                return;
            }
            if let Some(period) = parsed.aggregation_period {
                s.config.aggregation_period = Some(period);
            }
            if let Some(limit) = parsed.depth_limit {
                s.config.depth_limit = Some(limit);
            }
            if let Some(format) = parsed.data_format {
                s.config.data_format = format;
            }
            if let Some(fields) = parsed.order_fields {
                s.config.order_fields = fields;
            }
            let merged = Arc::new(s.config.clone());
            for id in s.config_listeners.ids() {
                let inner = Arc::clone(self);
                let merged = Arc::clone(&merged);
                effects.push(move || {
                    if let Some(l) = inner.dispatcher.read(|s| s.config_listeners.get(id)) {
                        l(&merged);
                    }
                });
            }
        });
    }

    fn handle_snapshot(self: &Arc<Self>, msg: &ChannelMessage) {
        let Some(parsed): Option<DomSnapshotMessage> = msg.parse_payload(&self.logger) else {
            return;
        };
        let snapshot = Arc::new(parsed);
        self.dispatcher.transact(|s, effects| {
            if s.channel_state == ChannelState::Closed {
                return;
            }
            for id in s.snapshot_listeners.ids() {
                let inner = Arc::clone(self);
                let snapshot = Arc::clone(&snapshot);
                effects.push(move || {
                    if let Some(l) = inner.dispatcher.read(|s| s.snapshot_listeners.get(id)) {
                        l(snapshot.time, &snapshot.bids, &snapshot.asks);
                    }
                });
            }
        });
    }
}
