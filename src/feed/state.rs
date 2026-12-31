//! Internal state machine and dispatcher logic for [`super::DXLinkFeed`].

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use crate::core::{
    ChannelMessage, ChannelState, DXLinkChannel, Dispatcher, Effects, ListenerId, Listeners,
    Logger, Scheduler,
};

use super::codec::{
    CompactSchema, MSG_FEED_CONFIG, MSG_FEED_DATA, apply_feed_config, build_feed_setup,
    chunk_subscriptions, decode_feed_data, encode_subscription_chunk,
};
use super::event::FeedEvent;
use super::stream::StreamInner;
use super::subscription_map::SubscriptionMap;
use super::types::{FeedAcceptConfig, FeedConfig, FeedContract, FeedOptions, FeedSubscription};

pub(crate) type StateListenerFn = dyn Fn(ChannelState, ChannelState) + Send + Sync;
pub(crate) type ConfigListenerFn = dyn Fn(&FeedConfig) + Send + Sync;
pub(crate) type EventListenerFn = dyn Fn(&[FeedEvent]) + Send + Sync;

pub(crate) struct FeedState {
    pub(crate) state: ChannelState,
    pub(crate) accept_config: FeedAcceptConfig,
    pub(crate) config: FeedConfig,
    pub(crate) compact_schema: CompactSchema,
    pub(crate) subscriptions: SubscriptionMap,
    pub(crate) pending_add: SubscriptionMap,
    pub(crate) pending_remove: SubscriptionMap,
    pub(crate) pending_reset: bool,
    pub(crate) known_event_types: BTreeSet<String>,
    pub(crate) batch_scheduled: bool,
    pub(crate) batch_gen: u64,
    pub(crate) state_listeners: Listeners<StateListenerFn>,
    pub(crate) config_listeners: Listeners<ConfigListenerFn>,
    pub(crate) event_listeners: Listeners<EventListenerFn>,
    pub(crate) streams: Vec<(ListenerId, Arc<StreamInner>)>,
}

impl FeedState {
    pub(crate) fn new() -> Self {
        Self {
            state: ChannelState::Requested,
            accept_config: FeedAcceptConfig::default(),
            config: FeedConfig::default(),
            compact_schema: BTreeMap::new(),
            subscriptions: SubscriptionMap::default(),
            pending_add: SubscriptionMap::default(),
            pending_remove: SubscriptionMap::default(),
            pending_reset: false,
            known_event_types: BTreeSet::new(),
            batch_scheduled: false,
            batch_gen: 0,
            state_listeners: Listeners::new(),
            config_listeners: Listeners::new(),
            event_listeners: Listeners::new(),
            streams: Vec::new(),
        }
    }
}

pub(crate) struct FeedInner {
    pub(crate) channel: Arc<dyn DXLinkChannel>,
    pub(crate) scheduler: Arc<dyn Scheduler>,
    pub(crate) contract: FeedContract,
    pub(crate) options: FeedOptions,
    pub(crate) logger: Logger,
    pub(crate) batch_timer_key: String,
    pub(crate) dispatcher: Dispatcher<FeedState>,
}

impl FeedInner {
    pub(crate) fn queue_send(&self, msg: ChannelMessage, effects: &mut Effects) {
        let channel = Arc::clone(&self.channel);
        let logger = self.logger.clone();
        effects.push(move || {
            if let Err(err) = channel.send(msg) {
                logger.debug(format!("failed to send feed message: {err}"));
            }
        });
    }

    pub(crate) fn configure(self: &Arc<Self>, accept: FeedAcceptConfig) {
        self.dispatcher.transact(|s, effects| {
            s.accept_config = accept;
            if s.state != ChannelState::Opened {
                return;
            }
            self.send_setup_if_needed(s, &s.known_event_types, effects);
        });
    }

    /// Sends `FEED_SETUP` when accepted fields exist for `event_types`, or the accepted period or
    /// format differs from what the server last reported.
    pub(crate) fn send_setup_if_needed(
        &self,
        s: &FeedState,
        event_types: &BTreeSet<String>,
        effects: &mut Effects,
    ) {
        let accept = &s.accept_config;
        let fields_apply = accept
            .accept_event_fields
            .as_ref()
            .is_some_and(|map| event_types.iter().any(|t| map.contains_key(t)));
        let period_differs = accept.accept_aggregation_period.is_some()
            && accept.accept_aggregation_period != s.config.aggregation_period;
        let format_differs = accept
            .accept_data_format
            .is_some_and(|format| format != s.config.data_format);

        if (fields_apply || period_differs || format_differs)
            && let Some(msg) = build_feed_setup(accept, event_types, &self.logger)
        {
            self.queue_send(msg, effects);
        }
    }

    pub(crate) fn on_channel_state(self: &Arc<Self>, new_state: ChannelState) {
        self.dispatcher
            .transact(|s, effects| self.apply_channel_state(s, new_state, effects));
    }

    fn apply_channel_state(
        self: &Arc<Self>,
        s: &mut FeedState,
        new_state: ChannelState,
        effects: &mut Effects,
    ) {
        let prev = s.state;
        if prev == ChannelState::Closed || prev == new_state {
            return;
        }
        if new_state == ChannelState::Closed {
            self.apply_close(s, false, effects);
            return;
        }
        s.state = new_state;

        match new_state {
            ChannelState::Requested => {
                self.cancel_batch(s, effects);
            }
            ChannelState::Opened => {
                self.cancel_batch(s, effects);
                let reset = self.apply_pending_on_open(s);

                if let Some(setup_msg) =
                    build_feed_setup(&s.accept_config, &s.known_event_types, &self.logger)
                {
                    self.queue_send(setup_msg, effects);
                }

                if reset || !s.subscriptions.is_empty() {
                    let adds: Vec<FeedSubscription> = s.subscriptions.values().cloned().collect();
                    let chunks = chunk_subscriptions(
                        true,
                        Vec::new(),
                        adds,
                        self.options.max_send_subscription_chunk_size,
                    );
                    for chunk in chunks {
                        self.queue_send(encode_subscription_chunk(chunk), effects);
                    }
                }
            }
            ChannelState::Closed => {}
        }

        self.queue_state_listeners(s, new_state, prev, effects);
    }

    pub(crate) fn on_channel_message(self: &Arc<Self>, msg: &ChannelMessage) {
        match msg.message_type.as_str() {
            MSG_FEED_CONFIG => self.handle_config(msg),
            MSG_FEED_DATA => self.handle_data(msg),
            other => {
                self.logger
                    .warn(format!("ignoring unexpected feed message type: {other}"));
            }
        }
    }

    fn handle_config(self: &Arc<Self>, msg: &ChannelMessage) {
        self.dispatcher.transact(|s, effects| {
            if s.state == ChannelState::Closed {
                return;
            }
            apply_feed_config(
                &msg.payload,
                &mut s.config,
                &mut s.compact_schema,
                &self.logger,
            );
            let config = Arc::new(s.config.clone());
            for id in s.config_listeners.ids() {
                let inner = Arc::clone(self);
                let config = Arc::clone(&config);
                effects.push(move || {
                    let listener = inner.dispatcher.read(|s| s.config_listeners.get(id));
                    if let Some(l) = listener {
                        l(&config);
                    }
                });
            }
        });
    }

    fn handle_data(self: &Arc<Self>, msg: &ChannelMessage) {
        self.dispatcher.transact(|s, effects| {
            if s.state == ChannelState::Closed {
                return;
            }
            let events = decode_feed_data(
                &msg.payload,
                s.config.data_format,
                &s.compact_schema,
                &self.logger,
            );
            if events.is_empty() {
                return;
            }
            // Streams only need independent ownership when polled. Dropped batches
            // never need to be copied, and the last consumer takes the original.
            let batch = Arc::new(events);
            for id in s.event_listeners.ids() {
                let inner = Arc::clone(self);
                let batch = Arc::clone(&batch);
                effects.push(move || {
                    let listener = inner.dispatcher.read(|s| s.event_listeners.get(id));
                    if let Some(l) = listener {
                        l(&batch);
                    }
                });
            }
            for (_, stream) in &s.streams {
                let stream = Arc::clone(stream);
                let batch = Arc::clone(&batch);
                effects.push(move || stream.push(batch));
            }
        });
    }

    pub(crate) fn close(self: &Arc<Self>) {
        self.dispatcher
            .transact(|s, effects| self.apply_close(s, true, effects));
    }

    fn apply_close(
        self: &Arc<Self>,
        s: &mut FeedState,
        close_channel: bool,
        effects: &mut Effects,
    ) {
        if close_channel {
            s.config_listeners.clear(effects);
            s.event_listeners.clear(effects);
        }
        let prev = s.state;
        if prev == ChannelState::Closed {
            return;
        }
        s.state = ChannelState::Closed;
        self.cancel_batch(s, effects);
        s.subscriptions.clear();
        s.pending_add.clear();
        s.pending_remove.clear();
        s.pending_reset = false;
        s.known_event_types.clear();

        let streams: Vec<Arc<StreamInner>> = s.streams.drain(..).map(|(_, st)| st).collect();
        for stream in streams {
            effects.push(move || stream.close());
        }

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
                s.event_listeners.clear(effects);
                s.state_listeners.clear(effects);
            });
        });
    }

    fn queue_state_listeners(
        self: &Arc<Self>,
        s: &FeedState,
        new_state: ChannelState,
        prev: ChannelState,
        effects: &mut Effects,
    ) {
        for id in s.state_listeners.ids() {
            let inner = Arc::clone(self);
            effects.push(move || {
                let listener = inner.dispatcher.read(|s| s.state_listeners.get(id));
                if let Some(l) = listener {
                    l(new_state, prev);
                }
            });
        }
    }
}
