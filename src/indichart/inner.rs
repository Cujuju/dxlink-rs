use std::collections::BTreeMap;
use std::sync::Arc;

use serde_json::Map;

use crate::core::{
    ChannelMessage, ChannelState, DXLinkChannel, Dispatcher, Effects, ListenerId, Listeners,
    Logger, push_send,
};

use super::meta::IndicatorState;
use super::results::{
    IndiChartCandleSnapshot, IndiChartConfigMessage, IndiChartIndicatorsMessage,
    IndiChartIndicatorsSnapshot, IndiChartUpdate,
};
use super::types::{
    IndiChartAcceptConfig, IndiChartConfig, IndiChartSubscription, IndicatorsParameters,
};

pub(crate) type StateListenerFn = dyn Fn(ChannelState, ChannelState) + Send + Sync;
pub(crate) type ListenerFn<T> = dyn Fn(&T) + Send + Sync;
type ListenerSelect<T> = fn(&IndiChartState) -> &Listeners<ListenerFn<T>>;

pub(crate) struct IndiChartState {
    pub(crate) channel_state: ChannelState,
    pub(crate) accept_config: Option<IndiChartAcceptConfig>,
    pub(crate) config: Option<IndiChartConfig>,
    pub(crate) subscription: Option<IndiChartSubscription>,
    pub(crate) parameters: Option<IndicatorsParameters>,
    pub(crate) indicators: Option<BTreeMap<String, IndicatorState>>,
    pub(crate) state_listeners: Listeners<StateListenerFn>,
    pub(crate) config_listeners: Listeners<ListenerFn<IndiChartConfig>>,
    pub(crate) indicators_listeners: Listeners<ListenerFn<BTreeMap<String, IndicatorState>>>,
    pub(crate) update_listeners: Listeners<ListenerFn<IndiChartUpdate>>,
    pub(crate) candle_snapshot_listeners: Listeners<ListenerFn<IndiChartCandleSnapshot>>,
    pub(crate) indicators_snapshot_listeners: Listeners<ListenerFn<IndiChartIndicatorsSnapshot>>,
}

impl IndiChartState {
    pub(crate) fn new() -> Self {
        Self {
            channel_state: ChannelState::Requested,
            accept_config: None,
            config: None,
            subscription: None,
            parameters: None,
            indicators: None,
            state_listeners: Listeners::new(),
            config_listeners: Listeners::new(),
            indicators_listeners: Listeners::new(),
            update_listeners: Listeners::new(),
            candle_snapshot_listeners: Listeners::new(),
            indicators_snapshot_listeners: Listeners::new(),
        }
    }

    fn clear_data_listeners(&mut self, effects: &mut Effects) {
        self.config_listeners.clear(effects);
        self.indicators_listeners.clear(effects);
        self.update_listeners.clear(effects);
        self.candle_snapshot_listeners.clear(effects);
        self.indicators_snapshot_listeners.clear(effects);
    }
}

pub(crate) struct Inner {
    pub(crate) channel: Arc<dyn DXLinkChannel>,
    pub(crate) logger: Logger,
    pub(crate) dispatcher: Dispatcher<IndiChartState>,
}

impl Inner {
    pub(crate) fn close(self: &Arc<Self>) {
        self.dispatcher
            .transact(|s, effects| self.apply_close(s, true, effects));
    }

    pub(crate) fn on_channel_state_change(self: &Arc<Self>, new_state: ChannelState) {
        self.dispatcher
            .transact(|s, effects| self.apply_channel_state(s, new_state, effects));
    }

    fn apply_channel_state(
        self: &Arc<Self>,
        s: &mut IndiChartState,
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
            if let Some(sub) = &s.subscription
                && let Some(msg) = build_subscription_message(sub, s.parameters.as_ref())
            {
                push_send(effects, &self.channel, &self.logger, msg);
            }
            if let Some(setup) = &s.accept_config {
                push_send(
                    effects,
                    &self.channel,
                    &self.logger,
                    setup.to_setup_message(),
                );
            }
        }

        self.queue_state_listeners(s, new_state, prev, effects);
    }

    fn apply_close(
        self: &Arc<Self>,
        s: &mut IndiChartState,
        close_channel: bool,
        effects: &mut Effects,
    ) {
        if close_channel {
            s.clear_data_listeners(effects);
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
                s.clear_data_listeners(effects);
                s.state_listeners.clear(effects);
            });
        });
    }

    fn queue_state_listeners(
        self: &Arc<Self>,
        s: &IndiChartState,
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

    pub(crate) fn on_channel_message(self: &Arc<Self>, msg: &ChannelMessage) {
        match msg.message_type.as_str() {
            "INDICHART_CONFIG" => self.handle_config(msg),
            "INDICHART_INDICATORS" => self.handle_indicators(msg),
            "INDICHART_UPDATE" => {
                self.dispatch_parsed::<IndiChartUpdate>(msg, |s| &s.update_listeners)
            }
            "INDICHART_CANDLE_SNAPSHOT" => self
                .dispatch_parsed::<IndiChartCandleSnapshot>(msg, |s| &s.candle_snapshot_listeners),
            "INDICHART_INDICATORS_SNAPSHOT" => self
                .dispatch_parsed::<IndiChartIndicatorsSnapshot>(msg, |s| {
                    &s.indicators_snapshot_listeners
                }),
            other => {
                self.logger
                    .warn(format!("ignoring unknown INDICHART message type: {other}"));
            }
        }
    }

    fn dispatch_parsed<T>(self: &Arc<Self>, msg: &ChannelMessage, select: ListenerSelect<T>)
    where
        T: serde::de::DeserializeOwned + Send + Sync + 'static,
    {
        let Some(parsed): Option<T> = msg.parse_payload(&self.logger) else {
            return;
        };
        let payload = Arc::new(parsed);
        self.dispatcher.transact(|s, effects| {
            if s.channel_state == ChannelState::Closed {
                return;
            }
            notify_all(effects, self, select(s).ids(), payload, select);
        });
    }

    fn handle_config(self: &Arc<Self>, msg: &ChannelMessage) {
        let Some(parsed): Option<IndiChartConfigMessage> = msg.parse_payload(&self.logger) else {
            return;
        };
        self.dispatcher.transact(|s, effects| {
            if s.channel_state == ChannelState::Closed {
                return;
            }
            let config = s.config.get_or_insert_with(IndiChartConfig::default);
            if let Some(period) = parsed.aggregation_period {
                config.aggregation_period = Some(period);
            }
            if let Some(format) = parsed.data_format {
                config.data_format = format;
            }
            if let Some(fields) = parsed.candle_fields {
                config.candle_fields = fields;
            }
            let cfg = Arc::new(config.clone());
            notify_all(effects, self, s.config_listeners.ids(), cfg, |s| {
                &s.config_listeners
            });
        });
    }

    fn handle_indicators(self: &Arc<Self>, msg: &ChannelMessage) {
        let Some(parsed): Option<IndiChartIndicatorsMessage> = msg.parse_payload(&self.logger)
        else {
            return;
        };
        self.dispatcher.transact(|s, effects| {
            if s.channel_state == ChannelState::Closed {
                return;
            }
            let snapshot = Arc::new(parsed.indicators.clone());
            s.indicators = Some(parsed.indicators);
            notify_all(effects, self, s.indicators_listeners.ids(), snapshot, |s| {
                &s.indicators_listeners
            });
        });
    }
}

fn notify_all<T: Send + Sync + 'static>(
    effects: &mut Effects,
    inner: &Arc<Inner>,
    ids: impl Iterator<Item = ListenerId>,
    payload: Arc<T>,
    select: ListenerSelect<T>,
) {
    for id in ids {
        let inner = Arc::clone(inner);
        let payload = Arc::clone(&payload);
        effects.push(move || {
            if let Some(l) = inner.dispatcher.read(|s| select(s).get(id)) {
                l(&payload);
            }
        });
    }
}

pub(crate) fn build_subscription_message(
    subscription: &IndiChartSubscription,
    parameters: Option<&IndicatorsParameters>,
) -> Option<ChannelMessage> {
    let mut payload = Map::new();
    payload.insert(
        "subscription".to_owned(),
        serde_json::to_value(subscription).ok()?,
    );
    if let Some(params) = parameters {
        payload.insert(
            "indicatorsParameters".to_owned(),
            serde_json::to_value(params).ok()?,
        );
    }
    Some(ChannelMessage::new("INDICHART_SUBSCRIPTION", payload))
}
