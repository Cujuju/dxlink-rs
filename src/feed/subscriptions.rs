//! Subscription tracking and batching for [`super::DXLinkFeed`].

use std::collections::BTreeSet;
use std::sync::{Arc, Weak};

use crate::core::{ChannelState, Effects};

use super::codec::{chunk_subscriptions, encode_subscription_chunk};
use super::state::{FeedInner, FeedState};
use super::types::{FeedContract, FeedSubscription};

impl FeedInner {
    fn normalize_subscription(&self, mut sub: FeedSubscription) -> FeedSubscription {
        if self.contract == FeedContract::Ticker
            && (sub.from_time.is_some() || sub.source.is_some())
        {
            self.logger.warn(format!(
                "TICKER contract drops extra subscription fields for {} {}",
                sub.event_type, sub.symbol
            ));
            sub.from_time = None;
            sub.source = None;
        }
        sub
    }

    pub(crate) fn schedule_batch(self: &Arc<Self>, s: &mut FeedState, effects: &mut Effects) {
        if s.batch_scheduled {
            return;
        }
        s.batch_gen = s.batch_gen.wrapping_add(1);
        s.batch_scheduled = true;
        let generation = s.batch_gen;
        let weak: Weak<Self> = Arc::downgrade(self);
        let scheduler = Arc::clone(&self.scheduler);
        let key = self.batch_timer_key.clone();
        let delay = self.options.batch_subscriptions_time;
        effects.push(move || {
            scheduler.schedule(
                Box::new(move || {
                    if let Some(inner) = weak.upgrade() {
                        inner.on_batch_timer(generation);
                    }
                }),
                delay,
                &key,
            );
        });
    }

    pub(crate) fn cancel_batch(&self, s: &mut FeedState, effects: &mut Effects) {
        s.batch_gen = s.batch_gen.wrapping_add(1);
        if s.batch_scheduled {
            s.batch_scheduled = false;
            let scheduler = Arc::clone(&self.scheduler);
            let key = self.batch_timer_key.clone();
            effects.push(move || scheduler.cancel(&key));
        }
    }

    pub(crate) fn add_subscriptions(
        self: &Arc<Self>,
        subscriptions: impl IntoIterator<Item = FeedSubscription>,
    ) {
        let normalized: Vec<FeedSubscription> = subscriptions
            .into_iter()
            .map(|sub| self.normalize_subscription(sub))
            .collect();
        if normalized.is_empty() {
            return;
        }
        self.dispatcher.transact(|s, effects| {
            if s.state == ChannelState::Closed {
                return;
            }
            for sub in normalized {
                s.pending_add.insert(sub);
            }
            self.schedule_batch(s, effects);
        });
    }

    pub(crate) fn remove_subscriptions(
        self: &Arc<Self>,
        subscriptions: impl IntoIterator<Item = FeedSubscription>,
    ) {
        let normalized: Vec<FeedSubscription> = subscriptions
            .into_iter()
            .map(|sub| self.normalize_subscription(sub))
            .collect();
        if normalized.is_empty() {
            return;
        }
        self.dispatcher.transact(|s, effects| {
            if s.state == ChannelState::Closed {
                return;
            }
            for sub in normalized {
                s.pending_add.remove(&sub);
                s.pending_remove.insert(sub);
            }
            self.schedule_batch(s, effects);
        });
    }

    pub(crate) fn clear_subscriptions(self: &Arc<Self>) {
        self.dispatcher.transact(|s, effects| {
            if s.state == ChannelState::Closed {
                return;
            }
            s.subscriptions.clear();
            s.pending_add.clear();
            s.pending_remove.clear();
            s.pending_reset = true;
            self.schedule_batch(s, effects);
        });
    }

    pub(crate) fn apply_pending_on_open(&self, s: &mut FeedState) -> bool {
        let reset = std::mem::take(&mut s.pending_reset);
        for sub in std::mem::take(&mut s.pending_remove).values() {
            s.subscriptions.remove(sub);
        }
        s.subscriptions.extend(std::mem::take(&mut s.pending_add));
        for sub in s.subscriptions.values() {
            if !s.known_event_types.contains(&sub.event_type) {
                s.known_event_types.insert(sub.event_type.clone());
            }
        }
        reset
    }

    fn on_batch_timer(self: &Arc<Self>, generation: u64) {
        self.dispatcher.transact(|s, effects| {
            if s.batch_gen != generation {
                return;
            }
            s.batch_scheduled = false;
            if s.state != ChannelState::Opened {
                return;
            }
            let reset = std::mem::take(&mut s.pending_reset);
            let removes = std::mem::take(&mut s.pending_remove).into_vec();
            let adds = s.pending_add.values().cloned().collect();
            for sub in &removes {
                s.subscriptions.remove(sub);
            }
            s.subscriptions.extend(std::mem::take(&mut s.pending_add));
            let chunks = chunk_subscriptions(
                reset,
                removes,
                adds,
                self.options.max_send_subscription_chunk_size,
            );

            for chunk in chunks {
                let mut new_types = BTreeSet::new();
                for sub in &chunk.add {
                    if !s.known_event_types.contains(&sub.event_type) {
                        s.known_event_types.insert(sub.event_type.clone());
                        new_types.insert(sub.event_type.clone());
                    }
                }
                if !new_types.is_empty() {
                    self.send_setup_if_needed(s, &new_types, effects);
                }
                self.queue_send(encode_subscription_chunk(chunk), effects);
            }
        });
    }
}
