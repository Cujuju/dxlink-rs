//! Subscriptions in the order they were first added.

use std::collections::{BTreeMap, HashMap};

use super::types::FeedSubscription;

/// Identity of a subscription: a second one with the same key replaces the first.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) struct SubscriptionKey {
    event_type: String,
    source: Option<String>,
    symbol: String,
}

impl From<&FeedSubscription> for SubscriptionKey {
    fn from(sub: &FeedSubscription) -> Self {
        Self {
            event_type: sub.event_type.clone(),
            source: sub.source.clone(),
            symbol: sub.symbol.clone(),
        }
    }
}

/// Insertion-ordered map. Replacing an entry keeps its position.
#[derive(Default)]
pub(crate) struct SubscriptionMap {
    by_position: BTreeMap<u64, FeedSubscription>,
    positions: HashMap<SubscriptionKey, u64>,
    next_position: u64,
}

impl SubscriptionMap {
    pub(crate) fn insert(&mut self, sub: FeedSubscription) {
        let next = &mut self.next_position;
        let position = *self
            .positions
            .entry(SubscriptionKey::from(&sub))
            .or_insert_with(|| {
                *next += 1;
                *next
            });
        self.by_position.insert(position, sub);
    }

    pub(crate) fn extend(&mut self, batch: Self) {
        if self.is_empty() {
            // Reuse the pending index on initial subscription, reset or full replacement.
            *self = batch;
        } else {
            for sub in batch.by_position.into_values() {
                self.insert(sub);
            }
        }
    }

    pub(crate) fn remove(&mut self, sub: &FeedSubscription) {
        if self.positions.is_empty() {
            return;
        }
        if let Some(position) = self.positions.remove(&SubscriptionKey::from(sub)) {
            self.by_position.remove(&position);
        }
    }

    pub(crate) fn values(&self) -> impl Iterator<Item = &FeedSubscription> {
        self.by_position.values()
    }

    pub(crate) fn into_vec(self) -> Vec<FeedSubscription> {
        self.by_position.into_values().collect()
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.by_position.is_empty()
    }

    pub(crate) fn clear(&mut self) {
        self.by_position.clear();
        self.positions.clear();
    }
}
