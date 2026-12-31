use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use super::dispatcher::Effects;

static NEXT_LISTENER_ID: AtomicU64 = AtomicU64::new(1);

/// Process-wide unique identifier for a registered listener.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub struct ListenerId(u64);

impl ListenerId {
    pub(crate) fn next() -> Self {
        Self(NEXT_LISTENER_ID.fetch_add(1, Ordering::Relaxed))
    }
}

/// Ordered registry of listeners supporting cheap snapshots and lookup-at-delivery.
///
/// Removed listeners are dropped as effects, outside the state lock: a listener may own the last
/// handle of a service, whose drop takes that lock.
pub(crate) struct Listeners<F: ?Sized> {
    entries: Vec<(ListenerId, Arc<F>)>,
}

impl<F: ?Sized + Send + Sync + 'static> Default for Listeners<F> {
    fn default() -> Self {
        Self::new()
    }
}

impl<F: ?Sized + Send + Sync + 'static> Listeners<F> {
    pub(crate) fn new() -> Self {
        Self {
            entries: Vec::new(),
        }
    }

    pub(crate) fn add(&mut self, listener: Box<F>) -> ListenerId {
        let id = ListenerId::next();
        self.entries.push((id, Arc::from(listener)));
        id
    }

    pub(crate) fn remove(&mut self, id: ListenerId, effects: &mut Effects) -> bool {
        if let Some(pos) = self.entries.iter().position(|(k, _)| *k == id) {
            let removed = self.entries.remove(pos);
            effects.push(move || drop(removed));
            true
        } else {
            false
        }
    }

    pub(crate) fn clear(&mut self, effects: &mut Effects) {
        let removed = std::mem::take(&mut self.entries);
        if !removed.is_empty() {
            effects.push(move || drop(removed));
        }
    }

    #[cfg(test)]
    pub(crate) fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub(crate) fn get(&self, id: ListenerId) -> Option<Arc<F>> {
        self.entries
            .iter()
            .find(|(k, _)| *k == id)
            .map(|(_, f)| Arc::clone(f))
    }

    pub(crate) fn ids(&self) -> impl ExactSizeIterator<Item = ListenerId> {
        self.entries.iter().map(|(id, _)| *id)
    }
}

/// A single recipient takes ownership. Multiple recipients share the payload
/// until one needs to extract an owned value.
pub(crate) enum Delivery<T> {
    Owned(T),
    Shared(Arc<T>),
}

impl<T> Delivery<T> {
    pub(crate) fn get(&self) -> &T {
        match self {
            Self::Owned(value) => value,
            Self::Shared(value) => value,
        }
    }
}

impl<T: Clone> Delivery<T> {
    pub(crate) fn into_owned(self) -> T {
        match self {
            Self::Owned(value) => value,
            Self::Shared(value) => Arc::unwrap_or_clone(value),
        }
    }
}

pub(crate) fn distribute<T, R>(
    recipients: impl Iterator<Item = R>,
    value: T,
    mut send: impl FnMut(R, Delivery<T>),
) {
    let mut recipients = recipients.peekable();
    let Some(first) = recipients.next() else {
        return;
    };
    if recipients.peek().is_none() {
        send(first, Delivery::Owned(value));
        return;
    }
    let value = Arc::new(value);
    for recipient in std::iter::once(first).chain(recipients) {
        send(recipient, Delivery::Shared(Arc::clone(&value)));
    }
}
