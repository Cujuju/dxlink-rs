use std::collections::VecDeque;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::{Arc, Mutex, MutexGuard};

use super::{ChannelMessage, DXLinkChannel, Logger};

/// Boxed side effect executed outside any state lock.
pub(crate) type Effect = Box<dyn FnOnce() + Send + 'static>;

/// Collector for side effects queued during a [`Dispatcher::transact`] call.
#[derive(Default)]
pub(crate) struct Effects {
    // A message usually queues one callback. A send also schedules its keepalive.
    first: Option<Effect>,
    second: Option<Effect>,
    rest: Vec<Effect>,
}

impl Effects {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    pub(crate) fn push<F>(&mut self, effect: F)
    where
        F: FnOnce() + Send + 'static,
    {
        if self.first.is_none() {
            self.first = Some(Box::new(effect));
        } else if self.second.is_none() {
            self.second = Some(Box::new(effect));
        } else {
            self.rest.push(Box::new(effect));
        }
    }
}

struct QueueState {
    items: VecDeque<Effect>,
    draining: bool,
}

/// Owns state behind a mutex paired with a serialized, reentrant-safe effect queue.
pub(crate) struct Dispatcher<S> {
    state: Mutex<S>,
    queue: Mutex<QueueState>,
}

impl<S> Dispatcher<S> {
    pub(crate) fn new(state: S) -> Self {
        Self {
            state: Mutex::new(state),
            queue: Mutex::new(QueueState {
                items: VecDeque::new(),
                draining: false,
            }),
        }
    }

    /// Read-only access to the guarded state.
    pub(crate) fn read<R>(&self, f: impl FnOnce(&S) -> R) -> R {
        let state = lock_mutex(&self.state);
        f(&state)
    }

    /// Mutates state, appends queued effects while still holding the state lock,
    /// then drains the queue if no other drainer is active.
    pub(crate) fn transact<R>(&self, f: impl FnOnce(&mut S, &mut Effects) -> R) -> R {
        let mut local = Effects::new();
        let (result, first) = {
            let mut state = lock_mutex(&self.state);
            let result = f(&mut state, &mut local);
            let Some(first) = local.first else {
                return result;
            };
            let mut queue = lock_mutex(&self.queue);
            let start = if queue.draining {
                queue.items.push_back(first);
                None
            } else {
                queue.draining = true;
                Some(first)
            };
            if let Some(second) = local.second {
                queue.items.push_back(second);
                queue.items.extend(local.rest);
            }
            (result, start)
        };
        if let Some(first) = first {
            self.drain(first);
        }
        result
    }

    fn drain(&self, mut effect: Effect) {
        loop {
            if let Err(payload) = catch_unwind(AssertUnwindSafe(effect)) {
                let msg = panic_message(&payload);
                tracing::error!("panic in dispatched effect: {msg}");
            }
            let mut queue = lock_mutex(&self.queue);
            let Some(next) = queue.items.pop_front() else {
                // Checking empty and clearing draining happen under one lock.
                queue.draining = false;
                return;
            };
            effect = next;
        }
    }
}

pub(crate) fn lock_mutex<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn panic_message(payload: &(dyn std::any::Any + Send)) -> &str {
    if let Some(s) = payload.downcast_ref::<&str>() {
        s
    } else if let Some(s) = payload.downcast_ref::<String>() {
        s.as_str()
    } else {
        "unknown panic"
    }
}

/// Queues a channel send as a dispatched effect, logging `ChannelNotReady` at debug.
pub(crate) fn push_send(
    effects: &mut Effects,
    channel: &Arc<dyn DXLinkChannel>,
    logger: &Logger,
    msg: ChannelMessage,
) {
    let ch = Arc::clone(channel);
    let log = logger.clone();
    effects.push(move || {
        let msg_type = msg.message_type.clone();
        if let Err(err) = ch.send(msg) {
            log.debug(format!("skipped {msg_type} send: {err}"));
        }
    });
}

#[test]
fn reentrant_effects_follow_the_entire_original_batch() {
    let dispatcher = Arc::new(Dispatcher::new(Vec::new()));
    let nested = Arc::clone(&dispatcher);
    dispatcher.transact(|_, effects| {
        effects.push(move || {
            nested.transact(|log, more| {
                log.push(1);
                for n in 4..=6 {
                    let inner = Arc::clone(&nested);
                    more.push(move || inner.transact(|log, _| log.push(n)));
                }
            });
        });
        for n in 2..=3 {
            let inner = Arc::clone(&dispatcher);
            effects.push(move || inner.transact(|log, _| log.push(n)));
        }
    });
    dispatcher.read(|log| assert_eq!(log, &[1, 2, 3, 4, 5, 6]));
}
