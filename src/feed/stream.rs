//! Async batch stream for [`super::DXLinkFeed`].

use std::collections::VecDeque;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};

use futures_util::Stream;

use crate::core::{Delivery, Effects, ListenerId, distribute};

use super::event::FeedEvent;
use super::service::DXLinkFeed;
use super::state::{FeedInner, FeedState};
use super::types::StreamPolicy;

enum Recipient<'a> {
    Listener(ListenerId),
    Stream(&'a Arc<StreamInner>),
}

impl FeedInner {
    pub(super) fn queue_events(
        self: &Arc<Self>,
        state: &FeedState,
        effects: &mut Effects,
        events: Vec<FeedEvent>,
    ) {
        let listeners = state.event_listeners.ids().map(Recipient::Listener);
        let streams = state
            .streams
            .iter()
            .map(|(_, stream)| Recipient::Stream(stream));
        distribute(
            listeners.chain(streams),
            events,
            |recipient, batch| match recipient {
                Recipient::Listener(id) => {
                    let inner = Arc::clone(self);
                    effects.push(move || {
                        let listener = inner.dispatcher.read(|s| s.event_listeners.get(id));
                        if let Some(listener) = listener {
                            listener(batch.get());
                        }
                    });
                }
                Recipient::Stream(stream) => {
                    let stream = Arc::clone(stream);
                    effects.push(move || stream.push(batch));
                }
            },
        );
    }
}

struct StreamQueue {
    batches: VecDeque<Delivery<Vec<FeedEvent>>>,
    closed: bool,
    waker: Option<Waker>,
}

pub(crate) struct StreamInner {
    policy: StreamPolicy,
    queue: Mutex<StreamQueue>,
    dropped: AtomicU64,
}

impl StreamInner {
    pub(crate) fn new(policy: StreamPolicy, closed: bool) -> Self {
        Self {
            policy,
            queue: Mutex::new(StreamQueue {
                batches: VecDeque::new(),
                closed,
                waker: None,
            }),
            dropped: AtomicU64::new(0),
        }
    }

    fn push(&self, batch: Delivery<Vec<FeedEvent>>) {
        let waker = {
            let mut q = self
                .queue
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if q.closed {
                return;
            }
            match self.policy {
                StreamPolicy::Unbounded => q.batches.push_back(batch),
                StreamPolicy::Bounded(cap) => {
                    let max_len = cap.max(1);
                    while q.batches.len() >= max_len {
                        q.batches.pop_front();
                        self.dropped.fetch_add(1, Ordering::Relaxed);
                    }
                    q.batches.push_back(batch);
                }
            }
            q.waker.take()
        };
        if let Some(waker) = waker {
            waker.wake();
        }
    }

    pub(crate) fn close(&self) {
        let waker = {
            let mut q = self
                .queue
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            q.closed = true;
            q.waker.take()
        };
        if let Some(waker) = waker {
            waker.wake();
        }
    }

    pub(crate) fn dropped_batches(&self) -> u64 {
        self.dropped.load(Ordering::Relaxed)
    }
}

/// Async stream of decoded [`FeedEvent`] batches from a [`DXLinkFeed`].
///
/// Counts as a feed handle: dropping the stream unregisters it, and dropping the
/// last feed handle (including all streams) closes the underlying channel.
pub struct FeedEventStream {
    id: ListenerId,
    inner: Arc<StreamInner>,
    feed: DXLinkFeed,
}

impl FeedEventStream {
    pub(crate) fn new(id: ListenerId, inner: Arc<StreamInner>, feed: DXLinkFeed) -> Self {
        Self { id, inner, feed }
    }

    /// Returns the number of batches dropped due to a bounded buffer overflowing.
    pub fn dropped_batches(&self) -> u64 {
        self.inner.dropped_batches()
    }
}

impl Drop for FeedEventStream {
    fn drop(&mut self) {
        self.feed.unregister_stream(self.id);
    }
}

impl Stream for FeedEventStream {
    type Item = Vec<FeedEvent>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let mut q = self
            .inner
            .queue
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(batch) = q.batches.pop_front() {
            drop(q);
            Poll::Ready(Some(batch.into_owned()))
        } else if q.closed {
            Poll::Ready(None)
        } else {
            q.waker = Some(cx.waker().clone());
            Poll::Pending
        }
    }
}
