//! Node owns the session. Only its dedicated Tokio thread calls the queue producer.
mod values;

use napi::{
    Env, Error, Result, Status,
    bindgen_prelude::Function,
    threadsafe_function::{ThreadsafeFunction, ThreadsafeFunctionCallMode},
};
use napi_derive::napi;
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::rc::Rc;
use std::sync::{
    Arc,
    mpsc::{self, Receiver, SyncSender},
};
use std::thread::{self, JoinHandle};

use dxlink_rs::{
    DXLinkClient, DXLinkError, DXLinkFeed, DXLinkWebSocketClient, FeedAcceptConfig, FeedContract,
    FeedDataFormat, FeedEvent, FeedOptions, FeedSubscription,
};
use serde::Deserialize;
use tokio::sync::oneshot;
use values::Packed;

#[derive(Clone, Copy, Deserialize)]
#[serde(rename_all = "lowercase")]
enum Mode {
    Single,
    Batch,
    Packed,
    Shared,
}

#[derive(Deserialize)]
struct Options {
    url: String,
    token: Option<String>,
    contract: FeedContract,
    subscriptions: Vec<FeedSubscription>,
    fields: Option<BTreeMap<String, Vec<String>>>,
    mode: Mode,
}

enum Delivery {
    Error(String),
    Single(FeedEvent),
    Batch(Vec<FeedEvent>),
    Packed(Packed, bool),
}

// Allow one largest replay frame of single-event callbacks before applying backpressure.
const MAX_PENDING: usize = 256;

// Keep payloads in Rust so worker teardown can discard them even if Node skips queued callbacks.
struct Producer {
    queue: SyncSender<Delivery>,
    notify: ThreadsafeFunction<(), (), Option<Delivery>>,
}

impl Producer {
    fn send(&self, delivery: Delivery) -> bool {
        self.queue.send(delivery).is_ok()
            && self
                .notify
                .call(Ok(()), ThreadsafeFunctionCallMode::NonBlocking)
                == Status::Ok
    }

    fn events(&self, mode: Mode, events: &[FeedEvent]) {
        match mode {
            Mode::Single => {
                for event in events {
                    if !self.send(Delivery::Single(event.clone())) {
                        break;
                    }
                }
            }
            Mode::Batch => {
                self.send(Delivery::Batch(events.to_vec()));
            }
            Mode::Packed | Mode::Shared => {
                for rows in events.chunk_by(values::same_layout) {
                    if !self.send(Delivery::Packed(
                        Packed::new(rows),
                        matches!(mode, Mode::Shared),
                    )) {
                        break;
                    }
                }
            }
        }
    }

    fn errors(self: &Arc<Self>) -> Box<dyn Fn(&DXLinkError) + Send + Sync> {
        let producer = self.clone();
        Box::new(move |error| {
            producer.send(Delivery::Error(error.to_string()));
        })
    }
}

async fn run(options: Options, producer: Arc<Producer>, stop: oneshot::Receiver<()>) {
    let client = DXLinkWebSocketClient::new(Default::default());
    client.add_error_listener(producer.errors());
    if let Some(token) = options.token {
        client.set_auth_token(&token);
    }
    client.connect(&options.url);
    let feed = DXLinkFeed::new(&client, options.contract, FeedOptions::default());
    feed.channel().add_error_listener(producer.errors());
    feed.configure(FeedAcceptConfig {
        accept_data_format: Some(FeedDataFormat::Compact),
        accept_event_fields: options.fields,
        ..Default::default()
    });
    feed.add_event_listener(Box::new(move |events| {
        producer.events(options.mode, events)
    }));
    feed.add_subscriptions(options.subscriptions);
    let _ = stop.await;
    feed.close();
    client.close();
}

struct Session {
    queue: Receiver<Delivery>,
    stop: oneshot::Sender<()>,
    worker: JoinHandle<()>,
}

impl Session {
    fn close(self) {
        // Disconnect first so a producer blocked on a full queue can exit before join.
        drop(self.queue);
        let _ = self.stop.send(());
        let _ = self.worker.join();
    }
}

// Either JS finalizer can run first. Only one takes the session.
struct Handle(Rc<RefCell<Option<Session>>>);

impl Handle {
    fn close(&self) {
        if let Some(session) = self.0.take() {
            session.close();
        }
    }

    fn next(&self) -> Result<Option<Delivery>> {
        let session = self.0.borrow();
        let Some(session) = session.as_ref() else {
            return Ok(None);
        };
        session
            .queue
            .try_recv()
            .map(Some)
            .map_err(|error| Error::from_reason(error.to_string()))
    }
}

impl Drop for Handle {
    fn drop(&mut self) {
        self.close();
    }
}

#[napi]
pub fn open<'env>(
    env: &'env Env,
    json: String,
    callback: Function<'_, (), ()>,
) -> Result<Function<'env, (), ()>> {
    let options: Options =
        serde_json::from_str(&json).map_err(|_| Error::from_reason("Invalid feed options"))?;
    let handle = Handle(Rc::new(RefCell::new(None)));
    let listener = Handle(handle.0.clone());
    let notify = callback
        .build_threadsafe_function::<()>()
        .callee_handled::<true>()
        .build_callback(move |_| listener.next())?;
    let (tx, queue) = mpsc::sync_channel(MAX_PENDING);
    let producer = Arc::new(Producer { queue: tx, notify });
    let (stop, cancel) = oneshot::channel();
    let worker = thread::Builder::new()
        .spawn(move || {
            match tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
            {
                Ok(rt) => rt.block_on(run(options, producer, cancel)),
                Err(e) => {
                    producer.send(Delivery::Error(e.to_string()));
                }
            }
        })
        .map_err(|e| Error::from_reason(e.to_string()))?;
    handle.0.replace(Some(Session {
        queue,
        stop,
        worker,
    }));
    env.create_function_from_closure("close", move |_| {
        handle.close();
        Ok(())
    })
}
