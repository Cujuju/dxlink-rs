//! Node owns the session. Only its dedicated Tokio thread calls the queue producer.
mod session;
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
    mpsc::{self, Receiver, Sender},
};
use std::thread::{self, JoinHandle};

use dxlink_rs::{
    ClientConfig, DXLinkClient, DXLinkError, DXLinkFeed, DXLinkWebSocketClient, FeedAcceptConfig,
    FeedContract, FeedDataFormat, FeedEvent, FeedOptions, FeedSubscription,
    websocket::{ConnectorFactory, DefaultWebSocketConnector, WebSocketConnector},
};
use serde::Deserialize;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, oneshot};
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
    #[serde(default, rename = "maxPending")]
    max_pending: Option<usize>,
}

enum Delivery {
    Error(String),
    Row(FeedEvent),
    Signal(String),
    Batch(Option<u32>, Vec<Packed>),
    Group(Packed, bool),
}

// Keep in-flight Rust->JS batches small so TCP backpressure engages promptly
// while still allowing Rust decoding to pipeline ahead of JS consumption.
const DEFAULT_MAX_PENDING: usize = 4;
const MAX_COMMAND_QUEUE: usize = 256;

struct Queued {
    delivery: Delivery,
    _permit: Option<OwnedSemaphorePermit>,
}

// Keep payloads in Rust so worker teardown can discard them even if Node skips queued callbacks.
struct Producer {
    queue: Sender<Queued>,
    permits: Arc<Semaphore>,
    notify: ThreadsafeFunction<(), (), Option<Delivery>>,
}

impl Producer {
    fn send(&self, delivery: Delivery) -> bool {
        let permit = self.permits.clone().try_acquire_owned().ok();
        self.queue
            .send(Queued {
                delivery,
                _permit: permit,
            })
            .is_ok()
            && self
                .notify
                .call(Ok(()), ThreadsafeFunctionCallMode::NonBlocking)
                == Status::Ok
    }

    fn connector_factory(&self) -> ConnectorFactory {
        let permits = self.permits.clone();
        Arc::new(move |url: &str| {
            Arc::new(DefaultWebSocketConnector::new(url).with_inbound_permits(permits.clone()))
                as Arc<dyn WebSocketConnector>
        })
    }

    fn events(&self, mode: Mode, events: &[FeedEvent]) {
        let groups = events.chunk_by(values::same_layout);
        if matches!(mode, Mode::Batch) {
            self.send(match events {
                [row] => Delivery::Row(row.clone()),
                _ => Delivery::Batch(None, groups.map(|rows| Packed::new(rows, false)).collect()),
            });
            return;
        }
        let row_major = matches!(mode, Mode::Packed | Mode::Shared);
        for rows in groups {
            let delivery = match (mode, rows) {
                (Mode::Single, [row]) => Delivery::Row(row.clone()),
                _ => Delivery::Group(Packed::new(rows, row_major), matches!(mode, Mode::Shared)),
            };
            if !self.send(delivery) {
                break;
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
    let client = DXLinkWebSocketClient::new(ClientConfig {
        connector_factory: producer.connector_factory(),
        ..Default::default()
    });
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
    queue: Receiver<Queued>,
    permits: Arc<Semaphore>,
    stop: oneshot::Sender<()>,
    worker: JoinHandle<()>,
}

impl Session {
    fn close(self) {
        // Close permits and drop queue first so paused inbound reads and shutdown exit promptly.
        self.permits.close();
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
            .map(|queued| Some(queued.delivery))
            .map_err(|error| Error::from_reason(error.to_string()))
    }
}

impl Drop for Handle {
    fn drop(&mut self) {
        self.close();
    }
}

fn validate_max_pending(value: Option<usize>) -> Result<usize> {
    match value {
        None => Ok(DEFAULT_MAX_PENDING),
        Some(n) if n >= 1 => Ok(n),
        Some(_) => Err(Error::from_reason("Invalid maxPending")),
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
    let max_pending = validate_max_pending(options.max_pending)?;
    let handle = start(callback, max_pending, move |producer, cancel| {
        run(options, producer, cancel)
    })?;
    env.create_function_from_closure("close", move |_| {
        handle.close();
        Ok(())
    })
}

#[napi]
pub fn open_session<'env>(
    env: &'env Env,
    json: String,
    callback: Function<'_, (), ()>,
) -> Result<Function<'env, String, ()>> {
    let options: session::Options =
        serde_json::from_str(&json).map_err(|_| Error::from_reason("Invalid session options"))?;
    let max_pending = validate_max_pending(options.max_pending)?;
    let (send, commands) = tokio::sync::mpsc::channel(MAX_COMMAND_QUEUE);
    let handle = start(callback, max_pending, move |producer, cancel| {
        session::run(options, producer, cancel, commands)
    })?;
    env.create_function_from_closure("command", move |ctx| {
        let json = ctx.get::<String>(0)?;
        if json.is_empty() {
            handle.close();
        } else {
            let cmd = serde_json::from_str(&json)
                .map_err(|_| Error::from_reason("Invalid feed command"))?;
            send.try_send(cmd)
                .map_err(|e| Error::from_reason(e.to_string()))?;
        }
        Ok(())
    })
}

fn start<F: Future<Output = ()>>(
    callback: Function<'_, (), ()>,
    max_pending: usize,
    task: impl FnOnce(Arc<Producer>, oneshot::Receiver<()>) -> F + Send + 'static,
) -> Result<Handle> {
    let handle = Handle(Rc::new(RefCell::new(None)));
    let listener = Handle(handle.0.clone());
    let notify = callback
        .build_threadsafe_function::<()>()
        .callee_handled::<true>()
        .build_callback(move |_| listener.next())?;
    let (tx, queue) = mpsc::channel();
    let permits = Arc::new(Semaphore::new(max_pending));
    let producer = Arc::new(Producer {
        queue: tx,
        permits: permits.clone(),
        notify,
    });
    let (stop, cancel) = oneshot::channel();
    let worker = thread::Builder::new()
        .spawn(move || {
            match tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
            {
                Ok(rt) => rt.block_on(task(producer, cancel)),
                Err(e) => {
                    producer.send(Delivery::Error(e.to_string()));
                }
            }
        })
        .map_err(|e| Error::from_reason(e.to_string()))?;
    handle.0.replace(Some(Session {
        queue,
        permits,
        stop,
        worker,
    }));
    Ok(handle)
}
