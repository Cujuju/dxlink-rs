//! Node owns the session. Only its dedicated Tokio thread calls the queue producer.
mod values;

use std::collections::BTreeMap;
use std::ffi::c_void;
use std::sync::{Arc, Condvar, Mutex};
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

struct Packet {
    delivery: Delivery,
    capacity: Arc<Capacity>,
}

// Allow one largest replay frame of single-event callbacks before applying backpressure.
// Cancellation must wake a producer even when the JS thread stops draining.
const MAX_PENDING: usize = 256;
struct Capacity {
    pending: Mutex<Option<usize>>,
    ready: Condvar,
}

impl Drop for Packet {
    fn drop(&mut self) {
        if let Some(n) = self.capacity.pending.lock().unwrap().as_mut() {
            *n -= 1;
            self.capacity.ready.notify_one();
        }
    }
}

unsafe extern "C" {
    fn dx_enqueue(queue: *mut c_void, packet: *mut c_void) -> bool;
    fn dx_release(queue: *mut c_void);
}

struct Producer {
    queue: *mut c_void,
    capacity: Arc<Capacity>,
}

// The opaque handle is a Node thread-safe function. Listeners run serially
// on the current-thread runtime. The JS environment joins it before teardown.
unsafe impl Send for Producer {}
unsafe impl Sync for Producer {}

impl Producer {
    fn send(&self, delivery: Delivery) -> bool {
        let pending = self.capacity.pending.lock().unwrap();
        let mut pending = self
            .capacity
            .ready
            .wait_while(pending, |n| *n == Some(MAX_PENDING))
            .unwrap();
        let Some(count) = pending.as_mut() else {
            return false;
        };
        *count += 1;
        drop(pending);
        let packet = Box::into_raw(Box::new(Packet {
            delivery,
            capacity: self.capacity.clone(),
        }));
        // SAFETY: a successful enqueue transfers this allocation to dx_convert.
        unsafe {
            if dx_enqueue(self.queue, packet.cast()) {
                true
            } else {
                drop(Box::from_raw(packet));
                false
            }
        }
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

impl Drop for Producer {
    fn drop(&mut self) {
        // SAFETY: this is the final producer reference.
        unsafe { dx_release(self.queue) }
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
    capacity: Arc<Capacity>,
    stop: oneshot::Sender<()>,
    worker: JoinHandle<()>,
}

// SAFETY: the shim lends a UTF-8 span for this call and transfers one queue reference.
#[unsafe(no_mangle)]
unsafe extern "C" fn dx_start(bytes: *const u8, len: usize, queue: *mut c_void) -> *mut Session {
    let capacity = Arc::new(Capacity {
        pending: Mutex::new(Some(0)),
        ready: Condvar::new(),
    });
    let producer = Arc::new(Producer {
        queue,
        capacity: capacity.clone(),
    });
    let json = unsafe { std::slice::from_raw_parts(bytes, len) };
    let Ok(options) = serde_json::from_slice(json) else {
        return std::ptr::null_mut();
    };
    let (stop, cancel) = oneshot::channel();
    let worker = thread::Builder::new().spawn(move || {
        match tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
        {
            Ok(rt) => rt.block_on(run(options, producer, cancel)),
            Err(e) => {
                producer.send(Delivery::Error(e.to_string()));
            }
        }
    });
    let Ok(worker) = worker else {
        return std::ptr::null_mut();
    };
    Box::into_raw(Box::new(Session {
        capacity,
        stop,
        worker,
    }))
}

// SAFETY: called once, either by close() or by the environment cleanup hook.
#[unsafe(no_mangle)]
unsafe extern "C" fn dx_stop(session: *mut Session) {
    let Session {
        capacity,
        stop,
        worker,
    } = *unsafe { Box::from_raw(session) };
    *capacity.pending.lock().unwrap() = None;
    capacity.ready.notify_all();
    let _ = stop.send(());
    let _ = worker.join();
}
