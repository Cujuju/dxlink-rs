use super::{black_box, measure, transport::Wire};
use dxlink_rs::{feed::events::Candle, websocket::WireMessage, *};
use futures_util::{FutureExt, StreamExt};
use serde_json::{Value, json};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

// Exercise the default connector's private decoder without socket I/O.
#[path = "../../src/websocket/feed_json.rs"]
mod feed_json;

const ROWS: usize = 100;
const FIELDS: &[&str] = &[
    "eventType",
    "eventSymbol",
    "eventFlags",
    "index",
    "time",
    "sequence",
    "count",
    "open",
    "high",
    "low",
    "close",
    "volume",
    "vwap",
    "bidVolume",
    "askVolume",
    "impVolatility",
    "openInterest",
];

fn row(i: usize) -> Vec<Value> {
    let timestamp = 1_750_000_000_000i64 + i as i64 * 60_000;
    let Value::Array(v) = json!([
        "Candle", "AAPL{=m}", 0, timestamp, timestamp, 0, 83, 204.01, 204.14, 203.95, 204.09,
        12045, 204.07, 6120, 5925, "NaN", null
    ]) else {
        unreachable!()
    };
    assert_eq!(v.len(), FIELDS.len());
    v
}

pub(super) fn run(client: &Arc<DXLinkWebSocketClient>, wire: &Wire) {
    let feed = DXLinkFeed::new(
        client.as_ref(),
        FeedContract::History,
        FeedOptions::default(),
    );
    let id = feed.id();
    wire.opened(id);
    let compact = |n| {
        Wire::frame(
            "FEED_DATA",
            id,
            json!({"data":["Candle",(0..n).flat_map(row).collect::<Vec<_>>()]}),
        )
    };
    let block = compact(ROWS);
    let tick = compact(1);
    let objects: Vec<Value> = (0..ROWS)
        .map(|i| Value::Object(FIELDS.iter().map(|k| k.to_string()).zip(row(i)).collect()))
        .collect();
    let full = Wire::frame("FEED_DATA", id, json!({"data":objects}));
    let seen = Arc::new(AtomicUsize::new(0));
    let count = seen.clone();
    let listener = feed.add_event_listener(Box::new(move |events| {
        count.store(black_box(events).len(), Ordering::Relaxed);
    }));
    measure("receive compact JSON", || {
        serde_json::from_str::<WireMessage>(black_box(&block)).unwrap()
    });
    let mut decoder = feed_json::Decoder::default();
    measure("connector compact JSON", || {
        decoder.decode(black_box(&block)).unwrap()
    });
    measure("receive full JSON", || {
        serde_json::from_str::<WireMessage>(black_box(&full)).unwrap()
    });
    measure("full listener", || wire.read(&full));
    assert_eq!(seen.swap(0, Ordering::Relaxed), ROWS);
    measure("connector full listener", || {
        wire.deliver(decoder.decode(black_box(&full)).unwrap())
    });
    assert_eq!(seen.swap(0, Ordering::Relaxed), ROWS);
    wire.read(&Wire::frame(
        "FEED_CONFIG",
        id,
        json!({"dataFormat":"COMPACT","eventFields":{"Candle":FIELDS}}),
    ));
    measure("compact single", || wire.read(&tick));
    assert_eq!(seen.swap(0, Ordering::Relaxed), 1);
    measure("compact listener", || wire.read(&block));
    assert_eq!(seen.load(Ordering::Relaxed), ROWS);

    let mut receive = |frame: &str| wire.deliver(decoder.decode(black_box(frame)).unwrap());
    measure("connector single", || receive(&tick));
    assert_eq!(seen.swap(0, Ordering::Relaxed), 1);
    measure("connector listener", || receive(&block));
    assert_eq!(seen.swap(0, Ordering::Relaxed), ROWS);

    let mut stream = feed.event_stream(StreamPolicy::Bounded(8));
    let mut read = || {
        wire.read(&block);
        stream.next().now_or_never().unwrap().unwrap()
    };
    measure("listener + stream", &mut read);
    feed.remove_event_listener(listener);
    measure("stream", &mut read);
    let events = read();
    assert_eq!(events.len(), ROWS);
    measure("typed candle", || {
        for event in black_box(&events) {
            black_box(Candle::try_from(event).unwrap());
        }
    });
    measure("clone compact batch", || black_box(&events).clone());
    {
        let mut second = feed.event_stream(StreamPolicy::Bounded(1));
        measure("two drained streams", || {
            let first = read();
            let other = second.next().now_or_never().unwrap().unwrap();
            (first, other)
        });
    }
    let _slow = feed.event_stream(StreamPolicy::Bounded(1));
    measure("two saturated streams", || wire.read(&block));
    measure("connector saturated", || receive(&block));

    quotes(client, wire);

    let subscriptions: Vec<_> = (0..ROWS)
        .map(|i| {
            FeedSubscription::time_series("Candle", format!("SYM{i:03}{{=m}}"), 1_750_000_000_000)
        })
        .collect();
    let frame: WireMessage = serde_json::from_str(&Wire::frame(
        "FEED_SUBSCRIPTION",
        id,
        json!({"add":subscriptions}),
    ))
    .unwrap();
    measure("encode subscription JSON", || {
        serde_json::to_string(black_box(&frame)).unwrap()
    });
    measure("add + flush", || {
        feed.clear_subscriptions();
        feed.add_subscriptions(subscriptions.clone());
        wire.flush();
    });
    assert_eq!(feed.subscriptions(), subscriptions);
    measure("replace + flush", || {
        feed.add_subscriptions(subscriptions.clone());
        wire.flush();
    });
    measure("remove + add + flush", || {
        feed.remove_subscriptions(subscriptions.clone());
        feed.add_subscriptions(subscriptions.clone());
        wire.flush();
    });
}

fn quotes(client: &Arc<DXLinkWebSocketClient>, wire: &Wire) {
    let feed = DXLinkFeed::new(
        client.as_ref(),
        FeedContract::Stream,
        FeedOptions::default(),
    );
    let id = feed.id();
    wire.opened(id);
    let fields = [
        "eventType",
        "eventSymbol",
        "bidPrice",
        "askPrice",
        "bidSize",
        "askSize",
        "bidTime",
        "askTime",
    ];
    wire.read(&Wire::frame(
        "FEED_CONFIG",
        id,
        json!({"dataFormat":"COMPACT","eventFields":{"Quote":fields}}),
    ));
    let mut values = Vec::new();
    for i in 0..ROWS {
        let time = 1_750_000_000_000i64 + i as i64;
        let price = 120.12 + i as f64 / 100.;
        let Value::Array(row) = json!([
            "Quote",
            format!("SYM{i:03}"),
            price,
            price + 0.02,
            i + 1,
            i + 2,
            time,
            time
        ]) else {
            unreachable!()
        };
        values.extend(row);
    }
    let raw = Wire::frame("FEED_DATA", id, json!({"data":["Quote",values]}));
    let count = Arc::new(AtomicUsize::new(0));
    let seen = count.clone();
    feed.add_event_listener(Box::new(move |batch| {
        seen.store(black_box(batch).len(), Ordering::Relaxed);
    }));
    measure("quote JSON", || {
        serde_json::from_str::<WireMessage>(black_box(&raw)).unwrap()
    });
    let mut decoder = feed_json::Decoder::default();
    measure("connector quote JSON", || {
        decoder.decode(black_box(&raw)).unwrap()
    });
    measure("quote listener", || wire.read(&raw));
    assert_eq!(count.swap(0, Ordering::Relaxed), ROWS);
    measure("connector quote listener", || {
        wire.deliver(decoder.decode(black_box(&raw)).unwrap())
    });
    assert_eq!(count.load(Ordering::Relaxed), ROWS);
}
