//! Tests against the public dxFeed demo server.
//!
//! `#[ignore]`d because they need network access. Run with:
//! `cargo test --all-features --test tests live:: -- --ignored --nocapture --test-threads=1`
//!
//! They must pass outside market hours too, so they rely on snapshots and history, not new trades.

mod dom;
mod feed;
mod history;
mod session;
mod validate;

use std::collections::BTreeMap;
use std::env;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use dxlink_rs::feed::events::{EventType, MarketEvent};
use dxlink_rs::{
    ClientConfig, DXLinkClient, DXLinkError, DXLinkFeed, DXLinkWebSocketClient, FeedAcceptConfig,
    FeedContract, FeedDataFormat, FeedEventStream, FeedOptions, FeedSubscription, StreamPolicy,
};
use futures_util::StreamExt;
use tokio::time::{Instant, timeout_at};

const PUBLIC_DEMO_URL: &str = "wss://demo.dxfeed.com/market-data/dxlink-ws";
const EQUITY: &str = "AAPL";
const OTHER_EQUITY: &str = "MSFT";
/// The only order source the demo accepts, for both `Order` events and `DOM`.
const ORDER_SOURCE: &str = "ntv";
const RESPONSE_LIMIT: Duration = Duration::from_secs(20);

const MS_PER_DAY: i64 = 24 * 60 * 60 * 1000;
/// Long enough to contain a trading session across a holiday weekend.
const HISTORY_DAYS: i64 = 6;
const MIN_DAYS_TO_EXPIRY: i64 = 30;
const STRIKE_STEP: f64 = 10.0;

type Errors = Arc<Mutex<Vec<DXLinkError>>>;

fn trace_the_wire() {
    static ONCE: std::sync::Once = std::sync::Once::new();
    ONCE.call_once(|| {
        if env::var("RUST_LOG").is_ok() {
            let _ = tracing_subscriber::fmt()
                .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
                .try_init();
        }
    });
}

/// Connects to the demo, or to `DXLINK_WS_URL` with `DXLINK_API_TOKEN`.
fn connect_client() -> (DXLinkWebSocketClient, Errors) {
    trace_the_wire();
    let url = env::var("DXLINK_WS_URL").unwrap_or_else(|_| PUBLIC_DEMO_URL.to_owned());
    let token = env::var("DXLINK_API_TOKEN").unwrap_or_default();
    assert!(
        url == PUBLIC_DEMO_URL || !token.trim().is_empty(),
        "DXLINK_WS_URL is set to {url} but DXLINK_API_TOKEN is empty"
    );
    let client = DXLinkWebSocketClient::new(ClientConfig::default());
    let errors = Errors::default();
    let sink = Arc::clone(&errors);
    client.add_error_listener(Box::new(move |err| {
        sink.lock().unwrap().push(err.clone());
    }));
    if !token.is_empty() {
        client.set_auth_token(&token);
    }
    client.connect(&url);
    (client, errors)
}

fn channel_errors(feed: &DXLinkFeed) -> Errors {
    let errors = Errors::default();
    let sink = Arc::clone(&errors);
    feed.channel().add_error_listener(Box::new(move |err| {
        sink.lock().unwrap().push(err.clone());
    }));
    errors
}

fn assert_no_errors(errors: &Errors) {
    let errors = errors.lock().unwrap();
    assert!(errors.is_empty(), "unexpected errors: {errors:?}");
}

fn open_feed(
    client: &DXLinkWebSocketClient,
    contract: FeedContract,
    config: FeedAcceptConfig,
) -> (DXLinkFeed, FeedEventStream) {
    let feed = DXLinkFeed::new(client, contract, FeedOptions::default());
    feed.configure(config);
    let stream = feed.event_stream(StreamPolicy::Unbounded);
    (feed, stream)
}

fn full_config() -> FeedAcceptConfig {
    FeedAcceptConfig {
        accept_data_format: Some(FeedDataFormat::Full),
        ..FeedAcceptConfig::default()
    }
}

fn compact_config(types: &[EventType]) -> FeedAcceptConfig {
    let fields: BTreeMap<String, Vec<String>> = types
        .iter()
        .map(|t| {
            let fields = t.fields().iter().map(|s| (*s).to_owned()).collect();
            (t.as_str().to_owned(), fields)
        })
        .collect();
    FeedAcceptConfig {
        accept_data_format: Some(FeedDataFormat::Compact),
        accept_event_fields: Some(fields),
        ..FeedAcceptConfig::default()
    }
}

/// Validates and returns events until `done` accepts one or [`RESPONSE_LIMIT`] passes.
async fn collect_until(
    stream: &mut FeedEventStream,
    mut done: impl FnMut(&MarketEvent) -> bool,
) -> Vec<MarketEvent> {
    let deadline = Instant::now() + RESPONSE_LIMIT;
    let mut events = Vec::new();
    while let Ok(batch) = timeout_at(deadline, stream.next()).await {
        let mut finished = false;
        for raw in &batch.expect("stream closed mid-session") {
            let event = MarketEvent::try_from(raw).expect("decode live event");
            validate::event(&event);
            finished |= done(&event);
            events.push(event);
        }
        if finished {
            break;
        }
    }
    events
}

async fn expect_event(stream: &mut FeedEventStream, event_type: EventType) -> MarketEvent {
    collect_until(stream, |e| e.event_type() == event_type)
        .await
        .into_iter()
        .find(|e| e.event_type() == event_type)
        .unwrap_or_else(|| panic!("no {event_type:?} within {RESPONSE_LIMIT:?}"))
}

fn now_ms() -> i64 {
    let elapsed = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    i64::try_from(elapsed.as_millis()).unwrap()
}

fn history_start() -> i64 {
    now_ms() - HISTORY_DAYS * MS_PER_DAY
}

/// A listed call near the current price: January monthlies always exist and never fall on a holiday.
async fn listed_option(client: &DXLinkWebSocketClient) -> String {
    let (_feed, mut stream) = open_feed_for_price(client);
    let MarketEvent::Trade(trade) = expect_event(&mut stream, EventType::Trade).await else {
        unreachable!("expect_event returns the requested type");
    };
    let price = trade.price.expect("trade price");
    let strike = (price / STRIKE_STEP).round() * STRIKE_STEP;
    january_call(now_ms() / MS_PER_DAY, strike)
}

fn open_feed_for_price(client: &DXLinkWebSocketClient) -> (DXLinkFeed, FeedEventStream) {
    let (feed, stream) = open_feed(client, FeedContract::Ticker, full_config());
    feed.add_subscriptions([FeedSubscription::new("Trade", EQUITY)]);
    (feed, stream)
}

fn january_call(today: i64, strike: f64) -> String {
    const EPOCH_WEEKDAY: i64 = 4; // 1970-01-01 was a Thursday; Sunday is 0.
    const FRIDAY: i64 = 5;
    let (mut year, mut january_first) = (1970i64, 0i64);
    loop {
        let weekday = (january_first + EPOCH_WEEKDAY) % 7;
        let third_friday = (FRIDAY + 7 - weekday) % 7 + 14;
        if january_first + third_friday >= today + MIN_DAYS_TO_EXPIRY {
            return format!(
                ".{EQUITY}{:02}01{:02}C{strike}",
                year % 100,
                third_friday + 1
            );
        }
        let leap = (year % 4 == 0 && year % 100 != 0) || year % 400 == 0;
        january_first += if leap { 366 } else { 365 };
        year += 1;
    }
}

#[test]
fn january_call_names_the_third_friday() {
    const DEC_01_2026: i64 = 20_788;
    const DEC_30_2026: i64 = 20_817;
    assert_eq!(january_call(DEC_01_2026, 340.0), ".AAPL270115C340");
    assert_eq!(january_call(DEC_30_2026, 340.0), ".AAPL280121C340");
}
