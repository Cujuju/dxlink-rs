//! Smoke tests against the public dxFeed demo server.
//!
//! `#[ignore]`d because they require network access. Run with:
//! `cargo test --all-features --test tests -- --ignored --nocapture`

use std::collections::{BTreeMap, BTreeSet};
use std::env;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use dxlink_rs::feed::events::{EventType, MarketEvent};
use dxlink_rs::{
    ClientConfig, DXLinkClient, DXLinkError, DXLinkFeed, DXLinkWebSocketClient, FeedAcceptConfig,
    FeedContract, FeedDataFormat, FeedOptions, FeedSubscription, StreamPolicy,
};
use futures_util::StreamExt;
use tokio::time::timeout;

const PUBLIC_DEMO_URL: &str = "wss://demo.dxfeed.com/market-data/dxlink-ws";
const EQUITY: &str = "AAPL";
const OTHER_EQUITY: &str = "MSFT";
const CANDLE: &str = "AAPL{=5m}";
const COLLECT: Duration = Duration::from_secs(15);

const SMOKE_TYPES: &[EventType] = &[
    EventType::Quote,
    EventType::Trade,
    EventType::Greeks,
    EventType::Candle,
    EventType::Summary,
    EventType::TimeAndSale,
    EventType::Profile,
    EventType::Underlying,
    EventType::TheoPrice,
    EventType::TradeETH,
    EventType::Series,
];

fn endpoint() -> (String, String) {
    let url = env::var("DXLINK_WS_URL").unwrap_or_else(|_| PUBLIC_DEMO_URL.to_owned());
    let token = env::var("DXLINK_API_TOKEN").unwrap_or_default();
    assert!(
        url == PUBLIC_DEMO_URL || !token.trim().is_empty(),
        "DXLINK_WS_URL is set to {url} but DXLINK_API_TOKEN is empty"
    );
    (url, token)
}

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

fn compact_config(types: &[EventType]) -> FeedAcceptConfig {
    let fields: BTreeMap<String, Vec<String>> = types
        .iter()
        .map(|t| {
            (
                t.as_str().to_owned(),
                t.fields().iter().map(|s| (*s).to_owned()).collect(),
            )
        })
        .collect();
    FeedAcceptConfig {
        accept_aggregation_period: Some(0.1),
        accept_data_format: Some(FeedDataFormat::Compact),
        accept_event_fields: Some(fields),
    }
}

fn connect_client() -> (DXLinkWebSocketClient, Arc<Mutex<Vec<DXLinkError>>>) {
    trace_the_wire();
    let (url, token) = endpoint();
    println!("--- connecting to {url}");
    let client = DXLinkWebSocketClient::new(ClientConfig::default());
    let errors = Arc::new(Mutex::new(Vec::new()));
    let errs_clone = Arc::clone(&errors);
    client.add_error_listener(Box::new(move |err| {
        errs_clone.lock().expect("errors lock").push(err.clone());
    }));
    if !token.is_empty() {
        client.set_auth_token(&token);
    }
    client.connect(&url);
    (client, errors)
}

fn plausible_price(value: Option<f64>, field: &str, symbol: &str) {
    let Some(v) = value else { return };
    if v.is_nan() {
        return;
    }
    assert!(
        v.is_finite() && v > 0.0 && v < 1_000_000.0,
        "{symbol}: implausible {field}={v}"
    );
}

fn plausible_size(value: Option<f64>, field: &str, symbol: &str) {
    let Some(v) = value else { return };
    if v.is_nan() {
        return;
    }
    assert!(
        v.is_finite() && v >= 0.0,
        "{symbol}: implausible {field}={v}"
    );
}

fn plausible_time(value: Option<i64>, field: &str, symbol: &str) {
    let Some(v) = value else { return };
    if v == 0 {
        return;
    }
    assert!(
        (1_000_000_000_000..4_102_444_800_000).contains(&v),
        "{symbol}: implausible {field}={v}"
    );
}

fn plausible_day_id(value: Option<i64>, field: &str, symbol: &str) {
    let Some(v) = value else { return };
    if v == 0 {
        return;
    }
    assert!(
        (10_000..40_000).contains(&v),
        "{symbol}: implausible {field}={v}"
    );
}

fn validate(event: &MarketEvent) -> &'static str {
    match event {
        MarketEvent::Quote(q) => {
            plausible_price(q.bid_price, "bidPrice", &q.event_symbol);
            plausible_price(q.ask_price, "askPrice", &q.event_symbol);
            plausible_size(q.bid_size, "bidSize", &q.event_symbol);
            plausible_size(q.ask_size, "askSize", &q.event_symbol);
            "Quote"
        }
        MarketEvent::Trade(t) => {
            plausible_price(t.price, "price", &t.event_symbol);
            plausible_size(t.size, "size", &t.event_symbol);
            plausible_size(t.day_volume, "dayVolume", &t.event_symbol);
            "Trade"
        }
        MarketEvent::Candle(c) => {
            plausible_time(c.time, "time", &c.event_symbol);
            plausible_price(c.open, "open", &c.event_symbol);
            plausible_price(c.high, "high", &c.event_symbol);
            plausible_price(c.low, "low", &c.event_symbol);
            plausible_price(c.close, "close", &c.event_symbol);
            if let (Some(h), Some(l)) = (c.high, c.low)
                && h.is_finite()
                && l.is_finite()
            {
                assert!(h >= l, "{}: high {h} < low {l}", c.event_symbol);
            }
            plausible_size(c.volume, "volume", &c.event_symbol);
            "Candle"
        }
        MarketEvent::Summary(s) => {
            plausible_time(s.event_time, "eventTime", &s.event_symbol);
            plausible_day_id(s.day_id, "dayId", &s.event_symbol);
            plausible_day_id(s.prev_day_id, "prevDayId", &s.event_symbol);
            "Summary"
        }
        MarketEvent::Profile(p) => {
            if let Some(desc) = &p.description {
                assert!(!desc.is_empty(), "{}: empty description", p.event_symbol);
            }
            "Profile"
        }
        MarketEvent::TimeAndSale(t) => {
            plausible_time(t.time, "time", &t.event_symbol);
            plausible_price(t.price, "price", &t.event_symbol);
            plausible_size(t.size, "size", &t.event_symbol);
            "TimeAndSale"
        }
        MarketEvent::TradeETH(t) => {
            plausible_time(t.time, "time", &t.event_symbol);
            plausible_price(t.price, "price", &t.event_symbol);
            plausible_day_id(t.day_id, "dayId", &t.event_symbol);
            "TradeETH"
        }
        MarketEvent::Underlying(u) => {
            plausible_size(u.call_volume, "callVolume", &u.event_symbol);
            plausible_size(u.put_volume, "putVolume", &u.event_symbol);
            "Underlying"
        }
        MarketEvent::Series(s) => {
            plausible_time(s.time, "time", &s.event_symbol);
            if s.event_flags.unwrap_or(0) == 0 {
                plausible_day_id(s.expiration, "expiration", &s.event_symbol);
            }
            "Series"
        }
        MarketEvent::Greeks(_) => "Greeks",
        MarketEvent::TheoPrice(_) => "TheoPrice",
        other => other.event_type().as_str(),
    }
}

#[tokio::test]
#[ignore = "needs network access to the dxFeed demo server"]
async fn real_server_delivers_well_formed_events() {
    let (client, errors) = connect_client();
    let feed = DXLinkFeed::new(&client, FeedContract::Auto, FeedOptions::default());
    feed.configure(compact_config(SMOKE_TYPES));
    let mut stream = feed.event_stream(StreamPolicy::Unbounded);

    let mut subs: Vec<FeedSubscription> = [
        "Quote",
        "Trade",
        "Summary",
        "Profile",
        "TimeAndSale",
        "Underlying",
        "TradeETH",
        "Series",
    ]
    .into_iter()
    .map(|t| FeedSubscription::new(t, EQUITY))
    .collect();
    subs.push(FeedSubscription::new("Quote", OTHER_EQUITY));
    subs.push(FeedSubscription::new("Trade", OTHER_EQUITY));
    subs.push(FeedSubscription::new("Candle", CANDLE));
    feed.add_subscriptions(subs);

    let mut seen = BTreeSet::new();
    let mut total = 0usize;
    let deadline = tokio::time::Instant::now() + COLLECT;
    while let Some(rem) = deadline.checked_duration_since(tokio::time::Instant::now()) {
        match timeout(rem, stream.next()).await {
            Ok(Some(batch)) => {
                for raw in &batch {
                    let ev = MarketEvent::try_from(raw).expect("decode demo event");
                    seen.insert(validate(&ev));
                    total += 1;
                }
                if seen.len() >= 4 && total >= 6 {
                    break;
                }
            }
            Ok(None) => panic!("stream closed mid-session"),
            Err(_) => break,
        }
    }

    println!("--- decoded {total} event(s): {seen:?}");
    assert!(total > 0, "no events arrived within {COLLECT:?}");
    assert!(
        errors.lock().expect("errors").is_empty(),
        "unexpected errors: {:?}",
        errors.lock().expect("errors")
    );
    client.disconnect();
}

#[tokio::test]
#[ignore = "needs network access to the dxFeed demo server"]
async fn real_server_replays_historical_candles() {
    let (client, errors) = connect_client();
    let feed = DXLinkFeed::new(&client, FeedContract::History, FeedOptions::default());
    feed.configure(compact_config(&[EventType::Candle]));
    let mut stream = feed.event_stream(StreamPolicy::Unbounded);

    let from_time = 1_700_000_000_000i64;
    feed.add_subscriptions([FeedSubscription::time_series("Candle", CANDLE, from_time)]);

    let mut bars = Vec::new();
    let deadline = tokio::time::Instant::now() + COLLECT;
    while bars.len() < 10 {
        let Some(rem) = deadline.checked_duration_since(tokio::time::Instant::now()) else {
            break;
        };
        match timeout(rem, stream.next()).await {
            Ok(Some(batch)) => {
                for raw in &batch {
                    let ev = MarketEvent::try_from(raw).expect("decode candle");
                    validate(&ev);
                    if let MarketEvent::Candle(c) = ev {
                        bars.push(c);
                    }
                }
            }
            Ok(None) => panic!("stream closed during history replay"),
            Err(_) => break,
        }
    }

    assert!(!bars.is_empty(), "no historical bars arrived for {CANDLE}");
    for bar in &bars {
        assert_eq!(bar.event_symbol, CANDLE);
    }
    assert!(errors.lock().expect("errors").is_empty());
    client.disconnect();
}

#[tokio::test]
#[ignore = "needs network access to the dxFeed demo server"]
async fn real_server_survives_idle_keepalive_cycle() {
    let (client, errors) = connect_client();
    let feed = DXLinkFeed::new(&client, FeedContract::Auto, FeedOptions::default());
    feed.configure(compact_config(&[EventType::Quote]));
    let mut stream = feed.event_stream(StreamPolicy::Unbounded);
    feed.add_subscriptions([FeedSubscription::new("Quote", EQUITY)]);

    let idle = Duration::from_secs(70);
    println!("--- sitting idle for {idle:?} across keepalive cycle");
    let deadline = tokio::time::Instant::now() + idle;
    while let Some(rem) = deadline.checked_duration_since(tokio::time::Instant::now()) {
        match timeout(rem, stream.next()).await {
            Ok(Some(batch)) => {
                for raw in &batch {
                    let ev = MarketEvent::try_from(raw).expect("decode quote");
                    validate(&ev);
                }
            }
            Ok(None) => panic!("session closed during idle keepalive cycle"),
            Err(_) => break,
        }
    }

    assert!(
        errors.lock().expect("errors").is_empty(),
        "errors during idle cycle: {:?}",
        errors.lock().expect("errors")
    );

    // Confirm the connection still accepts new subscriptions afterwards.
    feed.add_subscriptions([FeedSubscription::new("Quote", OTHER_EQUITY)]);
    let mut got_other = false;
    let deadline = tokio::time::Instant::now() + COLLECT;
    while let Some(rem) = deadline.checked_duration_since(tokio::time::Instant::now()) {
        match timeout(rem, stream.next()).await {
            Ok(Some(batch)) => {
                if batch.iter().any(|e| e.event_symbol() == Some(OTHER_EQUITY)) {
                    got_other = true;
                    break;
                }
            }
            Ok(None) | Err(_) => break,
        }
    }
    assert!(
        got_other,
        "expected Quote for {OTHER_EQUITY} after idle cycle"
    );
    client.disconnect();
}

#[tokio::test]
#[ignore = "needs network access to the dxFeed demo server"]
async fn real_server_three_feed_channels_stay_isolated() {
    let (client, errors) = connect_client();

    let quote_feed = DXLinkFeed::new(&client, FeedContract::Auto, FeedOptions::default());
    let trade_feed = DXLinkFeed::new(&client, FeedContract::Auto, FeedOptions::default());
    let candle_feed = DXLinkFeed::new(&client, FeedContract::History, FeedOptions::default());

    assert_ne!(quote_feed.id(), trade_feed.id());
    assert_ne!(trade_feed.id(), candle_feed.id());
    assert_eq!(quote_feed.id() % 2, 1);
    assert_eq!(trade_feed.id() % 2, 1);
    assert_eq!(candle_feed.id() % 2, 1);

    quote_feed.configure(compact_config(&[EventType::Quote]));
    trade_feed.configure(compact_config(&[EventType::Trade]));
    candle_feed.configure(compact_config(&[EventType::Candle]));

    let mut q_stream = quote_feed.event_stream(StreamPolicy::Unbounded);
    let mut t_stream = trade_feed.event_stream(StreamPolicy::Unbounded);
    let mut c_stream = candle_feed.event_stream(StreamPolicy::Unbounded);

    quote_feed.add_subscriptions([FeedSubscription::new("Quote", EQUITY)]);
    trade_feed.add_subscriptions([FeedSubscription::new("Trade", EQUITY)]);
    candle_feed.add_subscriptions([FeedSubscription::time_series(
        "Candle",
        CANDLE,
        1_700_000_000_000,
    )]);

    let mut q_count = 0usize;
    let mut t_count = 0usize;
    let mut c_count = 0usize;
    let deadline = tokio::time::Instant::now() + COLLECT;

    while q_count == 0 || t_count == 0 || c_count == 0 {
        let Some(rem) = deadline.checked_duration_since(tokio::time::Instant::now()) else {
            break;
        };
        tokio::select! {
            res = timeout(rem, q_stream.next()) => match res {
                Ok(Some(batch)) => {
                    for raw in &batch {
                        let ev = MarketEvent::try_from(raw).expect("decode Quote");
                        assert!(matches!(ev, MarketEvent::Quote(_)), "non-Quote on quote channel: {ev:?}");
                        validate(&ev);
                        q_count += 1;
                    }
                }
                _ => break,
            },
            res = timeout(rem, t_stream.next()) => match res {
                Ok(Some(batch)) => {
                    for raw in &batch {
                        let ev = MarketEvent::try_from(raw).expect("decode Trade");
                        assert!(matches!(ev, MarketEvent::Trade(_)), "non-Trade on trade channel: {ev:?}");
                        validate(&ev);
                        t_count += 1;
                    }
                }
                _ => break,
            },
            res = timeout(rem, c_stream.next()) => match res {
                Ok(Some(batch)) => {
                    for raw in &batch {
                        let ev = MarketEvent::try_from(raw).expect("decode Candle");
                        assert!(matches!(ev, MarketEvent::Candle(_)), "non-Candle on candle channel: {ev:?}");
                        validate(&ev);
                        c_count += 1;
                    }
                }
                _ => break,
            },
        }
    }

    println!("--- three channels: quotes={q_count}, trades={t_count}, candles={c_count}");
    assert!(q_count > 0, "quote channel received no events");
    assert!(t_count > 0, "trade channel received no events");
    assert!(c_count > 0, "candle channel received no events");
    assert!(errors.lock().expect("errors").is_empty());
    client.disconnect();
}
