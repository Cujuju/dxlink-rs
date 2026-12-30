//! Public-API session tests over a real localhost WebSocket: typed events,
//! control-frame resilience, independent feed channels, backpressure, history
//! bursts, and panicking listeners.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use dxlink_rs::feed::events::event_flags::{SNAPSHOT_BEGIN, SNAPSHOT_END};
use dxlink_rs::feed::events::{EventType, MarketEvent};
use dxlink_rs::{
    ClientConfig, DXLinkClient, DXLinkFeed, DXLinkWebSocketClient, FeedAcceptConfig, FeedContract,
    FeedDataFormat, FeedOptions, FeedSubscription, StreamPolicy,
};
use futures_util::StreamExt;

use crate::mock_server::{Behaviour, HISTORY_BURST_BARS, MULTI_BATCH_COUNT, MockServer, expected};

const WAIT: Duration = Duration::from_secs(5);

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

fn fast_feed_options() -> FeedOptions {
    FeedOptions {
        batch_subscriptions_time: Duration::from_millis(10),
        ..FeedOptions::default()
    }
}

async fn collect_typed(stream: &mut dxlink_rs::FeedEventStream, wanted: usize) -> Vec<MarketEvent> {
    let mut out = Vec::new();
    let deadline = tokio::time::Instant::now() + WAIT;
    while out.len() < wanted {
        let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
        if rem.is_zero() {
            break;
        }
        match tokio::time::timeout(rem, stream.next()).await {
            Ok(Some(batch)) => {
                for ev in &batch {
                    out.push(MarketEvent::try_from(ev).expect("decode MarketEvent"));
                }
            }
            Ok(None) | Err(_) => break,
        }
    }
    out
}

async fn run_full_session(behaviour: Behaviour) {
    let server = MockServer::start(behaviour).await;
    let client = DXLinkWebSocketClient::new(ClientConfig::default());
    client.set_auth_token("test-token");
    client.connect(&server.url());

    let feed = DXLinkFeed::new(&client, FeedContract::Auto, fast_feed_options());
    feed.configure(compact_config(&[
        EventType::Quote,
        EventType::Trade,
        EventType::Candle,
        EventType::Summary,
        EventType::Profile,
    ]));

    let mut stream = feed.event_stream(StreamPolicy::Unbounded);
    let listener_count = Arc::new(AtomicUsize::new(0));
    let count_clone = Arc::clone(&listener_count);
    feed.add_event_listener(Box::new(move |batch| {
        count_clone.fetch_add(batch.len(), Ordering::SeqCst);
    }));

    feed.add_subscriptions([
        FeedSubscription::new("Quote", "AAPL"),
        FeedSubscription::new("Trade", "AAPL"),
        FeedSubscription::time_series("Candle", "AAPL{=5m}", expected::TIME),
        FeedSubscription::new("Summary", "AAPL"),
        FeedSubscription::new("Profile", "AAPL"),
    ]);

    let events = collect_typed(&mut stream, 5).await;
    assert_eq!(events.len(), 5, "expected 5 typed events, got {events:?}");
    assert_eq!(listener_count.load(Ordering::SeqCst), 5);

    for event in &events {
        match event {
            MarketEvent::Quote(q) => {
                assert_eq!(q.event_symbol, "AAPL");
                assert_eq!(q.bid_price, Some(expected::BID_PRICE));
                assert_eq!(q.ask_price, Some(expected::ASK_PRICE));
                assert_eq!(q.bid_size, Some(expected::BID_SIZE));
                assert_eq!(q.ask_size, Some(expected::ASK_SIZE));
            }
            MarketEvent::Trade(t) => {
                assert_eq!(t.event_symbol, "AAPL");
                assert_eq!(t.price, Some(expected::PRICE));
                assert_eq!(t.size, Some(expected::SIZE));
                assert_eq!(t.day_volume, Some(expected::DAY_VOLUME));
            }
            MarketEvent::Candle(c) => {
                assert_eq!(c.event_symbol, "AAPL{=5m}");
                assert_eq!(c.open, Some(expected::OPEN));
                assert_eq!(c.high, Some(expected::HIGH));
                assert_eq!(c.low, Some(expected::LOW));
                assert_eq!(c.close, Some(expected::CLOSE));
                assert_eq!(c.volume, Some(expected::VOLUME));
                assert_eq!(c.vwap, Some(expected::VWAP));
            }
            MarketEvent::Summary(s) => {
                assert_eq!(s.event_symbol, "AAPL");
                assert_eq!(s.day_id, Some(expected::DAY_ID));
                assert_eq!(s.day_close_price, Some(expected::DAY_CLOSE_PRICE));
            }
            MarketEvent::Profile(p) => {
                assert_eq!(p.event_symbol, "AAPL");
                assert_eq!(p.description.as_deref(), Some(expected::DESCRIPTION));
            }
            other => panic!("unexpected event: {other:?}"),
        }
    }

    client.disconnect();
}

#[tokio::test]
async fn full_session_delivers_typed_events() {
    run_full_session(Behaviour::Normal).await;
}

#[tokio::test]
async fn full_session_survives_interleaved_control_frames() {
    run_full_session(Behaviour::ControlFrames).await;
}

#[tokio::test]
async fn two_feed_channels_keep_same_symbol_independent() {
    let server = MockServer::start(Behaviour::Normal).await;
    let client = DXLinkWebSocketClient::new(ClientConfig::default());
    client.set_auth_token("test-token");
    client.connect(&server.url());

    let feed_a = DXLinkFeed::new(&client, FeedContract::Auto, fast_feed_options());
    let feed_b = DXLinkFeed::new(&client, FeedContract::Auto, fast_feed_options());
    assert_ne!(feed_a.id(), feed_b.id());

    feed_a.configure(compact_config(&[EventType::Quote]));
    feed_b.configure(compact_config(&[EventType::Quote]));

    let mut stream_a = feed_a.event_stream(StreamPolicy::Unbounded);
    let mut stream_b = feed_b.event_stream(StreamPolicy::Unbounded);

    feed_a.add_subscriptions([FeedSubscription::new("Quote", "AAPL")]);
    feed_b.add_subscriptions([FeedSubscription::new("Quote", "AAPL")]);

    let ev_a = collect_typed(&mut stream_a, 1).await;
    let ev_b = collect_typed(&mut stream_b, 1).await;
    assert_eq!(ev_a.len(), 1);
    assert_eq!(ev_b.len(), 1);

    // Clearing and closing channel A must leave channel B's subscriptions intact.
    feed_a.clear_subscriptions();
    assert!(feed_a.subscriptions().is_empty());
    assert_eq!(feed_b.subscriptions().len(), 1);

    feed_a.close();
    assert_eq!(feed_b.subscriptions().len(), 1);

    // Channel B continues to work after A closes.
    feed_b.add_subscriptions([FeedSubscription::new("Quote", "MSFT")]);
    let more_b = collect_typed(&mut stream_b, 1).await;
    assert_eq!(more_b.len(), 1);
    assert_eq!(more_b[0].event_symbol(), "MSFT");

    client.disconnect();
}

#[tokio::test]
async fn slow_bounded_stream_counts_its_drops() {
    const CAP: usize = 4;
    let server = MockServer::start(Behaviour::MultiBatch).await;
    let client = DXLinkWebSocketClient::new(ClientConfig::default());
    client.set_auth_token("test-token");
    client.connect(&server.url());

    let feed = DXLinkFeed::new(&client, FeedContract::Auto, fast_feed_options());
    feed.configure(compact_config(&[EventType::Quote]));

    let mut stream = feed.event_stream(StreamPolicy::Bounded(CAP));
    let seen = Arc::new(AtomicUsize::new(0));
    let seen_clone = Arc::clone(&seen);
    feed.add_event_listener(Box::new(move |_| {
        seen_clone.fetch_add(1, Ordering::SeqCst);
    }));

    feed.add_subscriptions([FeedSubscription::new("Quote", "AAPL")]);

    // Wait until all batches have been pushed while the stream is still unread.
    let deadline = tokio::time::Instant::now() + WAIT;
    while seen.load(Ordering::SeqCst) < MULTI_BATCH_COUNT {
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for batches"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    let expected_drops = (MULTI_BATCH_COUNT - CAP) as u64;
    assert_eq!(stream.dropped_batches(), expected_drops);

    let received = collect_typed(&mut stream, CAP).await;
    assert_eq!(received.len(), CAP);

    // Bounded stream drops oldest and keeps newest batches.
    let first_bid = match &received[0] {
        MarketEvent::Quote(q) => q.bid_price,
        other => panic!("expected Quote, got {other:?}"),
    };
    assert_eq!(first_bid, Some(100.0 + expected_drops as f64));

    client.disconnect();
}

#[tokio::test]
async fn history_burst_is_delivered_whole() {
    let server = MockServer::start(Behaviour::HistoryBurst).await;
    let client = DXLinkWebSocketClient::new(ClientConfig::default());
    client.set_auth_token("test-token");
    client.connect(&server.url());

    let feed = DXLinkFeed::new(&client, FeedContract::History, fast_feed_options());
    feed.configure(compact_config(&[EventType::Candle]));
    let mut stream = feed.event_stream(StreamPolicy::Unbounded);

    feed.add_subscriptions([FeedSubscription::time_series(
        "Candle",
        "AAPL{=5m}",
        expected::TIME,
    )]);

    let events = collect_typed(&mut stream, HISTORY_BURST_BARS).await;
    assert_eq!(events.len(), HISTORY_BURST_BARS);
    assert_eq!(stream.dropped_batches(), 0);

    let first = match events.first().expect("first bar") {
        MarketEvent::Candle(c) => c,
        other => panic!("expected Candle, got {other:?}"),
    };
    let last = match events.last().expect("last bar") {
        MarketEvent::Candle(c) => c,
        other => panic!("expected Candle, got {other:?}"),
    };
    assert_eq!(first.event_flags, Some(SNAPSHOT_BEGIN));
    assert_eq!(last.event_flags, Some(SNAPSHOT_END));
    assert!(
        first.time > last.time,
        "newest-first order must be preserved"
    );

    client.disconnect();
}

#[tokio::test]
async fn panicking_listener_does_not_kill_the_session() {
    let server = MockServer::start(Behaviour::Normal).await;
    let client = DXLinkWebSocketClient::new(ClientConfig::default());
    client.set_auth_token("test-token");
    client.connect(&server.url());

    let feed = DXLinkFeed::new(&client, FeedContract::Auto, fast_feed_options());
    feed.configure(compact_config(&[EventType::Quote]));

    feed.add_event_listener(Box::new(|_| panic!("listener blew up")));

    let surviving = Arc::new(Mutex::new(Vec::new()));
    let surviving_clone = Arc::clone(&surviving);
    feed.add_event_listener(Box::new(move |batch| {
        surviving_clone.lock().expect("lock").extend(
            batch
                .iter()
                .filter_map(|e| e.event_symbol().map(str::to_owned)),
        );
    }));
    let mut stream = feed.event_stream(StreamPolicy::Unbounded);

    feed.add_subscriptions([FeedSubscription::new("Quote", "AAPL")]);

    let events = collect_typed(&mut stream, 1).await;
    assert_eq!(events.len(), 1);
    assert_eq!(*surviving.lock().expect("lock"), vec!["AAPL".to_owned()]);

    // Session remains usable for subsequent subscriptions.
    feed.add_subscriptions([FeedSubscription::new("Quote", "MSFT")]);
    let more = collect_typed(&mut stream, 1).await;
    assert_eq!(more.len(), 1);
    assert_eq!(more[0].event_symbol(), "MSFT");

    client.disconnect();
}
