use std::sync::atomic::{AtomicUsize, Ordering};

use dxlink_rs::{ChannelOptions, ChannelState, ConnectionState, ErrorType};
use serde_json::Map;

use super::*;

#[tokio::test]
#[ignore = "needs network access to the dxFeed demo server"]
async fn silent_connection_is_kept_alive() {
    /// Longer than the 60 s after which the server drops a client that sends nothing.
    const SILENCE: Duration = Duration::from_secs(75);

    let (client, errors) = connect_client();
    let (feed, mut stream) = open_feed(&client, FeedContract::Auto, full_config());
    let disconnects = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&disconnects);
    client.add_connection_state_change_listener(Box::new(move |_, prev| {
        if prev == ConnectionState::Connected {
            counter.fetch_add(1, Ordering::SeqCst);
        }
    }));

    // No subscriptions, so only keepalives cross the connection.
    tokio::time::sleep(SILENCE).await;
    assert_eq!(client.connection_state(), ConnectionState::Connected);
    assert_eq!(disconnects.load(Ordering::SeqCst), 0);

    feed.add_subscriptions([FeedSubscription::new("Quote", EQUITY)]);
    expect_event(&mut stream, EventType::Quote).await;
    assert_no_errors(&errors);
}

#[tokio::test]
#[ignore = "needs network access to the dxFeed demo server"]
async fn reconnect_restores_channels_and_subscriptions() {
    let (client, errors) = connect_client();
    let (feed, mut stream) = open_feed(&client, FeedContract::Auto, full_config());
    feed.add_subscriptions([FeedSubscription::new("Quote", EQUITY)]);
    expect_event(&mut stream, EventType::Quote).await;

    // Counts only events that arrive after the channel has opened a second time.
    let reopened = Arc::new(AtomicUsize::new(0));
    let opens = Arc::clone(&reopened);
    feed.add_state_change_listener(Box::new(move |state, _| {
        if state == ChannelState::Opened {
            opens.fetch_add(1, Ordering::SeqCst);
        }
    }));
    let replayed = Arc::new(AtomicUsize::new(0));
    let (opens, count) = (Arc::clone(&reopened), Arc::clone(&replayed));
    feed.add_event_listener(Box::new(move |batch| {
        if opens.load(Ordering::SeqCst) > 0 {
            count.fetch_add(batch.len(), Ordering::SeqCst);
        }
    }));

    client.reconnect();
    let deadline = Instant::now() + RESPONSE_LIMIT;
    while replayed.load(Ordering::SeqCst) == 0 && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(reopened.load(Ordering::SeqCst), 1, "channel did not reopen");
    assert!(
        replayed.load(Ordering::SeqCst) > 0,
        "no events after reconnect"
    );
    assert_eq!(client.connection_state(), ConnectionState::Connected);
    assert_no_errors(&errors);
}

#[tokio::test]
#[ignore = "needs network access to the dxFeed demo server"]
async fn channels_stay_isolated() {
    let (client, errors) = connect_client();
    let mut feeds = Vec::new();
    for (contract, event_type, subscription) in [
        (
            FeedContract::Auto,
            EventType::Quote,
            FeedSubscription::new("Quote", EQUITY),
        ),
        (
            FeedContract::Auto,
            EventType::Trade,
            FeedSubscription::new("Trade", EQUITY),
        ),
        (
            FeedContract::History,
            EventType::Candle,
            FeedSubscription::time_series("Candle", "AAPL{=5m}", history_start()),
        ),
    ] {
        let (feed, stream) = open_feed(&client, contract, compact_config(&[event_type]));
        feed.add_subscriptions([subscription]);
        feeds.push((feed, stream, event_type));
    }
    for (feed, stream, event_type) in &mut feeds {
        let events = collect_until(stream, |_| true).await;
        println!("--- channel {}: {} {event_type:?}", feed.id(), events.len());
        assert!(!events.is_empty(), "no {event_type:?}");
        assert!(events.iter().all(|e| e.event_type() == *event_type));
    }
    assert_no_errors(&errors);
}

#[tokio::test]
#[ignore = "needs network access to the dxFeed demo server"]
async fn unsupported_service_closes_only_its_own_channel() {
    let (client, errors) = connect_client();
    let channel = client.prepare_channel("NO_SUCH_SERVICE", Map::new(), ChannelOptions::default());
    let rejections = Errors::default();
    let sink = Arc::clone(&rejections);
    channel.add_error_listener(Box::new(move |err| {
        sink.lock().unwrap().push(err.clone());
    }));
    channel.open();

    let (feed, mut stream) = open_feed(&client, FeedContract::Auto, full_config());
    feed.add_subscriptions([FeedSubscription::new("Quote", EQUITY)]);
    expect_event(&mut stream, EventType::Quote).await;

    assert_eq!(channel.state(), ChannelState::Closed);
    let rejections = rejections.lock().unwrap();
    println!("--- {rejections:?}");
    let rejection = rejections.first().expect("no rejection");
    assert_eq!(rejection.error_type, ErrorType::BadAction);
    assert_no_errors(&errors);
}
