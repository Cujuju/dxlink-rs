//! Client lifecycle integration tests over a real localhost WebSocket:
//! reconnect replay, rejected token not retried, and drop teardown.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use dxlink_rs::feed::events::{EventType, MarketEvent};
use dxlink_rs::{
    ClientConfig, DXLinkClient, DXLinkError, DXLinkFeed, DXLinkWebSocketClient, ErrorType,
    FeedAcceptConfig, FeedContract, FeedDataFormat, FeedOptions, FeedSubscription, StreamPolicy,
};
use futures_util::StreamExt;
use tokio::sync::Notify;

use crate::mock_server::{Behaviour, MockServer};
use crate::server::{Auth, Options};

const WAIT: Duration = Duration::from_secs(5);

fn quote_config() -> FeedAcceptConfig {
    let mut fields = BTreeMap::new();
    fields.insert(
        "Quote".to_owned(),
        EventType::Quote
            .fields()
            .iter()
            .map(|s| (*s).to_owned())
            .collect(),
    );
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

#[tokio::test]
async fn reconnect_replays_channel_setup_and_subscriptions() {
    let server = MockServer::start(Behaviour::DropFirstSession).await;
    let config = ClientConfig {
        max_reconnect_delay: Duration::from_millis(50),
        ..ClientConfig::default()
    };
    let client = DXLinkWebSocketClient::new(config);
    client.set_auth_token("test-token");
    client.connect(&server.url());

    let feed = DXLinkFeed::new(&client, FeedContract::Auto, fast_feed_options());
    feed.configure(quote_config());
    let mut stream = feed.event_stream(StreamPolicy::Unbounded);

    feed.add_subscriptions([
        FeedSubscription::new("Quote", "AAPL"),
        FeedSubscription::new("Quote", "MSFT"),
    ]);

    // First session delivers 2 quotes, then drops; reconnect replays both and delivers 2 more.
    let mut received = Vec::new();
    let deadline = tokio::time::Instant::now() + WAIT;
    while received.len() < 4 {
        let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
        assert!(
            !rem.is_zero(),
            "timed out waiting for replayed events; got {}",
            received.len()
        );
        match tokio::time::timeout(rem, stream.next()).await {
            Ok(Some(batch)) => {
                for ev in &batch {
                    received.push(MarketEvent::try_from(ev).expect("decode"));
                }
            }
            Ok(None) => panic!("stream closed unexpectedly"),
            Err(_) => panic!(
                "timed out waiting for replayed events; got {}",
                received.len()
            ),
        }
    }

    let msgs = server.received();
    let setups = msgs.iter().filter(|m| m["type"] == "SETUP").count();
    let feed_setups = msgs.iter().filter(|m| m["type"] == "FEED_SETUP").count();
    let sub_frames: Vec<_> = msgs
        .iter()
        .filter(|m| m["type"] == "FEED_SUBSCRIPTION" && m.get("add").is_some())
        .collect();
    assert_eq!(setups, 2, "reconnect must redo SETUP");
    assert_eq!(feed_setups, 2, "reconnect must resend FEED_SETUP");
    assert_eq!(
        sub_frames.len(),
        2,
        "reconnect must replay FEED_SUBSCRIPTION"
    );
    assert_eq!(
        sub_frames[1]["reset"], true,
        "replay frame must set reset: true"
    );

    client.disconnect();
}

#[tokio::test]
async fn rejected_token_is_not_retried() {
    let server = MockServer::with_options(Options {
        auth: Auth::Reject,
        ..Options::default()
    })
    .await;
    let config = ClientConfig {
        max_reconnect_delay: Duration::from_millis(50),
        max_reconnect_attempts: Some(5),
        ..ClientConfig::default()
    };
    let client = DXLinkWebSocketClient::new(config);

    let errors: Arc<Mutex<Vec<DXLinkError>>> = Arc::new(Mutex::new(Vec::new()));
    let final_err = Arc::new(Notify::new());
    let errors_clone = Arc::clone(&errors);
    let final_clone = Arc::clone(&final_err);
    client.add_error_listener(Box::new(move |err| {
        errors_clone.lock().expect("lock").push(err.clone());
        if err.is_final {
            final_clone.notify_one();
        }
    }));

    client.set_auth_token("bad-token");
    client.connect(&server.url());

    tokio::time::timeout(WAIT, final_err.notified())
        .await
        .expect("expected a final Unauthorized error");

    // Wait briefly to ensure no reconnect attempt fires after the final error.
    tokio::time::sleep(Duration::from_millis(200)).await;

    let auth_count = server
        .received()
        .iter()
        .filter(|m| m["type"] == "AUTH")
        .count();
    assert_eq!(auth_count, 1, "rejected token must not be retried");

    let recorded = errors.lock().expect("lock");
    assert!(
        recorded
            .iter()
            .any(|e| e.is_final && e.error_type == ErrorType::Unauthorized),
        "expected final Unauthorized error, got {recorded:?}"
    );
}

#[tokio::test]
async fn dropping_client_and_feed_ends_session() {
    let server = MockServer::start(Behaviour::Normal).await;
    let client = DXLinkWebSocketClient::new(ClientConfig::default());
    client.set_auth_token("test-token");
    client.connect(&server.url());

    let feed = DXLinkFeed::new(&client, FeedContract::Auto, fast_feed_options());
    feed.configure(quote_config());
    let mut stream = feed.event_stream(StreamPolicy::Unbounded);
    feed.add_subscriptions([FeedSubscription::new("Quote", "AAPL")]);

    // Confirm the session is live.
    let first = tokio::time::timeout(WAIT, stream.next())
        .await
        .expect("timed out waiting for first event")
        .expect("stream closed early");
    assert_eq!(first.len(), 1);
    assert_eq!(server.active_connections(), 1);

    // Dropping the feed and stream closes the channel; dropping the client closes the socket.
    drop(stream);
    drop(feed);
    drop(client);

    server.wait_no_connections().await;
}
