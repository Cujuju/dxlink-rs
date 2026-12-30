use std::collections::HashSet;

use dxlink_rs::feed::events::event_flags::{SNAPSHOT_BEGIN, SNAPSHOT_END, SNAPSHOT_SNIP};

use super::feed::assert_server_knows_our_fields;
use super::*;

const CANDLES: &str = "AAPL{=5m}";
const CANDLE_PERIOD_MS: i64 = 5 * 60 * 1000;

#[tokio::test]
#[ignore = "needs network access to the dxFeed demo server"]
async fn candle_history_arrives_as_one_complete_snapshot() {
    let (client, errors) = connect_client();
    let config = compact_config(&[EventType::Candle]);
    let (feed, mut stream) = open_feed(&client, FeedContract::History, config);
    let start = history_start();
    feed.add_subscriptions([FeedSubscription::time_series("Candle", CANDLES, start)]);

    let candle = |e: &MarketEvent| match e {
        MarketEvent::Candle(c) => c.clone(),
        other => panic!("unexpected {other:?}"),
    };
    let flags = |e: &MarketEvent| candle(e).event_flags.unwrap_or(0);
    let ends = |e: &MarketEvent| flags(e) & (SNAPSHOT_END | SNAPSHOT_SNIP) != 0;
    let events = collect_until(&mut stream, ends).await;
    let begins: Vec<usize> = (0..events.len())
        .filter(|&i| flags(&events[i]) & SNAPSHOT_BEGIN != 0)
        .collect();
    let candles: Vec<_> = events.iter().map(candle).collect();
    let mut seen = HashSet::new();
    let repeats: Vec<(usize, Option<i64>)> = (0..candles.len())
        .filter(|&i| !seen.insert(candles[i].index))
        .map(|i| (i, candles[i].time))
        .collect();
    println!(
        "--- {} candles, snapshot begins at {begins:?}, repeats (position, time) {repeats:?}",
        candles.len()
    );
    let all_flags = events.iter().fold(0, |all, e| all | flags(e));
    assert_eq!(all_flags & SNAPSHOT_SNIP, 0, "snapshot truncated");
    assert_ne!(all_flags & SNAPSHOT_END, 0, "snapshot never ended");
    assert_eq!(begins, [0], "snapshot restarted");
    // Snapshots run newest first. Live updates can repeat the newest candle, never an older one.
    let newest = candles[0].time;
    assert!(
        repeats.iter().all(|(_, time)| *time >= newest),
        "completed candles delivered twice"
    );
    for candle in &candles {
        assert_eq!(candle.event_symbol, CANDLES);
        assert!(candle.time.unwrap() > start - CANDLE_PERIOD_MS);
    }
    assert_server_knows_our_fields(&feed, &[EventType::Candle]);
    assert_no_errors(&errors);
}

#[tokio::test]
#[ignore = "needs network access to the dxFeed demo server"]
async fn every_time_series_type_arrives_on_a_history_channel() {
    // The demo sends only recent values for these types, so this cannot check how far back they go.
    let (client, errors) = connect_client();
    let option = listed_option(&client).await;
    for (event_type, symbol) in [
        (EventType::TimeAndSale, EQUITY),
        (EventType::Underlying, EQUITY),
        (EventType::Series, EQUITY),
        (EventType::Greeks, option.as_str()),
        (EventType::TheoPrice, option.as_str()),
    ] {
        let config = compact_config(&[event_type]);
        let (feed, mut stream) = open_feed(&client, FeedContract::History, config);
        let feed_errors = channel_errors(&feed);
        feed.add_subscriptions([FeedSubscription::time_series(
            event_type.as_str(),
            symbol,
            history_start(),
        )]);
        expect_event(&mut stream, event_type).await;
        println!("--- {event_type:?} on a history channel for {symbol}");
        assert_server_knows_our_fields(&feed, &[event_type]);
        assert_no_errors(&feed_errors);
    }
    assert_no_errors(&errors);
}
