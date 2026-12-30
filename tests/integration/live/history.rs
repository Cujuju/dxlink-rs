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

    let flags = |e: &MarketEvent| match e {
        MarketEvent::Candle(c) => c.event_flags.unwrap_or(0),
        other => panic!("unexpected {other:?}"),
    };
    let ends = |e: &MarketEvent| flags(e) & (SNAPSHOT_END | SNAPSHOT_SNIP) != 0;
    let events = collect_until(&mut stream, ends).await;
    let begins: Vec<usize> = (0..events.len())
        .filter(|&i| flags(&events[i]) & SNAPSHOT_BEGIN != 0)
        .collect();
    let mut seen = HashSet::new();
    let repeats: Vec<usize> = (0..events.len())
        .filter(|&i| matches!(&events[i], MarketEvent::Candle(c) if !seen.insert(c.index)))
        .collect();
    println!(
        "--- {} candles, snapshot begins at {begins:?}, {} repeated from {:?}",
        events.len(),
        repeats.len(),
        repeats.first()
    );
    assert!(events.iter().any(ends), "snapshot never ended");
    assert_eq!(begins, [0], "snapshot restarted");
    assert!(repeats.is_empty(), "candles delivered twice");
    for event in &events {
        let MarketEvent::Candle(candle) = event else {
            unreachable!("flags() rejects other types");
        };
        assert_eq!(candle.event_symbol, CANDLES);
        assert!(candle.time.unwrap() > start - CANDLE_PERIOD_MS);
    }
    assert_server_knows_our_fields(&feed, &[EventType::Candle]);
    assert_no_errors(&errors);
}

#[tokio::test]
#[ignore = "needs network access to the dxFeed demo server"]
async fn every_time_series_type_has_history() {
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
        println!("--- {event_type:?} history for {symbol}");
        assert_server_knows_our_fields(&feed, &[event_type]);
        assert_no_errors(&feed_errors);
    }
    assert_no_errors(&errors);
}
