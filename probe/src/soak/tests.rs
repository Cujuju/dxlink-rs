use super::*;

fn bar(index: i64, flags: i64) -> Candle {
    Candle {
        index: Some(index),
        time: Some(index),
        event_flags: Some(flags),
        ..Candle::default()
    }
}

#[test]
fn only_repeated_older_bars_are_suspicious() {
    let mut stats = Stats::default();
    stats.candle(bar(2, SNAPSHOT_BEGIN)).unwrap();
    stats.candle(bar(1, SNAPSHOT_END)).unwrap();
    stats.candle(bar(2, 0)).unwrap();
    stats.candle(bar(3, 0)).unwrap();
    stats.candle(bar(3, 0)).unwrap();
    assert_eq!(stats.repeated_candles, 0);
    stats.candle(bar(2, 0)).unwrap();
    assert_eq!(stats.repeated_candles, 1);
}

#[test]
fn transaction_restores_bars_and_excludes_the_end_marker() {
    let mut stats = Stats::default();
    stats.candle(bar(3, SNAPSHOT_BEGIN)).unwrap();
    stats.candle(bar(2, 0)).unwrap();
    stats.candle(bar(2, REMOVE | TX_PENDING)).unwrap();
    stats.candle(bar(2, TX_PENDING)).unwrap();
    stats.candle(bar(1, REMOVE | SNAPSHOT_END)).unwrap();
    assert_eq!(stats.snapshot_sizes, [2]);
    assert_eq!(stats.removals, 1);
    assert_eq!(stats.repeated_candles, 0);
    stats.candle(bar(2, 0)).unwrap();
    assert_eq!(stats.repeated_candles, 1);
}

#[test]
fn pending_snapshot_end_waits_for_the_transaction() {
    let mut stats = Stats::default();
    stats.candle(bar(3, SNAPSHOT_BEGIN)).unwrap();
    stats.candle(bar(2, SNAPSHOT_END | TX_PENDING)).unwrap();
    assert!(!stats.history.complete);
    stats.candle(bar(1, 0)).unwrap();
    assert_eq!(stats.snapshot_sizes, [3]);
}

#[test]
fn gaps_compare_replayed_indexes_without_assuming_market_hours() {
    let mut stats = Stats::default();
    stats.candle(bar(100, SNAPSHOT_BEGIN)).unwrap();
    stats.candle(bar(1, SNAPSHOT_END)).unwrap();
    stats.reconnect(Duration::from_secs(1));
    stats
        .candle(bar(100, SNAPSHOT_BEGIN | SNAPSHOT_END))
        .unwrap();
    assert_eq!(stats.missing, 1);
    assert_eq!(stats.repeated_snapshots, 0);
    assert_eq!(stats.repeated_candles, 0);
}

#[test]
fn malformed_and_restarted_snapshots_are_detected() {
    let mut stats = Stats::default();
    assert!(stats.candle(bar(1, SNAPSHOT_END)).is_err());
    stats.candle(bar(2, SNAPSHOT_BEGIN)).unwrap();
    stats.candle(bar(2, SNAPSHOT_BEGIN)).unwrap();
    assert_eq!(stats.repeated_snapshots, 1);
    assert!(stats.candle(bar(1, SNAPSHOT_SNIP)).is_err());
    assert!(!stats.ready());
}

#[test]
fn gaps_include_both_boundaries_and_repeat_counts_are_per_type() {
    let mut stats = Stats::default();
    for (secs, kind) in [(1, "Quote"), (3, "Trade"), (6, "Quote")] {
        let event = FeedEvent::from(
            json!({"eventType":kind,"eventSymbol":"AAPL"})
                .as_object()
                .unwrap()
                .clone(),
        );
        stats.event(&event, Duration::from_secs(secs)).unwrap();
    }
    let report = stats.finish(Duration::from_secs(10), 0);
    assert_eq!(report["ok"], false);
    assert_eq!(
        report["maxGapMs"],
        json!({"Quote":5000,"Trade":7000,"Candle":10000})
    );
    assert_eq!(report["repeatedEvents"]["Quote"], 1);
}
