use super::{
    FeedContract, FeedEvent, FeedSubscription, StreamPolicy,
    events::{Candle, EventDecodeError},
    tests::{DEFAULT_BATCH, data_msg, setup_feed},
};
use crate::core::ChannelState;
use futures_util::{FutureExt, StreamExt};
use serde_json::{Value, json};
use std::sync::{Arc, Mutex};

#[test]
fn full_rows_only_share_matching_names_and_keep_unknown_values() {
    let (_, feed, ch, _) = setup_feed(FeedContract::Auto, Default::default());
    ch.set_state(ChannelState::Opened);
    let mut stream = feed.event_stream(StreamPolicy::Unbounded);
    let rows = json!([
        {"eventType":"Quote","eventSymbol":"A","custom":null},
        {"eventType":"Trade","eventSymbol":"B","custom":{"new":[1,"NaN"]}},
        {"eventType":"Trade","eventSymbol":"C","price":"NaN"},
        {"eventType":"Trade","eventSymbol":"D","price":12},
        {"eventType":null,"eventSymbol":"E"},
        {}
    ]);
    ch.push_message(data_msg(rows.clone()));
    let received = stream.next().now_or_never().unwrap().unwrap();
    let expected: Vec<_> = rows
        .as_array()
        .unwrap()
        .iter()
        .map(|row| FeedEvent::from(row.as_object().unwrap().clone()))
        .collect();
    assert_eq!(received, expected);
    for (event, original) in received.iter().zip(expected.iter()) {
        assert!(event.iter().eq(original.iter()));
    }
}

#[test]
fn typed_duplicates_nulls_and_aliases_follow_lookup_and_validation_order() {
    let event = |data: Value| {
        FeedEvent::new(
            "Candle".into(),
            [
                "VWAP",
                "open",
                "eventSymbol",
                "vwap",
                "vwap",
                "open",
                "eventTime",
                "extra",
                "eventSymbol",
            ]
            .map(str::to_owned)
            .into(),
            data.as_array().unwrap().clone(),
        )
    };
    let candle = Candle::try_from(&event(json!([4, "NaN", "A", null, 8, 42, 1, {}, "B"]))).unwrap();
    assert_eq!(candle.event_symbol, "A");
    assert_eq!(candle.vwap, Some(4.));
    assert!(candle.open.unwrap().is_nan());
    let primary = Candle::try_from(&event(json!([false, null, "A", 5, 8, 42]))).unwrap();
    assert_eq!(primary.vwap, Some(5.));
    assert_eq!(primary.open, None);
    for (row, expected) in [
        (
            json!([false, "bad", "A", null, null, 42, "bad"]),
            "eventTime",
        ),
        (json!([false, 4, "A", null]), "VWAP"),
        (json!([4, 4, null, 2]), "eventSymbol"),
    ] {
        let error = Candle::try_from(&event(row)).unwrap_err();
        assert!(matches!(error, EventDecodeError::InvalidField { field, .. } if field == expected));
    }
}

#[test]
fn listeners_and_streams_observe_independent_backpressure_and_draining() {
    let (_, feed, ch, _) = setup_feed(FeedContract::Auto, Default::default());
    ch.set_state(ChannelState::Opened);
    let seen = Arc::new(Mutex::new(Vec::new()));
    let log = seen.clone();
    feed.add_event_listener(Box::new(move |batch| {
        log.lock().unwrap().push(batch[0].get_i64("n"))
    }));
    let mut slow = feed.event_stream(StreamPolicy::Bounded(1));
    let mut fast = feed.event_stream(StreamPolicy::Unbounded);
    for n in 1..=3 {
        ch.push_message(data_msg(json!([{"eventType":"Quote","n":n}])));
        let mut batch = fast.next().now_or_never().unwrap().unwrap();
        assert_eq!(batch.pop().unwrap().get_i64("n"), Some(n));
    }
    ch.set_state(ChannelState::Closed);
    assert_eq!(*seen.lock().unwrap(), vec![Some(1), Some(2), Some(3)]);
    assert_eq!(slow.dropped_batches(), 2);
    assert_eq!(fast.dropped_batches(), 0);
    assert_eq!(
        slow.next().now_or_never().unwrap().unwrap()[0].get_i64("n"),
        Some(3)
    );
    assert!(slow.next().now_or_never().unwrap().is_none());
}

#[test]
fn reset_replacement_and_reconnect_preserve_wire_order_and_optional_fields() {
    let (_, feed, ch, clock) = setup_feed(FeedContract::Auto, Default::default());
    ch.set_state(ChannelState::Opened);
    let first = FeedSubscription::time_series("Candle", "A", 1);
    let mut replacement = first.clone();
    replacement.from_time = Some(i64::MAX);
    let indexed = FeedSubscription::indexed("Order", "B", "NTV");
    let plain = FeedSubscription::new("Quote", "C");
    let both = FeedSubscription {
        from_time: Some(-1),
        symbol: "D".into(),
        ..indexed.clone()
    };
    let expected = vec![
        replacement.clone(),
        indexed.clone(),
        plain.clone(),
        both.clone(),
    ];
    feed.clear_subscriptions();
    feed.add_subscriptions([first, indexed, plain, both, replacement]);
    clock.advance(DEFAULT_BATCH);
    for _ in 0..2 {
        assert_eq!(feed.subscriptions(), expected);
        let sent = ch.take_sent_messages();
        let frame = sent
            .iter()
            .find(|m| m.message_type == "FEED_SUBSCRIPTION")
            .unwrap();
        assert_eq!(frame.payload["reset"], true);
        assert_eq!(
            serde_json::to_string(&frame.payload["add"]).unwrap(),
            serde_json::to_string(&serde_json::to_value(&expected).unwrap()).unwrap()
        );
        ch.set_state(ChannelState::Requested);
        ch.set_state(ChannelState::Opened);
    }
}
