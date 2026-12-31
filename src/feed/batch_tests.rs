use super::{
    FeedContract, FeedEvent, FeedSubscription, StreamPolicy,
    events::{Candle, EventDecodeError, EventType, MarketEvent},
    tests::{DEFAULT_BATCH, config_msg, data_msg, setup_feed},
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

#[test]
fn compact_rows_retain_their_layout_across_reconfiguration_and_close() {
    let (_, feed, ch, _) = setup_feed(FeedContract::History, Default::default());
    ch.set_state(ChannelState::Opened);
    let mut first = feed.event_stream(StreamPolicy::Bounded(2));
    let mut second = feed.event_stream(StreamPolicy::Bounded(1));
    let names = [
        "VWAP",
        "open",
        "eventSymbol",
        "vwap",
        "open",
        "extra",
        "eventTime",
    ];
    ch.push_message(config_msg(json!({
        "dataFormat": "COMPACT", "eventFields": {"Candle": names}
    })));
    ch.push_message(data_msg(json!(["Candle", [
        4, "NaN", "A", null, 1, {"key":[null,2]}, 3,
        false, null, "B", 5, 2, {}, 4,
        false, "bad", "C", null, 3, {}, false,
        false, 1, "D", null, 4, {}, 6
    ]])));
    let held = second.next().now_or_never().unwrap().unwrap();
    assert!(Candle::try_from(&held[0]).unwrap().open.unwrap().is_nan());
    ch.set_state(ChannelState::Requested);
    ch.set_state(ChannelState::Opened);
    ch.push_message(config_msg(json!({
        "eventFields": {"Candle": ["vwap", "eventSymbol", "open"]}
    })));
    ch.push_message(data_msg(json!(["Candle", [8, "E", 9]])));
    ch.set_state(ChannelState::Closed);

    let original = first.next().now_or_never().unwrap().unwrap();
    assert_eq!(original, held);
    let changed = first.next().now_or_never().unwrap().unwrap();
    assert_eq!(second.next().now_or_never().unwrap().unwrap(), changed);
    let candle = Candle::try_from(&changed[0]).unwrap();
    assert_eq!((candle.vwap, candle.open), (Some(8.), Some(9.)));
    let plain = FeedEvent::new(
        "Candle".into(),
        names.map(str::to_owned).into(),
        json!([4, "NaN", "A", null, 1, {"key":[null,2]}, 3])
            .as_array()
            .unwrap()
            .clone(),
    );
    assert_eq!(held[0], plain);
    assert_eq!(format!("{:#?}", held[0]), format!("{plain:#?}"));
    assert!(held[0].iter().eq(plain.iter()));
    assert_eq!(held[0].get("extra"), plain.get("extra"));
    assert_eq!(Candle::try_from(&held[0]).unwrap().vwap, Some(4.));
    let b = Candle::try_from(&held[1]).unwrap();
    assert_eq!((b.vwap, b.open), (Some(5.), None));
    for (row, expected) in [(&held[2], "eventTime"), (&held[3], "VWAP")] {
        let err = Candle::try_from(row).unwrap_err();
        assert!(matches!(err, EventDecodeError::InvalidField { field, .. } if field == expected));
    }
}

#[test]
fn compact_and_plain_decoders_agree_for_every_reordered_schema() {
    let (_, feed, ch, _) = setup_feed(FeedContract::Auto, Default::default());
    ch.set_state(ChannelState::Opened);
    let mut stream = feed.event_stream(StreamPolicy::Unbounded);
    for kind in EventType::ALL {
        let ty = kind.as_str();
        let mut names = kind.fields().to_vec();
        names.reverse();
        names.push("unknown");
        ch.push_message(config_msg(json!({
            "dataFormat":"COMPACT", "eventFields":{(ty):names}
        })));
        let columns: Arc<[String]> = names.iter().map(|s| s.to_string()).collect();
        // Change one field per row, so a misplaced column changes a value or error.
        for i in 0..names.len() {
            let mut row = vec![Value::Null; names.len()];
            row[names.iter().position(|&n| n == "eventSymbol").unwrap()] = json!("A");
            row[i] = json!(i);
            let plain = FeedEvent::new(ty.into(), columns.clone(), row.clone());
            ch.push_message(data_msg(json!([ty, row])));
            let batch = stream.next().now_or_never().unwrap().unwrap();
            assert_eq!(
                MarketEvent::try_from(&batch[0]),
                MarketEvent::try_from(&plain),
                "{ty} {}",
                names[i]
            );
        }
    }
}

#[test]
fn compact_shared_strings_preserve_every_wire_value_across_pages() {
    let (_, feed, ch, _) = setup_feed(FeedContract::History, Default::default());
    ch.set_state(ChannelState::Opened);
    let mut stream = feed.event_stream(StreamPolicy::Unbounded);
    let names = ["eventType", "eventSymbol", "close"];
    ch.push_message(config_msg(json!({
        "dataFormat":"COMPACT", "eventFields":{"Candle":names}
    })));
    let columns: Arc<[String]> = names.map(str::to_owned).into();
    let mut rows: Vec<_> = (0..100).map(|i| json!(["Candle", "A", i])).collect();
    rows.extend([
        json!(["Candle", "B", null]),
        json!(["Other", "C", "NaN"]),
        json!([null, "D", {}]),
        json!(["Candle", "E", 1]),
        json!(["Candle", "E", 2]),
    ]);
    for group in [rows, vec![json!(["Other", "F", "Infinity"]); 3]] {
        let values: Vec<_> = group.iter().flat_map(|r| r.as_array().unwrap()).collect();
        ch.push_message(data_msg(json!(["Candle", values])));
        let batch = stream.next().now_or_never().unwrap().unwrap();
        assert_eq!(batch.len(), group.len());
        for (event, raw) in batch.iter().zip(group) {
            let plain = FeedEvent::new(
                "Candle".into(),
                columns.clone(),
                raw.as_array().unwrap().clone(),
            );
            assert_eq!(event, &plain);
            assert_eq!(format!("{event:?}"), format!("{plain:?}"));
            assert!(event.iter().eq(plain.iter()));
            assert_eq!(event.event_type(), "Candle");
            assert_eq!(event.get("eventType"), plain.get("eventType"));
            assert_eq!(event.event_symbol(), plain.event_symbol());
            assert_eq!(event.get("close"), plain.get("close"));
            assert_eq!(
                format!("{:?}", Candle::try_from(event)),
                format!("{:?}", Candle::try_from(&plain))
            );
        }
    }
}
