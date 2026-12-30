//! Unit tests for `FeedEvent` accessors, `EventType`, `event_flags`, and decode edge cases.

use std::str::FromStr;

use serde_json::{Map, Value, json};

use super::*;
use crate::feed::FeedEvent;

fn feed_event(obj: Value) -> FeedEvent {
    let map: Map<String, Value> = obj
        .as_object()
        .cloned()
        .expect("test helper expects JSON object");
    FeedEvent::from(map)
}

#[test]
fn feed_event_accessors_handle_types_and_specials() {
    let exact_i64: i64 = 7_722_653_563_905_638_400;
    let max_exact_float: f64 = (1_i64 << 53) as f64;
    let ev = feed_event(json!({
        "eventType": "Quote",
        "eventSymbol": "AAPL",
        "bidPrice": 150.25,
        "nanPrice": "NaN",
        "posInf": "Infinity",
        "negInf": "-Infinity",
        "badStrNum": "123.4",
        "exactInt": exact_i64,
        "floatWhole": 42.0,
        "floatEdge": max_exact_float,
        "floatFrac": 42.5,
        "floatTooBig": 1.0e20,
        "u64TooBig": u64::MAX,
        "flag": true,
        "nullField": null,
    }));

    assert_eq!(ev.event_symbol(), Some("AAPL"));
    assert_eq!(ev.get_str("eventSymbol"), Some("AAPL"));
    assert_eq!(ev.get_str("bidPrice"), None);
    assert_eq!(ev.get_str("missing"), None);

    assert_eq!(ev.get_f64("bidPrice"), Some(150.25));
    assert!(ev.get_f64("nanPrice").is_some_and(f64::is_nan));
    assert_eq!(ev.get_f64("posInf"), Some(f64::INFINITY));
    assert_eq!(ev.get_f64("negInf"), Some(f64::NEG_INFINITY));
    assert_eq!(ev.get_f64("badStrNum"), None);
    assert_eq!(ev.get_f64("flag"), None);
    assert_eq!(ev.get_f64("nullField"), None);
    assert_eq!(ev.get_f64("missing"), None);

    assert_eq!(ev.get_i64("exactInt"), Some(exact_i64));
    assert_eq!(ev.get_i64("floatWhole"), Some(42));
    assert_eq!(ev.get_i64("floatEdge"), Some(1_i64 << 53));
    assert_eq!(ev.get_i64("floatFrac"), None);
    assert_eq!(ev.get_i64("floatTooBig"), None);
    assert_eq!(ev.get_i64("u64TooBig"), None);
    assert_eq!(ev.get_i64("nanPrice"), None);
    assert_eq!(ev.get_i64("nullField"), None);

    assert_eq!(ev.get_bool("flag"), Some(true));
    assert_eq!(ev.get_bool("bidPrice"), None);
    assert_eq!(ev.get_bool("missing"), None);
}

#[test]
fn event_type_round_trip_and_unknown() {
    assert_eq!(EventType::ALL.len(), 17);
    for et in EventType::ALL {
        let s = et.as_str();
        assert_eq!(et.to_string(), s);
        assert_eq!(EventType::from_str(s), Ok(et));
        assert!(et.fields().contains(&"eventType"));
        assert!(et.fields().contains(&"eventSymbol"));
    }

    let err = EventType::from_str("NotAnEvent").expect_err("unknown type must fail");
    assert_eq!(err, ParseEventTypeError("NotAnEvent".to_owned()));
    assert!(err.to_string().contains("NotAnEvent"));
}

#[test]
fn absent_and_null_fields_decode_as_none() {
    let absent = feed_event(json!({
        "eventType": "Quote",
        "eventSymbol": "SPY",
    }));
    let decoded = MarketEvent::try_from(&absent).expect("absent optional fields should decode");
    assert_eq!(
        decoded,
        MarketEvent::Quote(Quote {
            event_symbol: "SPY".to_owned(),
            ..Quote::default()
        })
    );

    let with_nulls = feed_event(json!({
        "eventType": "Quote",
        "eventSymbol": "SPY",
        "eventTime": null,
        "bidPrice": null,
        "bidExchangeCode": null,
    }));
    assert_eq!(MarketEvent::try_from(&with_nulls), Ok(decoded));
}

#[test]
fn missing_symbol_and_unknown_type_fail() {
    let missing_sym = feed_event(json!({ "eventType": "Quote" }));
    assert_eq!(
        MarketEvent::try_from(&missing_sym),
        Err(EventDecodeError::InvalidField {
            event_type: "Quote".to_owned(),
            field: "eventSymbol",
            expected: "string",
        })
    );

    let unknown = feed_event(json!({
        "eventType": "FutureEvent",
        "eventSymbol": "SPY",
    }));
    assert_eq!(
        MarketEvent::try_from(&unknown),
        Err(EventDecodeError::UnknownType("FutureEvent".to_owned()))
    );
}

#[test]
fn wrong_field_types_report_field_name() {
    let cases = [
        (
            json!({ "eventType": "Quote", "eventSymbol": "SPY", "bidPrice": "oops" }),
            "Quote",
            "bidPrice",
            "f64",
        ),
        (
            json!({ "eventType": "Quote", "eventSymbol": "SPY", "sequence": 1.5 }),
            "Quote",
            "sequence",
            "i64",
        ),
        (
            json!({ "eventType": "Quote", "eventSymbol": "SPY", "bidExchangeCode": 99 }),
            "Quote",
            "bidExchangeCode",
            "string",
        ),
        (
            json!({ "eventType": "Trade", "eventSymbol": "SPY", "extendedTradingHours": "yes" }),
            "Trade",
            "extendedTradingHours",
            "bool",
        ),
        (
            json!({ "eventType": "Quote", "eventSymbol": 123 }),
            "Quote",
            "eventSymbol",
            "string",
        ),
    ];

    for (raw, event_type, field, expected) in cases {
        let ev = feed_event(raw);
        let err = MarketEvent::try_from(&ev).expect_err("wrong type must fail");
        assert_eq!(
            err,
            EventDecodeError::InvalidField {
                event_type: event_type.to_owned(),
                field,
                expected,
            }
        );
        assert!(err.to_string().contains(field));
    }
}

#[test]
fn special_doubles_and_exact_i64_in_typed_events() {
    let exact_index: i64 = 7_722_653_563_905_638_400;
    let ev = feed_event(json!({
        "eventType": "Greeks",
        "eventSymbol": ".SPY260116C500",
        "index": exact_index,
        "price": "NaN",
        "volatility": "Infinity",
        "delta": "-Infinity",
    }));

    let MarketEvent::Greeks(g) = MarketEvent::try_from(&ev).expect("should decode") else {
        panic!("expected Greeks");
    };
    assert_eq!(g.index, Some(exact_index));
    assert!(g.price.is_some_and(f64::is_nan));
    assert_eq!(g.volatility, Some(f64::INFINITY));
    assert_eq!(g.delta, Some(f64::NEG_INFINITY));
}

#[test]
fn candle_vwap_both_spellings() {
    assert!(EventType::Candle.fields().contains(&"vwap"));
    assert!(EventType::Candle.fields().contains(&"VWAP"));

    let lower = feed_event(json!({
        "eventType": "Candle",
        "eventSymbol": "SPY{=1m}",
        "vwap": 501.25,
    }));
    let upper = feed_event(json!({
        "eventType": "Candle",
        "eventSymbol": "SPY{=1m}",
        "VWAP": 502.5,
    }));
    let both = feed_event(json!({
        "eventType": "Candle",
        "eventSymbol": "SPY{=1m}",
        "vwap": 503.0,
        "VWAP": 504.0,
    }));
    let null_lower = feed_event(json!({
        "eventType": "Candle",
        "eventSymbol": "SPY{=1m}",
        "vwap": null,
        "VWAP": 505.0,
    }));
    let bad_upper = feed_event(json!({
        "eventType": "Candle",
        "eventSymbol": "SPY{=1m}",
        "VWAP": "bad",
    }));

    assert_eq!(Candle::try_from(&lower).expect("lower").vwap, Some(501.25));
    assert_eq!(Candle::try_from(&upper).expect("upper").vwap, Some(502.5));
    assert_eq!(Candle::try_from(&both).expect("both").vwap, Some(503.0));
    assert_eq!(
        Candle::try_from(&null_lower).expect("null lower").vwap,
        Some(505.0)
    );
    assert_eq!(
        Candle::try_from(&bad_upper),
        Err(EventDecodeError::InvalidField {
            event_type: "Candle".to_owned(),
            field: "VWAP",
            expected: "f64",
        })
    );
}

#[test]
fn event_flags_constants_match_protocol() {
    assert_eq!(event_flags::TX_PENDING, 1);
    assert_eq!(event_flags::REMOVE, 2);
    assert_eq!(event_flags::SNAPSHOT_BEGIN, 4);
    assert_eq!(event_flags::SNAPSHOT_END, 8);
    assert_eq!(event_flags::SNAPSHOT_SNIP, 16);
    assert_eq!(event_flags::SNAPSHOT_MODE, 64);
}

#[test]
fn order_side_is_read_under_both_wire_names() {
    for event_type in ["Order", "SpreadOrder", "AnalyticOrder"] {
        for wire_name in ["side", "orderSide"] {
            let mut order = json!({ "eventType": event_type, "eventSymbol": "AAPL" });
            order[wire_name] = json!("BUY");
            let side = match MarketEvent::try_from(&feed_event(order)).unwrap() {
                MarketEvent::Order(o) => o.order_side,
                MarketEvent::SpreadOrder(o) => o.order_side,
                MarketEvent::AnalyticOrder(o) => o.order_side,
                other => panic!("unexpected {other:?}"),
            };
            assert_eq!(side.as_deref(), Some("BUY"), "{event_type} {wire_name}");
        }
    }
}
