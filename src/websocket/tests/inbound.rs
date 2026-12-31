use std::sync::{Arc, Mutex};

use super::{Harness, empty_msg, opened_msg};
use crate::websocket::{WireMessage, feed_json};

fn compare(raw: &str) {
    let encoded = |result: serde_json::Result<WireMessage>| {
        result
            .map(|msg| serde_json::to_string(&msg).unwrap())
            .map_err(|e| e.to_string())
    };
    assert_eq!(
        encoded(feed_json::Decoder::default().decode(raw)),
        encoded(serde_json::from_str(raw)),
        "{raw:?}"
    );
}

#[test]
fn numeric_types_signs_and_special_strings_match_serde() {
    for number in [
        "0",
        "-0",
        "-0.0",
        "0.0",
        "-42",
        "0.000000000000001",
        "1.00000000000000001",
        "9007199254740991.0",
        "9007199254740992",
        "9007199254740993",
        "9223372036854775807",
        "-9223372036854775808",
        "-9223372036854775809",
        "18446744073709551615",
        "18446744073709551616",
        "1e300",
        "1e-324",
        "-2.0E+2",
        "1e999",
        "--1",
        "00",
        ".1",
        "1.",
        "1e",
        "01.0",
        "+1",
        "NaN",
        "1 2",
        "null",
    ] {
        let raw = format!(
            r#"{{"type":"FEED_DATA","channel":1,"data":["Quote",["α",{number},null,"NaN","-Infinity"],"Trade",[true,false]]}}"#
        );
        compare(&raw);
    }
    for power in 0..=18 {
        for digits in [
            1,
            43,
            9007199254740991_u64,
            9007199254740992,
            9007199254740993,
            u64::MAX,
        ] {
            let scale = 10_u64.pow(power);
            let value = format!(
                "{}.{:0width$}",
                digits / scale,
                digits % scale,
                width = power as usize
            );
            compare(&format!(
                r#"{{"channel":0,"type":"FEED_DATA","data":["Custom",[{value},-{value}]]}}"#
            ));
        }
    }
}

#[test]
fn fallback_preserves_extensions_duplicates_escapes_and_errors() {
    for raw in [
        r#"{"type":"FEED_DATA","channel":1,"data":["Q",["a\"b","A\u0020B","\n"]]}"#,
        r#"{"type":"FEED_DATA","channel":1,"data":["Q",[1,{"x":[true,null]}]],"more":0}"#,
        r#"{"type":"FEED_DATA","channel":1,"data":["Q",[1]],"data":["T",[]]}"#,
        r#"{"type":"FEED_DATA","channel":1,"data":["Q",[1]],"channel":2}"#,
        r#"{"type":"FEED_DATA","channel":1,"data":[{"eventSymbol":"A"}]}"#,
        r#"{"channel":1,"data":["Q",[null]],"type":"FEED_DATA"}"#,
        r#"{"channel":18446744073709551615,"type":"FEED_DATA","data":["Q",[1]]}"#,
        r#"{"channel":18446744073709551616,"type":"FEED_DATA","data":["Q",[1]]}"#,
        r#"{"channel":01,"type":"FEED_DATA","data":["Q",[1]]}"#,
        r#"{"type":"FEED_DATA","channel":1,"data":["Q",[1,]]}"#,
        r#"{"type":"FEED_DATA","channel":1,"data":["Q",[1]]}x"#,
        r#"{"type":"FEED_DATA","channel":1,"data":["Q",[],"Bad"]}"#,
        r#"{"type":"AUTH_STATE","channel":0,"state":"AUTHORIZED"}"#,
    ] {
        compare(raw);
    }
}

#[test]
fn full_rows_match_serde_for_duplicate_keys_extensions_and_invalid_values() {
    for row in [
        r#"{"x":0,"x":42,"λ":true,"eventSymbol":"ABC","unknown":null}"#,
        r#"{"n":-0.0,"v":"NaN","t":1e9},{"t":12345678901234567890}"#,
        r#"{"$serde_json::private::RawValue":"123"}"#,
        r#"{"eventType":"Trade","x":[1,2]}"#,
        r#"{"x":1,"esc\u0061ped":"a\"b"}"#,
        r#"{"x":123.}"#,
        r#"{"x":1,}"#,
        r#"{"x":1},{}"#,
        r#"{"x":1},false"#,
    ] {
        compare(&format!(
            r#"{{"channel":3,"type":"FEED_DATA","data":[{row}]}}"#
        ));
    }
}

#[test]
fn truncated_and_mutated_frames_match_serde() {
    for frame in [
        r#"{"type":"FEED_DATA","channel":1,"data":[{"x":-1.25,"a":"ABC"},{"b":1}]}"#,
        r#"{"type":"FEED_DATA","channel":1,"data":["Quote",["ABC",-1.25,0,true,null],"T",[2]]}"#,
    ] {
        mutate(frame);
    }
}

fn mutate(frame: &str) {
    for i in 0..frame.len() {
        compare(&frame[..i]);
        for change in [
            "", " ", "\n", "\0", "\"", "\\", "]", ",", "-", "0", "e", "あ",
        ] {
            let mut raw = frame.to_owned();
            raw.replace_range(i..i + 1, change);
            compare(&raw);
        }
    }
}

#[test]
fn delivery_preserves_removal_and_reentrant_message_order() {
    let h = Harness::new();
    let conn = h.complete_handshake("wss://test/dxlink");
    let ch = h.open_ch("FEED", true);
    let id = ch.id();
    conn.fire_message(opened_msg(id));
    let log = Arc::new(Mutex::new(Vec::new()));
    let removed = Arc::new(Mutex::new(None));
    let recorded = log.clone();
    let next = conn.clone();
    let channel = ch.clone();
    let other = removed.clone();
    ch.add_message_listener(Box::new(move |msg| {
        recorded.lock().unwrap().push(msg.message_type.clone());
        if let Some(listener) = other.lock().unwrap().take() {
            channel.remove_message_listener(listener);
            next.fire_message(empty_msg("REENTRANT", id));
        }
    }));
    conn.fire_message(empty_msg("SINGLE", id));
    let late = log.clone();
    *removed.lock().unwrap() = Some(ch.add_message_listener(Box::new(move |_| {
        late.lock().unwrap().push("REMOVED".to_owned());
    })));
    conn.fire_message(empty_msg("SHARED", id));
    assert_eq!(*log.lock().unwrap(), ["SINGLE", "SHARED", "REENTRANT"]);
    ch.close();
}

#[test]
fn consecutive_frames_of_different_shapes_keep_independent_values() {
    let mut decoder = feed_json::Decoder::default();
    let mut held = Vec::new();
    let many = "1,2,3,4,".repeat(100);
    let large = format!(r#"{{"type":"FEED_DATA","channel":1,"data":["Q",[{many}5]]}}"#);
    let frames = [
        large.as_str(),
        r#"{"type":"FEED_DATA","channel":3,"data":["Q",[1],"T",[2,3]]}"#,
        r#"{"type":"FEED_DATA","channel":3,"data":["Q",["x\\y"]]}"#,
        r#"{"type":"FEED_DATA","channel":3,"data":["Q",[null]]}"#,
        &large,
    ];
    for raw in frames {
        held.push(decoder.decode(raw).unwrap());
    }
    for (raw, msg) in frames.into_iter().zip(held) {
        assert_eq!(msg, serde_json::from_str::<WireMessage>(raw).unwrap());
    }
}
