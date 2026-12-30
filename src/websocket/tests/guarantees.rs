//! Listener, authorization and timer guarantees across channels, connections and clients.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::{FutureExt, StreamExt};
use serde_json::{Map, Value};

use crate::core::{ChannelOptions, ChannelState, DXLinkClient, ErrorType, ListenerId};
use crate::rpc::{CallOptions, RpcError, RpcOptions, RpcService};
use crate::websocket::{ClientConfig, DXLinkWebSocketClient, WebSocketConnector};

use super::{FakeConnector, Harness, auth_state_msg, empty_msg, error_msg, setup_msg};

#[test]
fn reply_sent_during_the_channel_request_reaches_the_service() {
    let h = Harness::new();
    let conn = h.complete_handshake("wss://test/dxlink");
    conn.set_on_send(Box::new(|c, msg| {
        if msg.message_type == "CHANNEL_REQUEST" {
            c.fire_message(error_msg(msg.channel, "BAD_ACTION", "no such service"));
            c.fire_message(empty_msg("CHANNEL_CLOSED", msg.channel));
        }
    }));
    let service = RpcService::new(Arc::new(h.client.clone()), "Echo", RpcOptions::default());
    let mut call =
        service.request_response::<Value, Value>("Ping", Value::Null, CallOptions::default());

    match call.next().now_or_never() {
        Some(Some(Err(RpcError::Channel(err)))) => assert_eq!(err.error_type, ErrorType::BadAction),
        other => panic!("expected the server's error, got {other:?}"),
    }
}

#[test]
fn listener_removed_by_an_earlier_one_does_not_see_a_local_close() {
    let h = Harness::new();
    let ch = h.open_ch("FEED", true);
    let second: Arc<Mutex<Option<ListenerId>>> = Arc::default();
    let (remover, id) = (Arc::clone(&ch), Arc::clone(&second));
    ch.add_state_change_listener(Box::new(move |_, _| {
        if let Some(id) = *id.lock().unwrap() {
            remover.remove_state_change_listener(id);
        }
    }));
    let calls = Arc::new(AtomicUsize::new(0));
    let seen = Arc::clone(&calls);
    let id = ch.add_state_change_listener(Box::new(move |_, _| {
        seen.fetch_add(1, Ordering::SeqCst);
    }));
    *second.lock().unwrap() = Some(id);

    ch.close();
    assert_eq!(ch.state(), ChannelState::Closed);
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}

#[test]
fn channel_opened_after_reconnect_waits_for_the_new_authorization() {
    let h = Harness::new();
    let conn = h.complete_handshake("wss://test/dxlink");
    h.client.reconnect();
    h.scheduler.advance(Duration::from_secs(30));
    conn.take_sent();
    conn.fire_open();
    conn.fire_message(setup_msg("0.1-server", Some(60.0)));
    h.open_ch("FEED", true);
    let requests = |sent: Vec<crate::websocket::WireMessage>| {
        sent.iter()
            .filter(|m| m.message_type == "CHANNEL_REQUEST")
            .count()
    };
    assert_eq!(requests(conn.take_sent()), 0);
    conn.fire_message(auth_state_msg("AUTHORIZED"));
    assert_eq!(requests(conn.take_sent()), 1);
}

#[tokio::test(start_paused = true)]
async fn clients_from_one_cloned_config_keep_their_own_timers() {
    let connectors: Arc<Mutex<Vec<Arc<FakeConnector>>>> = Arc::default();
    let made = Arc::clone(&connectors);
    let config = ClientConfig {
        connector_factory: Arc::new(move |url| {
            let c = FakeConnector::new(url);
            made.lock().unwrap().push(Arc::clone(&c));
            c as Arc<dyn WebSocketConnector>
        }),
        ..ClientConfig::default()
    };
    let first = DXLinkWebSocketClient::new(config.clone());
    let second = DXLinkWebSocketClient::new(config);
    let errors = Arc::new(AtomicUsize::new(0));
    let seen = Arc::clone(&errors);
    first.add_error_listener(Box::new(move |err| {
        assert_eq!(err.error_type, ErrorType::Timeout);
        seen.fetch_add(1, Ordering::SeqCst);
    }));
    first.connect("wss://first.test/dxlink");
    second.connect("wss://second.test/dxlink");
    for conn in connectors.lock().unwrap().iter() {
        conn.fire_open();
    }
    second.disconnect();
    drop(second);

    tokio::time::sleep(Duration::from_millis(10_100)).await;
    assert_eq!(errors.load(Ordering::SeqCst), 1, "handshake timeout lost");
}

#[test]
fn every_token_sent_on_a_connection_is_redacted() {
    let h = Harness::new();
    let conn = h.complete_handshake("wss://test/dxlink");
    h.client.set_auth_token("first-token");
    h.client.set_auth_token("second-token");
    let ch = h
        .client
        .open_channel("FEED", Map::new(), ChannelOptions::default());
    let seen = Arc::new(Mutex::new(String::new()));
    let text = Arc::clone(&seen);
    ch.add_error_listener(Box::new(move |err| {
        text.lock().unwrap().push_str(&format!("{err} {err:?}"));
    }));
    for token in ["first-token", "second-token"] {
        conn.fire_message(error_msg(0, "UNAUTHORIZED", &format!("bad {token}")));
        conn.fire_message(error_msg(0, token, "odd"));
        conn.fire_message(error_msg(ch.id(), token, token));
    }
    let all = format!("{:?} {}", h.take_errors(), seen.lock().unwrap());
    assert!(all.contains("<redacted>"));
    assert!(!all.contains("-token"), "{all}");
}

#[test]
fn known_error_code_containing_the_auth_token_is_still_final() {
    let h = Harness::new();
    h.client.set_auth_token("AUTH");
    h.client.connect("wss://test/dxlink");
    let conn = h.connector();
    conn.fire_open();
    conn.fire_message(setup_msg("0.1-server", None));
    conn.fire_message(error_msg(0, "UNAUTHORIZED", "refused"));
    conn.fire_message(error_msg(0, "AUTH_ODD", "unknown code"));
    conn.fire_close("bye", true, Some(4001));

    let errors: Vec<_> = h
        .take_errors()
        .into_iter()
        .map(|e| (e.error_type, e.is_final))
        .collect();
    assert_eq!(
        errors,
        [
            (ErrorType::Unauthorized, false),
            (ErrorType::Other("<redacted>_ODD".to_owned()), false),
            (ErrorType::Unauthorized, true),
        ]
    );
}

#[test]
fn overlapping_echoed_auth_tokens_are_fully_redacted() {
    let cases: [(&[&str], &str, &str); 5] = [
        (&["abc", "abcdef"], "echo abcdef.", "echo <redacted>."),
        (&["abcd", "cdef"], "echo abcdef.", "echo <redacted>."),
        (&["aba"], "echo ababa.", "echo <redacted>."),
        (&["secret", "red"], "echo secret.", "echo <redacted>."),
        (&["é1", "1é"], "écho é1é.", "écho <redacted>."),
    ];
    for (tokens, echoed, expected) in cases {
        let h = Harness::new();
        let conn = h.complete_handshake("wss://test/dxlink");
        for token in tokens {
            h.client.set_auth_token(token);
        }
        conn.fire_message(error_msg(0, "BAD_ACTION", echoed));
        let messages: Vec<String> = h.take_errors().into_iter().map(|e| e.message).collect();
        assert_eq!(messages, [expected], "tokens {tokens:?}");
    }
}
