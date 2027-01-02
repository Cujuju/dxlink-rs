use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use serde_json::json;
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::protocol::CloseFrame;
use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;

use super::{IO_TIMEOUT, REFUSED_CONNECT_TIMEOUT, recv_timeout, start_ws_server, wire};
use crate::websocket::{ConnectorOptions, DefaultWebSocketConnector, WebSocketConnector};

#[tokio::test]
async fn refused_connect_reports_transport_error_then_close_1006() {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    drop(listener);

    let (event_tx, mut event_rx) = mpsc::unbounded_channel::<String>();
    let err_tx = event_tx.clone();
    let options = ConnectorOptions {
        transport_error_listener: Some(Arc::new(move |err| {
            assert!(!err.message.is_empty());
            assert!(err.io_kind.is_some());
            let _ = err_tx.send("transport_error".to_owned());
        })),
        ..ConnectorOptions::default()
    };

    let connector = DefaultWebSocketConnector::with_options(format!("ws://{addr}"), options);
    let close_count = Arc::new(AtomicUsize::new(0));
    let close_count_ref = Arc::clone(&close_count);
    let (close_tx, mut close_rx) = mpsc::unbounded_channel();
    connector.set_close_listener(Box::new(move |reason, is_error, code| {
        close_count_ref.fetch_add(1, Ordering::SeqCst);
        let _ = event_tx.send("close".to_owned());
        let _ = close_tx.send((reason.to_owned(), is_error, code));
    }));

    connector.start().expect("start");
    let first = recv_timeout(&mut event_rx, REFUSED_CONNECT_TIMEOUT).await;
    let second = recv_timeout(&mut event_rx, REFUSED_CONNECT_TIMEOUT).await;
    assert_eq!(first, "transport_error");
    assert_eq!(second, "close");

    let (reason, is_error, code) = recv_timeout(&mut close_rx, IO_TIMEOUT).await;
    assert_eq!(reason, "Unable to connect");
    assert!(is_error);
    assert_eq!(code, Some(1006));
    assert_eq!(close_count.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn dropped_socket_reports_transport_error_then_close_1006() {
    let (ready_tx, ready_rx) = tokio::sync::oneshot::channel::<()>();
    let ready_rx = Arc::new(tokio::sync::Mutex::new(Some(ready_rx)));

    let (url, server) = start_ws_server(move |ws| {
        let ready_rx = Arc::clone(&ready_rx);
        async move {
            if let Some(rx) = ready_rx.lock().await.take() {
                let _ = rx.await;
            }
            drop(ws);
        }
    })
    .await;

    let (event_tx, mut event_rx) = mpsc::unbounded_channel::<String>();
    let err_tx = event_tx.clone();
    let options = ConnectorOptions {
        transport_error_listener: Some(Arc::new(move |err| {
            assert!(!err.message.is_empty());
            let _ = err_tx.send("transport_error".to_owned());
        })),
        ..ConnectorOptions::default()
    };

    let connector = DefaultWebSocketConnector::with_options(&url, options);
    let (open_tx, mut open_rx) = mpsc::unbounded_channel();
    let (close_tx, mut close_rx) = mpsc::unbounded_channel();
    connector.set_open_listener(Box::new(move || {
        let _ = open_tx.send(());
    }));
    connector.set_close_listener(Box::new(move |reason, is_error, code| {
        let _ = event_tx.send("close".to_owned());
        let _ = close_tx.send((reason.to_owned(), is_error, code));
    }));

    connector.start().expect("start");
    recv_timeout(&mut open_rx, IO_TIMEOUT).await;
    let _ = ready_tx.send(());

    let first = recv_timeout(&mut event_rx, IO_TIMEOUT).await;
    let second = recv_timeout(&mut event_rx, IO_TIMEOUT).await;
    assert_eq!(first, "transport_error");
    assert_eq!(second, "close");

    let (reason, is_error, code) = recv_timeout(&mut close_rx, IO_TIMEOUT).await;
    assert_eq!(reason, "Connection error");
    assert!(is_error);
    assert_eq!(code, Some(1006));

    server.abort();
}

#[tokio::test]
async fn peer_close_frame_codes_and_reason() {
    let cases = [
        (Some(CloseCode::Normal), "bye", false, Some(1000)),
        (Some(CloseCode::Away), "restarting", false, Some(1001)),
        (Some(CloseCode::Policy), "unauthorized", true, Some(1008)),
        (Some(CloseCode::Library(4001)), "custom", true, Some(4001)),
        (None, "", false, Some(1005)),
    ];

    for (ws_code, expected_reason, expected_is_error, expected_code) in cases {
        let reason_for_server = expected_reason.to_owned();
        let (url, server) = start_ws_server(move |mut ws| {
            let reason_for_server = reason_for_server.clone();
            async move {
                let frame = ws_code.map(|code| CloseFrame {
                    code,
                    reason: reason_for_server.into(),
                });
                let _ = ws.send(Message::Close(frame)).await;
                let _ = ws.next().await;
            }
        })
        .await;

        let transport_errors = Arc::new(AtomicUsize::new(0));
        let transport_errors_ref = Arc::clone(&transport_errors);
        let options = ConnectorOptions {
            transport_error_listener: Some(Arc::new(move |_| {
                transport_errors_ref.fetch_add(1, Ordering::SeqCst);
            })),
            ..ConnectorOptions::default()
        };

        let connector = DefaultWebSocketConnector::with_options(&url, options);
        let (close_tx, mut close_rx) = mpsc::unbounded_channel();
        connector.set_close_listener(Box::new(move |reason, is_error, code| {
            let _ = close_tx.send((reason.to_owned(), is_error, code));
        }));

        connector.start().expect("start");
        let (reason, is_error, code) = recv_timeout(&mut close_rx, IO_TIMEOUT).await;
        assert_eq!(reason, expected_reason);
        assert_eq!(is_error, expected_is_error);
        assert_eq!(code, expected_code);
        assert_eq!(transport_errors.load(Ordering::SeqCst), 0);

        server.abort();
    }
}

#[tokio::test]
async fn peer_close_is_answered_with_a_close_frame() {
    let (reply_tx, mut reply_rx) = mpsc::unbounded_channel();
    let (url, server) = start_ws_server(move |mut ws| {
        let reply_tx = reply_tx.clone();
        async move {
            let frame = CloseFrame {
                code: CloseCode::Normal,
                reason: "bye".into(),
            };
            let _ = ws.send(Message::Close(Some(frame))).await;
            let replied = matches!(ws.next().await, Some(Ok(Message::Close(_))));
            let _ = reply_tx.send(replied);
        }
    })
    .await;

    let connector = DefaultWebSocketConnector::new(&url);
    connector.start().expect("start");
    assert!(recv_timeout(&mut reply_rx, IO_TIMEOUT).await);
    server.abort();
}

#[tokio::test]
async fn stop_flushes_queued_frame_and_suppresses_listeners() {
    let (srv_tx, mut srv_rx) = mpsc::unbounded_channel();
    let (url, server) = start_ws_server(move |mut ws| {
        let srv_tx = srv_tx.clone();
        async move {
            while let Some(Ok(msg)) = ws.next().await {
                match msg {
                    Message::Text(text) => {
                        let _ = srv_tx.send(format!("text:{text}"));
                    }
                    Message::Close(_) => {
                        let _ = srv_tx.send("close".to_owned());
                        break;
                    }
                    _ => {}
                }
            }
        }
    })
    .await;

    let connector = DefaultWebSocketConnector::new(&url);
    let (open_tx, mut open_rx) = mpsc::unbounded_channel();
    let close_calls = Arc::new(AtomicUsize::new(0));
    let close_calls_ref = Arc::clone(&close_calls);
    connector.set_open_listener(Box::new(move || {
        let _ = open_tx.send(());
    }));
    connector.set_close_listener(Box::new(move |_, _, _| {
        close_calls_ref.fetch_add(1, Ordering::SeqCst);
    }));

    connector.start().expect("start");
    recv_timeout(&mut open_rx, IO_TIMEOUT).await;

    let err_msg = wire("ERROR", 0, json!({"error": "TIMEOUT"}));
    connector.send_message(&err_msg);
    connector.stop();

    let first = recv_timeout(&mut srv_rx, IO_TIMEOUT).await;
    let second = recv_timeout(&mut srv_rx, IO_TIMEOUT).await;
    assert!(first.starts_with("text:"));
    assert!(first.contains("TIMEOUT"));
    assert_eq!(second, "close");
    assert_eq!(close_calls.load(Ordering::SeqCst), 0);

    server.abort();
}

#[tokio::test]
async fn restart_after_stop_and_start_while_started_is_noop() {
    let accepts = Arc::new(AtomicUsize::new(0));
    let accepts_ref = Arc::clone(&accepts);
    let (url, server) = start_ws_server(move |mut ws| {
        let accepts_ref = Arc::clone(&accepts_ref);
        async move {
            let n = accepts_ref.fetch_add(1, Ordering::SeqCst) + 1;
            let _ = ws
                .send(Message::Text(
                    format!(r#"{{"type":"WELCOME","channel":{n}}}"#).into(),
                ))
                .await;
            let _ = ws.next().await;
        }
    })
    .await;

    let connector = DefaultWebSocketConnector::new(&url);
    // Dropped before open.
    connector.send_message(&wire("EARLY", 0, json!({})));

    let (msg_tx, mut msg_rx) = mpsc::unbounded_channel();
    connector.set_message_listener(Box::new(move |msg| {
        let _ = msg_tx.send(msg);
    }));

    connector.start().expect("first start");
    connector.start().expect("second start is no-op");
    let first = recv_timeout(&mut msg_rx, IO_TIMEOUT).await;
    assert_eq!(first.channel, 1);

    connector.stop();
    connector.start().expect("restart after stop");
    let second = recv_timeout(&mut msg_rx, IO_TIMEOUT).await;
    assert_eq!(second.channel, 2);
    assert_eq!(accepts.load(Ordering::SeqCst), 2);

    connector.stop();
    server.abort();
}

#[tokio::test]
async fn stop_and_start_inside_listeners() {
    let attempt = Arc::new(AtomicUsize::new(0));
    let attempt_ref = Arc::clone(&attempt);
    let (srv_tx, mut srv_rx) = mpsc::unbounded_channel();

    let (url, server) = start_ws_server(move |mut ws| {
        let attempt_ref = Arc::clone(&attempt_ref);
        let srv_tx = srv_tx.clone();
        async move {
            let n = attempt_ref.fetch_add(1, Ordering::SeqCst) + 1;
            if n == 1 {
                let _ = ws
                    .send(Message::Close(Some(CloseFrame {
                        code: CloseCode::Normal,
                        reason: "reconnect".into(),
                    })))
                    .await;
                let _ = ws.next().await;
            } else {
                while let Some(Ok(msg)) = ws.next().await {
                    if let Message::Text(text) = msg {
                        let _ = srv_tx.send(text.to_string());
                    } else if matches!(msg, Message::Close(_)) {
                        let _ = srv_tx.send("closed".to_owned());
                        break;
                    }
                }
            }
        }
    })
    .await;

    let connector = Arc::new(DefaultWebSocketConnector::new(&url));
    let (open_tx, mut open_rx) = mpsc::unbounded_channel();
    let opens = Arc::new(AtomicUsize::new(0));

    let c_open = Arc::clone(&connector);
    let opens_ref = Arc::clone(&opens);
    connector.set_open_listener(Box::new(move || {
        let n = opens_ref.fetch_add(1, Ordering::SeqCst) + 1;
        let _ = open_tx.send(n);
        if n == 2 {
            c_open.send_message(&wire("FINAL", 0, json!({})));
            c_open.stop();
        }
    }));

    let c_close = Arc::clone(&connector);
    connector.set_close_listener(Box::new(move |_, _, _| {
        let _ = c_close.start();
    }));

    connector.start().expect("start");
    assert_eq!(recv_timeout(&mut open_rx, IO_TIMEOUT).await, 1);
    assert_eq!(recv_timeout(&mut open_rx, IO_TIMEOUT).await, 2);

    let received = recv_timeout(&mut srv_rx, IO_TIMEOUT).await;
    assert!(received.contains("FINAL"));
    assert_eq!(recv_timeout(&mut srv_rx, IO_TIMEOUT).await, "closed");

    server.abort();
}

#[tokio::test]
async fn drop_stops_connector() {
    let (closed_tx, mut closed_rx) = mpsc::unbounded_channel();
    let (url, server) = start_ws_server(move |mut ws| {
        let closed_tx = closed_tx.clone();
        async move {
            while let Some(Ok(msg)) = ws.next().await {
                if matches!(msg, Message::Close(_)) {
                    let _ = closed_tx.send(());
                    break;
                }
            }
        }
    })
    .await;

    let connector = DefaultWebSocketConnector::new(&url);
    let (open_tx, mut open_rx) = mpsc::unbounded_channel();
    connector.set_open_listener(Box::new(move || {
        let _ = open_tx.send(());
    }));

    connector.start().expect("start");
    recv_timeout(&mut open_rx, IO_TIMEOUT).await;
    drop(connector);

    recv_timeout(&mut closed_rx, Duration::from_secs(5)).await;
    server.abort();
}

#[tokio::test]
async fn stop_inside_message_listener_suppresses_following_messages() {
    let (closed_tx, mut closed_rx) = mpsc::unbounded_channel();
    let (url, server) = start_ws_server(move |mut ws| {
        let closed_tx = closed_tx.clone();
        async move {
            let _ = ws
                .send(Message::Text(r#"{"type":"FIRST","channel":0}"#.into()))
                .await;
            let _ = ws
                .send(Message::Text(r#"{"type":"SECOND","channel":0}"#.into()))
                .await;
            while let Some(Ok(msg)) = ws.next().await {
                if matches!(msg, Message::Close(_)) {
                    let _ = closed_tx.send(());
                    break;
                }
            }
        }
    })
    .await;

    let connector = Arc::new(DefaultWebSocketConnector::new(&url));
    let seen = Arc::new(AtomicUsize::new(0));
    let (first_tx, mut first_rx) = mpsc::unbounded_channel();
    let c_msg = Arc::clone(&connector);
    let seen_ref = Arc::clone(&seen);
    connector.set_message_listener(Box::new(move |msg| {
        seen_ref.fetch_add(1, Ordering::SeqCst);
        c_msg.stop();
        let _ = first_tx.send(msg.message_type);
    }));

    connector.start().expect("start");
    assert_eq!(recv_timeout(&mut first_rx, IO_TIMEOUT).await, "FIRST");
    recv_timeout(&mut closed_rx, IO_TIMEOUT).await;
    assert_eq!(seen.load(Ordering::SeqCst), 1);

    server.abort();
}

#[tokio::test]
async fn inbound_permits_pause_reads_without_blocking_outbound_or_stop() {
    let (server_rx_tx, mut server_rx_rx) = mpsc::unbounded_channel::<String>();
    let (url, server) = start_ws_server(move |mut ws| {
        let server_rx_tx = server_rx_tx.clone();
        async move {
            let _ = ws
                .send(Message::Text(r#"{"type":"FIRST","channel":0}"#.into()))
                .await;
            let _ = ws
                .send(Message::Text(r#"{"type":"SECOND","channel":0}"#.into()))
                .await;
            while let Some(Ok(msg)) = ws.next().await {
                if let Message::Text(text) = msg {
                    let _ = server_rx_tx.send(text.to_string());
                } else if matches!(msg, Message::Close(_)) {
                    break;
                }
            }
        }
    })
    .await;

    let permits = Arc::new(tokio::sync::Semaphore::new(0));
    let connector = DefaultWebSocketConnector::new(&url).with_inbound_permits(Arc::clone(&permits));
    let (open_tx, mut open_rx) = mpsc::unbounded_channel();
    let (msg_tx, mut msg_rx) = mpsc::unbounded_channel();
    connector.set_open_listener(Box::new(move || {
        let _ = open_tx.send(());
    }));
    connector.set_message_listener(Box::new(move |msg| {
        let _ = msg_tx.send(msg.message_type);
    }));

    connector.start().expect("start");
    recv_timeout(&mut open_rx, IO_TIMEOUT).await;

    // Outbound frames must still flush while inbound reads are paused at 0 permits.
    connector.send_message(&wire("KEEPALIVE", 0, json!({})));
    let outbound = recv_timeout(&mut server_rx_rx, IO_TIMEOUT).await;
    assert!(outbound.contains("KEEPALIVE"));
    assert!(
        tokio::time::timeout(Duration::from_millis(50), msg_rx.recv())
            .await
            .is_err(),
        "inbound reads should stay paused while permits == 0"
    );

    // Releasing a permit unblocks inbound reads immediately.
    permits.add_permits(1);
    assert_eq!(recv_timeout(&mut msg_rx, IO_TIMEOUT).await, "FIRST");
    assert_eq!(recv_timeout(&mut msg_rx, IO_TIMEOUT).await, "SECOND");

    connector.stop();
    server.abort();
}
