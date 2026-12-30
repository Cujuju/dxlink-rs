use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use dxlink_rs::core::DXLinkClient;
use dxlink_rs::protobuf::ServiceOptions;
use dxlink_rs::rpc::CallOptions;
use dxlink_rs::websocket::{ClientConfig, DXLinkWebSocketClient};
use dxlink_rs_build_tests::acme::v1::{
    OrderRequest, OrderResponse, OrderServiceClient, order_request::Meta,
};
use dxlink_rs_build_tests::beta::v1::{EchoServiceClient, Ping, Pong};
use futures_util::{Sink, SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio_tungstenite::tungstenite::{Error as WsError, Message};

#[derive(Clone, Debug, PartialEq)]
struct RecordedCall {
    service: String,
    method: String,
    payloads: Vec<Value>,
}

async fn send<S: Sink<Message, Error = WsError> + Unpin>(ws: &mut S, value: Value) {
    ws.send(Message::Text(value.to_string().into()))
        .await
        .unwrap();
}

async fn reply_and_close<S: Sink<Message, Error = WsError> + Unpin>(
    ws: &mut S,
    ch: u64,
    payloads: &[Value],
) {
    for payload in payloads {
        send(
            ws,
            json!({ "type": "CHANNEL_DATA", "channel": ch, "payload": payload }),
        )
        .await;
    }
    send(ws, json!({ "type": "CHANNEL_CLOSED", "channel": ch })).await;
}

async fn start_server() -> (String, Arc<Mutex<Vec<RecordedCall>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let recorded = Arc::new(Mutex::new(Vec::new()));
    let log = Arc::clone(&recorded);

    tokio::spawn(async move {
        let Ok((stream, _)) = listener.accept().await else {
            return;
        };
        let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
        let mut open: HashMap<u64, RecordedCall> = HashMap::new();

        while let Some(Ok(Message::Text(text))) = ws.next().await {
            let frame: Value = serde_json::from_str(&text).unwrap();
            let ch = frame["channel"].as_u64().unwrap_or(0);
            match frame["type"].as_str().unwrap_or_default() {
                "SETUP" => {
                    send(
                        &mut ws,
                        json!({
                            "type": "SETUP", "channel": 0, "version": "0.1-test/0.1.0",
                            "keepaliveTimeout": 60, "acceptKeepaliveTimeout": 60
                        }),
                    )
                    .await;
                    send(
                        &mut ws,
                        json!({ "type": "AUTH_STATE", "channel": 0, "state": "AUTHORIZED" }),
                    )
                    .await;
                }
                "CHANNEL_REQUEST" => {
                    let service = frame["service"].as_str().unwrap().to_owned();
                    let method = frame["parameters"]["methodName"]
                        .as_str()
                        .unwrap()
                        .to_owned();
                    open.insert(
                        ch,
                        RecordedCall {
                            service: service.clone(),
                            method,
                            payloads: Vec::new(),
                        },
                    );
                    send(
                        &mut ws,
                        json!({ "type": "CHANNEL_OPENED", "channel": ch, "service": service }),
                    )
                    .await;
                }
                "CHANNEL_DATA" => {
                    let payload = frame["payload"].clone();
                    let Some(entry) = open.get_mut(&ch) else {
                        continue;
                    };
                    entry.payloads.push(payload.clone());
                    let count = entry.payloads.len();
                    let done = match entry.method.as_str() {
                        m @ ("IssueOrder" | "New") => {
                            let id = payload["orderId"].as_str().unwrap_or("0");
                            reply_and_close(&mut ws, ch, &[json!({ "orderId": id, "note": m })])
                                .await;
                            true
                        }
                        "Type" => {
                            let tag = payload["tag"].as_str().unwrap_or("");
                            reply_and_close(&mut ws, ch, &[json!({ "orderId": "7", "note": tag })])
                                .await;
                            true
                        }
                        "WatchOrders" => {
                            let id = payload["orderId"].as_str().unwrap_or("0");
                            reply_and_close(
                                &mut ws,
                                ch,
                                &[
                                    json!({ "orderId": id, "note": "first" }),
                                    json!({ "orderId": id, "note": "second" }),
                                ],
                            )
                            .await;
                            true
                        }
                        "ChatOrders" => {
                            let id = payload["orderId"].as_str().unwrap_or("0");
                            send(
                                &mut ws,
                                json!({
                                    "type": "CHANNEL_DATA", "channel": ch,
                                    "payload": { "orderId": id, "note": format!("echo-{count}") }
                                }),
                            )
                            .await;
                            if count == 2 {
                                send(&mut ws, json!({ "type": "CHANNEL_CLOSED", "channel": ch }))
                                    .await;
                                true
                            } else {
                                false
                            }
                        }
                        "Echo" => {
                            let text = payload["text"].as_str().unwrap_or("");
                            reply_and_close(
                                &mut ws,
                                ch,
                                &[json!({ "text": format!("pong:{text}") })],
                            )
                            .await;
                            true
                        }
                        other => panic!("unexpected method: {other}"),
                    };
                    if done && let Some(call) = open.remove(&ch) {
                        log.lock().unwrap().push(call);
                    }
                }
                _ => {}
            }
        }
    });

    (format!("ws://{addr}"), recorded)
}

fn resp(order_id: i64, note: &str) -> OrderResponse {
    OrderResponse {
        order_id,
        note: note.to_owned(),
    }
}

fn call(service: &str, method: &str, payloads: Vec<Value>) -> RecordedCall {
    RecordedCall {
        service: service.to_owned(),
        method: method.to_owned(),
        payloads,
    }
}

#[tokio::test]
async fn generated_clients_end_to_end() {
    assert_eq!(OrderServiceClient::SERVICE_NAME, "acme.v1.OrderService");
    assert_eq!(EchoServiceClient::SERVICE_NAME, "beta.v1.EchoService");

    let (url, recorded) = start_server().await;
    let client: Arc<dyn DXLinkClient> =
        Arc::new(DXLinkWebSocketClient::new(ClientConfig::default()));
    client.connect(&url);

    let orders = OrderServiceClient::new(Arc::clone(&client), ServiceOptions::default());
    let orders_clone = orders.clone();
    let echo = EchoServiceClient::new(Arc::clone(&client), ServiceOptions::default());
    let big_id: i64 = 9_007_199_254_740_993;

    let unary: Vec<_> = orders
        .issue_order(OrderRequest { order_id: big_id }, CallOptions::default())
        .map(Result::unwrap)
        .collect()
        .await;
    assert_eq!(unary, vec![resp(big_id, "IssueOrder")]);

    let server: Vec<_> = orders_clone
        .watch_orders(OrderRequest { order_id: 42 }, CallOptions::default())
        .map(Result::unwrap)
        .collect()
        .await;
    assert_eq!(server, vec![resp(42, "first"), resp(42, "second")]);

    let bidi: Vec<_> = orders
        .chat_orders(futures_util::stream::iter([
            OrderRequest { order_id: 10 },
            OrderRequest { order_id: 20 },
        ]))
        .map(Result::unwrap)
        .collect()
        .await;
    assert_eq!(bidi, vec![resp(10, "echo-1"), resp(20, "echo-2")]);

    let kw: Vec<_> = orders
        .r#type(
            Meta {
                tag: "nested-req".to_owned(),
            },
            CallOptions::default(),
        )
        .map(Result::unwrap)
        .collect()
        .await;
    assert_eq!(kw, vec![resp(7, "nested-req")]);

    let new_call: Vec<_> = orders
        .new_(OrderRequest { order_id: 99 }, CallOptions::default())
        .map(Result::unwrap)
        .collect()
        .await;
    assert_eq!(new_call, vec![resp(99, "New")]);

    let pong: Vec<_> = echo
        .echo(
            Ping {
                text: "hi".to_owned(),
            },
            CallOptions::default(),
        )
        .map(Result::unwrap)
        .collect()
        .await;
    assert_eq!(
        pong,
        vec![Pong {
            text: "pong:hi".to_owned()
        }]
    );

    client.disconnect();

    assert_eq!(
        recorded.lock().unwrap().clone(),
        vec![
            call(
                "acme.v1.OrderService",
                "IssueOrder",
                vec![json!({ "orderId": "9007199254740993" })]
            ),
            call(
                "acme.v1.OrderService",
                "WatchOrders",
                vec![json!({ "orderId": "42" })]
            ),
            call(
                "acme.v1.OrderService",
                "ChatOrders",
                vec![json!({ "orderId": "10" }), json!({ "orderId": "20" })]
            ),
            call(
                "acme.v1.OrderService",
                "Type",
                vec![json!({ "tag": "nested-req" })]
            ),
            call(
                "acme.v1.OrderService",
                "New",
                vec![json!({ "orderId": "99" })]
            ),
            call("beta.v1.EchoService", "Echo", vec![json!({ "text": "hi" })]),
        ]
    );
}
