//! Compact localhost WebSocket mock server shared by the integration tests.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use dxlink_rs::feed::events::event_flags::{SNAPSHOT_BEGIN, SNAPSHOT_END};
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::sync::Notify;
use tokio_tungstenite::tungstenite::Message;

const WAIT_TIMEOUT: Duration = Duration::from_secs(5);
const BAR_PERIOD_MS: i64 = 5 * 60 * 1000;

/// Number of bars emitted in a history snapshot burst.
pub const HISTORY_BURST_BARS: usize = 1500;
/// Number of separate `FEED_DATA` frames emitted in a multi-batch burst.
pub const MULTI_BATCH_COUNT: usize = 20;

/// Expected fixture values for asserting decoded fields.
pub mod expected {
    pub const BID_PRICE: f64 = 150.25;
    pub const ASK_PRICE: f64 = 150.5;
    pub const BID_SIZE: f64 = 100.0;
    pub const ASK_SIZE: f64 = 150.0;
    pub const PRICE: f64 = 151.25;
    pub const SIZE: f64 = 75.0;
    pub const DAY_VOLUME: f64 = 10_000_000.0;
    pub const TIME: i64 = 1_700_000_000_000;
    pub const OPEN: f64 = 149.0;
    pub const HIGH: f64 = 151.0;
    pub const LOW: f64 = 148.5;
    pub const CLOSE: f64 = 150.5;
    pub const VOLUME: f64 = 1_234_000.0;
    pub const VWAP: f64 = 150.1;
    pub const DAY_ID: i64 = 20100;
    pub const DAY_CLOSE_PRICE: f64 = 150.75;
    pub const DESCRIPTION: &str = "Apple Inc. - Common Stock";
}

/// Server behaviour mode for an integration test.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Behaviour {
    /// Normal session answering SETUP, AUTH, CHANNEL_REQUEST, FEED_SETUP, FEED_SUBSCRIPTION.
    Normal,
    /// Interleaves WebSocket Ping and Pong control frames around every response.
    ControlFrames,
    /// Rejects `AUTH` with `ERROR`/`UNAUTHORIZED` and closes the socket.
    RejectAuth,
    /// Serves the first session, closes after its first `FEED_SUBSCRIPTION`, then serves normally.
    DropFirstSession,
    /// Answers a subscription with one `FEED_DATA` carrying `HISTORY_BURST_BARS` Candle bars.
    HistoryBurst,
    /// Answers a subscription with `MULTI_BATCH_COUNT` separate `FEED_DATA` frames.
    MultiBatch,
}

/// Ephemeral-port localhost WebSocket server recording all inbound frames.
pub struct MockServer {
    pub address: SocketAddr,
    received: Arc<Mutex<Vec<Value>>>,
    arrived: Arc<Notify>,
    active_connections: Arc<Mutex<usize>>,
}

impl MockServer {
    pub async fn start(behaviour: Behaviour) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind mock server");
        let address = listener.local_addr().expect("read local addr");
        let received = Arc::new(Mutex::new(Vec::new()));
        let arrived = Arc::new(Notify::new());
        let active_connections = Arc::new(Mutex::new(0));

        let received_task = Arc::clone(&received);
        let arrived_task = Arc::clone(&arrived);
        let active_task = Arc::clone(&active_connections);

        tokio::spawn(async move {
            let mut sessions_served = 0u32;
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    return;
                };
                let Ok(mut ws) = tokio_tungstenite::accept_async(stream).await else {
                    continue;
                };
                sessions_served += 1;
                *active_task.lock().expect("active lock") += 1;
                arrived_task.notify_waiters();

                serve_connection(
                    &mut ws,
                    behaviour,
                    sessions_served,
                    &received_task,
                    &arrived_task,
                )
                .await;

                *active_task.lock().expect("active lock") -= 1;
                arrived_task.notify_waiters();
            }
        });

        Self {
            address,
            received,
            arrived,
            active_connections,
        }
    }

    pub fn url(&self) -> String {
        format!("ws://{}", self.address)
    }

    pub fn received(&self) -> Vec<Value> {
        self.received.lock().expect("received lock").clone()
    }

    pub fn active_connections(&self) -> usize {
        *self.active_connections.lock().expect("active lock")
    }

    pub async fn wait_no_connections(&self) {
        let wait = async {
            loop {
                let notified = self.arrived.notified();
                if self.active_connections() == 0 {
                    return;
                }
                notified.await;
            }
        };
        if tokio::time::timeout(WAIT_TIMEOUT, wait).await.is_err() {
            panic!(
                "timed out waiting for client disconnect; active={}",
                self.active_connections()
            );
        }
    }
}

async fn serve_connection(
    ws: &mut tokio_tungstenite::WebSocketStream<tokio::net::TcpStream>,
    behaviour: Behaviour,
    session_num: u32,
    received: &Arc<Mutex<Vec<Value>>>,
    arrived: &Arc<Notify>,
) {
    let mut fields_by_ch: HashMap<(u64, String), Vec<String>> = HashMap::new();

    while let Some(Ok(msg)) = ws.next().await {
        let Message::Text(text) = msg else {
            continue;
        };
        let Ok(value) = serde_json::from_str::<Value>(&text) else {
            continue;
        };
        received.lock().expect("received lock").push(value.clone());
        arrived.notify_waiters();

        let ch = value["channel"].as_u64().unwrap_or(0);
        let mut responses = Vec::new();
        let mut close_after = false;

        match value["type"].as_str().unwrap_or("") {
            "SETUP" => {
                responses.push(json!({
                    "channel": 0,
                    "type": "SETUP",
                    "version": "1.0.0",
                    "keepaliveTimeout": 60,
                    "acceptKeepaliveTimeout": 60,
                }));
                responses.push(json!({
                    "channel": 0,
                    "type": "AUTH_STATE",
                    "state": "UNAUTHORIZED",
                }));
            }
            "AUTH" => {
                if behaviour == Behaviour::RejectAuth {
                    responses.push(json!({
                        "channel": 0,
                        "type": "ERROR",
                        "error": "UNAUTHORIZED",
                        "message": "Invalid token",
                    }));
                    responses.push(json!({
                        "channel": 0,
                        "type": "AUTH_STATE",
                        "state": "UNAUTHORIZED",
                    }));
                    close_after = true;
                } else {
                    responses.push(json!({
                        "channel": 0,
                        "type": "AUTH_STATE",
                        "state": "AUTHORIZED",
                        "userId": "test-user",
                    }));
                }
            }
            "CHANNEL_REQUEST" => {
                responses.push(json!({
                    "channel": ch,
                    "type": "CHANNEL_OPENED",
                    "service": value["service"].as_str().unwrap_or("FEED"),
                    "parameters": value["parameters"].clone(),
                }));
            }
            "FEED_SETUP" => {
                let mut reported = serde_json::Map::new();
                if let Some(map) = value["acceptEventFields"].as_object() {
                    for (ev_type, list) in map {
                        let order: Vec<String> = list
                            .as_array()
                            .into_iter()
                            .flatten()
                            .filter_map(|v| v.as_str().map(String::from))
                            .collect();
                        fields_by_ch.insert((ch, ev_type.clone()), order.clone());
                        reported.insert(ev_type.clone(), json!(order));
                    }
                }
                responses.push(json!({
                    "channel": ch,
                    "type": "FEED_CONFIG",
                    "aggregationPeriod": 0.1,
                    "dataFormat": "COMPACT",
                    "eventFields": reported,
                }));
            }
            "FEED_SUBSCRIPTION" => {
                if let Some(adds) = value.get("add").and_then(Value::as_array) {
                    for sub in adds {
                        let ev_type = sub["type"].as_str().unwrap_or("");
                        let symbol = sub["symbol"].as_str().unwrap_or("");
                        let Some(order) = fields_by_ch.get(&(ch, ev_type.to_owned())) else {
                            continue;
                        };
                        match behaviour {
                            Behaviour::HistoryBurst => {
                                let row = history_burst(order, ev_type, symbol, HISTORY_BURST_BARS);
                                responses.push(json!({
                                    "channel": ch,
                                    "type": "FEED_DATA",
                                    "data": [ev_type, row],
                                }));
                            }
                            Behaviour::MultiBatch => {
                                for i in 0..MULTI_BATCH_COUNT {
                                    let row: Vec<Value> = order
                                        .iter()
                                        .map(|f| {
                                            if f == "bidPrice" {
                                                json!(100.0 + i as f64)
                                            } else {
                                                field_value(f, ev_type, symbol)
                                            }
                                        })
                                        .collect();
                                    responses.push(json!({
                                        "channel": ch,
                                        "type": "FEED_DATA",
                                        "data": [ev_type, row],
                                    }));
                                }
                            }
                            _ => {
                                let row: Vec<Value> = order
                                    .iter()
                                    .map(|f| field_value(f, ev_type, symbol))
                                    .collect();
                                responses.push(json!({
                                    "channel": ch,
                                    "type": "FEED_DATA",
                                    "data": [ev_type, row],
                                }));
                            }
                        }
                    }
                }
                if behaviour == Behaviour::DropFirstSession && session_num == 1 {
                    close_after = true;
                }
            }
            "CHANNEL_CANCEL" => {
                responses.push(json!({ "channel": ch, "type": "CHANNEL_CLOSED" }));
            }
            _ => {}
        }

        for resp in responses {
            if behaviour == Behaviour::ControlFrames {
                let _ = ws.send(Message::Ping(vec![7].into())).await;
            }
            if ws
                .send(Message::Text(resp.to_string().into()))
                .await
                .is_err()
            {
                return;
            }
            if behaviour == Behaviour::ControlFrames {
                let _ = ws.send(Message::Pong(Vec::new().into())).await;
            }
        }
        if close_after {
            let _ = ws.send(Message::Close(None)).await;
            return;
        }
    }
}

fn history_burst(order: &[String], ev_type: &str, symbol: &str, bars: usize) -> Vec<Value> {
    let mut row = Vec::with_capacity(order.len() * bars);
    for pos in 0..bars {
        let flags = if pos == 0 {
            SNAPSHOT_BEGIN
        } else if pos + 1 == bars {
            SNAPSHOT_END
        } else {
            0
        };
        let time = expected::TIME - pos as i64 * BAR_PERIOD_MS;
        for f in order {
            row.push(match f.as_str() {
                "eventFlags" => json!(flags),
                "index" | "time" => json!(time),
                other => field_value(other, ev_type, symbol),
            });
        }
    }
    row
}

fn field_value(field: &str, ev_type: &str, symbol: &str) -> Value {
    match field {
        "eventType" => json!(ev_type),
        "eventSymbol" => json!(symbol),
        "bidPrice" => json!(expected::BID_PRICE),
        "askPrice" => json!(expected::ASK_PRICE),
        "bidSize" => json!(expected::BID_SIZE),
        "askSize" => json!(expected::ASK_SIZE),
        "price" => json!(expected::PRICE),
        "size" => json!(expected::SIZE),
        "dayVolume" => json!(expected::DAY_VOLUME),
        "eventTime" => json!(expected::TIME + 500),
        "eventFlags" => json!(0i64),
        "index" => json!(7i64),
        "time" => json!(expected::TIME),
        "sequence" => json!(3i64),
        "count" => json!(42i64),
        "open" => json!(expected::OPEN),
        "high" => json!(expected::HIGH),
        "low" => json!(expected::LOW),
        "close" => json!(expected::CLOSE),
        "volume" => json!(expected::VOLUME),
        "vwap" | "VWAP" => json!(expected::VWAP),
        "dayId" => json!(expected::DAY_ID),
        "dayClosePrice" => json!(expected::DAY_CLOSE_PRICE),
        "description" => json!(expected::DESCRIPTION),
        _ => Value::Null,
    }
}
