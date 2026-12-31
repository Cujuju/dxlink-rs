use std::sync::{Arc, Mutex};

use dxlink_rs::feed::events::event_flags::{SNAPSHOT_BEGIN, SNAPSHOT_END};
use dxlink_rs::websocket::{
    CloseListener, MessageListener, OpenListener, WebSocketConnector, WireMessage,
};
use serde_json::json;

use super::*;

// Replay inbound frames through the real client, including on each reconnect.
#[derive(Default)]
struct Replay {
    frames: Vec<WireMessage>,
    open: Mutex<Option<OpenListener>>,
    receive: Mutex<Option<MessageListener>>,
    sent: Mutex<Vec<WireMessage>>,
}

impl WebSocketConnector for Replay {
    fn url(&self) -> &str {
        DEMO
    }
    fn start(&self) -> Result<(), String> {
        self.open.lock().unwrap().as_ref().unwrap()();
        let receive = self.receive.lock().unwrap();
        let receive = receive.as_ref().unwrap();
        for frame in &self.frames {
            receive(frame.clone());
        }
        Ok(())
    }
    fn stop(&self) {}
    fn send_message(&self, msg: &WireMessage) {
        self.sent.lock().unwrap().push(msg.clone());
    }
    fn set_open_listener(&self, listener: OpenListener) {
        *self.open.lock().unwrap() = Some(listener);
    }
    fn set_close_listener(&self, _: CloseListener) {}
    fn set_message_listener(&self, listener: MessageListener) {
        *self.receive.lock().unwrap() = Some(listener);
    }
}

fn client(data: Vec<Value>) -> (DXLinkWebSocketClient, Arc<Replay>) {
    let handshake = [
        json!({"type":"SETUP","channel":0}),
        json!({"type":"AUTH_STATE","channel":0,"state":"AUTHORIZED"}),
        json!({"type":"CHANNEL_OPENED","channel":1}),
    ];
    let replay = Arc::new(Replay {
        frames: handshake
            .into_iter()
            .chain(data)
            .map(|frame| serde_json::from_value(frame).unwrap())
            .collect(),
        ..Replay::default()
    });
    let connector = replay.clone();
    let client = DXLinkWebSocketClient::new(ClientConfig {
        connector_factory: Arc::new(move |_| connector.clone()),
        ..ClientConfig::default()
    });
    (client, replay)
}

async fn records(mode: &str, data: Vec<Value>) -> Result<Vec<Value>, String> {
    let (client, _) = client(data);
    let args = Args::parse([mode, "--duration", "1"].map(str::to_owned).into_iter()).unwrap();
    let (tx, rx) = mpsc::unbounded_channel();
    let mut records = Vec::new();
    print(&client, &args, tx, rx, |row| {
        records.push(row.clone());
        Ok(())
    })
    .await?;
    Ok(records)
}

#[tokio::test(start_paused = true)]
async fn feed_prints_each_event_and_book_preserves_sides() {
    let events = json!([
        {"eventType":"Quote","eventSymbol":"AAPL","bidPrice":12},
        {"eventType":"Trade","eventSymbol":"AAPL","price":13}
    ]);
    let rows = records(
        "feed",
        vec![json!({"type":"FEED_DATA","channel":1,"data":events})],
    )
    .await
    .unwrap();
    assert_eq!(json!(rows), events);
    assert!(human(&rows[0]).contains("bidPrice=12"));
    let rows = records(
        "book",
        vec![json!({"type":"DOM_SNAPSHOT","channel":1,"time":1,
        "bids":[{"price":12,"size":3}],"asks":[{"price":13,"size":4}]})],
    )
    .await
    .unwrap();
    assert_eq!(rows[0]["bids"][0]["price"], 12.0);
    assert!(human(&rows[0]).contains("asks=[13.0 x 4.0]"));
}

#[tokio::test(start_paused = true)]
async fn chart_snapshots_updates_and_failures() {
    let series = json!({"probe":{"output":{"sma":[1.5, null]}}});
    let rows = records(
        "chart",
        vec![
            json!({"type":"INDICHART_INDICATORS_SNAPSHOT","channel":1,"indicators":series}),
            json!({"type":"INDICHART_UPDATE","channel":1,"indicators":series,"pending":true}),
        ],
    )
    .await
    .unwrap();
    assert_eq!(
        rows[0]["indicators"]["probe"]["output"],
        series["probe"]["output"]
    );
    assert_eq!(rows[1]["pending"], true);
    let denied = json!({"type":"ERROR","channel":1,"error":"BAD_ACTION"});
    assert!(
        records("chart", vec![denied])
            .await
            .unwrap_err()
            .contains("BAD_ACTION")
    );
    assert!(records("feed", vec![]).await.is_err());
}

#[tokio::test(start_paused = true)]
async fn soak_requires_data_after_each_reconnect() {
    let tickers = json!({"type":"FEED_DATA","channel":1,"data":[
        {"eventType":"Quote","eventSymbol":"AAPL"},{"eventType":"Trade","eventSymbol":"AAPL"}
    ]});
    let history = json!({"type":"FEED_DATA","channel":3,"data":[
        {"eventType":"Candle","eventSymbol":"AAPL{=5m}","index":1,"time":1,"eventFlags":SNAPSHOT_BEGIN | SNAPSHOT_END}
    ]});
    let args = Args::parse(["soak", "--duration", "30"].map(str::to_owned).into_iter()).unwrap();
    for valid in [true, false] {
        let mut data = vec![
            tickers.clone(),
            json!({"type":"CHANNEL_OPENED","channel":3}),
        ];
        if valid {
            data.push(history.clone());
        }
        let (client, replay) = client(data);
        let (tx, rx) = mpsc::unbounded_channel();
        let report = soak::run(&client, &args, args.duration.unwrap(), tx, rx).await;
        assert_eq!(report["ok"], valid, "{report}");
        assert_eq!(report["events"]["Quote"], 3);
        assert_eq!(report["repeatedEvents"]["Quote"], 0);
        let times = report["reconnectMs"].as_array().unwrap();
        assert_eq!(times.len(), 2);
        assert!(times.iter().all(|t| t.is_number() == valid));
        let sent = replay.sent.lock().unwrap();
        assert_eq!(
            sent.iter()
                .filter(|m| m.message_type == "FEED_SUBSCRIPTION")
                .count(),
            6
        );
    }
}

#[test]
fn suppresses_echoes_including_escaped_json() {
    let output = Output {
        json: true,
        token: format!("{}\n{}", "one", "two"),
    };
    assert!(!output.safe(&output.token));
    assert!(!output.safe(&json!({"echo":output.token}).to_string()));
    assert!(output.safe("unrelated message"));
}
