//! Independent wire checks for demo behaviour and local fault modes.
use std::sync::Arc;
use std::time::Duration;

use dxlink_rs::feed::events::event_flags::{SNAPSHOT_BEGIN, SNAPSHOT_END};
use dxlink_rs::indichart::{
    DXLinkIndiChart, IndiChartAcceptConfig, IndiChartIndicator, IndiChartSubscription,
};
use dxlink_rs::rpc::{CallOptions, RpcService};
use dxlink_rs::{ClientConfig, DXLinkClient, DXLinkWebSocketClient};
use futures_util::{SinkExt, StreamExt, stream};
use serde_json::{Value, json};
use tokio::net::TcpStream;
use tokio::sync::mpsc;
use tokio::time::{Instant, timeout};
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async, tungstenite::Message};

use crate::mock_server::{MockServer, expected};
use crate::server::{Behaviour, Options};

const WAIT: Duration = Duration::from_secs(5);
type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;

async fn send(ws: &mut Socket, frame: Value) {
    ws.send(Message::text(frame.to_string())).await.unwrap();
}

async fn text(ws: &mut Socket) -> String {
    timeout(WAIT, ws.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
        .into_text()
        .unwrap()
        .to_string()
}

async fn read(ws: &mut Socket, kind: &str) -> Value {
    let frame: Value = serde_json::from_str(&text(ws).await).unwrap();
    assert_eq!(frame["type"], kind, "{frame}");
    frame
}

async fn connect(server: &MockServer, state: &str) -> Socket {
    let (mut ws, _) = connect_async(server.url()).await.unwrap();
    send(&mut ws, json!({"type":"SETUP","channel":0})).await;
    read(&mut ws, "SETUP").await;
    assert_eq!(read(&mut ws, "AUTH_STATE").await["state"], state);
    ws
}

#[tokio::test]
async fn token_gate_and_channel_state_are_per_connection() {
    let server = MockServer::start(Behaviour::Normal).await;
    let mut first = connect(&server, "UNAUTHORIZED").await;
    let mut second = connect(&server, "UNAUTHORIZED").await;
    send(
        &mut first,
        json!({"channel":0,"type":"AUTH","token":"test"}),
    )
    .await;
    assert_eq!(read(&mut first, "AUTH_STATE").await["state"], "AUTHORIZED");
    let open = json!({"channel":1,"type":"CHANNEL_REQUEST","service":"FEED"});
    send(&mut first, open.clone()).await;
    read(&mut first, "CHANNEL_OPENED").await;
    send(&mut second, open).await;
    assert_eq!(read(&mut second, "ERROR").await["error"], "UNAUTHORIZED");
}

#[tokio::test]
async fn feed_defaults_and_negotiated_order_fields_match_the_demo() {
    let server = MockServer::with_options(Options::default()).await;
    let mut ws = connect(&server, "AUTHORIZED").await;
    send(&mut ws, json!({"channel":1,"type":"CHANNEL_REQUEST","service":"FEED","parameters":{"contract":"AUTO"}})).await;
    read(&mut ws, "CHANNEL_OPENED").await;
    send(
        &mut ws,
        json!({"channel":1,"type":"FEED_SUBSCRIPTION","add":[
        {"type":"Order","symbol":"AAPL"},{"type":"Trade","symbol":"AAPL"}]}),
    )
    .await;
    assert_eq!(read(&mut ws, "ERROR").await["error"], "BAD_ACTION");
    assert_eq!(read(&mut ws, "FEED_CONFIG").await["dataFormat"], "FULL");
    let trade = read(&mut ws, "FEED_DATA").await;
    assert_eq!(trade["data"][0]["eventSymbol"], "AAPL");
    assert!(trade["data"][0]["tradeId"].is_number());

    send(
        &mut ws,
        json!({"channel":1,"type":"FEED_SETUP",
        "acceptEventFields":{"Quote":["bidPrice","askPrice"]}}),
    )
    .await;
    read(&mut ws, "FEED_CONFIG").await;
    send(
        &mut ws,
        json!({"channel":1,"type":"FEED_SUBSCRIPTION",
        "add":[{"type":"Quote","symbol":"AAPL"}]}),
    )
    .await;
    assert_eq!(
        read(&mut ws, "FEED_DATA").await["data"],
        json!([{"bidPrice":expected::BID_PRICE,"askPrice":expected::ASK_PRICE}])
    );

    send(
        &mut ws,
        json!({"channel":1,"type":"FEED_SETUP","acceptDataFormat":"COMPACT",
        "acceptEventFields":{"Order":["eventSymbol","orderSide","side","eventFlags","unknown"]}}),
    )
    .await;
    let config = read(&mut ws, "FEED_CONFIG").await;
    assert_eq!(
        config["eventFields"]["Order"],
        json!(["eventSymbol", "side", "eventFlags"])
    );
    send(
        &mut ws,
        json!({"channel":1,"type":"FEED_SUBSCRIPTION","add":[
        {"type":"Order","symbol":"AAPL","source":"ntv"}]}),
    )
    .await;
    let orders = read(&mut ws, "FEED_DATA").await;
    assert_eq!(
        orders["data"],
        json!([
            "Order",
            ["AAPL", "BUY", SNAPSHOT_BEGIN, "AAPL", "SELL", SNAPSHOT_END]
        ])
    );
}

#[tokio::test]
async fn dom_source_errors_are_local_and_depth_is_bounded() {
    let server = MockServer::with_options(Options::default()).await;
    let mut ws = connect(&server, "AUTHORIZED").await;
    for (ch, source, code) in [
        (1, "zzz", "BAD_ACTION"),
        (3, "badname", "INVALID_MESSAGE"),
        (5, "ntv", ""),
    ] {
        send(
            &mut ws,
            json!({"channel":ch,"type":"CHANNEL_REQUEST","service":"DOM",
            "parameters":{"sources":[source],"symbol":"AAPL"}}),
        )
        .await;
        if !code.is_empty() {
            assert_eq!(read(&mut ws, "ERROR").await["error"], code);
            assert_eq!(read(&mut ws, "CHANNEL_CLOSED").await["channel"], ch);
        }
    }
    read(&mut ws, "CHANNEL_OPENED").await;
    send(
        &mut ws,
        json!({"channel":5,"type":"DOM_SETUP","acceptDepthLimit":2}),
    )
    .await;
    assert_eq!(read(&mut ws, "DOM_CONFIG").await["depthLimit"], 2);
    let book = read(&mut ws, "DOM_SNAPSHOT").await;
    for side in ["bids", "asks"] {
        assert_eq!(book[side].as_array().unwrap().len(), 2);
    }
    let price = |side: &str, i: usize| book[side][i]["price"].as_f64().unwrap();
    assert!(price("bids", 1) < price("bids", 0));
    assert!(price("bids", 0) < price("asks", 0));
    assert!(price("asks", 0) < price("asks", 1));
}

#[tokio::test]
async fn slow_malformed_and_late_are_distinct_wire_faults() {
    for behaviour in [Behaviour::Slow, Behaviour::Malformed, Behaviour::Late] {
        let server = MockServer::with_options(Options {
            behaviour,
            ..Options::default()
        })
        .await;
        let mut ws = connect(&server, "AUTHORIZED").await;
        send(
            &mut ws,
            json!({"channel":1,"type":"CHANNEL_REQUEST","service":"INDICHART"}),
        )
        .await;
        read(&mut ws, "CHANNEL_OPENED").await;
        let start = Instant::now();
        send(
            &mut ws,
            json!({"channel":1,"type":"INDICHART_SUBSCRIPTION",
            "subscription":{"symbol":"AAPL{=d}"}}),
        )
        .await;
        read(&mut ws, "INDICHART_INDICATORS").await;
        if behaviour == Behaviour::Malformed {
            let frame = text(&mut ws).await;
            assert!(serde_json::from_str::<Value>(&frame).is_err(), "{frame}");
        }
        read(&mut ws, "INDICHART_CANDLE_SNAPSHOT").await;
        if behaviour == Behaviour::Slow {
            assert!(start.elapsed() >= Duration::from_secs(1));
        }
        read(&mut ws, "INDICHART_INDICATORS_SNAPSHOT").await;
        let update = read(&mut ws, "INDICHART_UPDATE").await;
        send(&mut ws, json!({"channel":1,"type":"CHANNEL_CANCEL"})).await;
        read(&mut ws, "CHANNEL_CLOSED").await;
        if behaviour == Behaviour::Late {
            assert_eq!(read(&mut ws, "INDICHART_UPDATE").await, update);
        }
    }
}

#[tokio::test]
async fn rpc_retries_an_interrupted_call_and_streams_both_ways() {
    let server = MockServer::with_options(Options {
        behaviour: Behaviour::DropFirstSession,
        ..Options::default()
    })
    .await;
    let client = Arc::new(DXLinkWebSocketClient::new(ClientConfig {
        max_reconnect_delay: Duration::from_millis(50),
        ..Default::default()
    }));
    client.connect(&server.url());
    let rpc = |service| RpcService::new(client.clone(), service, Default::default());
    timeout(WAIT, async {
        let mut add = rpc("Math").request_response::<_, Value>(
            "Add",
            json!({"a":2,"b":3}),
            CallOptions { retry: true },
        );
        assert_eq!(add.next().await.unwrap().unwrap(), json!({"sum":5}));
        assert!(add.next().await.is_none());
        assert_eq!(
            server
                .received()
                .iter()
                .filter(|m| m["type"] == "CHANNEL_DATA")
                .count(),
            2
        );

        let mut ticks =
            rpc("Ticks").request_stream::<_, Value>("Watch", json!({}), Default::default());
        for n in [1, 2] {
            assert_eq!(ticks.next().await.unwrap().unwrap(), json!({"n":n}));
        }
        assert!(ticks.next().await.is_none());

        let mut chat = rpc("Chat").stream_stream::<_, String>("Talk", stream::iter(["one", "two"]));
        for expected in ["one", "two"] {
            assert_eq!(chat.next().await.unwrap().unwrap(), expected);
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn chart_snapshots_update_and_removal_decode_in_the_client() {
    let server = MockServer::with_options(Options::default()).await;
    let client = DXLinkWebSocketClient::new(ClientConfig::default());
    let definition = IndiChartIndicator {
        lang: "JS".into(),
        content: "plot(close)".into(),
    };
    let chart = DXLinkIndiChart::new(&client, [("plot".into(), definition)].into());
    let (tx, mut updates) = mpsc::unbounded_channel();
    chart.add_update_listener(Box::new(move |u| tx.send(u.clone()).unwrap()));
    let (tx, mut snapshots) = mpsc::unbounded_channel();
    chart.add_candle_snapshot_listener(Box::new(move |s| tx.send(s.clone()).unwrap()));
    let (tx, mut indicators) = mpsc::unbounded_channel();
    chart.add_indicators_snapshot_listener(Box::new(move |s| tx.send(s.clone()).unwrap()));
    chart.setup(IndiChartAcceptConfig::default());
    let sub = IndiChartSubscription {
        symbol: "AAPL{=d}".into(),
        from_time: None,
    };
    chart.set_subscription(sub.clone(), None);
    client.connect(&server.url());
    timeout(WAIT, async {
        let snapshot = snapshots.recv().await.unwrap();
        assert!(snapshot.reset);
        assert_eq!(snapshot.candles[0].close, Some(expected::CLOSE));
        let initial = indicators.recv().await.unwrap();
        assert_eq!(
            initial.indicators["plot"].output.as_ref().unwrap()["main"],
            [Some(expected::CLOSE)]
        );
        let update = updates.recv().await.unwrap();
        assert_eq!(update.candles[0].close, Some(expected::HIGH));
        assert!(chart.indicators().unwrap().contains_key("plot"));
        chart.remove_indicators(vec!["plot".into()]).unwrap();
        chart.set_subscription(sub, None);
        assert!(updates.recv().await.unwrap().indicators.is_empty());
        assert!(chart.config().is_some());
    })
    .await
    .unwrap();
}
