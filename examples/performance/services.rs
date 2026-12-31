use super::{black_box, measure, transport::Wire};
use dxlink_rs::{dom::DomParameters, websocket::WireMessage, *};
use futures_util::{FutureExt, Stream, StreamExt};
use serde_json::{Value, json};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

pub(super) fn run(client: Arc<DXLinkWebSocketClient>, wire: &Wire) {
    let seen = Arc::new(AtomicUsize::new(0));
    let book = DXLinkDepthOfMarket::new(
        client.as_ref(),
        DomParameters {
            symbol: "AAPL".into(),
            sources: vec!["NTV".into()],
        },
        Default::default(),
    );
    wire.opened(book.id());
    let count = seen.clone();
    book.add_snapshot_listener(Box::new(move |_, bids, asks| {
        count.store(black_box(bids).len() + asks.len(), Ordering::Relaxed)
    }));
    let levels = |step: f64| {
        (1..=50)
            .map(|i| json!({"price":203.+step*i as f64,"size":100*i,"source":"NTV"}))
            .collect::<Vec<_>>()
    };
    let snapshot = Wire::frame(
        "DOM_SNAPSHOT",
        book.id(),
        json!({"time":1_750_000_000_000i64,"bids":levels(-0.01),"asks":levels(0.01)}),
    );
    measure("order book", || wire.read(&snapshot));
    assert_eq!(seen.swap(0, Ordering::Relaxed), 100);

    let chart = DXLinkIndiChart::new(client.as_ref(), Default::default());
    wire.opened(chart.id());
    let count = seen.clone();
    chart.add_update_listener(Box::new(move |update| {
        count.store(
            black_box(update).candles.len() + update.indicators.len(),
            Ordering::Relaxed,
        )
    }));
    let candles:Vec<_>=(0..100).map(|i|json!({"eventSymbol":"AAPL{=m}","time":1_750_000_000_000i64+i*60_000,"open":204.01,"high":204.14,"low":203.95,"close":204.09,"volume":12045})).collect();
    let update = Wire::frame(
        "INDICHART_UPDATE",
        chart.id(),
        json!({"candles":candles,"indicators":{"EMA":{"output":{"line":vec![204.05;100]}}}}),
    );
    measure("chart + indicator", || wire.read(&update));
    assert_eq!(seen.swap(0, Ordering::Relaxed), 101);

    let channel = client.open_channel("TEST", Default::default(), Default::default());
    wire.opened(channel.id());
    let frame = Wire::frame(
        "CHANNEL_DATA",
        channel.id(),
        json!({"payload":{"symbol":"AAPL","price":204.09,"size":500}}),
    );
    let msg: WireMessage = serde_json::from_str(&frame).unwrap();
    let data = ChannelMessage::new(msg.message_type, msg.payload);
    channel.add_message_listener(Box::new(|msg| {
        black_box(msg);
    }));
    measure("channel send", || channel.send(data.clone()).unwrap());
    measure("channel receive", || wire.read(&frame));

    let rpc = RpcService::new(client.clone(), "Quotes", Default::default());
    measure("RPC", || {
        exchange(
            wire,
            rpc.request_response::<_, Value>("Get", json!({"symbol":"AAPL"}), Default::default()),
        )
    });
    #[cfg(feature = "protobuf")]
    protobuf(client.clone(), wire);
    let sample = "symbol".repeat(8);
    client.set_auth_token(&sample);
    let error = Wire::frame(
        "ERROR",
        0,
        json!({"error":"OTHER","message":format!("{}: {sample}", "server diagnostic ".repeat(14))}),
    );
    client.add_error_listener(Box::new(|e| {
        black_box(e);
    }));
    measure("redact error", || wire.read(&error));
}

fn exchange<T, E: std::fmt::Debug>(
    wire: &Wire,
    mut stream: impl Stream<Item = Result<T, E>> + Unpin,
) {
    assert!(stream.next().now_or_never().is_none());
    let id = wire.channel.load(Ordering::Relaxed);
    wire.opened(id);
    wire.read(&format!(
        r#"{{"type":"CHANNEL_DATA","channel":{id},"payload":{{"symbol":"AAPL"}}}}"#
    ));
    black_box(stream.next().now_or_never().unwrap().unwrap().unwrap());
    wire.deliver(WireMessage::new("CHANNEL_CLOSED", id, Default::default()));
}

#[cfg(feature = "protobuf")]
fn protobuf(client: Arc<DXLinkWebSocketClient>, wire: &Wire) {
    use dxlink_rs::protobuf::DynamicService;
    use prost_reflect::{DescriptorPool, DynamicMessage, prost_types::*};
    let mut pool = DescriptorPool::new();
    pool.add_file_descriptor_proto(FileDescriptorProto {
        name: Some("quotes.proto".into()),
        syntax: Some("proto3".into()),
        message_type: vec![DescriptorProto {
            name: Some("Quote".into()),
            field: vec![FieldDescriptorProto {
                name: Some("symbol".into()),
                number: Some(1),
                r#type: Some(field_descriptor_proto::Type::String as i32),
                ..Default::default()
            }],
            ..Default::default()
        }],
        service: vec![ServiceDescriptorProto {
            name: Some("Quotes".into()),
            method: vec![MethodDescriptorProto {
                name: Some("Get".into()),
                input_type: Some(".Quote".into()),
                output_type: Some(".Quote".into()),
                ..Default::default()
            }],
            ..Default::default()
        }],
        ..Default::default()
    })
    .unwrap();
    let service = DynamicService::new(
        client,
        pool.get_service_by_name("Quotes").unwrap(),
        Default::default(),
    )
    .unwrap();
    let mut request = DynamicMessage::new(pool.get_message_by_name("Quote").unwrap());
    request.set_field_by_name("symbol", prost_reflect::Value::String("AAPL".into()));
    measure("protobuf RPC", || {
        exchange(
            wire,
            service
                .call("Get", request.clone(), Default::default())
                .unwrap(),
        )
    });
}
