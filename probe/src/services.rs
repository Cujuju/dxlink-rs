use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use dxlink_rs::dom::{DomAcceptConfig, DomOptions, DomParameters};
use dxlink_rs::feed::events::EventType;
use dxlink_rs::indichart::{IndiChartIndicator, IndiChartSubscription, IndicatorState};
use dxlink_rs::{
    ChannelState, DXLinkChannel, DXLinkClient, DXLinkDepthOfMarket, DXLinkFeed, DXLinkIndiChart,
    FeedAcceptConfig, FeedContract, FeedDataFormat, FeedEvent, FeedOptions, FeedSubscription,
};
use serde_json::json;

use crate::Sender;
use crate::args::Args;

const BOOK_DEPTH: u32 = 5;
// Match the live tests so a holiday weekend still includes a trading session.
const HISTORY_MS: i64 = 6 * 24 * 60 * 60 * 1000;

fn history_start() -> i64 {
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    now.as_millis() as i64 - HISTORY_MS
}

pub fn candle_symbol(symbol: &str) -> String {
    if symbol.contains('{') {
        symbol.to_owned()
    } else {
        format!("{symbol}{{=5m}}")
    }
}

fn monitor(channel: Arc<dyn DXLinkChannel>, tx: &Sender) {
    let errors = tx.clone();
    let service = channel.service().to_owned();
    channel.add_error_listener(Box::new(move |err| {
        let _ = errors.send(Err(format!("{service} {err}")));
    }));
    let closed = tx.clone();
    channel.add_state_change_listener(Box::new(move |state, _| {
        if state == ChannelState::Closed {
            let _ = closed.send(Err("server closed the channel".into()));
        }
    }));
}

pub fn feeds(
    client: &dyn DXLinkClient,
    args: &Args,
    types: &[EventType],
    tx: &Sender,
    receive: impl Fn(&[FeedEvent]) + Clone + Send + Sync + 'static,
) -> Vec<DXLinkFeed> {
    let start = history_start();
    let mut feeds = Vec::new();
    for contract in [FeedContract::Auto, FeedContract::History] {
        let mut fields = BTreeMap::new();
        let mut subscriptions = Vec::new();
        for &kind in types {
            let history = matches!(kind, EventType::Candle | EventType::TimeAndSale);
            if history != (contract == FeedContract::History) {
                continue;
            }
            let name = kind.as_str();
            fields.insert(
                name.to_owned(),
                kind.fields().iter().map(|s| (*s).to_owned()).collect(),
            );
            for symbol in &args.symbols {
                subscriptions.push(match kind {
                    EventType::Candle => {
                        FeedSubscription::time_series(name, candle_symbol(symbol), start)
                    }
                    EventType::TimeAndSale => FeedSubscription::time_series(name, symbol, start),
                    EventType::Order | EventType::SpreadOrder | EventType::AnalyticOrder => {
                        FeedSubscription::indexed(name, symbol, &args.source)
                    }
                    _ => FeedSubscription::new(name, symbol),
                });
            }
        }
        if subscriptions.is_empty() {
            continue;
        }
        let feed = DXLinkFeed::new(client, contract, FeedOptions::default());
        monitor(feed.channel(), tx);
        feed.configure(FeedAcceptConfig {
            accept_data_format: Some(FeedDataFormat::Compact),
            accept_event_fields: Some(fields),
            ..FeedAcceptConfig::default()
        });
        feed.add_event_listener(Box::new(receive.clone()));
        feed.add_subscriptions(subscriptions);
        feeds.push(feed);
    }
    feeds
}

pub fn book(client: &dyn DXLinkClient, args: &Args, tx: Sender) -> DXLinkDepthOfMarket {
    let symbol = args.symbols[0].clone();
    let parameters = DomParameters {
        symbol: symbol.clone(),
        sources: vec![args.source.clone()],
    };
    let book = DXLinkDepthOfMarket::new(client, parameters, DomOptions::default());
    monitor(book.channel(), &tx);
    book.add_snapshot_listener(Box::new(move |time, bids, asks| {
        let _ = tx.send(Ok(json!({
            "eventType": "DOM", "eventSymbol": symbol, "time": time,
            "bids": &bids[..bids.len().min(BOOK_DEPTH as usize)],
            "asks": &asks[..asks.len().min(BOOK_DEPTH as usize)]
        })));
    }));
    book.configure(DomAcceptConfig {
        accept_depth_limit: Some(BOOK_DEPTH),
        accept_order_fields: Some(vec!["price".into(), "size".into()]),
        ..DomAcceptConfig::default()
    });
    book
}

pub fn chart(client: &dyn DXLinkClient, args: &Args, script: &str, tx: Sender) -> DXLinkIndiChart {
    let indicator = IndiChartIndicator {
        lang: "dxscript".into(),
        content: script.into(),
    };
    let chart = DXLinkIndiChart::new(client, BTreeMap::from([("probe".into(), indicator)]));
    monitor(chart.channel(), &tx);
    let errors = tx.clone();
    chart.add_indicators_listener(Box::new(move |states| {
        if states
            .values()
            .any(|s| matches!(s, IndicatorState::Disabled { .. }))
        {
            let _ = errors.send(Err("INDICHART indicator disabled by server".into()));
        }
    }));
    let symbol = candle_symbol(&args.symbols[0]);
    chart.set_subscription(
        IndiChartSubscription {
            symbol: symbol.clone(),
            from_time: Some(history_start()),
        },
        None,
    );
    let snapshot = tx.clone();
    let name = symbol.clone();
    chart.add_indicators_snapshot_listener(Box::new(move |data| {
        let _ = snapshot.send(Ok(json!({
            "eventType": "INDICHART_INDICATORS_SNAPSHOT", "eventSymbol": name,
            "indicators": data.indicators, "pending": data.pending
        })));
    }));
    chart.add_update_listener(Box::new(move |data| {
        let _ = tx.send(Ok(json!({
            "eventType": "INDICHART_UPDATE", "eventSymbol": symbol,
            "indicators": data.indicators, "candles": data.candles, "pending": data.pending
        })));
    }));
    chart
}
