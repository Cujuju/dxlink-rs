use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use dxlink_rs::core::LogLevel;
use dxlink_rs::dom::{
    DXLinkDepthOfMarket, DomAcceptConfig, DomDataFormat, DomOptions, DomParameters,
};
use dxlink_rs::feed::{
    DXLinkFeed, FeedAcceptConfig, FeedContract, FeedDataFormat, FeedOptions, FeedSubscription,
};
use dxlink_rs::indichart::{
    DXLinkIndiChart, IndiChartAcceptConfig, IndiChartDataFormat, IndiChartIndicator,
    IndiChartSubscription, IndicatorsParameters,
};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::driver::{ClientDriver, RefEntry, parse_field, push, req_str};
use crate::serialize as ser;

#[derive(Default, Deserialize)]
#[serde(default, rename_all = "camelCase")]
struct FeedOptsIn {
    space: Option<String>,
    feed: Option<String>,
    batch_subscriptions_time: Option<u64>,
    max_send_subscription_chunk_size: Option<usize>,
}

#[derive(Default, Deserialize)]
#[serde(default, rename_all = "camelCase")]
struct FeedAcceptIn {
    accept_aggregation_period: Option<f64>,
    accept_data_format: Option<FeedDataFormat>,
    accept_event_fields: Option<BTreeMap<String, Vec<String>>>,
}

#[derive(Default, Deserialize)]
#[serde(default, rename_all = "camelCase")]
struct DomAcceptIn {
    accept_aggregation_period: Option<f64>,
    accept_depth_limit: Option<u32>,
    accept_data_format: Option<DomDataFormat>,
    accept_order_fields: Option<Vec<String>>,
}

#[derive(Default, Deserialize)]
#[serde(default, rename_all = "camelCase")]
struct ChartSetupIn {
    accept_aggregation_period: Option<f64>,
    accept_data_format: Option<IndiChartDataFormat>,
    accept_candle_fields: Option<Vec<String>>,
}

impl ClientDriver {
    pub(crate) fn open_feed(&mut self, op: &Value) -> Result<(), String> {
        let rf = req_str(op, "ref")?;
        let contract: FeedContract = parse_field(op, "contract", json!("AUTO"))?;
        let inp: FeedOptsIn = parse_field(op, "options", json!({}))?;
        let mut opts = FeedOptions {
            log_level: LogLevel::Error,
            space: inp.space,
            feed: inp.feed,
            ..FeedOptions::default()
        };
        if let Some(ms) = inp.batch_subscriptions_time {
            opts.batch_subscriptions_time = Duration::from_millis(ms);
        }
        if let Some(sz) = inp.max_send_subscription_chunk_size {
            opts.max_send_subscription_chunk_size = sz;
        }
        let feed = DXLinkFeed::new(self.client.as_ref(), contract, opts);
        feed.add_state_change_listener(self.state_listener(rf));
        self.attach_channel_error(rf, &feed.channel());
        let (ev, r) = (Arc::clone(&self.events), rf.to_owned());
        feed.add_config_change_listener(Box::new(move |cfg| {
            push(
                &ev,
                json!({"event":"feedConfig","ref":r,"config":ser::feed_config(cfg)}),
            );
        }));
        let (ev, r) = (Arc::clone(&self.events), rf.to_owned());
        feed.add_event_listener(Box::new(move |events| {
            push(
                &ev,
                json!({"event":"feedEvents","ref":r,"events":ser::feed_events(events)}),
            );
        }));
        self.refs.insert(rf.to_owned(), RefEntry::Feed(feed));
        Ok(())
    }

    pub(crate) fn feed_configure(&self, op: &Value) -> Result<(), String> {
        let i: FeedAcceptIn = parse_field(op, "config", json!({}))?;
        self.ref_feed(req_str(op, "ref")?)?
            .configure(FeedAcceptConfig {
                accept_aggregation_period: i.accept_aggregation_period,
                accept_data_format: i.accept_data_format,
                accept_event_fields: i.accept_event_fields,
            });
        Ok(())
    }

    pub(crate) fn open_dom(&mut self, op: &Value) -> Result<(), String> {
        let rf = req_str(op, "ref")?;
        let p = op.get("parameters").ok_or("openDom missing parameters")?;
        let params = DomParameters {
            symbol: req_str(p, "symbol")?.to_owned(),
            sources: parse_field(p, "sources", json!([]))?,
        };
        let inp: FeedOptsIn = parse_field(op, "options", json!({}))?;
        let opts = DomOptions {
            log_level: LogLevel::Error,
            space: inp.space,
            feed: inp.feed,
        };
        let dom = DXLinkDepthOfMarket::new(self.client.as_ref(), params, opts);
        dom.add_state_change_listener(self.state_listener(rf));
        self.attach_channel_error(rf, &dom.channel());
        let (ev, r) = (Arc::clone(&self.events), rf.to_owned());
        dom.add_config_change_listener(Box::new(move |cfg| {
            push(
                &ev,
                json!({"event":"domConfig","ref":r,"config":ser::dom_config(cfg)}),
            );
        }));
        let (ev, r) = (Arc::clone(&self.events), rf.to_owned());
        dom.add_snapshot_listener(Box::new(move |time, bids, asks| {
            push(&ev, json!({"event":"domSnapshot","ref":r,"time":time,"bids":ser::dom_orders(bids),"asks":ser::dom_orders(asks)}));
        }));
        self.refs.insert(rf.to_owned(), RefEntry::Dom(dom));
        Ok(())
    }

    pub(crate) fn dom_configure(&self, op: &Value) -> Result<(), String> {
        let i: DomAcceptIn = parse_field(op, "config", json!({}))?;
        self.ref_dom(req_str(op, "ref")?)?
            .configure(DomAcceptConfig {
                accept_aggregation_period: i.accept_aggregation_period,
                accept_depth_limit: i.accept_depth_limit,
                accept_data_format: i.accept_data_format,
                accept_order_fields: i.accept_order_fields,
            });
        Ok(())
    }

    pub(crate) fn open_chart(&mut self, op: &Value) -> Result<(), String> {
        let rf = req_str(op, "ref")?;
        let inds: BTreeMap<String, IndiChartIndicator> = parse_field(op, "indicators", json!({}))?;
        let chart = DXLinkIndiChart::new(self.client.as_ref(), inds);
        chart.add_state_change_listener(self.state_listener(rf));
        self.attach_channel_error(rf, &chart.channel());
        let (ev, r) = (Arc::clone(&self.events), rf.to_owned());
        chart.add_indicators_listener(Box::new(move |i| {
            push(
                &ev,
                json!({"event":"chartIndicators","ref":r,"indicators":ser::chart_indicators(i)}),
            );
        }));
        let (ev, r) = (Arc::clone(&self.events), rf.to_owned());
        chart.add_update_listener(Box::new(move |u| {
            push(&ev, json!({"event":"chartUpdate","ref":r,"candles":ser::candles(&u.candles),"indicators":ser::indicator_results(&u.indicators),"pending":u.pending}));
        }));
        let (ev, r) = (Arc::clone(&self.events), rf.to_owned());
        chart.add_candle_snapshot_listener(Box::new(move |s| {
            push(&ev, json!({"event":"chartCandleSnapshot","ref":r,"candles":ser::candles(&s.candles),"reset":s.reset,"pending":s.pending}));
        }));
        let (ev, r) = (Arc::clone(&self.events), rf.to_owned());
        chart.add_indicators_snapshot_listener(Box::new(move |s| {
            push(&ev, json!({"event":"chartIndicatorsSnapshot","ref":r,"indicators":ser::indicator_results(&s.indicators),"pending":s.pending}));
        }));
        self.refs.insert(rf.to_owned(), RefEntry::Chart(chart));
        Ok(())
    }

    pub(crate) fn chart_setup(&self, op: &Value) -> Result<(), String> {
        let i: ChartSetupIn = parse_field(op, "setup", json!({}))?;
        self.ref_chart(req_str(op, "ref")?)?
            .setup(IndiChartAcceptConfig {
                accept_aggregation_period: i.accept_aggregation_period,
                accept_data_format: i.accept_data_format,
                accept_candle_fields: i.accept_candle_fields,
            });
        Ok(())
    }

    pub(crate) fn chart_subscribe(&self, op: &Value) -> Result<(), String> {
        let sub: IndiChartSubscription = parse_field(op, "subscription", Value::Null)?;
        let params: IndicatorsParameters = parse_field(op, "indicatorsParameters", json!({}))?;
        self.ref_chart(req_str(op, "ref")?)?
            .set_subscription(sub, Some(params));
        Ok(())
    }
}

pub(crate) fn expand_subs(op: &Value) -> Result<Vec<FeedSubscription>, String> {
    if let Some(s) = op.get("generate").and_then(Value::as_object) {
        let ty = s
            .get("type")
            .and_then(Value::as_str)
            .ok_or("generate missing type")?;
        let pfx = s
            .get("prefix")
            .and_then(Value::as_str)
            .ok_or("generate missing prefix")?;
        let n = s
            .get("count")
            .and_then(Value::as_u64)
            .ok_or("generate missing count")?;
        return Ok((0..n)
            .map(|i| FeedSubscription::new(ty, format!("{pfx}{i}")))
            .collect());
    }
    parse_field(op, "subscriptions", Value::Null)
}
