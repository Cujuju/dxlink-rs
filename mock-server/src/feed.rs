use std::collections::{HashMap, hash_map::Entry};

use dxlink_rs::feed::events::EventType;
use dxlink_rs::feed::events::event_flags::{SNAPSHOT_BEGIN, SNAPSHOT_END};
use serde_json::{Map, Value, json};

use super::{Behaviour, error};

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

const FIRST_BURST_BID: f64 = 100.0;

#[derive(Default)]
pub(super) struct Feed {
    compact: bool,
    period: f64,
    fields: HashMap<EventType, Vec<&'static str>>,
}

fn wire_fields(event: EventType, requested: Option<&[Value]>) -> Vec<&'static str> {
    let mut available: Vec<_> = event
        .fields()
        .iter()
        .copied()
        .filter(|name| !matches!(*name, "VWAP" | "orderSide"))
        .collect();
    // The demo places tradeId immediately before price.
    if matches!(event, EventType::Trade | EventType::TradeETH)
        && let Some(pos) = available.iter().position(|name| *name == "price")
    {
        available.insert(pos, "tradeId");
    }
    match requested {
        None => available,
        Some(names) => names
            .iter()
            .filter_map(|name| available.iter().copied().find(|&field| name == field))
            .collect(),
    }
}

impl Feed {
    fn config(&self, ch: u64, fields: Value) -> Value {
        let format = if self.compact { "COMPACT" } else { "FULL" };
        json!({"channel":ch, "type":"FEED_CONFIG", "dataFormat":format,
            "aggregationPeriod":self.period, "eventFields":fields})
    }

    pub fn setup(&mut self, ch: u64, request: &Value) -> Value {
        if let Some(format) = request["acceptDataFormat"].as_str() {
            self.compact = format == "COMPACT";
        }
        if let Some(period) = request["acceptAggregationPeriod"].as_f64() {
            self.period = period;
        }
        let mut fields = json!({});
        if let Some(map) = request["acceptEventFields"].as_object() {
            for (name, list) in map {
                if let Ok(event) = name.parse() {
                    let order = wire_fields(event, list.as_array().map(Vec::as_slice));
                    fields[name] = json!(order);
                    self.fields.insert(event, order);
                }
            }
        }
        self.config(ch, fields)
    }

    pub fn subscribe(&mut self, ch: u64, request: &Value, mode: Behaviour) -> Vec<Value> {
        let mut replies = Vec::new();
        // Snapshots are finite. There is no background stream to stop on remove or reset.
        for sub in request["add"].as_array().into_iter().flatten() {
            let name = sub["type"].as_str().unwrap_or_default();
            let Ok(event) = name.parse::<EventType>() else {
                replies.push(error(ch, "BAD_ACTION", "Unknown event type"));
                continue;
            };
            if event == EventType::Order && sub["source"].is_null() {
                replies.push(error(
                    ch,
                    "BAD_ACTION",
                    "A source must be specified for event types: Order.",
                ));
                continue;
            }
            let symbol = sub["symbol"].as_str().unwrap_or_default();
            if symbol == "BTC/USD:GDAX"
                || (event == EventType::Order && sub["source"] != "ntv")
                || matches!(
                    event,
                    EventType::SpreadOrder
                        | EventType::AnalyticOrder
                        | EventType::OptionSale
                        | EventType::Message
                        | EventType::Configuration
                )
            {
                continue;
            }
            if let Entry::Vacant(entry) = self.fields.entry(event) {
                let fields = entry.insert(wire_fields(event, None));
                let report = json!({(name): fields});
                replies.push(self.config(ch, report));
            }
            let fields = &self.fields[&event];
            if fields.is_empty() {
                continue;
            }
            let batches = if mode == Behaviour::MultiBatch {
                MULTI_BATCH_COUNT
            } else {
                1
            };
            for batch in 0..batches {
                let mut rows = Vec::new();
                let count = match event {
                    EventType::Candle if mode == Behaviour::HistoryBurst => HISTORY_BURST_BARS,
                    EventType::Order => 2,
                    _ => 1,
                };
                for pos in 0..count {
                    let mut row = fixture(event, symbol, sub["fromTime"].as_i64(), pos, count);
                    if mode == Behaviour::MultiBatch {
                        row["bidPrice"] = json!(FIRST_BURST_BID + batch as f64);
                    }
                    if self.compact {
                        rows.extend(fields.iter().map(|&field| row[field].clone()));
                    } else {
                        let mut full = Map::new();
                        for &field in fields {
                            full.insert(field.to_owned(), row[field].clone());
                        }
                        rows.push(Value::Object(full));
                    }
                }
                let data = if self.compact {
                    json!([name, rows])
                } else {
                    Value::Array(rows)
                };
                replies.push(json!({"channel":ch, "type":"FEED_DATA", "data":data}));
            }
        }
        replies
    }
}

fn fixture(event: EventType, symbol: &str, from: Option<i64>, pos: usize, count: usize) -> Value {
    use expected::*;
    let mut time = from.unwrap_or(TIME);
    let mut flags = 0;
    if matches!(event, EventType::Candle | EventType::Order) || from.is_some() {
        if pos == 0 {
            flags |= SNAPSHOT_BEGIN;
        }
        if pos + 1 == count {
            flags |= SNAPSHOT_END;
        }
    }
    if event == EventType::Candle {
        time = time.saturating_add((count - pos - 1) as i64 * BAR_PERIOD_MS);
    }
    let mut row = json!({
        "eventType":event.as_str(), "eventSymbol":symbol, "eventTime":0,
        "time":time, "eventFlags":flags, "index":time, "sequence":3,
        "bidPrice":BID_PRICE, "askPrice":ASK_PRICE, "bidSize":BID_SIZE, "askSize":ASK_SIZE,
        "bidTime":time, "askTime":time, "price":PRICE, "size":SIZE, "tradeId":1,
        "dayVolume":DAY_VOLUME, "dayId":DAY_ID, "dayClosePrice":DAY_CLOSE_PRICE,
        "description":DESCRIPTION, "count":42, "open":OPEN, "high":HIGH, "low":LOW,
        "close":CLOSE, "volume":VOLUME, "vwap":VWAP, "volatility":0.25, "delta":0.5,
        "underlyingPrice":PRICE, "callVolume":1000, "putVolume":800, "expiration":DAY_ID + 30,
        "extendedTradingHours":event == EventType::TradeETH
    });
    if event == EventType::Order {
        let buy = pos == 0;
        row["source"] = json!("ntv");
        row["index"] = json!(count - pos);
        row["side"] = json!(if buy { "BUY" } else { "SELL" });
        row["price"] = json!(if buy { BID_PRICE } else { ASK_PRICE });
    }
    row
}
