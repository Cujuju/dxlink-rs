use serde_json::{Map, Value, json};

use super::{error, expected};

const BOOK_DEPTH: u64 = 10;
const PRICE_STEP: f64 = 0.01;
const MAX_SOURCE_LEN: usize = 4;

pub(super) fn validate_source(ch: u64, sources: &Value) -> Result<(), Value> {
    let malformed = || error(ch, "INVALID_MESSAGE", "Incorrect initialization parameters");
    let sources = sources
        .as_array()
        .filter(|s| !s.is_empty())
        .ok_or_else(malformed)?;
    for source in sources {
        let name = source.as_str().ok_or_else(malformed)?;
        if name.is_empty()
            || name.len() > MAX_SOURCE_LEN
            || !name.bytes().all(|c| c.is_ascii_alphanumeric())
        {
            return Err(malformed());
        }
        if name != "ntv" {
            return Err(error(ch, "BAD_ACTION", "Unsupported source"));
        }
    }
    Ok(())
}

pub(super) fn dom(ch: u64, request: &Value) -> Vec<Value> {
    let depth = request["acceptDepthLimit"]
        .as_u64()
        .unwrap_or(BOOK_DEPTH)
        .min(BOOK_DEPTH);
    let period = request["acceptAggregationPeriod"]
        .as_f64()
        .unwrap_or_default();
    let side = |best: f64, step: f64, size: f64| -> Vec<Value> {
        (0..depth)
            .map(|i| json!({"price":best + step * i as f64, "size":size}))
            .collect()
    };
    vec![
        json!({"channel":ch, "type":"DOM_CONFIG", "depthLimit":depth, "aggregationPeriod":period,
            "orderFields":["price","size"], "dataFormat":"FULL"}),
        json!({"channel":ch, "type":"DOM_SNAPSHOT", "time":expected::TIME,
            "bids":side(expected::BID_PRICE, -PRICE_STEP, expected::BID_SIZE),
            "asks":side(expected::ASK_PRICE, PRICE_STEP, expected::ASK_SIZE)}),
    ]
}

const CANDLE_FIELDS: &[&str] = &[
    "eventSymbol",
    "index",
    "time",
    "open",
    "high",
    "low",
    "close",
    "volume",
];

pub(super) struct Chart {
    names: Vec<String>,
    fields: Vec<&'static str>,
}

impl Chart {
    pub fn new(indicators: &Value) -> Self {
        let names = indicators
            .as_object()
            .into_iter()
            .flat_map(|map| map.keys().cloned())
            .collect();
        Self {
            names,
            fields: CANDLE_FIELDS.to_vec(),
        }
    }

    fn indicators(&self, value: Value) -> Map<String, Value> {
        self.names
            .iter()
            .map(|name| (name.clone(), value.clone()))
            .collect()
    }

    fn states(&self, ch: u64) -> Value {
        let enabled = json!({"enabled":true, "inParameters":[], "outParameters":[]});
        json!({"channel":ch, "type":"INDICHART_INDICATORS","indicators":self.indicators(enabled)})
    }

    pub fn handle(&mut self, ch: u64, kind: &str, request: &Value) -> Vec<Value> {
        match kind {
            "INDICHART_SETUP" => {
                if let Some(names) = request["acceptCandleFields"].as_array() {
                    self.fields = CANDLE_FIELDS
                        .iter()
                        .copied()
                        .filter(|field| names.iter().any(|name| name == *field))
                        .collect();
                }
                let period = request["acceptAggregationPeriod"]
                    .as_f64()
                    .unwrap_or_default();
                vec![
                    json!({"channel":ch,"type":"INDICHART_CONFIG","dataFormat":"FULL",
                    "aggregationPeriod":period,"candleFields":self.fields}),
                ]
            }
            "INDICHART_REMOVE_INDICATORS" => {
                if let Some(remove) = request["indicators"].as_array() {
                    self.names.retain(|name| !remove.iter().any(|v| v == name));
                }
                vec![self.states(ch)]
            }
            "INDICHART_SUBSCRIPTION" => {
                let sub = &request["subscription"];
                let time = sub["fromTime"].as_i64().unwrap_or(expected::TIME);
                let candle = |close: f64| {
                    let mut bar = json!({"eventSymbol":sub["symbol"], "index":time, "time":time,
                        "open":expected::OPEN, "high":expected::HIGH, "low":expected::LOW,
                        "close":close, "volume":expected::VOLUME});
                    bar.as_object_mut()
                        .unwrap()
                        .retain(|key, _| self.fields.contains(&key.as_str()));
                    bar
                };
                let outputs = |close: f64| self.indicators(json!({"output":{"main":[close]}}));
                vec![
                    self.states(ch),
                    json!({"channel":ch, "type":"INDICHART_CANDLE_SNAPSHOT", "reset":true,
                        "pending":false, "candles":[candle(expected::CLOSE)]}),
                    json!({"channel":ch, "type":"INDICHART_INDICATORS_SNAPSHOT", "pending":false,
                        "indicators":outputs(expected::CLOSE)}),
                    json!({"channel":ch, "type":"INDICHART_UPDATE", "pending":false,
                        "candles":[candle(expected::HIGH)], "indicators":outputs(expected::HIGH)}),
                ]
            }
            _ => vec![error(ch, "BAD_ACTION", "Unexpected chart message")],
        }
    }
}

pub(super) enum Rpc {
    Add,
    Watch,
    Talk,
}

impl Rpc {
    pub fn new(service: &str, method: &Value) -> Option<Self> {
        match (service, method.as_str()?) {
            ("Math", "Add") => Some(Self::Add),
            ("Ticks", "Watch") => Some(Self::Watch),
            ("Chat", "Talk") => Some(Self::Talk),
            _ => None,
        }
    }

    pub fn call(&self, ch: u64, payload: &Value) -> Vec<Value> {
        let data = |payload: Value| json!({"channel":ch,"type":"CHANNEL_DATA","payload":payload});
        match self {
            Self::Add => {
                let sum = payload["a"]
                    .as_i64()
                    .zip(payload["b"].as_i64())
                    .and_then(|(a, b)| a.checked_add(b));
                match sum {
                    Some(sum) => vec![data(json!({"sum":sum}))],
                    None => vec![error(
                        ch,
                        "BAD_ACTION",
                        "Expected a and b with a signed 64-bit sum",
                    )],
                }
            }
            Self::Watch => vec![data(json!({"n":1})), data(json!({"n":2}))],
            Self::Talk => vec![data(payload.clone())],
        }
    }
}
