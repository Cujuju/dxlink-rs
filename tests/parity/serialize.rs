use std::collections::BTreeMap;

use dxlink_rs::core::{
    AuthState, ChannelMessage, ChannelState, ConnectionDetails, ConnectionState, DXLinkError,
};
use dxlink_rs::dom::{DomConfig, DomOrder};
use dxlink_rs::feed::{FeedConfig, FeedEvent};
use dxlink_rs::indichart::{
    IndiChartCandle, IndicatorParameterMeta, IndicatorResults, IndicatorState,
};
use dxlink_rs::rpc::RpcError;
use serde_json::{Map, Number, Value, json};

pub(crate) fn conn_state_str(s: ConnectionState) -> &'static str {
    match s {
        ConnectionState::NotConnected => "NOT_CONNECTED",
        ConnectionState::Connecting => "CONNECTING",
        ConnectionState::Connected => "CONNECTED",
    }
}

pub(crate) fn auth_state_str(s: AuthState) -> &'static str {
    match s {
        AuthState::Unauthorized => "UNAUTHORIZED",
        AuthState::Authorizing => "AUTHORIZING",
        AuthState::Authorized => "AUTHORIZED",
    }
}

pub(crate) fn chan_state_str(s: ChannelState) -> &'static str {
    match s {
        ChannelState::Requested => "REQUESTED",
        ChannelState::Opened => "OPENED",
        ChannelState::Closed => "CLOSED",
    }
}

pub(crate) fn dxlink_error(err: &DXLinkError) -> Value {
    let mut map = Map::from_iter([
        ("type".into(), err.error_type.as_str().into()),
        ("message".into(), err.message.clone().into()),
    ]);
    if let Some(code) = err.close_code {
        map.insert("closeCode".into(), code.into());
    }
    if err.is_final {
        map.insert("final".into(), true.into());
    }
    Value::Object(map)
}

pub(crate) fn rpc_error(err: &RpcError) -> Value {
    match err {
        RpcError::Channel(e) => dxlink_error(e),
        RpcError::Input(e) => json!({ "message": e.to_string() }),
        other => json!({ "message": other.to_string() }),
    }
}

pub(crate) fn connection_details(d: &ConnectionDetails) -> Value {
    strip_nulls(json!({
        "protocolVersion": d.protocol_version,
        "clientVersion": d.client_version,
        "serverVersion": d.server_version,
        "clientKeepaliveTimeout": d.client_keepalive_timeout,
        "serverKeepaliveTimeout": d.server_keepalive_timeout,
    }))
}

pub(crate) fn channel_message(channel_id: u64, msg: &ChannelMessage) -> Value {
    let mut map = msg.payload.clone();
    map.insert("type".into(), msg.message_type.clone().into());
    map.insert("channel".into(), channel_id.into());
    Value::Object(map)
}

pub(crate) fn feed_config(cfg: &FeedConfig) -> Value {
    json!({
        "aggregationPeriod": cfg.aggregation_period.and_then(Number::from_f64).map_or(Value::Null, Value::Number),
        "dataFormat": cfg.data_format.as_str(),
        "eventFields": cfg.event_fields,
    })
}

pub(crate) fn feed_events(events: &[FeedEvent]) -> Value {
    Value::Array(
        events
            .iter()
            .map(|ev| {
                let mut map: Map<String, Value> =
                    ev.iter().map(|(k, v)| (k.to_owned(), v.clone())).collect();
                map.insert("eventType".into(), ev.event_type().into());
                Value::Object(map)
            })
            .collect(),
    )
}

pub(crate) fn dom_config(cfg: &DomConfig) -> Value {
    json!({
        "aggregationPeriod": cfg.aggregation_period.and_then(Number::from_f64).map_or(Value::Null, Value::Number),
        "depthLimit": cfg.depth_limit,
        "dataFormat": "FULL",
        "orderFields": cfg.order_fields,
    })
}

pub(crate) fn dom_orders(orders: &[DomOrder]) -> Value {
    strip_nulls(serde_json::to_value(orders).unwrap())
}

pub(crate) fn chart_indicators(indicators: &BTreeMap<String, IndicatorState>) -> Value {
    Value::Object(
        indicators
            .iter()
            .map(|(name, state)| {
                let val = match state {
                    IndicatorState::Enabled {
                        in_parameters,
                        out_parameters,
                    } => json!({
                        "enabled": true,
                        "inParameters": in_parameters.iter().map(param_meta).collect::<Vec<_>>(),
                        "outParameters": out_parameters.iter().map(param_meta).collect::<Vec<_>>(),
                    }),
                    IndicatorState::Disabled {
                        script_error,
                        internal_error_message,
                    } => strip_nulls(json!({
                        "enabled": false,
                        "scriptError": script_error,
                        "internalErrorMessage": internal_error_message,
                    })),
                };
                (name.clone(), val)
            })
            .collect(),
    )
}

fn param_meta(meta: &IndicatorParameterMeta) -> Value {
    let (tag, inner) = match meta {
        IndicatorParameterMeta::Double(m) => ("DOUBLE", serde_json::to_value(m).unwrap()),
        IndicatorParameterMeta::String(m) => ("STRING", serde_json::to_value(m).unwrap()),
        IndicatorParameterMeta::Bool(m) => ("BOOL", serde_json::to_value(m).unwrap()),
        IndicatorParameterMeta::Color(m) => ("COLOR", serde_json::to_value(m).unwrap()),
        IndicatorParameterMeta::Source(m) => ("SOURCE", serde_json::to_value(m).unwrap()),
        IndicatorParameterMeta::Session(m) => ("SESSION", serde_json::to_value(m).unwrap()),
        IndicatorParameterMeta::Enum(m) => ("ENUM", serde_json::to_value(m).unwrap()),
        IndicatorParameterMeta::Unknown(v) => return v.clone(),
    };
    let mut val = strip_nulls(inner);
    if let Value::Object(map) = &mut val {
        map.insert("type".into(), tag.into());
    }
    val
}

pub(crate) fn candles(candles: &[IndiChartCandle]) -> Value {
    strip_nulls(serde_json::to_value(candles).unwrap())
}

pub(crate) fn indicator_results(results: &BTreeMap<String, IndicatorResults>) -> Value {
    strip_nulls(serde_json::to_value(results).unwrap())
}

fn strip_nulls(value: Value) -> Value {
    match value {
        Value::Object(map) => Value::Object(
            map.into_iter()
                .filter(|(_, v)| !v.is_null())
                .map(|(k, v)| (k, strip_nulls(v)))
                .collect(),
        ),
        Value::Array(arr) => Value::Array(arr.into_iter().map(strip_nulls).collect()),
        other => other,
    }
}
