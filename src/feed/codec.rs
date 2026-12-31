//! Wire message encoding and decoding for the FEED service.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use serde_json::{Map, Number, Value};

use crate::core::{ChannelMessage, Logger};

use super::event::FeedEvent;
use super::types::{FeedAcceptConfig, FeedConfig, FeedDataFormat, FeedSubscription};

pub(crate) const MSG_FEED_SETUP: &str = "FEED_SETUP";
pub(crate) const MSG_FEED_CONFIG: &str = "FEED_CONFIG";
pub(crate) const MSG_FEED_SUBSCRIPTION: &str = "FEED_SUBSCRIPTION";
pub(crate) const MSG_FEED_DATA: &str = "FEED_DATA";

/// Cached shared wire schema for one event type in COMPACT mode.
pub(crate) type CompactSchema = BTreeMap<String, (Arc<str>, Arc<[String]>)>;

/// One chunked `FEED_SUBSCRIPTION` frame prior to JSON serialization.
pub(crate) struct SubscriptionChunk {
    pub(crate) reset: bool,
    pub(crate) remove: Vec<FeedSubscription>,
    pub(crate) add: Vec<FeedSubscription>,
}

/// Builds a `FEED_SETUP` message from `accept` filtered to `event_types`, or `None` if empty.
pub(crate) fn build_feed_setup(
    accept: &FeedAcceptConfig,
    event_types: &BTreeSet<String>,
    logger: &Logger,
) -> Option<ChannelMessage> {
    let mut payload = Map::new();

    if let Some(period) = accept.accept_aggregation_period {
        if let Some(num) = Number::from_f64(period) {
            payload.insert("acceptAggregationPeriod".to_owned(), Value::Number(num));
        } else {
            logger.warn(format!(
                "ignoring non-finite acceptAggregationPeriod: {period}"
            ));
        }
    }
    if let Some(format) = accept.accept_data_format {
        payload.insert(
            "acceptDataFormat".to_owned(),
            Value::String(format.as_str().to_owned()),
        );
    }

    if let Some(fields_map) = &accept.accept_event_fields {
        let mut filtered = Map::new();
        for event_type in event_types {
            if let Some(fields) = fields_map.get(event_type) {
                let arr = fields.iter().cloned().map(Value::String).collect();
                filtered.insert(event_type.clone(), Value::Array(arr));
            }
        }
        if !filtered.is_empty() {
            payload.insert("acceptEventFields".to_owned(), Value::Object(filtered));
        }
    }

    if payload.is_empty() {
        None
    } else {
        Some(ChannelMessage::new(MSG_FEED_SETUP, payload))
    }
}

// Estimated bytes per part of a FEED_SUBSCRIPTION frame. Recordings of the official library show
// the same split points with these values.
const ENTRY_BASE_SIZE: usize = 22;
const FROM_TIME_SIZE: usize = 13;
const RESET_SIZE: usize = 13;

/// Splits `removes` then `adds` into chunks whose estimated size reaches `limit`.
///
/// The size is checked after adding each entry, so a chunk can exceed `limit` by one entry.
pub(crate) fn chunk_subscriptions(
    reset: bool,
    removes: Vec<FeedSubscription>,
    adds: Vec<FeedSubscription>,
    limit: usize,
) -> Vec<SubscriptionChunk> {
    if removes.is_empty() && adds.is_empty() {
        return if reset {
            vec![SubscriptionChunk {
                reset: true,
                remove: Vec::new(),
                add: Vec::new(),
            }]
        } else {
            Vec::new()
        };
    }

    let mut chunks = Vec::new();
    let mut reset_pending = reset;
    let mut cur_remove = Vec::new();
    let mut cur_add = Vec::new();
    let mut cur_size = if reset { RESET_SIZE } else { 0 };

    for sub in removes {
        cur_size = cur_size.saturating_add(estimated_entry_size(&sub));
        cur_remove.push(sub);
        if cur_size >= limit {
            chunks.push(SubscriptionChunk {
                reset: reset_pending,
                remove: std::mem::take(&mut cur_remove),
                add: std::mem::take(&mut cur_add),
            });
            reset_pending = false;
            cur_size = 0;
        }
    }

    for sub in adds {
        cur_size = cur_size.saturating_add(estimated_entry_size(&sub));
        cur_add.push(sub);
        if cur_size >= limit {
            chunks.push(SubscriptionChunk {
                reset: reset_pending,
                remove: std::mem::take(&mut cur_remove),
                add: std::mem::take(&mut cur_add),
            });
            reset_pending = false;
            cur_size = 0;
        }
    }

    if !cur_remove.is_empty() || !cur_add.is_empty() {
        chunks.push(SubscriptionChunk {
            reset: reset_pending,
            remove: cur_remove,
            add: cur_add,
        });
    }

    chunks
}

/// Serializes one [`SubscriptionChunk`] into a `FEED_SUBSCRIPTION` [`ChannelMessage`].
pub(crate) fn encode_subscription_chunk(chunk: SubscriptionChunk) -> ChannelMessage {
    let mut payload = Map::new();
    if chunk.reset {
        payload.insert("reset".to_owned(), Value::Bool(true));
    }
    if !chunk.remove.is_empty() {
        let arr = chunk.remove.into_iter().map(subscription_value).collect();
        payload.insert("remove".to_owned(), Value::Array(arr));
    }
    if !chunk.add.is_empty() {
        let arr = chunk.add.into_iter().map(subscription_value).collect();
        payload.insert("add".to_owned(), Value::Array(arr));
    }
    ChannelMessage::new(MSG_FEED_SUBSCRIPTION, payload)
}

// Move the strings into the frame. Preserve FeedSubscription's serialized field order.
fn subscription_value(sub: FeedSubscription) -> Value {
    let mut entry = Map::new();
    entry.insert("type".into(), Value::String(sub.event_type));
    entry.insert("symbol".into(), Value::String(sub.symbol));
    if let Some(time) = sub.from_time {
        entry.insert("fromTime".into(), time.into());
    }
    if let Some(source) = sub.source {
        entry.insert("source".into(), Value::String(source));
    }
    Value::Object(entry)
}

/// Merges a `FEED_CONFIG` payload into `config` and updates `compact_schema`.
pub(crate) fn apply_feed_config(
    payload: &Map<String, Value>,
    config: &mut FeedConfig,
    compact_schema: &mut CompactSchema,
    logger: &Logger,
) {
    if let Some(val) = payload.get("aggregationPeriod") {
        match val.as_f64() {
            Some(period) => config.aggregation_period = Some(period),
            None => logger.warn(format!("ignoring invalid aggregationPeriod: {val}")),
        }
    }

    if let Some(val) = payload.get("dataFormat") {
        match val.as_str().and_then(FeedDataFormat::from_wire) {
            Some(fmt) => config.data_format = fmt,
            None => logger.warn(format!("ignoring unknown FEED_CONFIG dataFormat: {val}")),
        }
    }

    if let Some(val) = payload.get("eventFields") {
        if let Some(map) = val.as_object() {
            for (event_type, fields_val) in map {
                let Some(arr) = fields_val.as_array() else {
                    logger.warn(format!(
                        "ignoring non-array eventFields for {event_type}: {fields_val}"
                    ));
                    continue;
                };
                let mut fields = Vec::with_capacity(arr.len());
                let mut valid = true;
                for item in arr {
                    if let Some(name) = item.as_str() {
                        fields.push(name.to_owned());
                    } else {
                        logger.warn(format!(
                            "ignoring non-string field name for {event_type}: {item}"
                        ));
                        valid = false;
                        break;
                    }
                }
                if valid {
                    let type_arc: Arc<str> = Arc::from(event_type.as_str());
                    let names_arc: Arc<[String]> = Arc::from(fields.as_slice());
                    config.event_fields.insert(event_type.clone(), fields);
                    compact_schema.insert(event_type.clone(), (type_arc, names_arc));
                }
            }
        } else {
            logger.warn(format!("ignoring non-object eventFields: {val}"));
        }
    }
}

/// Decodes a `FEED_DATA` payload according to `format` and `compact_schema`.
pub(crate) fn decode_feed_data(
    payload: &Map<String, Value>,
    format: FeedDataFormat,
    compact_schema: &CompactSchema,
    logger: &Logger,
) -> Vec<FeedEvent> {
    let Some(items) = payload.get("data").and_then(Value::as_array) else {
        logger.warn("FEED_DATA missing array 'data' field");
        return Vec::new();
    };
    if items.is_empty() {
        return Vec::new();
    }

    match format {
        FeedDataFormat::Full => decode_full(items, logger),
        FeedDataFormat::Compact => decode_compact(items, compact_schema, logger),
    }
}

fn decode_full(items: &[Value], logger: &Logger) -> Vec<FeedEvent> {
    if !items.iter().all(Value::is_object) {
        logger.warn("received non-FULL FEED_DATA while configured for FULL format; dropping");
        return Vec::new();
    }
    let mut events = Vec::with_capacity(items.len());
    for item in items {
        if let Value::Object(map) = item {
            events.push(FeedEvent::from_full(map, events.last()));
        }
    }
    events
}

fn decode_compact(
    items: &[Value],
    compact_schema: &CompactSchema,
    logger: &Logger,
) -> Vec<FeedEvent> {
    if items.iter().all(Value::is_object) {
        logger.warn("received FULL FEED_DATA while configured for COMPACT format; dropping");
        return Vec::new();
    }

    let (pairs, remainder) = items.as_chunks::<2>();
    if !remainder.is_empty() {
        logger.warn(format!(
            "COMPACT FEED_DATA has odd element count ({}); dropping trailing entry",
            items.len()
        ));
    }

    let mut events = Vec::new();
    for [type_val, values_val] in pairs {
        let Some(event_type) = type_val.as_str() else {
            logger.warn(format!(
                "COMPACT FEED_DATA pair has non-string event type: {type_val}"
            ));
            continue;
        };
        let Some(values) = values_val.as_array() else {
            logger.warn(format!(
                "COMPACT FEED_DATA pair for {event_type} has non-array values"
            ));
            continue;
        };
        let Some((type_arc, names_arc)) = compact_schema.get(event_type) else {
            logger.warn(format!(
                "unknown event type '{event_type}' in COMPACT FEED_DATA; dropping pair"
            ));
            continue;
        };

        let field_count = names_arc.len();
        if field_count == 0 {
            if !values.is_empty() {
                logger.warn(format!(
                    "COMPACT FEED_DATA for {event_type} has {} values for 0 configured fields; dropping pair",
                    values.len()
                ));
            }
            continue;
        }

        if !values.len().is_multiple_of(field_count) {
            logger.warn(format!(
                "COMPACT FEED_DATA for {event_type} has {} values, not a multiple of {field_count} fields; dropping pair",
                values.len()
            ));
            continue;
        }

        events.reserve(values.len() / field_count);
        for row in values.chunks_exact(field_count) {
            events.push(FeedEvent::new(
                Arc::clone(type_arc),
                Arc::clone(names_arc),
                row.to_vec(),
            ));
        }
    }

    events
}

fn estimated_entry_size(sub: &FeedSubscription) -> usize {
    let source = sub.source.as_ref().map_or(0, |s| s.len() + 1);
    let from_time = sub.from_time.map_or(0, |_| FROM_TIME_SIZE);
    ENTRY_BASE_SIZE + sub.event_type.len() + sub.symbol.len() + source + from_time
}
