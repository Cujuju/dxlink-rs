//! Plausibility checks. A misread field order in COMPACT data shows up here as an absurd value.

use std::ops::Range;

use dxlink_rs::feed::events::MarketEvent;

const PRICES: Range<f64> = 0.0..1_000_000.0;
const SIZES: Range<f64> = 0.0..f64::MAX;
const RATIOS: Range<f64> = 0.0..100.0;
/// 2001 to 2100, in epoch milliseconds.
const TIMES: Range<i64> = 1_000_000_000_000..4_102_444_800_000;
/// 1997 to 2079, in days since the epoch.
const DAY_IDS: Range<i64> = 10_000..40_000;

/// Absent and NaN both mean "no value".
fn number(symbol: &str, field: &str, value: Option<f64>, range: Range<f64>) {
    if let Some(v) = value.filter(|v| !v.is_nan()) {
        assert!(range.contains(&v), "{symbol}: implausible {field}={v}");
    }
}

/// Zero means "not set" for times and day ids.
fn stamp(symbol: &str, field: &str, value: Option<i64>, range: Range<i64>) {
    if let Some(v) = value.filter(|v| *v != 0) {
        assert!(range.contains(&v), "{symbol}: implausible {field}={v}");
    }
}

pub(super) fn event(event: &MarketEvent) {
    match event {
        MarketEvent::Quote(e) => {
            number(&e.event_symbol, "bidPrice", e.bid_price, PRICES);
            number(&e.event_symbol, "askPrice", e.ask_price, PRICES);
            number(&e.event_symbol, "bidSize", e.bid_size, SIZES);
            number(&e.event_symbol, "askSize", e.ask_size, SIZES);
        }
        MarketEvent::Trade(e) => {
            stamp(&e.event_symbol, "time", e.time, TIMES);
            number(&e.event_symbol, "price", e.price, PRICES);
            number(&e.event_symbol, "size", e.size, SIZES);
            number(&e.event_symbol, "dayVolume", e.day_volume, SIZES);
        }
        MarketEvent::TradeETH(e) => {
            stamp(&e.event_symbol, "time", e.time, TIMES);
            number(&e.event_symbol, "price", e.price, PRICES);
            stamp(&e.event_symbol, "dayId", e.day_id, DAY_IDS);
        }
        MarketEvent::TimeAndSale(e) => {
            stamp(&e.event_symbol, "time", e.time, TIMES);
            number(&e.event_symbol, "price", e.price, PRICES);
            number(&e.event_symbol, "size", e.size, SIZES);
        }
        MarketEvent::Candle(e) => {
            stamp(&e.event_symbol, "time", e.time, TIMES);
            number(&e.event_symbol, "open", e.open, PRICES);
            number(&e.event_symbol, "close", e.close, PRICES);
            number(&e.event_symbol, "volume", e.volume, SIZES);
            if let (Some(high), Some(low)) = (e.high, e.low) {
                assert!(
                    high >= low || high.is_nan() || low.is_nan(),
                    "{}: high {high} < low {low}",
                    e.event_symbol
                );
            }
        }
        MarketEvent::Summary(e) => {
            stamp(&e.event_symbol, "dayId", e.day_id, DAY_IDS);
            stamp(&e.event_symbol, "prevDayId", e.prev_day_id, DAY_IDS);
        }
        MarketEvent::Greeks(e) => {
            stamp(&e.event_symbol, "time", e.time, TIMES);
            number(&e.event_symbol, "price", e.price, PRICES);
            number(&e.event_symbol, "volatility", e.volatility, RATIOS);
            number(&e.event_symbol, "delta", e.delta, -1.01..1.01);
        }
        MarketEvent::TheoPrice(e) => {
            stamp(&e.event_symbol, "time", e.time, TIMES);
            number(&e.event_symbol, "price", e.price, PRICES);
            number(
                &e.event_symbol,
                "underlyingPrice",
                e.underlying_price,
                PRICES,
            );
        }
        MarketEvent::Underlying(e) => {
            number(&e.event_symbol, "volatility", e.volatility, RATIOS);
            number(&e.event_symbol, "callVolume", e.call_volume, SIZES);
            number(&e.event_symbol, "putVolume", e.put_volume, SIZES);
        }
        MarketEvent::Series(e) => {
            stamp(&e.event_symbol, "time", e.time, TIMES);
            stamp(&e.event_symbol, "expiration", e.expiration, DAY_IDS);
            number(&e.event_symbol, "volatility", e.volatility, RATIOS);
        }
        MarketEvent::Order(e) => {
            number(&e.event_symbol, "price", e.price, PRICES);
            number(&e.event_symbol, "size", e.size, SIZES);
        }
        _ => {}
    }
}
