use std::collections::{BTreeMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use dxlink_rs::feed::events::event_flags::{
    REMOVE, SNAPSHOT_BEGIN, SNAPSHOT_END, SNAPSHOT_SNIP, TX_PENDING,
};
use dxlink_rs::feed::events::{Candle, EventType, MarketEvent};
use dxlink_rs::{ConnectionState, DXLinkClient, FeedEvent};
use serde_json::{Value, json};
use tokio::time::{Instant, timeout_at};

use crate::args::Args;
use crate::{Receiver, Sender, services};

const TYPES: [EventType; 3] = [EventType::Quote, EventType::Trade, EventType::Candle];
const FORCED_RECONNECTS: u32 = 2;

#[cfg(test)]
mod tests;

#[derive(Default)]
struct History {
    began: bool,
    ended: bool,
    complete: bool,
    newest: Option<i64>,
    active: HashSet<i64>,
}

#[derive(Default)]
struct Ticker {
    previous: Option<FeedEvent>,
    repeats: u64,
}

#[derive(Default)]
struct Stats {
    counts: BTreeMap<&'static str, u64>,
    last: BTreeMap<&'static str, Duration>,
    max_gap: BTreeMap<&'static str, u128>,
    quotes: Ticker,
    trades: Ticker,
    history: History,
    prior: HashSet<i64>,
    snapshot_sizes: Vec<usize>,
    removals: u64,
    missing: usize,
    repeated_snapshots: u64,
    repeated_candles: u64,
    errors: Vec<String>,
    reconnects: Vec<Option<u128>>,
    started: Duration,
}

impl Stats {
    fn event(&mut self, raw: &FeedEvent, elapsed: Duration) -> Result<(), &'static str> {
        let event = MarketEvent::try_from(raw).map_err(|_| "invalid feed event")?;
        let kind = event.event_type().as_str();
        *self.counts.entry(kind).or_default() += 1;
        self.gap(kind, elapsed);
        self.last.insert(kind, elapsed);
        match event {
            MarketEvent::Candle(c) => self.candle(c)?,
            MarketEvent::Quote(_) | MarketEvent::Trade(_) => {
                let ticker = if matches!(event, MarketEvent::Quote(_)) {
                    &mut self.quotes
                } else {
                    &mut self.trades
                };
                if ticker.previous.as_ref() == Some(raw) {
                    ticker.repeats += 1;
                }
                ticker.previous = Some(raw.clone());
            }
            _ => return Err("unexpected feed event"),
        }
        if self.ready()
            && let Some(ms) = self.reconnects.last_mut()
        {
            ms.get_or_insert((elapsed - self.started).as_millis());
        }
        Ok(())
    }

    fn gap(&mut self, kind: &'static str, elapsed: Duration) {
        let last = self.last.get(kind).copied().unwrap_or_default();
        let max = self.max_gap.entry(kind).or_default();
        *max = (*max).max((elapsed - last).as_millis());
    }

    fn candle(&mut self, candle: Candle) -> Result<(), &'static str> {
        let index = candle.index.ok_or("candle without index")?;
        let flags = candle.event_flags.unwrap_or_default();
        let history = &mut self.history;
        if flags & SNAPSHOT_SNIP != 0 {
            return Err("truncated candle snapshot");
        }
        if flags & SNAPSHOT_BEGIN != 0 {
            if history.began {
                self.repeated_snapshots += 1;
            }
            history.began = true;
        } else if !history.began {
            return Err("missing candle snapshot start");
        }
        // The demo can remove and restore older indexes across batches in one transaction (#11).
        if flags & REMOVE != 0 {
            if history.active.remove(&index) {
                self.removals += 1;
            }
        } else {
            let time = candle.time.ok_or("candle without time")?;
            if !history.active.insert(index) && history.newest.is_some_and(|newest| time < newest) {
                self.repeated_candles += 1;
            }
            history.newest = Some(time.max(history.newest.unwrap_or(time)));
        }
        if flags & SNAPSHOT_END != 0 {
            if history.ended {
                return Err("extra candle snapshot end");
            }
            history.ended = true;
        }
        if history.ended && !history.complete && flags & TX_PENDING == 0 {
            history.complete = true;
            self.snapshot_sizes.push(history.active.len());
            self.missing += self.prior.difference(&history.active).count();
            if history.active.is_empty() {
                return Err("empty candle snapshot");
            }
        }
        Ok(())
    }

    fn ready(&self) -> bool {
        self.history.complete && self.quotes.previous.is_some() && self.trades.previous.is_some()
    }

    fn check_session(&mut self) {
        if self.quotes.previous.is_none() {
            self.errors.push("missing Quote".into());
        }
        if self.trades.previous.is_none() {
            self.errors.push("missing Trade".into());
        }
        if !self.history.complete {
            self.errors.push("incomplete Candle snapshot".into());
        }
    }

    fn reconnect(&mut self, elapsed: Duration) {
        self.check_session();
        self.started = elapsed;
        self.reconnects.push(None);
        self.quotes.previous = None;
        self.trades.previous = None;
        self.prior = std::mem::take(&mut self.history).active;
    }

    fn finish(mut self, elapsed: Duration, forced: u32) -> Value {
        self.check_session();
        if forced != FORCED_RECONNECTS || self.reconnects.len() != forced as usize {
            self.errors.push("unexpected number of reconnects".into());
        }
        for kind in TYPES {
            self.counts.entry(kind.as_str()).or_default();
            self.gap(kind.as_str(), elapsed);
        }
        let ok = self.errors.is_empty()
            && self.missing == 0
            && self.repeated_snapshots == 0
            && self.repeated_candles == 0;
        json!({
            "ok": ok, "elapsedMs": elapsed.as_millis(), "events": self.counts,
            "maxGapMs": self.max_gap, "missingCandles": self.missing,
            "snapshotCandles": self.snapshot_sizes, "candleRemovals": self.removals,
            "repeatedSnapshots": self.repeated_snapshots,
            "repeatedEvents": {"Candle": self.repeated_candles, "Quote": self.quotes.repeats, "Trade": self.trades.repeats},
            "forcedReconnects": forced, "reconnectMs": self.reconnects, "errors": self.errors
        })
    }
}

pub async fn run(
    client: &dyn DXLinkClient,
    args: &Args,
    duration: Duration,
    tx: Sender,
    mut rx: Receiver,
) -> Value {
    let start = Instant::now();
    let stats = Arc::new(Mutex::new(Stats::default()));
    let sessions = stats.clone();
    client.add_connection_state_change_listener(Box::new(move |state, previous| {
        if state == ConnectionState::Connecting && previous == ConnectionState::Connected {
            sessions.lock().unwrap().reconnect(start.elapsed());
        }
    }));
    let sink = stats.clone();
    let errors = tx.clone();
    let symbol = args.symbols[0].clone();
    let candles = services::candle_symbol(&symbol);
    let _feeds = services::feeds(client, args, &TYPES, &tx, move |batch| {
        let elapsed = start.elapsed();
        let mut stats = sink.lock().unwrap();
        for event in batch {
            let expected = if event.event_type() == EventType::Candle.as_str() {
                &candles
            } else {
                &symbol
            };
            if event.event_symbol() != Some(expected.as_str()) {
                let _ = errors.send(Err("unexpected event symbol".into()));
                break;
            }
            if let Err(error) = stats.event(event, elapsed) {
                let _ = errors.send(Err(error.into()));
                break;
            }
        }
    });
    client.connect(&args.url);
    let mut forced = 0;
    // Equal windows give the final replay as much time as the initial snapshot.
    for window in 1..=FORCED_RECONNECTS + 1 {
        let until = start + duration * window / (FORCED_RECONNECTS + 1);
        if let Ok(Some(Err(error))) = timeout_at(until, rx.recv()).await {
            stats.lock().unwrap().errors.push(error);
            break;
        }
        if window <= FORCED_RECONNECTS {
            forced += 1;
            client.reconnect();
        }
    }
    let stats = std::mem::take(&mut *stats.lock().unwrap());
    stats.finish(start.elapsed(), forced)
}
