# probe

From the workspace root, run `cargo run -p probe` to stream AAPL quotes and trades.
The [public demo](https://github.com/Cujuju/dxlink-rs/issues/9) needs no login and
runs about 15 minutes behind the market. Outside market hours you may see only
the initial snapshot. Press Ctrl+C to stop.

```sh
cargo run -p probe -- feed --types Quote,Trade --symbol AAPL --symbol MSFT --json
cargo run -p probe -- feed --types Candle --symbol 'AAPL{=5m}' --duration 10
cargo run -p probe -- book --symbol MSFT --source ntv
cargo run -p probe -- chart --url ws://localhost:8080 --script 'plot(sma(close, 14))'
cargo run -p probe -- soak --duration 180 --json
```

Use `--json` for one JSON object per line on stdout. Diagnostics go to stderr.
Print modes exit with an error on a server or channel error, or if no data
arrives within 20 seconds or the requested duration, whichever comes first.

- **feed** accepts case-sensitive [event type names](../src/feed/events/mod.rs).
  Candle and TimeAndSale request six days of history. The demo returns only
  recent TimeAndSale events. Plain candle symbols use five-minute bars.
  Orders use `--source` (default `ntv`).
- **book** shows up to five levels per side. The demo supports only `ntv`.
- **chart** prints indicator snapshots and updates. The demo rejects INDICHART.
  Use a compatible server with dxscript support. The default script plots a
  14-bar simple moving average.

All modes accept `--url`. For a server requiring authentication, set
`DXLINK_API_TOKEN` in the process environment and use a trusted `wss://` endpoint.
The default demo ignores this variable. The CLI rejects token flags and URLs
with user information, queries or fragments.

## Reading a soak report

`soak --duration SECONDS` follows one equity (default AAPL) and calls the client's
`reconnect()` at one-third and two-thirds of the run. Allow time for a fresh
snapshot in each third. It keeps the original subscriptions and history start.

- `events` counts all deliveries by type, including expected snapshot replays.
  `reconnectMs` measures from reconnect until Quote, Trade and a complete Candle
  snapshot have returned. A null entry means recovery was incomplete.
- `maxGapMs` is the longest silence per type, including the start and end of the
  run. A quiet market can cause long gaps. `missingCandles` counts indexes seen
  before reconnect that are absent from the next completed snapshot.
- `snapshotCandles` gives each completed snapshot's size after applying
  [indexed transactions](https://docs.dxfeed.com/dxfeed/api/com/dxfeed/event/IndexedEvent.html).
  `candleRemovals` counts removed active indexes. A restoration after a removal
  is a replacement and does not count as a repeat.
- `repeatedSnapshots` counts extra snapshot starts on the same connection.
  `repeatedEvents` counts consecutive identical quotes or trades by type within
  a connection, and [repeated older active candle indexes](https://github.com/Cujuju/dxlink-rs/issues/11).
  Updates to the newest bar are normal.

The exit status is nonzero for errors, unexpected reconnect counts, a missing
event type in any session, incomplete or repeated snapshots, missing candles or
repeated older candles. Silence and identical ticker values are diagnostic.
Transport errors, channel errors and invalid events delivered to the probe end
the run early with a report. The probe cannot count malformed frames the
library drops before delivery.
