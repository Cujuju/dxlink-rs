# Local dxLink server

From the workspace root, run

```sh
cargo run -p mock-server
```

Point the client at `ws://127.0.0.1:8080` and connect without a token.
Use `--port 0` to pick a free port. The server prints the actual URL on startup.
It listens only on IPv4 loopback. Stop it with Ctrl+C.

```sh
cargo run -p mock-server -- --port 0 --mode drop
cargo run -p mock-server -- --auth accept --mode malformed
cargo run -p mock-server -- --auth reject
```

## Faults

Choose one `--mode`. The default is `normal`.

| Mode | Trigger and result |
| --- | --- |
| `drop` | Once per process, disconnect the first session to produce data. For FEED, DOM and INDICHART the server writes the batch first, but an abrupt disconnect can lose in-flight frames. RPC disconnects before the response so a retry can succeed. |
| `slow` | Wait one second before each batch of replies containing service data. Later requests on the same connection wait too. |
| `late` | Replay the channel's most recent data frame immediately after `CHANNEL_CLOSED`. Cancel a feed after its first event to try it. |
| `malformed` | Send invalid JSON immediately before the first data frame on each connection, then continue normally. |

## What matches the public demo

The [live tests](../tests/integration/live) and [observations in #9](https://github.com/Cujuju/dxlink-rs/issues/9)
cover the public handshake, FEED and DOM. Short reads of demo version `1.0-2.12.1`
also checked field filtering, FULL defaults and source errors.

- `--auth public` is the default. SETUP gets an immediate authorized state.
- FEED accepts AUTO, TICKER, HISTORY and STREAM. It defaults to FULL and supports
  COMPACT in the negotiated field order. Request `eventSymbol` and `eventType`
  when specifying fields for typed events. Unknown fields are dropped. Orders use
  `side`, candles use `vwap`, and Trade and TradeETH include `tradeId` by default.
- Subscribe to Order with source `ntv` for BUY and SELL. An omitted source gets
  `BAD_ACTION` and leaves the channel open.
- DOM accepts `sources: ["ntv"]`. An unknown source like `zzz` gets `BAD_ACTION`,
  an overlong name gets `INVALID_MESSAGE`, and only that channel closes.

## Local fixtures and limits

All prices and times are synthetic. Each FEED add returns a finite snapshot, with
the same delivery policy on all four contracts. Candles use the requested `fromTime`
when present. A DOM setup returns up to ten levels per side. There is no ongoing
market simulation or aggregation. The five event types without demo data in #9,
`BTC/USD:GDAX` and unsupported Order sources stay silent.

Token login, INDICHART and RPC follow the [protocol notes](../docs/official-parity.md)
and [parity scenarios](../tests/parity/scenarios). They are **spec-based**, with
no live service verification. The faults and fixture results are local choices.

- `--auth accept` requires any nonempty test token. `--auth reject` rejects every
  AUTH with `UNAUTHORIZED` and closes the connection. Use dummy input only.
- INDICHART sends enabled indicator states, candle and indicator snapshots and
  one update per subscription. Each named indicator returns the close in
  `output.main`. Removal updates the active names. Scripts never execute and
  parameter values do not affect the fixture. Candle field selection applies
  to subscriptions received after setup. On open, the Rust client sends a
  stored subscription before setup, so its first snapshot uses all fields.
- RPC uses the service name and `parameters.methodName`. `Math.Add` accepts
  signed integers `a` and `b` and returns `{"sum":5}` for 2 and 3. `Ticks.Watch`
  sends `{"n":1}` and `{"n":2}` then closes. `Chat.Talk` echoes each JSON payload
  until cancellation.

The [integration harness](../tests/integration/mock_server.rs) uses the same
server with an ephemeral port and a recorder. Run `cargo test --workspace --all-features`
for the offline suite.
