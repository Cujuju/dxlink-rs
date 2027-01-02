# dxlink-rs

Unofficial Rust client and experimental Node.js/TypeScript native bindings for the dxLink WebSocket protocol, matching the services, wire format, and lifecycle of dxFeed's `@dxfeed/dxlink-api` 0.10.0. Not affiliated with or endorsed by dxFeed.

**Status:** Early alpha (`0.4.0-alpha.2`) · **Rust:** 1.88+ (Edition 2024) · **Node:** 24+ (Node-API 10) · **License:** MIT

[Quick start (Rust)](#quick-start-rust) · [Node / TypeScript](#typescript--nodejs-bindings) · [Architecture](#architecture) · [Benchmarks](#performance-benchmarks) · [Caveats](#caveats-and-gotchas) · [Development](#development-and-verification)

---

## Repository map

| Path | Role | Docs |
| --- | --- | --- |
| `src/` (`dxlink-rs`) | Core Rust client: WebSocket transport, `FEED`, `DOM`, `INDICHART`, `RPC`, optional `protobuf` | [Parity contract](docs/official-parity.md) |
| `bindings/node/` (`dxlink-node`) | Experimental Node-API 10 CJS add-on + TypeScript declarations (`openFeed`, `openSession`) | [Node binding guide](bindings/node/README.md) |
| `dxlink-rs-build/` | `prost-build` service generator for typed protobuf RPC clients | [Generator README](dxlink-rs-build/README.md) |
| `probe/` | CLI tool to probe live servers, stream JSONL, and run reconnect soaks | [Probe guide](probe/README.md) |
| `mock-server/` | Standalone mock dxLink WebSocket server shared with integration tests | [Mock server README](mock-server/README.md) |
| `examples/miscellaneous/` | Runnable `basic` streaming example | [Examples README](examples/README.md) |
| `tests/parity/` | Golden-session parity suite recorded from `@dxfeed/dxlink-api` 0.10.0 | [Parity README](tests/parity/README.md) |

> Migrating from the original `dxlink` 0.3 crate? See [docs/migration-0.4.md](docs/migration-0.4.md).

---

## Architecture

```mermaid
flowchart LR
    WS["WebSocketConnector\n(tokio-tungstenite or custom)"]
    Client["DXLinkWebSocketClient\nSETUP · AUTH · KEEPALIVE\nReconnect · Odd Channel IDs"]
    Feed["DXLinkFeed\nCOMPACT / FULL · 17 event types"]
    Dom["DXLinkDepthOfMarket\nOrder book snapshots"]
    Indi["DXLinkIndiChart\nCandles & indicator scripts"]
    Rpc["RpcService / protobuf\nUnary, server & bidi streams"]
    Node["bindings/node (dxlink.node)\nTokio worker · Bounded queue (256)\nopenFeed · openSession"]

    WS <--> Client
    Client <--> Feed
    Client <--> Dom
    Client <--> Indi
    Client <--> Rpc
    Feed --> Node
```

Key design invariants (full specification in [docs/official-parity.md](docs/official-parity.md)):

- **Synchronous, thread-safe handles:** Public methods on clients, channels, and services are synchronous, take `&self`, and are cheap to `Clone`. State transitions are visible immediately when a call returns.
- **Ordered, lock-free effect dispatch:** State changes and their outbound frames / listener notifications are queued under one lock and drained in order with no lock held, so listeners can safely call `close()`, `connect()`, or mutate subscriptions.
- **Deterministic ownership:** Dropping the last handle of a service (`DXLinkFeed`, `DXLinkDepthOfMarket`, `DXLinkIndiChart`) closes its channel (active streams count as handles). Dropping the last client handle disconnects the socket.
- **Fast flat-JSON decoding:** The default connector decodes minified `FEED_DATA` (`COMPACT` and `FULL`) directly and falls back to `serde_json` for non-standard envelopes or nested payloads.
- **Token redaction:** Auth tokens are never logged and are replaced with `<redacted>` if echoed in server errors or close reasons. URLs are logged without credentials, query strings, or fragments.

---

## Performance benchmarks

Loopback comparison of native Rust (`dxlink-rs` listener), the Node/TS native bindings across all four delivery modes, and official JavaScript SDKs (`@dxfeed/dxlink-api` 0.10.0 and patched `@dxfeed/dxlink-websocket-client` 1.0.0-beta.4) on Apple M4 Max (Node 26.13.0, rustc 1.100.1, engine `51ec6db`, binding `c41ca05`, 7 displayed consumers across 231 trials from PR #24's 11-variant / 363-trial suite across 1, 32, and 256 events per message):

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/charts/benchmark-throughput-dark.svg">
  <img alt="Loopback Feed Throughput comparison in millions of events per second across 1, 32, and 256 events per message" src="docs/charts/benchmark-throughput-light.svg" width="880">
</picture>

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/charts/benchmark-latency-dark.svg">
  <img alt="Loopback Message Latency p50 and p99 comparison in microseconds across 1, 32, and 256 events per message" src="docs/charts/benchmark-latency-light.svg" width="880">
</picture>

**Takeaways:**

- **Native Rust (`dxlink-rs` listener)** leads across batched workloads: **5.049 M events/s** at 32 events/msg and **5.590 M events/s** at 256 events/msg (~1.51× `@dxfeed/dxlink-api` 0.10.0), with **62 / 86 µs** p50/p99 latency at 256 events/msg.
- **Node/TS bindings** beat both JS SDKs on median throughput at 32 and 256 events/msg (**3.60–3.73 M/s** at 32 events; **4.31–4.39 M/s** at 256 events). Both object modes beat the patched JS client in all 11 rounds at 32 and 256 events and have lower p99 than it at every width.
- **Float64Array modes (`packed` / `shared`)** cut 256-event latency to **91 / 122–124 µs** vs **97 / 148 µs** (`@dxfeed/dxlink-api`) and **98 / 157 µs** (patched `dxlink-websocket-client`). At 1 event/msg, throughput is close across JS, Rust, and Node object modes, while external buffers (`shared`) carry ~15% single-row overhead.

<details>
<summary>Verified benchmark table &amp; methodology (PR #24)</summary>

Each cell reports median **M events/s · p50 / p99 µs** across 11 rotated rounds in fresh warmed processes (231 trials for the 7 displayed consumers; PR #24's full 363-trial suite also ran the 4 delivery modes of an earlier "before" binding build, not shown). Latency includes loopback transport, consumption, and stdout acknowledgement; live networking and application handlers are excluded.

| Consumer | 1 event / msg | 32 events / msg | 256 events / msg |
| --- | ---: | ---: | ---: |
| `dxlink-rs` (Rust listener) | **0.553** · 17 / 26 | **5.049** · 23 / 35 | **5.590** · 62 / 86 |
| Node: `single` (single object) | **0.569** · 27 / 39 | 3.729 · 41 / 60 | 4.387 · 110 / 146 |
| Node: `batch` (object batch) | 0.547 · 27 / 41 | 3.697 · 41 / 63 | 4.311 · 110 / 146 |
| Node: `packed` (copied `Float64Array`) | 0.533 · 28 / 45 | 3.599 · 38 / 60 | 4.355 · 91 / 124 |
| Node: `shared` (external `Float64Array`) | 0.453 · 28 / 46 | 3.608 · 37 / 57 | 4.377 · 91 / 122 |
| `@dxfeed/dxlink-api` 0.10.0 | 0.531 · 19 / 39 | 3.386 · 34 / 68 | 3.707 · 97 / 148 |
| `@dxfeed/dxlink-websocket-client` 1.0.0-beta.4 (patched) | 0.535 · 24 / 51 | 2.998 · 36 / 75 | 3.622 · 98 / 157 |

See [bindings/node/README.md#benchmarks-and-replay](bindings/node/README.md#benchmarks-and-replay) to reproduce the loopback comparison, and [docs/performance.md](docs/performance.md) for Rust microbenchmarks and allocation profiles.

</details>

---

## Quick start (Rust)

Cargo only resolves pre-releases when pinned explicitly:

```toml
[dependencies]
dxlink-rs = "=0.4.0-alpha.2"
```

Import the crate as `dxlink_rs`.

### Cargo features

- **Default (none):** `core`, `websocket`, `feed`, `dom`, `indichart`, and `rpc`.
- **`protobuf`:** enables `dxlink_rs::protobuf` (`DynamicService`, `ServiceClient`, `MessageStream`) for canonical protobuf JSON over `CHANNEL_DATA`. Pair with `dxlink-rs-build` for generated `prost` clients.

### Stream real-time quotes and trades (`FEED`)

```rust
use std::collections::BTreeMap;
use dxlink_rs::feed::events::{EventType, MarketEvent};
use dxlink_rs::{
    ClientConfig, DXLinkClient, DXLinkFeed, DXLinkWebSocketClient, FeedAcceptConfig,
    FeedContract, FeedDataFormat, FeedOptions, FeedSubscription, StreamPolicy,
};
use futures_util::StreamExt;

#[tokio::main]
async fn main() {
    let client = DXLinkWebSocketClient::new(ClientConfig::default());
    // Optional: set a token for servers that require authentication.
    // client.set_auth_token(&token);
    client.connect("wss://demo.dxfeed.com/market-data/dxlink-ws");

    let feed = DXLinkFeed::new(&client, FeedContract::Auto, FeedOptions::default());
    let mut fields = BTreeMap::new();
    for kind in [EventType::Quote, EventType::Trade] {
        fields.insert(
            kind.as_str().to_owned(),
            kind.fields().iter().map(|s| (*s).to_owned()).collect(),
        );
    }
    feed.configure(FeedAcceptConfig {
        accept_aggregation_period: Some(0.1),
        accept_data_format: Some(FeedDataFormat::Compact),
        accept_event_fields: Some(fields),
    });

    let mut stream = feed.event_stream(StreamPolicy::Unbounded);
    feed.add_subscriptions([
        FeedSubscription::new("Quote", "AAPL"),
        FeedSubscription::new("Trade", "AAPL"),
    ]);

    if let Some(batch) = stream.next().await {
        for raw in &batch {
            if let Ok(event) = MarketEvent::try_from(raw) {
                println!("{event:?}");
            }
        }
    }

    feed.close();
    client.disconnect();
}
```

### Historical time-series data (`HISTORY`)

Open a `FeedContract::History` (or `Auto`) feed and subscribe with `FeedSubscription::time_series`. Snapshot boundaries use `feed::events::event_flags::SNAPSHOT_BEGIN` and `SNAPSHOT_END`:

```rust
use dxlink_rs::feed::events::{MarketEvent, event_flags};
use dxlink_rs::{
    ClientConfig, DXLinkClient, DXLinkFeed, DXLinkWebSocketClient, FeedContract, FeedOptions,
    FeedSubscription, StreamPolicy,
};
use futures_util::StreamExt;

async fn fetch_candles(url: &str, from_time: i64) {
    let client = DXLinkWebSocketClient::new(ClientConfig::default());
    client.connect(url);

    let feed = DXLinkFeed::new(&client, FeedContract::History, FeedOptions::default());
    let mut stream = feed.event_stream(StreamPolicy::Unbounded);
    feed.add_subscriptions([FeedSubscription::time_series("Candle", "AAPL{=5m}", from_time)]);

    while let Some(batch) = stream.next().await {
        for raw in &batch {
            if let Ok(MarketEvent::Candle(bar)) = MarketEvent::try_from(raw) {
                if bar.event_flags.unwrap_or(0) & event_flags::SNAPSHOT_END != 0 {
                    client.disconnect();
                    return;
                }
            }
        }
    }
}
```

### Errors and reconnect

Reconnect is enabled by default with randomized exponential backoff and replays open channels and subscriptions. Limit retries with `ClientConfig::max_reconnect_attempts`. Terminal errors (`err.is_final == true`, such as a rejected token or unsupported protocol) stop reconnecting until `connect()` is called again:

```rust
use dxlink_rs::{ClientConfig, DXLinkClient, DXLinkWebSocketClient, ErrorType};

fn connect_and_watch(url: &str) -> DXLinkWebSocketClient {
    let client = DXLinkWebSocketClient::new(ClientConfig {
        max_reconnect_attempts: Some(5),
        ..ClientConfig::default()
    });
    client.add_error_listener(Box::new(|err| {
        if err.is_final && err.error_type == ErrorType::Unauthorized {
            eprintln!("authentication failed: {}", err.message);
        }
    }));
    client.connect(url);
    client
}
```

### Rust API surface

| Module | Primary types | Capabilities |
| --- | --- | --- |
| `core` | `DXLinkClient`, `DXLinkChannel`, `DXLinkError`, `ErrorType`, `Scheduler` | Connection/auth/channel states, listener IDs, error taxonomy |
| `websocket` | `DXLinkWebSocketClient`, `ClientConfig`, `WebSocketConnector`, `ConnectorOptions` | `SETUP`/`AUTH`/`KEEPALIVE`, multiplexing, reconnect, custom connectors/headers |
| `feed` | `DXLinkFeed`, `FeedSubscription`, `FeedAcceptConfig`, `FeedEvent`, `FeedEventStream` | `AUTO`/`TICKER`/`HISTORY`/`STREAM`, `COMPACT`/`FULL`, batched subscriptions |
| `feed::events` | `EventType`, `MarketEvent`, `event_flags`, 17 typed structs | `Quote`, `Trade`, `TradeETH`, `Candle`, `Greeks`, `Order`, `Summary`, `Profile`, etc. |
| `dom` | `DXLinkDepthOfMarket`, `DomParameters`, `DomAcceptConfig`, `DomOrder` | Depth of Market order book snapshots (`FULL`) |
| `indichart` | `DXLinkIndiChart` | Chart candles and server-side indicator scripts |
| `rpc` | `RpcService`, `CallOptions`, `RpcStream` | Unary, server-streaming, and bidirectional `CHANNEL_DATA` calls |
| `protobuf` *(feature)* | `DynamicService`, `ServiceClient`, `MessageStream` | Canonical protobuf JSON RPC + `dxlink-rs-build` codegen |

---

## TypeScript / Node.js bindings

The `bindings/node/` package provides an experimental Node-API 10 CommonJS add-on with strict TypeScript declarations (`bindings/node/index.d.ts`), zero npm runtime dependencies, and source builds for macOS, Linux, and Windows (Node 24+ and stable Rust).

```sh
node bindings/node/build.mjs
```

```ts
import { openFeed } from './bindings/node/index.js'

const feed = openFeed(
  {
    url: 'wss://demo.dxfeed.com/market-data/dxlink-ws',
    subscriptions: [{ type: 'Quote', symbol: 'AAPL' }],
    fields: { Quote: ['eventSymbol', 'bidPrice', 'askPrice'] },
  },
  (events) => {
    for (const row of events) console.log(row.eventSymbol, row.bidPrice, row.askPrice)
  },
  (error) => console.error(error.message),
)

// On shutdown
feed.close()
```

Two entry points are exported:

- **`openFeed(options, onData, onError)`** — single connection with fixed subscriptions, Rust-managed reconnects, and four delivery modes: `'batch'` (default object array), `'single'` (one object per event), `'packed'` (copied `Float64Array` columns), and `'shared'` (zero-copy external `ArrayBuffer`).
- **`openSession(options, receive, fail)`** — multi-channel session over one WebSocket where the caller controls channel lifecycle (`{ id, contract, fields }`), ordered subscription mutations (`{ id, add, remove }`), channel close (`{ id, close: true }`), token refresh, and reconnect replay.

See **[bindings/node/README.md](bindings/node/README.md)** for the full API reference, delivery mode layout, backpressure rules, Electron caveats, and replay harness commands.

---

## Caveats and gotchas

- **Early alpha:** Covered by unit tests and 67 recorded parity sessions against `@dxfeed/dxlink-api` 0.10.0, but the API may change between pre-releases.
- **Keep handles alive:** Dropping the last `DXLinkFeed` / `DXLinkDepthOfMarket` / `DXLinkIndiChart` handle (or its streams) closes its channel; dropping the last `DXLinkWebSocketClient` handle disconnects it.
- **Don't block listeners:** Event/state/error listeners run on the client's dispatch path. Slow work in a listener stalls all channels and keepalives — use `FeedEventStream` or forward events to another task.
- **Stream overflow:** `FeedEventStream` supports `StreamPolicy::Unbounded` and `StreamPolicy::Bounded(cap)` (drop-oldest, observable via `dropped_batches()`). There is no blocking backpressure policy.
- **Optional typed fields & special floats:** Every field on `feed::events` structs is `Option<_>` (`None` when absent, never zero). Floating-point getters accept wire strings `"NaN"`, `"Infinity"`, and `"-Infinity"`.
- **Node binding backpressure:** The Node worker queue holds at most 256 messages (`batch`) or 256 contiguous groups (other modes); a stalled JS consumer blocks the worker and can trigger keepalive disconnects. Always call `close()`.

---

## Development and verification

Main local checks run without Docker ([`.github/workflows/ci.yml`](.github/workflows/ci.yml) also runs `package`, `audit`, `msrv`, and `coverage`, and does not yet run `tsc`):

```sh
# Rust workspace build, tests, formatting, lints, and rustdoc link check
cargo build --workspace --all-features
cargo test --workspace --all-features
cargo fmt --all --check
cargo clippy --workspace --all-targets --all-features -- -D warnings
RUSTDOCFLAGS="-D warnings" cargo doc --no-deps --workspace --all-features

# Parity suite against @dxfeed/dxlink-api 0.10.0
npm ci --prefix tests/parity
npm run check --prefix tests/parity
cargo test --test parity --all-features

# Node/TS binding build, tests, strict typecheck, and Rust lints
node bindings/node/build.mjs
node --expose-gc --test --test-timeout=10000 bindings/node/test.mjs
tsc --strict --noEmit --target es2022 --module nodenext bindings/node/types.test.ts
cargo fmt --manifest-path bindings/node/Cargo.toml --check
cargo clippy --manifest-path bindings/node/Cargo.toml --all-targets -- -D warnings

# Runnable examples & live server probe
cargo run -p miscellaneous --bin basic
cargo run -p probe
```

---

## License and credit

MIT License. See [LICENSE](LICENSE).
Based on [joaquinbejar/DXlink](https://github.com/joaquinbejar/DXlink) by Joaquín Béjar García.
