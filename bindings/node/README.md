# dxlink-node — TypeScript / Node.js bindings for `dxlink-rs`

Experimental Node-API 10 CommonJS native add-on with strict TypeScript declarations (`index.d.ts`), built on `dxlink-rs`. Zero npm runtime dependencies; source builds support macOS, Linux, and Windows.

**Requirements:** Node.js **24+** (Node-API 10) · stable **Rust** (Edition 2024)

[Build](#build-from-source) · [`openFeed`](#single-feed-openfeed) · [Delivery modes](#delivery-modes) · [`openSession`](#multi-channel-session-opensession) · [Caveats](#caveats-and-runtime-limits) · [Benchmarks](#benchmarks-and-replay) · [Validation](#validation-and-testing)

---

## Build from source

Run from the repository root (or `node build.mjs` from `bindings/node/`):

```sh
node bindings/node/build.mjs
```

`build.mjs` compiles the isolated `bindings/node/Cargo.toml` workspace in `--release` mode against the local `dxlink-rs` checkout and copies the native binary to `bindings/node/target/dxlink.node`. The `napi`, `napi-derive`, and `napi-build` crates stay confined to `bindings/node/`.

---

## Architecture

```mermaid
flowchart LR
    JS["JS / TS Caller\nindex.js · index.d.ts"]
    NAPI["N-API 10 Bridge\nsrc/lib.rs · src/session.rs"]
    Worker["Dedicated Tokio Worker\n(current_thread runtime)"]
    Engine["dxlink-rs\nDXLinkWebSocketClient + DXLinkFeed"]
    Queue["Bounded Sync Queue\n(256 msgs / groups)"]
    TSFN["ThreadsafeFunction\n(non-blocking signal)"]

    JS -->|"open / openSession / command"| NAPI
    NAPI --> Worker
    Worker <--> Engine
    Engine -->|"Packed contiguous groups"| Queue
    Queue --> TSFN
    TSFN -->|"Reconstruct objects or Float64Array"| JS
```

- Each handle spawns one dedicated single-threaded Tokio worker.
- Payloads stay in Rust until Node drains them, so `close()` can drop queued deliveries cleanly even if Node skips pending callbacks.
- For multi-row object delivery, Rust packs fields once per contiguous `(eventType, field layout)` group and `index.js` builds independent JS objects in wire order. Single-row objects use direct Node-API conversion.

---

## Single feed (`openFeed`)

Each `openFeed` handle owns one WebSocket connection with a fixed subscription list. `dxlink-rs` handles reconnects and subscription replay automatically.

```ts
import { openFeed } from './index.js'

const feed = openFeed(
  {
    url: 'wss://demo.dxfeed.com/market-data/dxlink-ws',
    token: process.env.DXLINK_API_TOKEN, // optional
    contract: 'AUTO',                    // 'AUTO' (default) | 'HISTORY' | 'TICKER' | 'STREAM'
    mode: 'batch',                       // 'batch' (default) | 'single' | 'packed' | 'shared'
    subscriptions: [
      { type: 'Quote', symbol: 'AAPL' },
      { type: 'Candle', symbol: 'AAPL{=5m}', fromTime: Date.now() - 3_600_000 },
    ],
    fields: {
      Quote: ['eventSymbol', 'bidPrice', 'askPrice'],
      Candle: ['eventSymbol', 'time', 'open', 'high', 'low', 'close'],
    },
  },
  (events) => {
    for (const row of events) {
      console.log(row.eventType, row.eventSymbol, row.bidPrice)
    }
  },
  (error) => console.error(error.message),
)

// Always call close() on shutdown or after terminal errors.
feed.close()
```

### `FeedOptions`

| Option | Type | Required | Notes |
| --- | --- | --- | --- |
| `url` | `string` | Yes | Must use `ws:` or `wss:` |
| `subscriptions` | `readonly { type, symbol, fromTime?, source? }[]` | Yes | Must be non-empty |
| `token` | `string` | No | Auth token for authenticated endpoints |
| `contract` | `'AUTO' \| 'HISTORY' \| 'TICKER' \| 'STREAM'` | No | Defaults to `'AUTO'` |
| `fields` | `Record<string, readonly string[]>` | No | Requested COMPACT fields per event type |
| `mode` | `'batch' \| 'single' \| 'packed' \| 'shared'` | No | Defaults to `'batch'` |

### Delivery modes

| Mode | Callback payload | Best for |
| --- | --- | --- |
| `'batch'` *(default)* | `FeedEvent[]` — one object array per decoded message | General Node/TS apps processing message batches |
| `'single'` | `FeedEvent` — one object per decoded event | Drop-in per-event handlers (callbacks for one group run synchronously) |
| `'packed'` | `PackedGroup` — row-major `Float64Array` copied into Node-owned storage | High-throughput numeric pipelines & Electron |
| `'shared'` | `PackedGroup` — same layout backed by an external `ArrayBuffer` transferred from Rust | Lowest-copy numeric pipelines on Node (unsupported in Electron) |

#### Reading a `PackedGroup` (`'packed'` and `'shared'`)

Packed groups preserve wire order and split whenever the event type or field layout changes. Numeric fields live in a row-major `Float64Array` (`values`); non-numeric, mixed, or nullable fields live in `columns`. A single non-numeric value in a group moves that entire field to `columns` for that group.

```ts
import { openFeed, type PackedGroup } from './index.js'

const feed = openFeed(
  {
    url,
    mode: 'packed',
    subscriptions: [{ type: 'Quote', symbol: 'AAPL' }],
    fields: { Quote: ['eventSymbol', 'bidPrice', 'askPrice'] },
  },
  (group: PackedGroup) => {
    const bidCol = group.fields.indexOf('bidPrice')
    const symbols = group.columns.eventSymbol
    for (let row = 0; row < group.length; row++) {
      const bid = bidCol >= 0 ? group.values[row * group.fields.length + bidCol] : undefined
      console.log(symbols?.[row], bid)
    }
  },
  (err) => console.error(err.message),
)
```

---

## Multi-channel session (`openSession`)

For multiple `FEED` channels on a single WebSocket with dynamic subscription updates, use `openSession`. Unlike `openFeed`, `openSession` sets `max_reconnect_attempts: 0` and `batch_subscriptions_time: 0` — **the caller owns token refresh, reconnection, subscription batching, and replay**.

```ts
import { openSession } from './index.js'

const session = openSession(
  // token is required (pass '' if the server needs no auth); keepalive is in seconds (> 0)
  { url, token, keepalive: 30 },
  (...args) => {
    if (args.length === 1) {
      const [signal] = args
      if (signal === 'authorized') {
        // Open channel 1 after authorization
        session.command({
          id: 1,
          contract: 'AUTO',
          fields: { Quote: ['eventSymbol', 'bidPrice', 'askPrice'] },
        })
        session.command({
          id: 1,
          add: [{ type: 'Quote', symbol: 'AAPL' }],
        })
      } else if (signal === 'closed') {
        // Socket closed; caller decides whether to open a new session
      } else if (signal.startsWith('{')) {
        // JSON FEED_CONFIG payload tagged with caller's channel ID
        const config = JSON.parse(signal)
        console.log('config for channel', config.channel, config.dataFormat)
      }
      return
    }
    const [id, rows] = args
    console.log('channel', id, 'rows:', rows.length)
  },
  (error) => console.error(error.message),
)
```

Later, once channel `1` has been opened after `'authorized'`:

```ts
// Update subscriptions on an open channel (removals run before adds)
session.command({
  id: 1,
  remove: [{ type: 'Quote', symbol: 'AAPL' }],
  add: [{ type: 'Quote', symbol: 'MSFT' }],
})

// Close one channel, or close the entire session
session.command({ id: 1, close: true })
session.close()
```

### `openSession` signals and commands

- **`receive(signal: string)`** delivers:
  - `'authorized'` — connection authorized; safe to open channels.
  - `'unauthorized'` — auth challenge or deauthorization (an initial `'unauthorized'` can precede `'authorized'`).
  - `'closed'` — connection reached `NotConnected`.
  - JSON `FEED_CONFIG` string — `{ channel, type: "FEED_CONFIG", dataFormat, aggregationPeriod, eventFields }` using the caller's `u32` channel `id`.
- **`receive(id: number, rows: FeedEvent[])`** delivers an ordered batch for channel `id` (unsigned 32-bit integer).
- **`session.command(change)`** accepts one of three ordered commands:
  - `{ id, contract, fields? }` — open or replace channel `id` (replaces and closes any prior channel with the same `id`).
  - `{ id, add?, remove? }` — mutate subscriptions on an open channel (`remove` runs before `add`).
  - `{ id, close: true }` — close channel `id`.
- Invalid input, commands after `close()`, or a full command queue (256) **throw synchronously**. Asynchronous errors (including unknown channel IDs) go to `fail(error)`.

---

## TypeScript API surface

Full declarations live in [index.d.ts](index.d.ts):

- `openFeed(options, onData, onError): Feed` (overloaded by `mode`)
- `openSession(options, receive, fail): Session`
- `Feed` (`{ close(): void }`), `Session` (`Feed & { command(change: SessionCommand): void }`)
- `FeedOptions`, `SessionCommand`, `FeedEvent`, `PackedGroup`, `Field`

---

## Caveats and runtime limits

- **Always call `close()`:** Required on shutdown and after terminal errors. `close()` drops queued payloads and joins the worker thread; pending native operations such as DNS lookup can delay return.
- **Backpressure (256-item cap):** At 256 queued messages (`batch`) or 256 queued contiguous groups (other modes), the Rust producer blocks waiting for JS. Slow JS consumers can delay keepalives and trigger server disconnects. The queue bounds item count, not byte size, and offers no gap recovery.
- **`shared` mode & Electron:** `shared` eliminates the final numeric copy by transferring Rust's allocation to an external `ArrayBuffer` (valid across callbacks and after `close()` until V8 finalizes it; strings and metadata still cross as JS values). Electron forbids external buffers — `openFeed` throws synchronously in Electron for `mode: 'shared'`. If `napi-rs` copies a non-empty buffer because a runtime rejects external storage, the binding detects the changed address and reports an error.
- **`single` mode re-entrancy:** Callbacks for one contiguous group run synchronously until the group finishes or `close()` is called.
- **Number precision & special strings:** JSON numbers use JS `Number` precision. Special wire strings such as `"NaN"`, `"Infinity"`, and `"-Infinity"` remain strings.
- **Callback exceptions:** Callbacks should handle their own exceptions rather than throwing into the native trampoline.

---

## Benchmarks and replay

Verified loopback results from PR #24 on Apple M4 Max (Node 26.13.0, rustc 1.100.1, release engine `51ec6db`, binding `c41ca05`, 11 rotated rounds per width — 231 trials for the 7 displayed consumers from PR #24's 11-variant / 363-trial suite):

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="../../docs/charts/benchmark-throughput-dark.svg">
  <img alt="Loopback Feed Throughput comparison in millions of events per second across 1, 32, and 256 events per message" src="../../docs/charts/benchmark-throughput-light.svg" width="880">
</picture>

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="../../docs/charts/benchmark-latency-dark.svg">
  <img alt="Loopback Message Latency p50 and p99 comparison in microseconds across 1, 32, and 256 events per message" src="../../docs/charts/benchmark-latency-light.svg" width="880">
</picture>

Each cell reports median **M events/s · p50 / p99 µs** (latency includes send-to-stdout-ack):

| Consumer | 1 event / msg | 32 events / msg | 256 events / msg |
| --- | ---: | ---: | ---: |
| `dxlink-rs` (Rust listener) | **0.553** · 17 / 26 | **5.049** · 23 / 35 | **5.590** · 62 / 86 |
| Node: `single` (single object) | **0.569** · 27 / 39 | 3.729 · 41 / 60 | 4.387 · 110 / 146 |
| Node: `batch` (object batch) | 0.547 · 27 / 41 | 3.697 · 41 / 63 | 4.311 · 110 / 146 |
| Node: `packed` (copied `Float64Array`) | 0.533 · 28 / 45 | 3.599 · 38 / 60 | 4.355 · 91 / 124 |
| Node: `shared` (external `Float64Array`) | 0.453 · 28 / 46 | 3.608 · 37 / 57 | 4.377 · 91 / 122 |
| `@dxfeed/dxlink-api` 0.10.0 | 0.531 · 19 / 39 | 3.386 · 34 / 68 | 3.707 · 97 / 148 |
| `@dxfeed/dxlink-websocket-client` 1.0.0-beta.4 (patched) | 0.535 · 24 / 51 | 2.998 · 36 / 75 | 3.622 · 98 / 157 |

### Running the loopback harness

The harness uses `tests/parity`'s lockfile (`ws` and `@dxfeed/dxlink-api` 0.10.0). Set `BETA_MANIFEST` to the absolute path of an existing `package.json` that resolves `@dxfeed/dxlink-websocket-client` 1.0.0-beta.4 to include the `beta` client (when unset, `beta` is skipped). No credentials or upstream connection are required for synthetic mode.

```sh
npm ci --prefix tests/parity
node bindings/node/build.mjs
export BETA_MANIFEST=/abs/path/to/package.json   # optional
node bindings/node/bench/run.mjs --smoke
node bindings/node/bench/run.mjs > comparison.jsonl
node bindings/node/bench/summary.mjs comparison.jsonl
```

### Live wire capture & cross-OS replay (`dxlink-capture-v1`)

Record a sanitized gzipped NDJSON wire capture (`<name>.ndjson.gz` + `<name>.manifest.json`) from the public demo or an authenticated `wss://` endpoint. Only `FEED_CONFIG` and `FEED_DATA` frames are recorded (`AUTH`, `AUTH_STATE`, tokens, and URLs with userinfo/query/fragments are rejected or stripped). Auth tokens are read from `DXLINK_API_TOKEN` only.

```sh
# macOS / Linux — record 60s of live wire traffic (defaults: SPY,QQQ,AAPL,MSFT,NVDA,TSLA,AMZN,META × Quote,Trade,Greeks,Summary)
export DXLINK_API_TOKEN="..."   # omit for public demo
node bindings/node/bench/record.mjs \
  --url wss://demo.dxfeed.com/market-data/dxlink-ws \
  --out captures/monday \
  --duration 60

# Replay the same capture on macOS or Linux (burst or paced)
node bindings/node/bench/run.mjs --capture captures/monday.ndjson.gz --mode burst > mac-burst.jsonl
node bindings/node/bench/run.mjs --capture captures/monday.ndjson.gz --mode paced --speed 1 > mac-paced.jsonl
node bindings/node/bench/summary.mjs mac-burst.jsonl
```

```powershell
# Windows (PowerShell) — build native addon + replay.exe, then replay the exact same capture
npm ci --prefix tests/parity
node bindings/node/build.mjs
node bindings/node/bench/run.mjs --capture captures/monday.ndjson.gz --mode burst > win-burst.jsonl
node bindings/node/bench/run.mjs --capture captures/monday.ndjson.gz --mode paced --speed 1 > win-paced.jsonl
node bindings/node/bench/summary.mjs win-burst.jsonl
```

Every `run.mjs` JSONL stream begins with a `dxlink-bench-run-v1` metadata header record (OS, arch, CPU model, cores, Node/`rustc` versions, git SHA, capture SHA-256 or `"synthetic"`, mode, and load average).

The loopback server replays deterministic single-kind `COMPACT` messages cycling `Quote`, `Trade`, and `Greeks` across 256 synthetic symbols in fresh client processes. Both Rust targets (`dxlink.node` and `bench/replay.rs`) build together in release mode. By default, `run.mjs` rotates every client through every position across 7 rounds at each width:

| Events per message | Warmup messages | Timed bulk messages |
| ---: | ---: | ---: |
| 1 | 9,600 | 76,800 |
| 32 | 3,072 | 15,360 |
| 256 | 768 | 3,072 |

After warmup, 576 individual messages measure send-to-stdout-ack latency (loopback transport, consumption, and pipe scheduling). Bulk throughput spans first send through final acknowledgement. Every consumer validates event type, symbol order, count, and a fixed-point checksum of `bidPrice`, `price`, or `delta`. Results include server and scheduling overhead and exclude live networking, application handlers, and object reconstruction from packed groups.

---

## Validation and testing

Run from the repository root (with `tsc` on `PATH` for the declaration check):

```sh
npm ci --prefix tests/parity
node bindings/node/build.mjs
node --expose-gc --test --test-timeout=10000 bindings/node/test.mjs
tsc --strict --noEmit --target es2022 --module nodenext bindings/node/types.test.ts
cargo fmt --manifest-path bindings/node/Cargo.toml --check
cargo clippy --manifest-path bindings/node/Cargo.toml --all-targets -- -D warnings
```
