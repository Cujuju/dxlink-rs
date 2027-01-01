# Node feed binding

Experimental CommonJS add-on with TypeScript declarations. Build from source with Node 24 or newer (Node-API 10) and stable Rust. The build script targets Windows, macOS and Linux. The `napi`, `napi-derive` and `napi-build` crates are confined to the add-on.

From this directory run `node build.mjs`. The isolated Cargo workspace uses the library in this checkout. There are no npm runtime dependencies.

```ts
import { openFeed } from './index.js'

const feed = openFeed({
  url,
  token,
  subscriptions: [{ type: 'Quote', symbol: 'AAPL' }],
  fields: { Quote: ['eventSymbol', 'bidPrice', 'askPrice'] },
}, events => {
  for (const row of events) console.log(row.eventSymbol, row.bidPrice)
}, error => console.error(error.message))

// During application shutdown
feed.close()
```

Each `openFeed` handle starts one connection with a fixed subscription list. Contracts are AUTO (default), HISTORY, TICKER and STREAM. The Rust client handles reconnects. Errors arrive through the error callback. Always call `close()`, including after terminal errors. It cancels pending delivery and joins the feed thread. Pending native operations such as DNS may delay close.

For multiple channels on one socket, use `openSession({ url, token, keepalive }, receive, fail)`. Keepalive is in seconds. The caller owns reconnection and subscription replay. Call `session.close()` on shutdown or terminal failure.

- `receive(signal)` reports `authorized`, `unauthorized`, `closed` or a JSON FEED_CONFIG string with the caller's channel ID. The initial unauthorized challenge can precede authorization.
- `receive(id, rows)` delivers a batch for that channel. IDs are unsigned 32-bit integers.
- After authorization, call `session.command({ id, contract: 'AUTO', fields })` to open or replace a channel. Fields are optional. Send `{ id, add, remove }` to change subscriptions. Removals run first. Send `{ id, close: true }` to close just that channel.
- Commands are ordered. Invalid input or a full command queue throws synchronously. Asynchronous errors go to `fail`.


| Mode | One callback delivers |
| --- | --- |
| `single` | One object per decoded event |
| `batch` (default) | One object array per decoded message |
| `packed` | One group with a Node-owned copy of its numeric data |
| `shared` | The same layout with the Rust numeric allocation transferred to an external ArrayBuffer |

Packed groups preserve order and split at a change of event type or field layout. Read a numeric cell at `values[row * fields.length + column]`. Read other fields via `columns[name][row]`. A single nonnumeric value moves the whole field to `columns` for that group. JSON numbers have JavaScript Number precision. Special strings such as `"NaN"` remain strings.

Both packed modes build a new row-major Float64Array payload from decoded events. Shared mode eliminates the last numeric copy. Rust relinquishes access. The backing stays valid across later callbacks and close until Node finalizes it. Strings and metadata still cross as JS values. Shared mode is disabled in Electron. If napi-rs copies a nonempty buffer because the runtime rejects external storage, the binding detects the changed address and reports an error.

A dedicated Tokio thread queues payloads in Rust and signals Node through a thread-safe function. For multi-row object delivery, Rust packs fields by group and JS builds independent objects in wire order. Single-row objects use direct Node-API conversion. In single mode, callbacks for one group run synchronously until the group ends or the handle closes. Callbacks should handle their own exceptions.

At 256 queued messages in batch mode or 256 queued groups in other modes, the producer waits for JS. Slow consumers can delay keepalives and trigger disconnects. The queue limits delivery count. Byte usage depends on message size. This API offers no gap recovery.

## Validation and replay

From the repository root, with TypeScript available on PATH for the declaration check:

```sh
npm ci --prefix tests/parity
node bindings/node/build.mjs
node --expose-gc --test --test-timeout=10000 bindings/node/test.mjs
tsc --strict --noEmit --target es2022 --module nodenext bindings/node/types.test.ts
cargo clippy --manifest-path bindings/node/Cargo.toml --all-targets -- -D warnings
```

The harness uses the parity lockfile's `ws` and `@dxfeed/dxlink-api` 0.10.0. Set `BETA_MANIFEST` to the absolute path of an existing package.json that resolves `@dxfeed/dxlink-websocket-client` 1.0.0-beta.4. No credentials or upstream connection are needed.

```sh
node bindings/node/bench/run.mjs --smoke
node bindings/node/bench/run.mjs > comparison.jsonl
node bindings/node/bench/summary.mjs comparison.jsonl
```

The loopback server replays deterministic single-kind COMPACT messages cycling Quote, Trade and Greeks. Subscribing starts the fixture, which rotates through 256 synthetic symbols independently of the requested symbols. Each run has a fresh client process. Both Rust paths build together in release mode. Seven rounds rotate every client through every position at each width.

| Events per message | Warmup messages | Timed bulk messages |
| ---: | ---: | ---: |
| 1 | 9,600 | 76,800 |
| 32 | 3,072 | 15,360 |
| 256 | 768 | 3,072 |

After warmup, 576 individual messages measure send-to-stdout-ack latency including loopback transport, consumption and pipe scheduling. Bulk throughput spans the first send through the final acknowledgement. The consumer checks event type and symbol order for every row and accumulates a fixed-point checksum of bidPrice, price or delta. The summary checks balanced order and reports medians of per-run throughput, p50 and p99. Results include server costs and client scheduling. They exclude live networking, application handlers and reconstruction of objects from packed groups.
