# Local performance measurements

The 100× target was not reached. These numbers measure client work on one machine. They do not predict round-trip latency or server throughput.

## Reproduce

Use the same Rust toolchain, dependency resolution and machine for both revisions. Copy the entire `examples/performance` directory into the base checkout. No manifest changes are needed.

```sh
cargo run --release --example performance --all-features
cargo test --release --example performance --all-features -- --ignored --nocapture
```

The first command warms each case, doubles the loop count until it takes at least 50 ms, then reports the median of nine timed loops. It includes dropping results. The second command runs the same cases once after warmup with a test-only counting allocator. Calls include reallocations at their new size. Bytes measure total allocation requests. The harness does not measure resident or peak memory. The counting allocator forwards to System and is absent from both the timing executable and the library.

An in-memory WebSocket connector feeds JSON through `WireMessage` and the actual client callbacks. It serializes outbound frames to strings. The scheduler fires subscription timers explicitly. There is no DNS, TCP, TLS, socket I/O, Tokio timer delay, or upstream calculation in these measurements.

- FEED uses 100 candles with 17 fields including a symbol, timestamps, fractional prices, null and the wire string `"NaN"`. The single-row measurement uses the same schema. Listener and stream timings include parsing. The typed conversion starts with decoded events.
- The two saturated streams have capacities of eight and one. Neither is polled during that case. The other stream cases drain every batch.
- Subscription mutations include cloning the caller's inputs, batching 100 symbols and serializing the resulting messages. The separate JSON encoding case starts with a prepared frame.
- The order book has 50 levels per side and an extra source field. The chart update has 100 candles and a 100-point indicator output.
- RPC opens a channel, sends a symbol request, reads one response and closes the channel. The protobuf case uses a cached dynamic service descriptor. Both include the harness formatting the response channel ID.
- Channel send includes cloning the small input message. Setup includes client construction, SETUP, authorization and drop. Redaction includes parsing and dispatching an error containing one echoed 48-byte token.

## Results

Base commit `1a4ceb5` and the optimized branch used Rust 1.88.0, Windows x86-64, a Ryzen 9 5950X and the same dependency lockfile. Base and branch times are from a consecutive run of the two release binaries after the last dispatcher change. Each number is the median of nine samples. Factor is base time divided by branch time. A value below 1 means the branch measured slower.

The last two factor columns show how much the timings varied. Before the dispatcher stored a second callback inline, I compared three pairs of runs with normal scheduling and three more on one logical processor. For each set I divided the median base time by the median branch time. Each set ran base first, branch first, then base first.

Even the unchanged prepared-frame serializer varied from 0.79× to 1.48× across those sets. Treat timings as estimates. Allocation counts give stronger evidence of the work removed.

**Protobuf RPC was 28% slower in the final pair** despite 17 fewer allocation requests. Both prior comparisons went the other way. These measurements cannot establish whether that slowdown is reproducible.

For a COMPACT block the final JSON parse alone took about 47 µs. Reaching 100× on the original 109 µs delivery path would require the entire operation to finish in about 1.1 µs. Even eliminating every step after parsing would leave the current parser far over that budget.

| Case | Base ns | Branch ns | Factor | Prior factor | Prior pinned | Remaining work |
|---|---:|---:|---:|---:|---:|---|
| Connection setup | 2,842 | 2,808 | 1.01× | 0.88× | 1.12× | Client, callbacks and handshake frames |
| COMPACT JSON only | 87,562 | 47,015 | 1.86× | 1.44× | 3.07× | Number parsing and owned JSON values |
| FULL JSON only | 283,621 | 245,069 | 1.16× | 0.69× | 2.70× | Per-row JSON maps and keys |
| FULL → listener | 430,763 | 255,385 | 1.69× | 1.37× | 2.44× | JSON maps and owned event values |
| COMPACT one row | 2,678 | 1,449 | 1.85× | 1.22× | 1.69× | Small frame parsing and dispatch |
| COMPACT → listener | 109,426 | 64,132 | 1.71× | 1.44× | 1.58× | Parsing and copying from a borrowed message |
| Listener + stream | 141,109 | 66,136 | 2.13× | 1.63× | 2.03× | Parsing, listener and queue work |
| Stream | 110,848 | 64,976 | 1.71× | 1.39× | 1.99× | Parsing and owned batch delivery |
| Typed Candle | 34,320 | 16,078 | 2.13× | 1.41× | 2.06× | Field validation and an owned symbol per row |
| Two saturated streams | 174,086 | 65,118 | 2.67× | 1.85× | 2.75× | Parsing, buffering and dropping old batches |
| Prepared FEED encoding | 9,820 | 7,216 | 1.36× | 0.79× | 1.48× | Unchanged serde_json serializer |
| Reset + add + flush | 129,719 | 72,879 | 1.78× | 1.30× | 1.65× | Ordering, chunking and JSON construction |
| Replace + flush | 106,418 | 96,540 | 1.10× | 1.29× | 1.20× | Identity checks and ordered replacement |
| Remove + add + flush | 235,956 | 147,178 | 1.60× | 1.47× | 1.42× | Two input batches, removals and serialized entries |
| Order book | 120,590 | 67,057 | 1.80× | 1.54× | 1.71× | JSON objects and retained extra fields |
| Chart + indicator | 224,669 | 99,535 | 2.26× | 1.77× | 1.75× | Parsing, numeric conversion and output vectors |
| WebSocket channel send | 788 | 678 | 1.16× | 0.87× | 0.96× | Input clone, encoding, dispatch and timer scheduling |
| WebSocket channel receive | 1,108 | 726 | 1.53× | 1.60× | 1.24× | Owned JSON fields and listener dispatch |
| RPC | 5,711 | 5,168 | 1.11× | 1.27× | 1.04× | Per-call channel, callbacks and queue |
| Protobuf RPC | 5,886 | 7,533 | 0.78× | 1.18× | 1.07× | RPC plus reflection and dynamic conversion |
| Error with token redaction | 2,604 | 1,261 | 2.07× | 1.80× | 2.60× | Error parsing, text search and notification |

## Allocation traffic per operation

| Case | Base calls | Branch calls | Base bytes | Branch bytes | Byte reduction |
|---|---:|---:|---:|---:|---:|
| Connection setup | 46 | 41 | 4,453 | 3,749 | 15.8% |
| COMPACT JSON only | 327 | 315 | 264,751 | 133,423 | 49.6% |
| FULL JSON only | 2,716 | 2,309 | 614,029 | 221,709 | 63.9% |
| FULL → listener | 5,425 | 2,734 | 972,933 | 284,546 | 70.8% |
| COMPACT one row | 31 | 21 | 6,109 | 3,661 | 40.1% |
| COMPACT → listener | 736 | 720 | 326,755 | 195,283 | 40.2% |
| Listener + stream | 1,139 | 721 | 388,479 | 195,299 | 49.7% |
| Stream | 735 | 720 | 326,723 | 195,275 | 40.2% |
| Typed Candle | 100 | 100 | 800 | 800 | 0.0% |
| Two saturated streams | 1,539 | 721 | 450,171 | 195,291 | 56.6% |
| Prepared FEED encoding | 7 | 7 | 16,256 | 16,256 | 0.0% |
| Reset + add + flush | 1,577 | 1,051 | 196,662 | 166,094 | 15.5% |
| Replace + flush | 1,559 | 1,250 | 178,145 | 167,689 | 5.9% |
| Remove + add + flush | 3,037 | 2,101 | 380,396 | 339,700 | 10.7% |
| Order book | 1,642 | 921 | 272,464 | 169,084 | 37.9% |
| Chart + indicator | 2,063 | 1,034 | 275,876 | 105,929 | 61.6% |
| WebSocket channel send | 13 | 12 | 1,646 | 1,582 | 3.9% |
| WebSocket channel receive | 14 | 10 | 1,982 | 1,398 | 29.5% |
| RPC | 86 | 70 | 12,893 | 11,697 | 9.3% |
| Protobuf RPC | 89 | 72 | 12,987 | 11,785 | 9.3% |
| Error with token redaction | 17 | 14 | 2,225 | 1,897 | 14.7% |
