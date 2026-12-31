# Local performance measurements

The 100× target was not reached. These numbers measure client work on one machine. They do not predict round-trip latency or server throughput.

## Reproduce

Use the same Rust toolchain, dependency resolution and machine for both revisions. Copy the entire `examples/performance` directory into the base checkout. If the checkout predates the connector decoder, also copy `src/websocket/feed_json.rs` to the same path. Only the example includes it on those revisions. No manifest changes are needed.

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

## First-pass results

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

## COMPACT follow-up

These measurements compare the original library (`1a4ceb5`), the first pass (`3b9faad` in #21) and the follow-up. The FEED code in the first pass matches merged commit `4f8e216`. The earlier tables above record the first pass across the library.

Copy the updated harness into both older checkouts. The optional case names select timings. Unselected cases run once to initialize the same connection state.

```sh
cargo run --release --example performance --all-features -- "compact single" "compact listener" "listener + stream" "stream" "typed candle" "clone compact batch" "two drained streams" "two saturated streams"
```

I linked the same harness to all three optimized libraries using Rust 1.88.0 and the same dependency versions. All runs used one logical processor on the shared Windows host. I ran original, first pass, follow-up and then reversed that order. Each time below is the mean of the two nine-sample medians, rounded to nanoseconds. Factors use unrounded times.

| Case | Original ns | #21 ns | Follow-up ns | vs original | vs #21 |
|---|---:|---:|---:|---:|---:|
| compact single | 3,022 | 1,518 | 1,517 | 1.99× | 1.00× |
| compact listener | 117,060 | 68,003 | 64,070 | 1.83× | 1.06× |
| listener + stream | 136,328 | 68,441 | 59,502 | 2.29× | 1.15× |
| stream | 108,697 | 67,758 | 58,411 | 1.86× | 1.16× |
| typed candle | 23,670 | 16,273 | 10,583 | 2.24× | 1.54× |
| clone compact batch | 27,555 | 27,318 | 467 | 59.00× | 58.50× |
| two drained streams | 164,810 | 94,538 | 59,023 | 2.79× | 1.60× |
| two saturated streams | 159,380 | 63,473 | 55,540 | 2.87× | 1.14× |

The 4–5× target remains out of reach for complete delivery in these runs. For a 100-row listener block, 4× requires about 29 µs. Parsing alone took about 47 µs in the first pass. Both versions still parse into owned JSON and then copy data from the borrowed channel message. Small differences are uncertain. The two follow-up listener medians were 59.8 and 68.4 µs compared with 67.9 and 68.1 µs for #21.

- **Two drained streams** includes parsing, queueing and polling both streams on every iteration. The saturated case drops old batches instead.
- **Clone compact batch** measures retaining and dropping an already decoded vector. It excludes parsing and dispatch. A 59× faster clone applies only to this operation.
- **Typed candle** measures conversion after the first row initializes the layout. Each returned candle still owns its symbol. Unknown and reordered columns, duplicate names, nulls and aliases keep the same decoding rules.

| Case | Original calls | #21 calls | Follow-up calls | Original bytes | #21 bytes | Follow-up bytes |
|---|---:|---:|---:|---:|---:|---:|
| One row | 31 | 21 | 21 | 6,109 | 3,661 | 3,661 |
| Listener | 736 | 720 | 480 | 326,755 | 195,283 | 189,493 |
| Listener + stream | 1,139 | 721 | 481 | 388,479 | 195,299 | 189,509 |
| Stream | 735 | 720 | 480 | 326,723 | 195,275 | 189,485 |
| Typed candle | 100 | 100 | 100 | 800 | 800 | 800 |
| Clone batch | 401 | 401 | 1 | 61,700 | 61,700 | 5,600 |
| Two drained streams | 1,539 | 1,122 | 482 | 450,171 | 256,991 | 195,101 |
| Two saturated streams | 1,539 | 721 | 481 | 450,171 | 195,291 | 189,501 |

Sharing each row individually made listener delivery slower in the prototype. The final implementation groups scalar rows into pages and stores identical leading strings once per page. Keeping one event can retain its neighbors. A 4 KiB budget for JSON value slots and string contents limits that cost. Single, nested and oversized rows use independent storage. The budget excludes the layout, allocator overhead and reference counts.

## Default connector JSON and message ownership

The default WebSocket connector recognizes minified `FEED_DATA` with flat COMPACT arrays or flat FULL objects. It handles the two common orders of `type` and `channel` followed by `data`. It falls back to Serde for other envelopes, reserved keys, escaped strings, nested values and unsupported syntax. A late fallback can scan part of the input twice. Custom connectors control their own JSON parsing. Public `WireMessage` deserialization is unchanged.

The decoder remembers only the first array's length from the last successful COMPACT frame on that connection. The next reservation is bounded by the input size and 1 MiB. The first frame and changes in batch size can require more allocations than these steady-state measurements.

To compare with older revisions, run the ordinary cases on the older library and the corresponding `connector` cases here. The example includes the connector's decoder directly to exclude socket I/O. On older revisions ignore the `connector` cases, which also compile the new decoder.

| Older case | New case |
|---|---|
| receive compact JSON | connector compact JSON |
| full listener | connector full listener |
| compact listener | connector listener |
| two saturated streams | connector saturated |
| compact single | connector single |
| quote JSON | connector quote JSON |
| quote listener | connector quote listener |

The Quote block uses 100 different symbols, eight fields and varying fractional prices. For the comparison below I linked all three release builds into one process on one logical processor. The same fixtures ran in all six build orders three times each. Each sample doubled iterations until a loop lasted at least 20 ms. Times are medians of 18 samples. Factors are medians of the 18 paired ratios, so dividing the displayed times can give a different result. The original build used `1a4ceb5` and the prior build used `72ea3a7` (#22). All builds used Rust 1.88.0 with identical dependencies and optimization settings.

| Case | Original ns | #22 ns | New ns | vs original | vs #22 | Faster than #22 |
|---|---:|---:|---:|---:|---:|---:|
| Candle JSON | 81,723 | 47,103 | 37,797 | 2.21× | 1.29× | 18/18 |
| FULL listener | 417,629 | 239,542 | 230,139 | 1.82× | 1.06× | 16/18 |
| Candle listener | 93,394 | 60,193 | 48,372 | 1.95× | 1.24× | 18/18 |
| Two saturated streams | 141,689 | 58,033 | 47,331 | 3.00× | 1.23× | 17/18 |
| One candle | 2,256 | 1,538 | 1,036 | 2.19× | 1.49× | 18/18 |
| Quote JSON | 36,648 | 24,420 | 20,774 | 1.77× | 1.18× | 18/18 |
| Quote listener | 50,200 | 33,020 | 29,245 | 1.72× | 1.13× | 18/18 |

A COMPACT-only prototype improved candle delivery more but made FULL delivery slower in 17 of 18 paired rounds (0.95× vs #22). The final decoder handles both flat formats. FULL still builds maps and allocates their keys. Its smaller gain is sensitive to machine load. The shared host produced occasional large timing spikes, so treat all factors as estimates.

The 4–5× delivery goal remains open. For the original 93 µs candle listener median, 4× would allow about 23 µs. Parsing alone took 38 µs on the final version.

Allocation requests per warmed operation, including reallocations, measured separately with the example's counting allocator.

| Case | Original calls | #22 calls | New calls | Original bytes | #22 bytes | New bytes |
|---|---:|---:|---:|---:|---:|---:|
| Candle JSON | 327 | 315 | 306 | 264,751 | 133,423 | 56,815 |
| Candle listener | 736 | 480 | 469 | 326,755 | 189,493 | 112,837 |
| Two saturated streams | 1,539 | 481 | 471 | 450,171 | 189,501 | 112,901 |
| One candle | 31 | 21 | 16 | 6,109 | 3,661 | 2,173 |
| FULL listener | 5,425 | 2,734 | 2,732 | 972,933 | 284,546 | 284,498 |
| Channel receive | 14 | 10 | 9 | 1,982 | 1,398 | 1,374 |

For Quote delivery on this branch the same input requested 96,649 bytes in 338 calls with Serde and 56,777 bytes in 330 calls with the connector decoder.

A single channel recipient or FEED recipient takes ownership directly. Multiple recipients still share a batch. Storing the owned variant inline makes queue entries larger. With Serde, two drained streams used one fewer allocation but requested 8 more bytes than #22. The public channel callback borrows its message, so retained events still need independent storage. The decoder still builds owned JSON values before delivery.
