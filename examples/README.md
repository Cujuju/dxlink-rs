# DXLink Examples

Examples for the `dxlink-rs` API.

## Probe a server

Run `cargo run -p probe` from the workspace root to stream AAPL quotes and trades.
The [probe guide](../probe/README.md) covers event selection, order books, chart
indicators, JSON lines and a timed soak with forced reconnects.

## Running the basic example

By default, `basic` connects to the public dxFeed demo server without a token,
subscribes to `Quote` and `Trade` events for `AAPL`, `MSFT`, and `BTC/USD:GDAX`,
prints incoming events, and exits after a few quotes or 10 seconds.

Run from the workspace root:

```bash
cargo run -p miscellaneous --bin basic
```

To point at another endpoint (such as tastytrade), set `DXLINK_WS_URL` and
`DXLINK_API_TOKEN` in the environment:

```bash
DXLINK_WS_URL=wss://tasty-demo-dxlink-md-ws.dxfeed.com/delayed \
DXLINK_API_TOKEN=your_token \
RUST_LOG=info \
cargo run -p miscellaneous --bin basic
```

The example reads plain environment variables and does not load a `.env` file.

## Environment variables

| Variable | Description | Default | Required |
| --- | --- | --- | --- |
| `DXLINK_WS_URL` | DXLink WebSocket URL | `wss://demo.dxfeed.com/market-data/dxlink-ws` | No |
| `DXLINK_API_TOKEN` | Auth token for servers that require one | empty | No (for public demo) |
| `RUST_LOG` | Tracing log filter (`error`, `warn`, `info`, `debug`, `trace`) | unset | No |
