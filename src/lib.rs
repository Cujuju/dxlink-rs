//! Unofficial Rust client for the dxLink WebSocket protocol, matching the services and lifecycle
//! of dxFeed's `@dxfeed/dxlink-api`. Not affiliated with or endorsed by dxFeed.
//!
//! **Early alpha.** It has unit tests and a parity suite that replays sessions recorded from
//! `@dxfeed/dxlink-api` 0.10.0, but no real application has used it yet. The API may change between
//! releases.
//!
//! Cargo only selects a pre-release when you name it, so pin the exact version:
//!
//! ```toml
//! [dependencies]
//! dxlink-rs = "=0.4.0-alpha.2"
//! ```
//!
//! Import it as `dxlink_rs`.
//!
//! This project began as a fork of [joaquinbejar/DXlink](https://github.com/joaquinbejar/DXlink),
//! published as the `dxlink` crate.
//!
//! - **Parity contract:** [docs/official-parity.md](https://github.com/Cujuju/dxlink-rs/blob/main/docs/official-parity.md)
//! - **Performance & benchmarks:** [docs/performance.md](https://github.com/Cujuju/dxlink-rs/blob/main/docs/performance.md)
//! - **Node.js / TypeScript bindings:** [bindings/node/README.md](https://github.com/Cujuju/dxlink-rs/blob/main/bindings/node/README.md)
//! - **Migrating from `dxlink` 0.3:** [docs/migration-0.4.md](https://github.com/Cujuju/dxlink-rs/blob/main/docs/migration-0.4.md)
//!
//! ## Changes in 0.4.0-alpha.2
//!
//! - The client now fully redacts overlapping login tokens echoed in server errors and recognizes
//!   known error codes even when they contain a token.
//! - Order events now read the buy or sell side from either `side` (sent by live servers) or
//!   `orderSide` (listed in the protocol specification).
//!
//! ## What it covers
//!
//! - **WebSocket client** ([`websocket`]): `SETUP`, `AUTH`, `KEEPALIVE`, channel multiplexing,
//!   automatic reconnect with exponential backoff, and custom connector support.
//! - **FEED** ([`feed`]): `AUTO`, `TICKER`, `HISTORY`, and `STREAM` contracts; `FULL` and
//!   `COMPACT` decoding; batched subscriptions; listener and async batch stream delivery; typed
//!   events in [`feed::events`] for all 17 protocol event types.
//! - **DOM** ([`dom`]): Depth of Market order book snapshots via [`DXLinkDepthOfMarket`].
//! - **INDICHART** ([`indichart`]): chart candles and server-side indicator scripts via
//!   [`DXLinkIndiChart`].
//! - **RPC** ([`rpc`]): unary, server-streaming, and bidirectional-streaming `CHANNEL_DATA` calls
//!   via [`RpcService`].
//! - **Protobuf RPC** (`protobuf` cargo feature, `dxlink_rs::protobuf` module) and the `dxlink-rs-build`
//!   workspace crate for generating typed `prost` service clients.
//!
//! ## Quick start (FEED)
//!
//! ```rust,no_run
//! use std::collections::BTreeMap;
//! use dxlink_rs::feed::events::{EventType, MarketEvent};
//! use dxlink_rs::{
//!     ClientConfig, DXLinkClient, DXLinkFeed, DXLinkWebSocketClient, FeedAcceptConfig,
//!     FeedContract, FeedDataFormat, FeedOptions, FeedSubscription, StreamPolicy,
//! };
//! use futures_util::StreamExt;
//!
//! #[tokio::main]
//! async fn main() {
//!     let client = DXLinkWebSocketClient::new(ClientConfig::default());
//!     // Optional: set a token for servers that require authentication.
//!     // client.set_auth_token(&token);
//!     client.connect("wss://demo.dxfeed.com/market-data/dxlink-ws");
//!
//!     let feed = DXLinkFeed::new(&client, FeedContract::Auto, FeedOptions::default());
//!     let mut fields = BTreeMap::new();
//!     for kind in [EventType::Quote, EventType::Trade] {
//!         fields.insert(
//!             kind.as_str().to_owned(),
//!             kind.fields().iter().map(|s| (*s).to_owned()).collect(),
//!         );
//!     }
//!     feed.configure(FeedAcceptConfig {
//!         accept_aggregation_period: Some(0.1),
//!         accept_data_format: Some(FeedDataFormat::Compact),
//!         accept_event_fields: Some(fields),
//!     });
//!
//!     let mut stream = feed.event_stream(StreamPolicy::Unbounded);
//!     feed.add_subscriptions([
//!         FeedSubscription::new("Quote", "AAPL"),
//!         FeedSubscription::new("Trade", "AAPL"),
//!     ]);
//!
//!     if let Some(batch) = stream.next().await {
//!         for raw in &batch {
//!             if let Ok(event) = MarketEvent::try_from(raw) {
//!                 println!("{event:?}");
//!             }
//!         }
//!     }
//!
//!     feed.close();
//!     client.disconnect();
//! }
//! ```
//!
//! ## Historical data
//!
//! Open a `HISTORY` (or `AUTO`) feed and subscribe with [`FeedSubscription::time_series`].
//! Snapshot boundaries are marked by [`feed::events::event_flags::SNAPSHOT_BEGIN`] and
//! [`feed::events::event_flags::SNAPSHOT_END`].
//!
//! ```rust,no_run
//! use dxlink_rs::feed::events::{MarketEvent, event_flags};
//! use dxlink_rs::{
//!     ClientConfig, DXLinkClient, DXLinkFeed, DXLinkWebSocketClient, FeedContract, FeedOptions,
//!     FeedSubscription, StreamPolicy,
//! };
//! use futures_util::StreamExt;
//!
//! async fn fetch_candles(url: &str, from_time: i64) {
//!     let client = DXLinkWebSocketClient::new(ClientConfig::default());
//!     client.connect(url);
//!
//!     let feed = DXLinkFeed::new(&client, FeedContract::History, FeedOptions::default());
//!     let mut stream = feed.event_stream(StreamPolicy::Unbounded);
//!     feed.add_subscriptions([FeedSubscription::time_series("Candle", "AAPL{=5m}", from_time)]);
//!
//!     while let Some(batch) = stream.next().await {
//!         for raw in &batch {
//!             if let Ok(MarketEvent::Candle(bar)) = MarketEvent::try_from(raw) {
//!                 let flags = bar.event_flags.unwrap_or(0);
//!                 if flags & event_flags::SNAPSHOT_END != 0 {
//!                     client.disconnect();
//!                     return;
//!                 }
//!             }
//!         }
//!     }
//! }
//! ```
//!
//! ## Errors and reconnect
//!
//! Reconnect is enabled by default and replays open channels and subscriptions. Limit attempts
//! with [`ClientConfig::max_reconnect_attempts`]. A rejected token or unsupported protocol emits a
//! final [`DXLinkError`] (`is_final == true`) and stops reconnecting until `connect` is called
//! again.
//!
//! ```rust,no_run
//! use dxlink_rs::{ClientConfig, DXLinkClient, DXLinkWebSocketClient, ErrorType};
//!
//! /// The connection lasts as long as the returned client.
//! fn connect_and_watch(url: &str) -> DXLinkWebSocketClient {
//!     let config = ClientConfig {
//!         max_reconnect_attempts: Some(5),
//!         ..ClientConfig::default()
//!     };
//!     let client = DXLinkWebSocketClient::new(config);
//!     client.add_error_listener(Box::new(|err| {
//!         if err.is_final && err.error_type == ErrorType::Unauthorized {
//!             eprintln!("authentication failed: {}", err.message);
//!         }
//!     }));
//!     client.connect(url);
//!     client
//! }
//! ```
//!
//! ## Cargo features
//!
//! - Default features: none. Includes `core`, `websocket`, `feed`, `dom`, `indichart`, and `rpc`.
//! - `protobuf`: enables the `dxlink_rs::protobuf` module (`DynamicService`, `ServiceClient`,
//!   `MessageStream`) for canonical protobuf JSON over `CHANNEL_DATA`.
//!
//! ## Minimum supported Rust version
//!
//! Rust **1.88**, edition 2024.
//!
//! ## Setup
//!
//! Build, test, format, and lint without Docker:
//!
//! ```shell
//! git clone https://github.com/Cujuju/dxlink-rs
//! cd dxlink-rs
//! cargo build --workspace --all-features
//! cargo test --workspace --all-features
//! cargo fmt --all --check
//! cargo clippy --workspace --all-targets --all-features -- -D warnings
//! cargo run -p miscellaneous --bin basic
//! ```
//!
//! ## License and credit
//!
//! MIT License. See the `LICENSE` file for details.
//! Based on [joaquinbejar/DXlink](https://github.com/joaquinbejar/DXlink) by Joaquín Béjar García, the original author.

/// Core states, errors, traits, scheduler, and logger for the DXLink API.
pub mod core;

/// DOM (Depth of Market) service.
pub mod dom;

/// FEED service and typed market events.
pub mod feed;

/// INDICHART service.
pub mod indichart;

/// Protobuf RPC binding.
#[cfg(feature = "protobuf")]
pub mod protobuf;

/// RPC service over `CHANNEL_DATA`.
pub mod rpc;

/// WebSocket transport connector, channel, and client.
pub mod websocket;

pub use core::{
    AuthState, ChannelMessage, ChannelOptions, ChannelState, ConnectionDetails, ConnectionState,
    DXLinkChannel, DXLinkClient, DXLinkError, ErrorType, ListenerId, LogLevel,
};
pub use dom::DXLinkDepthOfMarket;
pub use feed::{
    DXLinkFeed, FeedAcceptConfig, FeedConfig, FeedContract, FeedDataFormat, FeedEvent,
    FeedEventStream, FeedOptions, FeedSubscription, StreamPolicy,
};
pub use indichart::DXLinkIndiChart;
pub use rpc::RpcService;
pub use websocket::{ClientConfig, DXLinkWebSocketClient};
