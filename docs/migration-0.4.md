# Migrating from `dxlink` 0.3 to `dxlink-rs` 0.4

In `Cargo.toml`, replace the `dxlink` dependency with `dxlink-rs`. In code, import `dxlink_rs`
instead of `dxlink`.

Version 0.4 replaces the 0.3 modules (`client`, `connection`, `error`, `events`, `messages`,
`utils`) with a layered API matching `@dxfeed/dxlink-api`: `core`, `websocket`, `feed`, `dom`,
`indichart`, `rpc`, and the feature-gated `protobuf` module.

Methods on `DXLinkWebSocketClient` and `DXLinkFeed` are synchronous and take `&self`. Both types
are cheaply cloneable; dropping the last handle closes the feed or disconnects the client.

Listeners run on the client's own dispatch path, so a slow listener delays every channel and
keepalive. Do slow work on a `FeedEventStream`, or hand the events to your own task.

## API mapping

| 0.3 item | 0.4 replacement |
| --- | --- |
| `DXLinkClient` (struct) | `DXLinkWebSocketClient` (implements the `DXLinkClient` trait) |
| `DXLinkClient::new(url, token)` | `DXLinkWebSocketClient::new(ClientConfig::default())`, then `client.set_auth_token(token)` and `client.connect(url)` |
| `client.connect().await` | `client.connect(url)` (synchronous; subscribe to state or error listeners to observe progress) |
| `client.disconnect().await` | `client.disconnect()` or `client.close()` |
| `client.create_feed_channel(contract).await` | `DXLinkFeed::new(&client, FeedContract::Auto, FeedOptions::default())` |
| `client.setup_feed(ch, types).await` | `feed.configure(FeedAcceptConfig { ... })` |
| `client.subscribe(ch, subs).await` | `feed.add_subscriptions(subs)` |
| `client.unsubscribe(ch, subs).await` | `feed.remove_subscriptions(subs)` |
| `client.reset_subscriptions(ch).await` | `feed.clear_subscriptions()` |
| `client.close_channel(ch).await` | `feed.close()` (or `channel.close()`) |
| `client.subscriptions(ch)` | `feed.subscriptions()` |
| `client.subscribed_channels()` | No replacement; track your `DXLinkFeed` handles directly |
| `client.on_event(symbol, cb)` | `feed.add_event_listener(Box::new(\|batch\| { ... }))` (receives `&[FeedEvent]`; filter by `event.event_symbol()`) |
| `client.event_stream()` | `feed.event_stream(StreamPolicy::Unbounded)` or `StreamPolicy::Bounded(cap)` (yields `Vec<FeedEvent>`) |
| `client.dropped_event_count()` | `stream.dropped_batches()` on `FeedEventStream` (counts dropped batches, not individual events) |
| `client.with_event_buffer(cap)` | `feed.event_stream(StreamPolicy::Bounded(cap))` |
| `client.with_overflow_policy(policy)` / `OverflowPolicy` | `StreamPolicy::Unbounded` or `StreamPolicy::Bounded(cap)` (drops oldest batches; no blocking policy) |
| `client.with_reconnect(policy)` / `ReconnectPolicy` | Reconnect is on by default; configure `ClientConfig::max_reconnect_attempts` and `ClientConfig::max_reconnect_delay` |
| `client.with_keepalive_timeout(secs)` | `ClientConfig::keepalive_timeout` and `ClientConfig::accept_keepalive_timeout` |
| `client.connection_states()` / 0.3 `ConnectionState` | `client.add_connection_state_change_listener(...)` with `ConnectionState::{NotConnected, Connecting, Connected}` |
| `client.disconnect_reason()` | `client.add_error_listener(...)` (inspect `DXLinkError { error_type, message, close_code, is_final }`) |
| `client.pending_response_count()` | No replacement (operations are non-blocking state transitions, not request/response futures) |
| `DXLinkError` (enum) / `DXLinkResult<T>` | `DXLinkError` (struct with `error_type: ErrorType`, `message`, `close_code`, `is_final`) |
| `DXLinkError::is_terminal()` | `err.is_final` |
| `EventType` / `ALL_EVENT_TYPES` | `dxlink_rs::feed::events::EventType` / `EventType::ALL` (all 17 protocol types) |
| `EventType::from_wire_name(s)` | `s.parse::<EventType>()` |
| `EventType::compact_fields()` | `event_type.fields()` |
| `MarketEvent` and `events::*Event` structs | `dxlink_rs::feed::events::MarketEvent` and `Quote`, `Trade`, `Candle`, etc. (fields are `Option<_>`, absent means `None`; convert via `MarketEvent::try_from(&feed_event)`) |
| `FeedSubscription` | `dxlink_rs::FeedSubscription` (adds `::new`, `::time_series`, `::indexed` constructors) |
| `connection::WebSocketConnection`, `KeepAliveSender`, `DEFAULT_CONNECT_TIMEOUT` | `dxlink_rs::websocket::{WebSocketConnector, DefaultWebSocketConnector, ConnectorOptions}` |
| `messages::*` wire structs | `dxlink_rs::websocket::WireMessage` and `dxlink_rs::ChannelMessage` (internal protocol frames are no longer public structs) |
| `CompactData`, `parse_compact_data`, `try_parse_compact_data` | No replacement; `DXLinkFeed` decodes `FULL` and `COMPACT` frames internally into `FeedEvent` |
| `EventCallback` | `dxlink_rs::feed::FeedEventListener` |

## What has no replacement

- **Blocking overflow (`OverflowPolicy::Block`)**: `FeedEventStream` offers `StreamPolicy::Unbounded`
  or `StreamPolicy::Bounded(cap)` (drop-oldest).
- **Direct COMPACT parsers (`parse_compact_data`, `try_parse_compact_data`, `CompactData`)**:
  wire decoding is handled inside `DXLinkFeed`.
- **Per-frame protocol structs (`SetupMessage`, `AuthMessage`, `FeedDataMessage`, etc.)**:
  replaced by `WireMessage` and `ChannelMessage` for custom connectors or generic channels.
- **`pending_response_count()` and `subscribed_channels()`**: removed with the request/response
  client model.

## Before and after

### 0.3

```rust,ignore
use dxlink::{DXLinkClient, EventType, FeedSubscription, MarketEvent};

let mut client = DXLinkClient::new(url, token);
let mut stream = client.connect().await?;
let ch = client.create_feed_channel("AUTO").await?;
client.setup_feed(ch, &[EventType::Quote]).await?;
client
    .subscribe(
        ch,
        vec![FeedSubscription {
            event_type: "Quote".into(),
            symbol: "AAPL".into(),
            from_time: None,
            source: None,
        }],
    )
    .await?;

if let Some(MarketEvent::Quote(q)) = stream.recv().await {
    println!("{} bid={} ask={}", q.event_symbol, q.bid_price, q.ask_price);
}
client.disconnect().await?;
```

### 0.4

```rust,ignore
use std::collections::BTreeMap;
use dxlink_rs::feed::events::{EventType, MarketEvent};
use dxlink_rs::{
    ClientConfig, DXLinkClient, DXLinkFeed, DXLinkWebSocketClient, FeedAcceptConfig,
    FeedContract, FeedDataFormat, FeedOptions, FeedSubscription, StreamPolicy,
};
use futures_util::StreamExt;

let client = DXLinkWebSocketClient::new(ClientConfig::default());
if !token.is_empty() {
    client.set_auth_token(token);
}
client.connect(url);

let feed = DXLinkFeed::new(&client, FeedContract::Auto, FeedOptions::default());
let mut fields = BTreeMap::new();
fields.insert(
    "Quote".to_owned(),
    EventType::Quote.fields().iter().map(|s| (*s).to_owned()).collect(),
);
feed.configure(FeedAcceptConfig {
    accept_aggregation_period: Some(0.1),
    accept_data_format: Some(FeedDataFormat::Compact),
    accept_event_fields: Some(fields),
});

let mut stream = feed.event_stream(StreamPolicy::Unbounded);
feed.add_subscriptions([FeedSubscription::new("Quote", "AAPL")]);

if let Some(batch) = stream.next().await {
    for raw in &batch {
        if let Ok(MarketEvent::Quote(q)) = MarketEvent::try_from(raw) {
            println!("{} bid={:?} ask={:?}", q.event_symbol, q.bid_price, q.ask_price);
        }
    }
}
feed.close();
client.disconnect();
```
