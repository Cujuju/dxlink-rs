# Parity with the official dxLink library

Contract for this crate's functional parity with `@dxfeed/dxlink-api` 0.10.0
(`dxFeed/dxLink` commit `633b8b2`): core, websocket-client, feed, dom, indichart, rpc and
protobuf-es.

The official library is MPL-2.0 and this crate is MIT. Implement from this document, the wire
protocol and observed behaviour. Never copy or translate official source, comments or spec prose.

## Layout

| Module | Role |
|---|---|
| `core` | States, errors, logger, scheduler, listener registry, dispatcher, client and channel traits |
| `websocket` | Config, connector, wire messages, channel, client |
| `feed` | FEED service, batch stream; `feed::events` holds the typed events |
| `dom` | DOM service |
| `indichart` | INDICHART service |
| `rpc` | CHANNEL_DATA calls |
| `protobuf` | Protobuf binding, behind the `protobuf` cargo feature |
| `dxlink-rs-build` (workspace crate) | `prost-build` service generator for typed stubs |

The 0.3 modules (`client`, `connection`, `events`, `messages`, `utils`, `error`) are removed.

## Concurrency contract

The official library is single-threaded: calls take effect at once and listeners run in order.
This crate keeps those guarantees across threads.

- Public methods are synchronous, take `&self`, and handles are cheap to clone.
- State changes are visible when the method returns. After `connect()`, `connection_state()` is
  `Connecting`.
- Every outbound frame and every listener call is an *effect*. A state change and the queueing of
  its effects happen under one lock, so effect order equals state order.
- Effects run with no lock held, by one drainer at a time. A listener may call any method,
  including `close()` and `connect()`. Effects it causes run after the current ones.
- A panicking listener is caught and logged. The remaining listeners still run.
- Listeners are looked up at delivery, so a removed listener is not called again.
- After `close()` on a channel returns, no queued payload for it is delivered.
- When the server closes a channel, or a lost connection ends it, everything received before that is
  delivered first, then the `Closed` state. The client then forgets the channel.
- Timers and connector callbacks can race with cancellation. Each carries the connection epoch it
  belongs to and rechecks its precondition under the lock.

### Ownership

- Dropping the last handle of a feed, DOM or INDICHART service closes its channel. Its streams count
  as handles. Its channel listeners hold weak references, so nothing keeps itself alive.
- Dropping the last handle of a client, counting its channels and services, disconnects it. Timers
  and connector callbacks hold weak references. Channel state lives in the client.

## `core`

```rust
pub enum ConnectionState { NotConnected, Connecting, Connected }
pub enum AuthState { Unauthorized, Authorizing, Authorized }
pub enum ChannelState { Requested, Opened, Closed }

pub enum ErrorType {
    Unknown, UnsupportedProtocol, Timeout, Unauthorized, InvalidMessage, BadAction, // protocol
    ConnectFailed, ConnectionLost,                                                  // client only
    Other(String),                                    // a protocol type this version does not know
}
impl ErrorType { pub fn as_str(&self) -> &str; pub fn from_wire(s: &str) -> Self; pub fn is_client_side(&self) -> bool; }

#[derive(Clone, Debug, PartialEq)]
pub struct DXLinkError {
    pub error_type: ErrorType,
    pub message: String,
    pub close_code: Option<u16>,
    pub is_final: bool,          // the client stopped connecting until connect() is called again
}

pub struct ConnectionDetails {
    pub protocol_version: String, pub client_version: String, pub server_version: Option<String>,
    pub client_keepalive_timeout: Option<f64>, pub server_keepalive_timeout: Option<f64>, // seconds
}

pub struct ChannelMessage { pub message_type: String, pub payload: serde_json::Map<String, Value> }

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)] pub struct ListenerId(/* private */);
pub struct ChannelNotReady;      // implements Error

pub trait DXLinkChannel: Send + Sync {
    fn id(&self) -> u64;
    fn service(&self) -> &str;
    fn parameters(&self) -> &Map<String, Value>;
    fn send(&self, message: ChannelMessage) -> Result<(), ChannelNotReady>; // Err unless Opened
    fn send_error(&self, error_type: ErrorType, message: &str) -> Result<(), SendErrorFailure>;
    fn state(&self) -> ChannelState;
    fn open(&self);              // sends the request; for channels from prepare_channel
    fn close(&self);
    fn add_message_listener(&self, l: Box<dyn Fn(&ChannelMessage) + Send + Sync>) -> ListenerId;
    fn add_state_change_listener(&self, l: Box<dyn Fn(ChannelState, ChannelState) + Send + Sync>) -> ListenerId;
    fn add_error_listener(&self, l: Box<dyn Fn(&DXLinkError) + Send + Sync>) -> ListenerId;
    fn remove_message_listener(&self, id: ListenerId);       // same for state_change and error
}

pub struct ChannelOptions { pub reconnect: bool }            // default true

pub trait DXLinkClient: Send + Sync {
    fn connect(&self, url: &str);
    fn reconnect(&self);
    fn disconnect(&self);
    fn close(&self);             // same as disconnect
    fn connection_details(&self) -> ConnectionDetails;
    fn connection_state(&self) -> ConnectionState;
    fn auth_state(&self) -> AuthState;
    fn scheduler(&self) -> Arc<dyn Scheduler>;
    fn set_auth_token(&self, token: &str);
    fn prepare_channel(&self, service: &str, parameters: Map<String, Value>, options: ChannelOptions) -> Arc<dyn DXLinkChannel>;
    fn open_channel(&self, /* same */) -> Arc<dyn DXLinkChannel>; // prepare_channel, then open()
    // add_/remove_ connection_state_change_listener, auth_state_change_listener (new, prev), error_listener
}

pub trait Scheduler: Send + Sync {
    fn schedule(&self, callback: Box<dyn FnOnce() + Send>, delay: Duration, key: &str); // replaces the key
    fn cancel(&self, key: &str);
    fn clear(&self);
    fn has(&self, key: &str) -> bool;       // false once the callback starts
}

pub enum LogLevel { Debug, Info, Warn, Error }   // ordered; default Warn
```

- `DefaultScheduler` uses tokio timers, so paused time works in tests.
- `Logger { prefix, level }` drops records below its level and forwards the rest to `tracing`.
- Tokens are never logged. URLs are logged without credentials, query or fragment.
- `pub(crate)` parts: `Listeners<F>` (ordered registry), `Dispatcher` (the effect queue), and a
  `#[cfg(test)] testing` module with `MockClient`, `MockChannel` (records sent messages; methods to
  push a message, state or error) and `ManualScheduler` (runs due callbacks on `advance`).

## `websocket`: connector

```rust
pub type OpenListener    = Box<dyn Fn() + Send + Sync>;
pub type CloseListener   = Box<dyn Fn(&str, bool, Option<u16>) + Send + Sync>; // reason, is_error, code
pub type MessageListener = Box<dyn Fn(WireMessage) + Send + Sync>;

pub trait WebSocketConnector: Send + Sync {
    fn url(&self) -> &str;
    fn start(&self) -> Result<(), String>;   // Err = refused to start, e.g. invalid URL or no tokio runtime
    fn stop(&self);                          // restartable; no listener fires after it returns
    fn send_message(&self, message: &WireMessage);  // dropped unless open
    fn set_open_listener(&self, l: OpenListener);
    fn set_close_listener(&self, l: CloseListener);
    fn set_message_listener(&self, l: MessageListener);
}
pub struct WireMessage { pub message_type: String, pub channel: u64, pub payload: Map<String, Value> } // serde, flattened

pub struct ConnectorOptions {
    pub protocols: Vec<String>,              // Sec-WebSocket-Protocol
    pub headers: Vec<(String, String)>,      // extra handshake headers
    pub frame_listener: Option<Arc<dyn Fn(FrameDirection, &str) + Send + Sync>>, // raw text, both ways
    pub transport_error_listener: Option<Arc<dyn Fn(&TransportError) + Send + Sync>>, // message, io kind, os code
}
```

- Clean close codes are 1000, 1001 and 1005 (no status received): `is_error = false`. Any other
  code: `true`.
- A failure before the socket opens reports `("Unable to connect", true, Some(1006))`; after it
  opened, `("Connection error", true, Some(1006))`. An end of stream with no close frame is 1006.
- The peer's close reason is passed through as received.
- An inbound text frame that is not a JSON object with a string `type` and a numeric `channel` is
  logged and skipped. Ping, pong and binary frames never end the connection.
- `stop()` sends a WebSocket close and does not wait. Frames queued before `stop()` are flushed
  first, so an ERROR sent just before it reaches the server.
- Integers keep full 64-bit precision.

## `websocket`: client

`DXLinkWebSocketClient::new(config)`; `ClientConfig: Default`:

| Field | Default |
|---|---|
| `keepalive_interval` | 30 s |
| `keepalive_timeout` | 60 s, sent as `keepaliveTimeout` |
| `accept_keepalive_timeout` | 60 s, sent as `acceptKeepaliveTimeout` |
| `action_timeout` | 10 s |
| `log_level` | Warn |
| `max_reconnect_attempts` | `None` (unlimited) |
| `max_reconnect_delay` | 30 s; zero falls back to 30 s |
| `scheduler` | `None`: a `DefaultScheduler` per client; never share one |
| `connector_factory` | default connector for the URL |

**Connect.** Same URL as the current connector: no-op. Otherwise disconnect, become `Connecting`,
build a connector and start it. A connector that refuses to start stops the client with a final
`ConnectFailed`, "Unable to connect: …".

**Transport open.** Send `SETUP` (`version` = `0.1-dxlink-rs/<crate version>`, both timeouts in
seconds). If a token is set, become `Authorizing` and send `AUTH` at once, without waiting for the
server's SETUP. Start one `action_timeout` timer for the handshake. If SETUP or AUTH_STATE is still
missing when it fires: send `ERROR`/`TIMEOUT` on channel 0, publish a `Timeout` error that names the
missing message (SETUP first), reconnect.

**SETUP received.** Store `server_version`, `client_keepalive_timeout` (own
config) and `server_keepalive_timeout`. With no token set, become `Connected`. Start the dead-peer
check with the *server's* `keepaliveTimeout` (60 s if absent). When nothing was received for that
long: send `ERROR`/`TIMEOUT`, publish a `Timeout` error, reconnect. Otherwise check again after the
remaining time, at least 200 ms.

**AUTH_STATE received.** The handshake timer is cancelled once both have arrived. The first one on a connection is informational. A later
`UNAUTHORIZED` forgets the token and records a terminal `Unauthorized` error, keeping the reason of
an earlier ERROR if there was one. `AUTHORIZED` marks the connection established, resets the attempt
count and the recorded errors, becomes `Connected`, and requests every channel that is not closed,
in id order; closed ones are forgotten. Auth listeners run after that, on every AUTH_STATE, even if
unchanged.

**ERROR on channel 0.** Published to the error listeners. Terminal if it is `UNAUTHORIZED` while not
authorized, `UNSUPPORTED_PROTOCOL`, or `BAD_ACTION` before the server's SETUP. The connection is not
closed by it; a terminal error decides what happens when the transport closes.

**Transport close.**
1. A terminal error is recorded: stop connecting with it.
2. Unless it was a clean close, with no reason, of an established connection: publish
   `ConnectionLost` (established) or `ConnectFailed` (not), message
   `<reason or "Connection closed"> (code <n>)`, with `close_code`.
3. A clean close while the server requires a token and none is set: stop connecting with
   `Unauthorized`, "Authorization is required, but no token is set".
4. Otherwise reconnect.

**Reconnect** (also public). No-op when not connected. If `max_reconnect_attempts` is reached, stop
connecting with the last error, its message prefixed "Max reconnect attempts reached. Last error: ",
or a plain `ConnectionLost` "Max reconnect attempts reached". Otherwise stop the connector, clear
the scheduler, reset per-connection state, become `Connecting`, and start again after
`min(max, 1 s * 2^(attempt-1))`, randomized between half and full. Channels with `reconnect` go to
`Requested`; the others get the last error, if any, and go to `Closed`. The auth state is not reset.

**Stop connecting.** Disconnect, publish the error with `is_final`, deliver it to every channel that
is not closed (stop if a listener connected again), then close channels without `reconnect` and put
the rest in `Requested`. The next `connect()` requests them again.

**Disconnect.** Stop the connector, clear the scheduler, reset attempts and errors, become
`NotConnected` and `Unauthorized`. Auth listeners run even if it was `Unauthorized`. The token and the channels are kept; channel states do not change.

**Token.** `set_auth_token` stores it and, when `Connected`, sends `AUTH` at once.

**Keepalive.** Each sent frame restarts a `keepalive_interval` timer that sends `KEEPALIVE`. Also
send one when a frame arrives and nothing was sent for that long.

**Channels.** Ids are 1, 3, 5, … and are never reused. `open_channel` sends `CHANNEL_REQUEST` at
once if this connection is authorized, else on authorization. `prepare_channel` creates a channel
that is not requested until `open()`; the services attach their listeners in between, so no reply
can arrive before them. `close()` becomes `Closed`, notifies, drops
message and state listeners and sends `CHANNEL_CANCEL`; it does not wait. A server
`CHANNEL_CLOSED` does the same without the cancel. Error listeners survive the close. An error with
no listener is logged. A frame for an unknown channel is logged and skipped.

## `feed`

```rust
pub enum FeedContract { Auto, Ticker, History, Stream }
pub enum FeedDataFormat { Full, Compact }
pub struct FeedOptions { space: Option<String>, feed: Option<String>, batch_subscriptions_time: Duration /*100 ms*/,
                         max_send_subscription_chunk_size: usize /*8192*/, log_level: LogLevel }
pub struct FeedAcceptConfig { accept_aggregation_period: Option<f64>, accept_data_format: Option<FeedDataFormat>,
                              accept_event_fields: Option<BTreeMap<String, Vec<String>>> }
pub struct FeedConfig { aggregation_period: Option<f64>, data_format: FeedDataFormat /*Full until told*/,
                        event_fields: BTreeMap<String, Vec<String>> }
pub struct FeedSubscription { event_type: String, symbol: String, from_time: Option<i64>, source: Option<String> }
pub struct FeedEvent { /* event type, shared field names, values */ }   // event_type(), event_symbol(), get(), iter(), get_f64() (accepts "NaN", "Infinity", "-Infinity"), get_i64(), get_str(), get_bool()

DXLinkFeed::new(client: &dyn DXLinkClient, contract, options) // Clone handle
  id, contract, channel, state, configure, config, subscriptions, add_subscriptions, remove_subscriptions,
  clear_subscriptions, close, add_/remove_ state_change_listener, config_change_listener,
  event_listener (Fn(&[FeedEvent]), one call per FEED_DATA message), event_stream(StreamPolicy)
```

- Opens `FEED` with `contract`, plus `space` and `feed` when set.
- **Config.** FEED_CONFIG can arrive at any time. Absent members keep their previous value and
  `eventFields` merge by event type. Listeners get the merged config.
- **Setup.** On every `Opened`, send `FEED_SETUP` with the accepted values that are set, and the
  accepted fields of the event types subscribed so far; send nothing if all are unset.
  `configure()` on an open channel, and a chunk that subscribes a new event type, send one first if
  accepted fields apply to those types, or the accepted period or format differs from the current
  config. It always carries every accepted value that is set.
- **Subscriptions.** Keyed by type, source and symbol. Changes are batched for
  `batch_subscriptions_time`, then sent as `FEED_SUBSCRIPTION` frames: removes first, then adds,
  each in the order they were made, split when the approximate size reaches the chunk limit.
  An entry counts as 22 bytes plus its type, symbol and `#source`, plus 13 with `fromTime`; `reset`
  counts 13.
  Removing a pending add drops it and still sends the remove. `clear_subscriptions()` drops
  pending changes and sends `reset: true` on the next frame, on its own if nothing else is pending. It also empties `subscriptions()`.
- **Reopen.** On `Opened`, resend all subscriptions at once with `reset: true` on the first frame.
  On `Requested`, cancel the pending batch and keep its changes.
- **Ticker** sends only type and symbol; extra members are dropped with a warning.
- **Data.** FULL is a list of objects. COMPACT is `[type, [values…], type, [values…], …]`; decode
  every pair in order into one batch. An unknown type or a value count that is not a multiple of
  the field count is logged and drops that pair only. Values pass through unchanged.
- **Stream.** `StreamPolicy::Unbounded`, or `Bounded(n)`, which drops the oldest batch when full.
  The stream yields `Vec<FeedEvent>`, exposes `dropped_batches()`, and ends when the feed closes.
- Server and client `close` both cancel the batch and drop listeners and subscriptions.

### `feed::events`

Typed layer over `FeedEvent`: `EventType` (all 17: Quote, Profile, Greeks, Summary, Candle,
TheoPrice, Underlying, Configuration, OptionSale, Series, TimeAndSale, Trade, TradeETH, Order,
SpreadOrder, AnalyticOrder, Message), a struct per type with every field the protocol defines as
`Option<_>`, and `MarketEvent` with `TryFrom<&FeedEvent>`. An absent field is `None`, never zero.
Doubles accept the three special strings. `index`, `eventFlags`, times and `sequence` are `i64`.
A wrong JSON type is an error naming the field, for that event only. Candle volume-weighted price
is read from `vwap` or `VWAP`. `EventType::fields()` lists wire names to request, both spellings
included. An `event_flags` module names the snapshot bits: TX_PENDING 1, REMOVE 2, SNAPSHOT_BEGIN 4,
SNAPSHOT_END 8, SNAPSHOT_SNIP 16, SNAPSHOT_MODE 64.

## `dom`

`DXLinkDepthOfMarket::new(client, DomParameters { symbol, sources }, DomOptions { space, feed, log_level })`.
Opens `DOM` with `symbol`, `sources` (array), and `space`/`feed` when set.

- `configure(DomAcceptConfig { accept_aggregation_period, accept_depth_limit, accept_data_format, accept_order_fields })`
  stores it and sends `DOM_SETUP` if open. Every `Opened` sends `DOM_SETUP`, even with nothing set.
- `DOM_CONFIG` merges `aggregationPeriod`, `depthLimit`, `dataFormat`, `orderFields` over the
  previous config and notifies config listeners. The format is `FULL` only.
- `DOM_SNAPSHOT` calls snapshot listeners with `(time: i64, bids: &[DomOrder], asks: &[DomOrder])`.
  `DomOrder` has `price`, `size` and `extra` for other requested fields.
- Same id, channel, state, listener and close surface as the feed.

## `indichart`

`DXLinkIndiChart::new(client, indicators)`, where indicators map a name to `{ lang, content }`.
Opens `INDICHART` with `indicators`.

| Method | Frame, when open |
|---|---|
| `setup(accept_aggregation_period, accept_data_format FULL, accept_candle_fields)` | `INDICHART_SETUP` |
| `set_subscription({ symbol, from_time }, parameters)` | `INDICHART_SUBSCRIPTION` with `subscription` and `indicatorsParameters` |
| `update_indicators_parameters(parameters)` | same frame with the stored subscription; warns if there is none |
| `remove_indicators(names)` | `INDICHART_REMOVE_INDICATORS`; `Err` when not open |

- On every `Opened`: resend the subscription, then the setup, if set.
- Inbound: `INDICHART_CONFIG` (kept, `config()`), `INDICHART_INDICATORS` (kept, `indicators()`,
  listener), `INDICHART_UPDATE` (candles, indicators, pending), `INDICHART_CANDLE_SNAPSHOT`
  (candles, reset, pending), `INDICHART_INDICATORS_SNAPSHOT` (indicators, pending). Missing flags
  are `false`.
- Typed payloads: candles; indicator state enabled (`inParameters`, `outParameters`) or disabled
  (`scriptError`, `internalErrorMessage`); parameter metadata tagged DOUBLE, STRING, BOOL, COLOR,
  SOURCE, SESSION, ENUM; results with `output`, `spline`, `backgroundColor`, `barColor` and `shape`
  series, whose points can be null. Unknown style and location names are kept as text.

## `rpc`

`RpcService::new(client: Arc<dyn DXLinkClient>, service, RpcOptions { log_level })`

```rust
fn request_response<Req, Res>(&self, method: &str, request: Req, options: CallOptions /* retry: false */) -> RpcStream<Res>;
fn request_stream<Req, Res>(…same…) -> RpcStream<Res>;
fn stream_stream<Req, Res>(&self, method: &str, input: impl Stream<Item = Req> + Send + 'static) -> RpcStream<Res>;
fn try_stream_stream<…>(&self, method, input: impl Stream<Item = Result<Req, RpcError>> + …) -> RpcStream<Res>;
// RpcStream<Res>: Stream<Item = Result<Res, RpcError>>
```

- Cold: the channel opens on first poll, on the given service with `methodName`, and
  `reconnect = retry`.
- Input is sent as `CHANNEL_DATA { payload }` only once the channel is `Opened`. The end of the
  input sends nothing. An input error ends the output with it and closes the channel.
- Each inbound `CHANNEL_DATA` payload is one item. `CHANNEL_CLOSED` ends the stream. An ERROR on the
  channel yields one `Err` and ends it; an error after the close is only logged.
- With `retry`, a reopened channel gets the same request again. Without it, a dropped connection
  yields the connection error and ends the stream. `stream_stream` never retries.
- Dropping the stream sends `CHANNEL_CANCEL` unless the channel is already closed.
- Responses wait in memory until polled, without a limit. A slow reader of a fast stream should drop
  it or drain it into its own bounded buffer.

## `protobuf` (feature) and `dxlink-rs-build`

- Payloads are canonical protobuf JSON over `rpc`. The service is the fully qualified name; the
  method is its proto name.
- `DynamicService::new(client, ServiceDescriptor, ServiceOptions)`: calls by method name with
  `DynamicMessage`; unary, server streaming and bidirectional.
- `ServiceClient` is the typed layer, for `prost::Message + ReflectMessage` types. `dxlink-rs-build`
  implements `prost_build::ServiceGenerator` and emits one struct per service with one method per
  RPC.
- Client streaming cannot be carried: the protocol has no request half-close. Binding such a service
  fails with `UnsupportedMethodKind { service, method, method_kind }`, or omits the method with
  `skip_unsupported_methods`. The generator has the same option.
- Decoding ignores unknown fields and enum values by default. `registry` adds descriptor pools for
  `google.protobuf.Any`. `keep_unresolved_any` decodes an `Any` of an unknown type, at any depth, to
  its type URL with an empty value; without it the response fails.
- Encoding and decoding errors name the message and the method and keep their source.

## Deliberate differences

| Difference | Official | This crate |
|---|---|---|
| COMPACT message with several event types | Later pairs are lost | All pairs are decoded |
| Bad pair in a COMPACT message | Whole message is dropped | That pair is dropped |
| Integers above 2^53 | Rounded | Exact |
| Clearing subscriptions | `subscriptions()` keeps the old entries | Emptied |
| Remove still pending when the channel reopens | Forgotten; the subscription comes back | Applied |
| Adds still pending when the channel opens | A second `FEED_SETUP` for their fields | One `FEED_SETUP` |
| `Any` of a type from the service's own files | Needs a `registry` | Decoded without one |
| Effects of a nested listener call | Run inside the call | Run after the current effects |
| `open_channel` after a reconnect, before the server authorizes it | Requested at once if the old connection was authorized | Requested on authorization |
| Auth token echoed in a server error or close reason | Passed through | Shown as `<redacted>` |
| Dropping every handle | Client and services keep running | Service closes, client disconnects |
| Unset numeric config | `NaN` | `None` |
| Event delivery as a stream | Listener only | Listener, or stream with a drop counter |
| Client-side transport options | Custom connector | Custom connector, or `ConnectorOptions` |

## Proof

`tests/parity` holds scripted sessions. One Node server plays them against a driver for the official
npm packages and a driver for this crate; both print normalized traces of frames, events, states and
errors. The official traces are committed as goldens, so `cargo test` checks this crate without
Node, and CI regenerates them to show they still match the official library.
