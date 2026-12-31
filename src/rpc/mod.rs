//! RPC service over `CHANNEL_DATA`.

mod call;
mod stream;

#[cfg(test)]
mod tests;
#[cfg(test)]
mod tests_stream;

use std::fmt;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use futures_util::{Stream, StreamExt};
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::Value;

use crate::core::{DXLinkClient, DXLinkError, LogLevel, Logger};

use self::stream::{CallInput, ColdCall, RawRpcStream};

/// Configuration for [`RpcService`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RpcOptions {
    /// Minimum log level for RPC diagnostics.
    pub log_level: LogLevel,
}

/// Per-call options for single-request RPC methods.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CallOptions {
    /// Whether to keep the channel across reconnects and resend the request on reopen.
    pub retry: bool,
}

/// Error yielded by an [`RpcStream`].
#[derive(Debug)]
pub enum RpcError {
    /// Channel or transport error reported by the client.
    Channel(DXLinkError),
    /// Failed to serialize a request payload to JSON.
    Encode(serde_json::Error),
    /// Failed to deserialize a response payload from JSON.
    Decode(serde_json::Error),
    /// Error produced by the caller's input stream.
    Input(Box<dyn std::error::Error + Send + Sync>),
    /// Channel was not `Opened` when sending a streaming request.
    NotReady,
}

impl fmt::Display for RpcError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Channel(err) => write!(f, "RPC channel error: {err}"),
            Self::Encode(err) => write!(f, "RPC encode error: {err}"),
            Self::Decode(err) => write!(f, "RPC decode error: {err}"),
            Self::Input(err) => write!(f, "RPC input error: {err}"),
            Self::NotReady => f.write_str("RPC channel is not opened"),
        }
    }
}

impl std::error::Error for RpcError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Channel(err) => Some(err),
            Self::Encode(err) => Some(err),
            Self::Decode(err) => Some(err),
            Self::Input(err) => Some(err.as_ref()),
            Self::NotReady => None,
        }
    }
}

/// Client for `CHANNEL_DATA` RPC calls over a [`DXLinkClient`].
#[derive(Clone)]
pub struct RpcService {
    client: Arc<dyn DXLinkClient>,
    service: Arc<str>,
    logger: Arc<Logger>,
}

impl RpcService {
    /// Creates an RPC service bound to `client` and `service`.
    pub fn new(
        client: Arc<dyn DXLinkClient>,
        service: impl Into<String>,
        options: RpcOptions,
    ) -> Self {
        let service: String = service.into();
        let logger = Logger::new(format!("RpcService[{service}]"), options.log_level);
        Self {
            client,
            service: Arc::from(service),
            logger: Arc::new(logger),
        }
    }

    /// Starts a unary RPC call. The channel opens on the first poll.
    pub fn request_response<Req, Res>(
        &self,
        method: &str,
        request: Req,
        options: CallOptions,
    ) -> RpcStream<Res>
    where
        Req: Serialize,
        Res: DeserializeOwned,
    {
        self.single_request(method, &request, options)
    }

    /// Starts a server-streaming RPC call. The channel opens on the first poll.
    pub fn request_stream<Req, Res>(
        &self,
        method: &str,
        request: Req,
        options: CallOptions,
    ) -> RpcStream<Res>
    where
        Req: Serialize,
        Res: DeserializeOwned,
    {
        self.single_request(method, &request, options)
    }

    /// Starts a bidirectional-streaming RPC call. Never retries on reconnect.
    pub fn stream_stream<Req, Res>(
        &self,
        method: &str,
        input: impl Stream<Item = Req> + Send + 'static,
    ) -> RpcStream<Res>
    where
        Req: Serialize,
        Res: DeserializeOwned,
    {
        let mapped = input.map(|req| serde_json::to_value(&req).map_err(RpcError::Encode));
        self.call_stream_value(method, mapped)
            .with_decoder(decode_json)
    }

    /// Starts a bidirectional-streaming RPC call whose input stream may yield errors.
    pub fn try_stream_stream<Req, Res>(
        &self,
        method: &str,
        input: impl Stream<Item = Result<Req, RpcError>> + Send + 'static,
    ) -> RpcStream<Res>
    where
        Req: Serialize,
        Res: DeserializeOwned,
    {
        let mapped = input
            .map(|item| item.and_then(|req| serde_json::to_value(&req).map_err(RpcError::Encode)));
        self.call_stream_value(method, mapped)
            .with_decoder(decode_json)
    }

    fn single_request<Req, Res>(
        &self,
        method: &str,
        request: &Req,
        options: CallOptions,
    ) -> RpcStream<Res>
    where
        Req: Serialize,
        Res: DeserializeOwned,
    {
        match serde_json::to_value(request) {
            Ok(payload) => self
                .call_single_value(method, payload, options)
                .with_decoder(decode_json),
            Err(err) => RpcStream::immediate_error(RpcError::Encode(err)),
        }
    }

    /// Opens a single-request RPC call with a raw JSON payload.
    pub(crate) fn call_single_value(
        &self,
        method: &str,
        payload: Value,
        options: CallOptions,
    ) -> RpcStream<Value> {
        let cold = ColdCall {
            client: Arc::clone(&self.client),
            service: Arc::clone(&self.service),
            method: method.to_owned(),
            retry: options.retry,
            input: CallInput::Single(payload),
            logger: Arc::clone(&self.logger),
        };
        RpcStream {
            inner: RawRpcStream::cold(cold),
            decode: Ok,
        }
    }

    /// Opens a streaming-input RPC call with raw JSON payloads.
    pub(crate) fn call_stream_value(
        &self,
        method: &str,
        input: impl Stream<Item = Result<Value, RpcError>> + Send + 'static,
    ) -> RpcStream<Value> {
        let cold = ColdCall {
            client: Arc::clone(&self.client),
            service: Arc::clone(&self.service),
            method: method.to_owned(),
            retry: false,
            input: CallInput::Stream(Box::pin(input)),
            logger: Arc::clone(&self.logger),
        };
        RpcStream {
            inner: RawRpcStream::cold(cold),
            decode: Ok,
        }
    }
}

/// Cold stream of decoded RPC responses; dropping it cancels an active call.
///
/// Responses that have arrived wait in memory, without a limit, until the stream is polled.
pub struct RpcStream<Res> {
    inner: RawRpcStream,
    decode: fn(Value) -> Result<Res, RpcError>,
}

impl<Res> RpcStream<Res> {
    fn immediate_error(err: RpcError) -> Self {
        Self {
            inner: RawRpcStream::immediate_error(err),
            decode: |_| Err(RpcError::NotReady),
        }
    }

    /// Closes the underlying channel and fuses the stream.
    #[cfg(feature = "protobuf")]
    pub(crate) fn close(&mut self) {
        self.inner.close();
    }
}

impl RpcStream<Value> {
    fn with_decoder<Res>(self, decode: fn(Value) -> Result<Res, RpcError>) -> RpcStream<Res> {
        RpcStream {
            inner: self.inner,
            decode,
        }
    }
}

impl<Res> Stream for RpcStream<Res> {
    type Item = Result<Res, RpcError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        match Pin::new(&mut self.inner).poll_next(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(None) => Poll::Ready(None),
            Poll::Ready(Some(Err(err))) => Poll::Ready(Some(Err(err))),
            Poll::Ready(Some(Ok(value))) => match (self.decode)(value) {
                Ok(res) => Poll::Ready(Some(Ok(res))),
                Err(err) => {
                    self.inner.close();
                    Poll::Ready(Some(Err(err)))
                }
            },
        }
    }
}

fn decode_json<Res: DeserializeOwned>(value: Value) -> Result<Res, RpcError> {
    serde_json::from_value(value).map_err(RpcError::Decode)
}
