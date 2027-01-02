use std::sync::Arc;
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use tokio::net::TcpStream;
use tokio::sync::{mpsc, oneshot};
use tokio::time::{Instant, timeout, timeout_at};
use tokio_tungstenite::tungstenite::handshake::client::Request;
use tokio_tungstenite::tungstenite::{Error as WsError, Message};
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async};

use super::{ConnectorInner, FrameDirection, TransportError, invoke_listener};
use crate::core::loggable_url;
use crate::websocket::feed_json::Decoder;

/// Upper bound on flushing queued frames and the closing handshake when a session ends.
const STOP_FLUSH_TIMEOUT: Duration = Duration::from_secs(5);

const CLOSE_NORMAL: u16 = 1000;
const CLOSE_GOING_AWAY: u16 = 1001;
const CLOSE_NO_STATUS: u16 = 1005;
const CLOSE_ABNORMAL: u16 = 1006;

const REASON_UNABLE_TO_CONNECT: &str = "Unable to connect";
const REASON_CONNECTION_ERROR: &str = "Connection error";

type WsStream = WebSocketStream<MaybeTlsStream<TcpStream>>;

pub(super) async fn run_attempt(
    inner: Arc<ConnectorInner>,
    generation: u64,
    request: Request,
    mut rx: mpsc::UnboundedReceiver<String>,
    mut stop_rx: oneshot::Receiver<()>,
) {
    let connect_result = tokio::select! {
        res = connect_async(request) => res,
        _ = &mut stop_rx => return,
    };

    let mut ws_stream = match connect_result {
        Ok((stream, _response)) => stream,
        Err(err) => {
            let transport_err = transport_error_from(&err);
            tracing::warn!(
                "websocket connect failed for {}: {}",
                loggable_url(&inner.url),
                transport_err.message
            );
            inner.emit_transport_error(generation, &transport_err);
            inner.finish_with_close(
                generation,
                REASON_UNABLE_TO_CONNECT,
                true,
                Some(CLOSE_ABNORMAL),
            );
            return;
        }
    };

    let Some(open_listener) = inner.mark_open(generation) else {
        shutdown_and_flush(&mut ws_stream, &mut rx).await;
        return;
    };

    if let Some(listener) = open_listener {
        invoke_listener(|| listener());
    }

    let mut decoder = Decoder::default();
    loop {
        if stop_requested(&mut stop_rx) {
            shutdown_and_flush(&mut ws_stream, &mut rx).await;
            return;
        }

        // Pause inbound socket reads when downstream backpressure is active, while
        // continuing to flush outbound frames (e.g. KEEPALIVE) and handle shutdown.
        if let Some(permits) = inner.inbound_permits.as_ref()
            && permits.available_permits() == 0
        {
            tokio::select! {
                biased;
                _ = &mut stop_rx => {
                    shutdown_and_flush(&mut ws_stream, &mut rx).await;
                    return;
                }
                outbound = rx.recv() => {
                    let Some(text) = outbound else {
                        shutdown_and_flush(&mut ws_stream, &mut rx).await;
                        return;
                    };
                    if !write_outbound(&inner, generation, &mut ws_stream, text, &mut rx, &mut stop_rx).await {
                        return;
                    }
                    continue;
                }
                permit = permits.acquire() => {
                    if permit.is_err() {
                        shutdown_and_flush(&mut ws_stream, &mut rx).await;
                        return;
                    }
                }
            }
        }

        tokio::select! {
            _ = &mut stop_rx => {
                shutdown_and_flush(&mut ws_stream, &mut rx).await;
                return;
            }
            outbound = rx.recv() => {
                let Some(text) = outbound else {
                    shutdown_and_flush(&mut ws_stream, &mut rx).await;
                    return;
                };
                if !write_outbound(&inner, generation, &mut ws_stream, text, &mut rx, &mut stop_rx).await {
                    return;
                }
            }
            inbound = ws_stream.next() => {
                if !handle_inbound(&inner, generation, inbound, &mut decoder) {
                    // Sends the reply to a peer's close frame; tungstenite only queues it.
                    let _ = timeout(STOP_FLUSH_TIMEOUT, ws_stream.flush()).await;
                    return;
                }
            }
        }
    }
}

async fn write_outbound(
    inner: &ConnectorInner,
    generation: u64,
    ws_stream: &mut WsStream,
    text: String,
    rx: &mut mpsc::UnboundedReceiver<String>,
    stop_rx: &mut oneshot::Receiver<()>,
) -> bool {
    inner.emit_frame(generation, FrameDirection::Outbound, &text);

    let send_fut = ws_stream.send(Message::Text(text.into()));
    tokio::pin!(send_fut);

    let write_result = tokio::select! {
        res = &mut send_fut => res,
        _ = &mut *stop_rx => {
            let deadline = Instant::now() + STOP_FLUSH_TIMEOUT;
            if timeout_at(deadline, send_fut).await.is_ok() {
                let _ = timeout_at(deadline, flush_and_close(ws_stream, rx)).await;
            }
            return false;
        }
    };

    if let Err(err) = write_result {
        report_socket_error(inner, generation, &err);
        return false;
    }
    true
}

fn handle_inbound(
    inner: &ConnectorInner,
    generation: u64,
    inbound: Option<Result<Message, WsError>>,
    decoder: &mut Decoder,
) -> bool {
    match inbound {
        Some(Ok(Message::Text(text))) => {
            let raw = text.as_str();
            inner.emit_frame(generation, FrameDirection::Inbound, raw);
            match decoder.decode(raw) {
                Ok(message) => inner.emit_message(generation, message),
                Err(err) => {
                    tracing::warn!(
                        "skipping malformed inbound text frame from {}: {err}",
                        loggable_url(&inner.url)
                    );
                }
            }
            true
        }
        Some(Ok(Message::Ping(_) | Message::Pong(_) | Message::Binary(_) | Message::Frame(_))) => {
            true
        }
        Some(Ok(Message::Close(frame))) => {
            let (reason, code) = match frame {
                Some(cf) => (cf.reason.to_string(), u16::from(cf.code)),
                None => (String::new(), CLOSE_NO_STATUS),
            };
            let is_error = !is_clean_close(code);
            inner.finish_with_close(generation, &reason, is_error, Some(code));
            false
        }
        Some(Err(err)) => {
            report_socket_error(inner, generation, &err);
            false
        }
        None => {
            let transport_err = TransportError {
                message: "unexpected end of stream without close frame".to_owned(),
                io_kind: Some(std::io::ErrorKind::UnexpectedEof),
                os_code: None,
            };
            inner.emit_transport_error(generation, &transport_err);
            inner.finish_with_close(
                generation,
                REASON_CONNECTION_ERROR,
                true,
                Some(CLOSE_ABNORMAL),
            );
            false
        }
    }
}

fn report_socket_error(inner: &ConnectorInner, generation: u64, err: &WsError) {
    let transport_err = transport_error_from(err);
    tracing::warn!(
        "websocket error for {}: {}",
        loggable_url(&inner.url),
        transport_err.message
    );
    inner.emit_transport_error(generation, &transport_err);
    inner.finish_with_close(
        generation,
        REASON_CONNECTION_ERROR,
        true,
        Some(CLOSE_ABNORMAL),
    );
}

async fn shutdown_and_flush(ws_stream: &mut WsStream, rx: &mut mpsc::UnboundedReceiver<String>) {
    let _ = timeout(STOP_FLUSH_TIMEOUT, flush_and_close(ws_stream, rx)).await;
}

async fn flush_and_close(ws_stream: &mut WsStream, rx: &mut mpsc::UnboundedReceiver<String>) {
    while let Some(text) = rx.recv().await {
        if ws_stream.send(Message::Text(text.into())).await.is_err() {
            return;
        }
    }
    if ws_stream.close(None).await.is_err() {
        return;
    }
    // Dropping the socket with unread data resets the connection, which can discard the close
    // frame. Read until the peer closes; callers bound the wait.
    while let Some(Ok(_)) = ws_stream.next().await {}
}

fn stop_requested(stop_rx: &mut oneshot::Receiver<()>) -> bool {
    !matches!(stop_rx.try_recv(), Err(oneshot::error::TryRecvError::Empty))
}

fn is_clean_close(code: u16) -> bool {
    matches!(code, CLOSE_NORMAL | CLOSE_GOING_AWAY | CLOSE_NO_STATUS)
}

fn transport_error_from(err: &WsError) -> TransportError {
    let io_err = match err {
        WsError::Io(io_err) => Some(io_err),
        other => find_io_error(other),
    };
    TransportError {
        message: err.to_string(),
        io_kind: io_err.map(std::io::Error::kind),
        os_code: io_err.and_then(std::io::Error::raw_os_error),
    }
}

fn find_io_error<'a>(err: &'a (dyn std::error::Error + 'static)) -> Option<&'a std::io::Error> {
    let mut current: Option<&(dyn std::error::Error + 'static)> = Some(err);
    while let Some(source) = current {
        if let Some(io_err) = source.downcast_ref::<std::io::Error>() {
            return Some(io_err);
        }
        current = source.source();
    }
    None
}
