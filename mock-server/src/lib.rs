//! Loopback dxLink fixture server shared by the CLI and the client's integration tests.

mod feed;
mod services;
mod session;

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::net::{TcpListener, TcpStream};
use tokio::time;
use tokio_tungstenite::{WebSocketStream, tungstenite::Message};

pub use feed::{HISTORY_BURST_BARS, MULTI_BATCH_COUNT, expected};

const TIMEOUT_SECONDS: u64 = 60;
const SLOW_DELAY: Duration = Duration::from_secs(1);

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Auth {
    #[default]
    Public,
    Accept,
    Reject,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Behaviour {
    #[default]
    Normal,
    DropFirstSession,
    Slow,
    Late,
    Malformed,
    ControlFrames,
    HistoryBurst,
    MultiBatch,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Options {
    pub auth: Auth,
    pub behaviour: Behaviour,
}

pub enum Activity<'a> {
    Connected,
    Received(&'a Value),
    Disconnected,
}

/// Only the integration harness records traffic. The executable retains no transcript.
pub async fn run(
    listener: TcpListener,
    options: Options,
    observe: impl Fn(Activity) + Send + Sync + 'static,
) -> std::io::Result<()> {
    let observe = Arc::new(observe);
    let drop_pending = Arc::new(AtomicBool::new(
        options.behaviour == Behaviour::DropFirstSession,
    ));
    loop {
        let (tcp, _) = listener.accept().await?;
        let observe = Arc::clone(&observe);
        let drop_pending = Arc::clone(&drop_pending);
        tokio::spawn(async move {
            let Ok(ws) = tokio_tungstenite::accept_async(tcp).await else {
                return;
            };
            observe(Activity::Connected);
            let _ = serve(ws, options, &drop_pending, &*observe).await;
            observe(Activity::Disconnected);
        });
    }
}

async fn serve(
    mut ws: WebSocketStream<TcpStream>,
    options: Options,
    drop_pending: &AtomicBool,
    observe: &impl Fn(Activity),
) -> tokio_tungstenite::tungstenite::Result<()> {
    let mode = options.behaviour;
    let mut session = session::Session::default();
    let mut last_data = HashMap::new();
    let mut malformed = mode == Behaviour::Malformed;
    let mut heartbeat = time::interval(Duration::from_secs(TIMEOUT_SECONDS / 2));
    heartbeat.tick().await;
    loop {
        let msg = tokio::select! {
            _ = heartbeat.tick(), if session.started() => {
                ws.send(Message::text(r#"{"channel":0,"type":"KEEPALIVE"}"#)).await?;
                continue;
            }
            msg = ws.next() => msg,
        };
        let Some(msg) = msg else { break };
        let text = match msg? {
            Message::Text(text) => text,
            Message::Close(_) => {
                ws.flush().await?;
                break;
            }
            _ => continue,
        };
        let Ok(request) = serde_json::from_str::<Value>(&text) else {
            continue;
        };
        observe(Activity::Received(&request));
        let replies = session.handle(&request, options);
        let has_data = replies.iter().any(is_data);
        let drop_now = has_data && drop_pending.swap(false, Ordering::Relaxed);
        // Interrupt RPC before delivery so retry can complete the original call.
        if drop_now && request["type"] == "CHANNEL_DATA" {
            break;
        }
        if has_data && mode == Behaviour::Slow {
            time::sleep(SLOW_DELAY).await;
        }
        for reply in replies {
            let ch = reply["channel"].as_u64().unwrap_or_default();
            let frame = Message::text(reply.to_string());
            if is_data(&reply) {
                if malformed {
                    ws.send(Message::text("not json{")).await?;
                    malformed = false;
                }
                if mode == Behaviour::Late {
                    last_data.insert(ch, frame.clone());
                }
            }
            if mode == Behaviour::ControlFrames {
                ws.send(Message::Ping(Default::default())).await?;
            }
            ws.send(frame).await?;
            if mode == Behaviour::ControlFrames {
                ws.send(Message::Pong(Default::default())).await?;
            }
            if reply["type"] == "CHANNEL_CLOSED"
                && let Some(late) = last_data.remove(&ch)
            {
                ws.send(late).await?;
            }
        }
        if session.rejected() {
            ws.close(None).await?;
            break;
        }
        if drop_now {
            break;
        }
    }
    Ok(())
}

fn is_data(reply: &Value) -> bool {
    matches!(
        reply["type"].as_str(),
        Some(
            "FEED_DATA"
                | "DOM_SNAPSHOT"
                | "INDICHART_CANDLE_SNAPSHOT"
                | "INDICHART_INDICATORS_SNAPSHOT"
                | "INDICHART_UPDATE"
                | "CHANNEL_DATA"
        )
    )
}

fn error(ch: u64, code: &str, message: &str) -> Value {
    json!({"channel":ch, "type":"ERROR", "error":code, "message":message})
}

fn closed(ch: u64) -> Value {
    json!({"channel":ch,"type":"CHANNEL_CLOSED"})
}
