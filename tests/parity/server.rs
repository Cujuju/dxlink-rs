use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use serde_json::{Map, Value};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Notify, mpsc};
use tokio::task::JoinHandle;
use tokio::time::{Instant, timeout};
use tokio_tungstenite::WebSocketStream;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::protocol::CloseFrame;
use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;

use crate::normalize::matches_partial;

const STEP_TIMEOUT: Duration = Duration::from_secs(5);

enum ServerCmd {
    SendText(String),
    Ping,
    Close(Option<CloseFrame>),
    Terminate,
}

struct ConnEntry {
    frames: Vec<Value>,
    unconsumed: VecDeque<Value>,
    closed: bool,
    pings_sent: usize,
    pongs_received: usize,
    cmd_tx: mpsc::UnboundedSender<ServerCmd>,
    notify: Arc<Notify>,
}

struct Shared {
    keepalive: bool,
    connections: Vec<Arc<Mutex<ConnEntry>>>,
    conn_notify: Arc<Notify>,
}

pub(crate) struct ScriptedServer {
    scenario: String,
    url: String,
    shared: Arc<Mutex<Shared>>,
    conn_notify: Arc<Notify>,
    next_conn_idx: usize,
    current: Option<Arc<Mutex<ConnEntry>>>,
    accept_task: JoinHandle<()>,
}

impl ScriptedServer {
    pub(crate) async fn start(
        scenario: String,
        keepalive: bool,
        mut refuse_left: usize,
    ) -> Result<Self, String> {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .map_err(|e| e.to_string())?;
        let port = listener.local_addr().map_err(|e| e.to_string())?.port();
        let conn_notify = Arc::new(Notify::new());
        let shared = Arc::new(Mutex::new(Shared {
            keepalive,
            connections: Vec::new(),
            conn_notify: Arc::clone(&conn_notify),
        }));

        let sh = Arc::clone(&shared);
        let accept_task = tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                if refuse_left > 0 {
                    refuse_left -= 1;
                    drop(stream);
                    continue;
                }
                let sh = Arc::clone(&sh);
                tokio::spawn(async move { accept_conn(stream, sh).await });
            }
        });

        Ok(Self {
            scenario,
            url: format!("ws://127.0.0.1:{port}"),
            shared,
            conn_notify,
            next_conn_idx: 0,
            current: None,
            accept_task,
        })
    }

    pub(crate) fn url(&self) -> &str {
        &self.url
    }

    pub(crate) fn frames(&self) -> Value {
        let g = self.shared.lock().unwrap();
        Value::Array(
            g.connections
                .iter()
                .map(|c| Value::Array(c.lock().unwrap().frames.clone()))
                .collect(),
        )
    }

    fn timeout_err(&self, step: usize, label: &str) -> String {
        format!(
            "[{}] step {step} ({label}) timed out after {}ms.\nFrames seen: {}",
            self.scenario,
            STEP_TIMEOUT.as_millis(),
            self.frames()
        )
    }

    pub(crate) async fn expect_connection(&mut self, step: usize) -> Result<(), String> {
        let idx = self.next_conn_idx;
        self.next_conn_idx += 1;
        let entry = timeout(STEP_TIMEOUT, async {
            loop {
                let notified = self.conn_notify.notified();
                if let Some(e) = self.shared.lock().unwrap().connections.get(idx) {
                    return Arc::clone(e);
                }
                notified.await;
            }
        })
        .await
        .map_err(|_| self.timeout_err(step, "expectConnection"))?;
        self.current = Some(entry);
        Ok(())
    }

    pub(crate) async fn expect_frame(&self, partial: &Value, step: usize) -> Result<(), String> {
        let want_ka = partial.get("type").and_then(Value::as_str) == Some("KEEPALIVE");
        let entry = self
            .current
            .as_ref()
            .ok_or_else(|| format!("[{}] step {step}: expect without connection", self.scenario))?;
        let notify = Arc::clone(&entry.lock().unwrap().notify);
        let frame = timeout(STEP_TIMEOUT, async {
            loop {
                let notified = notify.notified();
                {
                    let mut g = entry.lock().unwrap();
                    if let Some(pos) = g
                        .unconsumed
                        .iter()
                        .position(|f| want_ka || !is_keepalive(f))
                    {
                        g.unconsumed.drain(..pos);
                        return g.unconsumed.pop_front().unwrap();
                    }
                }
                notified.await;
            }
        })
        .await
        .map_err(|_| self.timeout_err(step, &format!("expect {partial}")))?;

        if !matches_partial(&frame, partial) {
            return Err(format!(
                "[{}] step {step}: expected frame matching {partial}, got {frame}.\nFrames seen: {}",
                self.scenario,
                self.frames()
            ));
        }
        Ok(())
    }

    pub(crate) fn send(&self, frame: &Value, step: usize) -> Result<(), String> {
        self.send_raw(&serde_json::to_string(frame).unwrap(), step)
    }

    pub(crate) fn send_raw(&self, text: &str, step: usize) -> Result<(), String> {
        let ok = self.current.as_ref().is_some_and(|e| {
            let g = e.lock().unwrap();
            !g.closed && g.cmd_tx.send(ServerCmd::SendText(text.to_owned())).is_ok()
        });
        ok.then_some(()).ok_or_else(|| {
            format!(
                "[{}] step {step}: cannot send, no open WebSocket connection",
                self.scenario
            )
        })
    }

    pub(crate) fn close(&self, code: Option<u16>, reason: Option<&str>) {
        if let Some(entry) = &self.current {
            let g = entry.lock().unwrap();
            if !g.closed {
                let frame = code.map(|c| CloseFrame {
                    code: CloseCode::from(c),
                    reason: reason.unwrap_or("").to_owned().into(),
                });
                let _ = g.cmd_tx.send(ServerCmd::Close(frame));
            }
        }
    }

    pub(crate) fn terminate(&self) {
        if let Some(entry) = &self.current {
            let _ = entry.lock().unwrap().cmd_tx.send(ServerCmd::Terminate);
        }
    }

    pub(crate) async fn expect_closed(&self, step: usize) -> Result<(), String> {
        let Some(entry) = &self.current else {
            return Ok(());
        };
        let notify = Arc::clone(&entry.lock().unwrap().notify);
        timeout(STEP_TIMEOUT, async {
            loop {
                let notified = notify.notified();
                if entry.lock().unwrap().closed {
                    return;
                }
                notified.await;
            }
        })
        .await
        .map_err(|_| self.timeout_err(step, "expectClosed"))
    }

    /// Waits until the client has handled every frame sent so far, or the connection has closed.
    /// The client delivers each message before it reads the next frame, so a pong proves delivery.
    pub(crate) async fn delivery_barrier(&self, step: usize) -> Result<(), String> {
        let Some(entry) = &self.current else {
            return Ok(());
        };
        let (notify, target) = {
            let mut g = entry.lock().unwrap();
            if g.closed || g.cmd_tx.send(ServerCmd::Ping).is_err() {
                return Ok(());
            }
            g.pings_sent += 1;
            (Arc::clone(&g.notify), g.pings_sent)
        };
        timeout(STEP_TIMEOUT, async {
            loop {
                let notified = notify.notified();
                {
                    let g = entry.lock().unwrap();
                    if g.closed || g.pongs_received >= target {
                        return;
                    }
                }
                notified.await;
            }
        })
        .await
        .map_err(|_| self.timeout_err(step, "settle"))
    }

    pub(crate) async fn idle(&self, ms: u64, step: usize) -> Result<(), String> {
        let keepalive = self.shared.lock().unwrap().keepalive;
        let deadline = Instant::now() + Duration::from_millis(ms);
        let Some(entry) = &self.current else {
            tokio::time::sleep_until(deadline).await;
            return Ok(());
        };
        let notify = Arc::clone(&entry.lock().unwrap().notify);
        loop {
            let notified = notify.notified();
            if let Some(f) = entry
                .lock()
                .unwrap()
                .unconsumed
                .iter()
                .find(|f| keepalive || !is_keepalive(f))
            {
                return Err(format!(
                    "[{}] step {step} (idle {ms}ms): unexpected frame {f}.\nFrames seen: {}",
                    self.scenario,
                    self.frames()
                ));
            }
            if Instant::now() >= deadline {
                return Ok(());
            }
            tokio::select! {
                _ = notified => {}
                _ = tokio::time::sleep_until(deadline) => return Ok(()),
            }
        }
    }

    pub(crate) fn destroy(self) -> Value {
        self.accept_task.abort();
        let frames = self.frames();
        for conn in &self.shared.lock().unwrap().connections {
            let _ = conn.lock().unwrap().cmd_tx.send(ServerCmd::Terminate);
        }
        frames
    }
}

fn is_keepalive(frame: &Value) -> bool {
    frame.get("type").and_then(Value::as_str) == Some("KEEPALIVE")
}

async fn accept_conn(stream: TcpStream, sh: Arc<Mutex<Shared>>) {
    let Ok(ws) = tokio_tungstenite::accept_async(stream).await else {
        return;
    };
    let (cmd_tx, cmd_rx) = mpsc::unbounded_channel();
    let notify = Arc::new(Notify::new());
    let entry = Arc::new(Mutex::new(ConnEntry {
        frames: Vec::new(),
        unconsumed: VecDeque::new(),
        closed: false,
        pings_sent: 0,
        pongs_received: 0,
        cmd_tx,
        notify: Arc::clone(&notify),
    }));
    let keepalive = {
        let mut g = sh.lock().unwrap();
        g.connections.push(Arc::clone(&entry));
        g.conn_notify.notify_waiters();
        g.keepalive
    };
    run_connection(ws, entry, notify, cmd_rx, keepalive).await;
}

async fn run_connection(
    mut ws: WebSocketStream<TcpStream>,
    entry: Arc<Mutex<ConnEntry>>,
    notify: Arc<Notify>,
    mut cmd_rx: mpsc::UnboundedReceiver<ServerCmd>,
    keepalive: bool,
) {
    loop {
        tokio::select! {
            biased;
            cmd = cmd_rx.recv() => match cmd {
                Some(ServerCmd::SendText(t)) => if ws.send(Message::Text(t.into())).await.is_err() { break; },
                Some(ServerCmd::Ping) => { let _ = ws.send(Message::Ping(Vec::new().into())).await; }
                Some(ServerCmd::Close(f)) => { let _ = ws.send(Message::Close(f)).await; }
                Some(ServerCmd::Terminate) | None => { drop(ws); break; }
            },
            msg = ws.next() => match msg {
                Some(Ok(Message::Text(text))) => {
                    let frame = serde_json::from_str::<Value>(text.as_str()).unwrap_or_else(|_| {
                        Value::Object(Map::from_iter([("_raw".into(), text.to_string().into())]))
                    });
                    let mut g = entry.lock().unwrap();
                    if keepalive || !is_keepalive(&frame) {
                        g.frames.push(frame.clone());
                    }
                    g.unconsumed.push_back(frame);
                    drop(g);
                    notify.notify_waiters();
                }
                Some(Ok(Message::Ping(d))) => { let _ = ws.send(Message::Pong(d)).await; }
                Some(Ok(Message::Pong(_))) => {
                    entry.lock().unwrap().pongs_received += 1;
                    notify.notify_waiters();
                }
                Some(Ok(Message::Binary(_) | Message::Frame(_))) => {}
                Some(Ok(Message::Close(_))) | Some(Err(_)) | None => break,
            }
        }
    }
    entry.lock().unwrap().closed = true;
    notify.notify_waiters();
}
