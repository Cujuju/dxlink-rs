//! Ephemeral listener and assertions for the shared mock server.
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::Value;
use tokio::net::TcpListener;
use tokio::sync::Notify;

use crate::server::{self, Activity, Auth, Options};
pub use crate::server::{Behaviour, HISTORY_BURST_BARS, MULTI_BATCH_COUNT, expected};

const WAIT_TIMEOUT: Duration = Duration::from_secs(5);

/// Ephemeral-port localhost WebSocket server recording all inbound frames.
pub struct MockServer {
    pub address: SocketAddr,
    received: Arc<Mutex<Vec<Value>>>,
    arrived: Arc<Notify>,
    active_connections: Arc<Mutex<usize>>,
}

impl MockServer {
    pub async fn start(behaviour: Behaviour) -> Self {
        Self::with_options(Options {
            auth: Auth::Accept,
            behaviour,
        })
        .await
    }

    pub async fn with_options(options: Options) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind mock server");
        let address = listener.local_addr().expect("read local addr");
        let received = Arc::new(Mutex::new(Vec::new()));
        let arrived = Arc::new(Notify::new());
        let active_connections = Arc::new(Mutex::new(0));

        let received_task = Arc::clone(&received);
        let arrived_task = Arc::clone(&arrived);
        let active_task = Arc::clone(&active_connections);

        tokio::spawn(server::run(listener, options, move |activity| {
            match activity {
                Activity::Connected => *active_task.lock().unwrap() += 1,
                Activity::Disconnected => *active_task.lock().unwrap() -= 1,
                Activity::Received(msg) => {
                    let mut frame = msg.clone();
                    if let Some(token) = frame.get_mut("token") {
                        *token = Value::Null;
                    }
                    received_task.lock().unwrap().push(frame);
                }
            }
            arrived_task.notify_waiters();
        }));

        Self {
            address,
            received,
            arrived,
            active_connections,
        }
    }

    pub fn url(&self) -> String {
        format!("ws://{}", self.address)
    }

    pub fn received(&self) -> Vec<Value> {
        self.received.lock().expect("received lock").clone()
    }

    pub fn active_connections(&self) -> usize {
        *self.active_connections.lock().expect("active lock")
    }

    pub async fn wait_no_connections(&self) {
        let wait = async {
            loop {
                let notified = self.arrived.notified();
                if self.active_connections() == 0 {
                    return;
                }
                notified.await;
            }
        };
        if tokio::time::timeout(WAIT_TIMEOUT, wait).await.is_err() {
            panic!(
                "timed out waiting for client disconnect; active={}",
                self.active_connections()
            );
        }
    }
}
