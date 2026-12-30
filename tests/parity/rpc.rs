use std::fmt;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use dxlink_rs::core::{DXLinkClient, LogLevel};
use dxlink_rs::rpc::{CallOptions, RpcError, RpcOptions, RpcService};
use futures_util::{Stream, StreamExt};
use serde_json::{Value, json};
use tokio::sync::{mpsc, oneshot};

use crate::driver::{ClientDriver, RefEntry, push, req_str};
use crate::serialize as ser;

#[derive(Debug)]
struct SimpleError(String);
impl fmt::Display for SimpleError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for SimpleError {}

struct InputStream(mpsc::UnboundedReceiver<Result<Value, RpcError>>);
impl Stream for InputStream {
    type Item = Result<Value, RpcError>;
    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.0.poll_recv(cx)
    }
}

impl ClientDriver {
    pub(crate) fn rpc_call(&mut self, op: &Value) -> Result<(), String> {
        let rf = req_str(op, "ref")?;
        let svc_name = op.get("service").and_then(Value::as_str).unwrap_or("RPC");
        let method = req_str(op, "method")?;
        let retry = op.get("retry").and_then(Value::as_bool).unwrap_or(false);
        let client: Arc<dyn DXLinkClient> = self.client.clone();
        let svc = self
            .rpc_services
            .entry(svc_name.to_owned())
            .or_insert_with(|| {
                RpcService::new(
                    client,
                    svc_name,
                    RpcOptions {
                        log_level: LogLevel::Error,
                    },
                )
            })
            .clone();

        let req = op.get("request").cloned().unwrap_or(Value::Null);
        let (mut stream, input_tx) = match req_str(op, "style")? {
            "unary" => (
                svc.request_response::<Value, Value>(method, req, CallOptions { retry }),
                None,
            ),
            "serverStream" => (
                svc.request_stream::<Value, Value>(method, req, CallOptions { retry }),
                None,
            ),
            "bidi" => {
                let (tx, rx) = mpsc::unbounded_channel();
                (
                    svc.try_stream_stream::<Value, Value>(method, InputStream(rx)),
                    Some(tx),
                )
            }
            other => return Err(format!("unknown rpc style \"{other}\"")),
        };

        let (cancel_tx, mut cancel_rx) = oneshot::channel::<()>();
        let (ev, r) = (Arc::clone(&self.events), rf.to_owned());
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    biased;
                    _ = &mut cancel_rx => { drop(stream); return; }
                    item = stream.next() => match item {
                        Some(Ok(v)) => push(&ev, json!({"event":"rpcItem","ref":r,"value":v})),
                        Some(Err(e)) => { push(&ev, json!({"event":"rpcError","ref":r,"error":ser::rpc_error(&e)})); return; }
                        None => { push(&ev, json!({"event":"rpcEnd","ref":r})); return; }
                    }
                }
            }
        });
        self.refs.insert(
            rf.to_owned(),
            RefEntry::Rpc {
                input_tx,
                cancel_tx: Some(cancel_tx),
            },
        );
        Ok(())
    }

    pub(crate) fn rpc_input(&self, op: &Value) -> Result<(), String> {
        let r = req_str(op, "ref")?;
        let payload = op.get("payload").cloned().unwrap_or(Value::Null);
        match self.refs.get(r) {
            Some(RefEntry::Rpc {
                input_tx: Some(tx), ..
            }) => {
                let _ = tx.send(Ok(payload));
                Ok(())
            }
            #[cfg(feature = "protobuf")]
            Some(RefEntry::Protobuf {
                input_tx: Some(tx),
                input_desc,
                ..
            }) => {
                let msg = prost_reflect::DynamicMessage::deserialize(input_desc.clone(), payload)
                    .map_err(|e| format!("invalid protobuf input payload: {e}"))?;
                let _ = tx.send(msg);
                Ok(())
            }
            _ => Err(format!("rpcInput on non-bidi ref \"{r}\"")),
        }
    }

    pub(crate) fn rpc_input_end(&mut self, op: &Value) -> Result<(), String> {
        let r = req_str(op, "ref")?;
        match self.refs.get_mut(r) {
            Some(RefEntry::Rpc { input_tx, .. }) => {
                *input_tx = None;
                Ok(())
            }
            #[cfg(feature = "protobuf")]
            Some(RefEntry::Protobuf { input_tx, .. }) => {
                *input_tx = None;
                Ok(())
            }
            _ => Err(format!("rpcInputEnd on non-rpc ref \"{r}\"")),
        }
    }

    pub(crate) fn rpc_input_error(&self, op: &Value) -> Result<(), String> {
        let r = req_str(op, "ref")?;
        let Some(RefEntry::Rpc {
            input_tx: Some(tx), ..
        }) = self.refs.get(r)
        else {
            return Err(format!("rpcInputError on non-bidi ref \"{r}\""));
        };
        let msg = op
            .get("message")
            .and_then(Value::as_str)
            .unwrap_or("input error");
        let _ = tx.send(Err(RpcError::Input(Box::new(SimpleError(msg.to_owned())))));
        Ok(())
    }

    pub(crate) fn rpc_cancel(&mut self, op: &Value) -> Result<(), String> {
        let r = req_str(op, "ref")?;
        let cancel_tx = match self.refs.get_mut(r) {
            Some(RefEntry::Rpc { cancel_tx, .. }) => cancel_tx,
            #[cfg(feature = "protobuf")]
            Some(RefEntry::Protobuf { cancel_tx, .. }) => cancel_tx,
            _ => return Err(format!("rpcCancel on non-rpc ref \"{r}\"")),
        };
        if let Some(tx) = cancel_tx.take() {
            let _ = tx.send(());
        }
        Ok(())
    }
}
