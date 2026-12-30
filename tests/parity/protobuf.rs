use std::fs;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::{Arc, OnceLock};
use std::task::{Context, Poll};

use dxlink_rs::core::{DXLinkClient, LogLevel};
use dxlink_rs::protobuf::{DynamicService, ProtobufError, ServiceOptions};
use dxlink_rs::rpc::{CallOptions, RpcError};
use futures_util::{Stream, StreamExt};
use prost::Message as _;
use prost_reflect::{DescriptorPool, DynamicMessage, SerializeOptions};
use serde_json::{Map, Value, json};
use tokio::sync::{mpsc, oneshot};

use crate::driver::{ClientDriver, RefEntry, push, req_str};

const EXTRA_PROTO_FILE: &str = "parity/v1/extra.proto";

struct ParityPools {
    base: DescriptorPool,
    extra: DescriptorPool,
}

fn pools() -> &'static ParityPools {
    static POOLS: OnceLock<ParityPools> = OnceLock::new();
    POOLS.get_or_init(|| {
        let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("tests/parity/protobuf/descriptors.json");
        let raw: Value =
            serde_json::from_str(&fs::read_to_string(&path).expect("read descriptors"))
                .expect("parse descriptors.json");
        let files = raw
            .get("file")
            .and_then(Value::as_array)
            .expect("descriptors.json missing file array");
        let mut base_files = Vec::new();
        let mut extra_files = Vec::new();
        for f in files {
            if f.get("name").and_then(Value::as_str) == Some(EXTRA_PROTO_FILE) {
                extra_files.push(f.clone());
            } else {
                base_files.push(f.clone());
            }
        }
        ParityPools {
            base: decode_pool(json!({ "file": base_files })),
            extra: decode_pool(json!({ "file": extra_files })),
        }
    })
}

fn decode_pool(fds_json: Value) -> DescriptorPool {
    let desc = DescriptorPool::global()
        .get_message_by_name("google.protobuf.FileDescriptorSet")
        .expect("FileDescriptorSet in global pool");
    let msg = DynamicMessage::deserialize(desc, fds_json).expect("valid FileDescriptorSet JSON");
    let mut buf = Vec::new();
    msg.encode(&mut buf).expect("encode FileDescriptorSet");
    DescriptorPool::decode(buf.as_slice()).expect("decode DescriptorPool")
}

struct ProtoInputStream(mpsc::UnboundedReceiver<DynamicMessage>);

impl Stream for ProtoInputStream {
    type Item = DynamicMessage;
    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.0.poll_recv(cx)
    }
}

fn build_service_options(
    opts: Option<&Value>,
    pools: &ParityPools,
) -> Result<ServiceOptions, String> {
    let mut out = ServiceOptions {
        log_level: LogLevel::Error,
        ..ServiceOptions::default()
    };
    let Some(map) = opts.and_then(Value::as_object) else {
        return Ok(out);
    };
    if let Some(v) = map.get("ignoreUnknown").and_then(Value::as_bool) {
        out.ignore_unknown_fields = v;
    }
    if let Some(v) = map.get("keepUnresolvedAny").and_then(Value::as_bool) {
        out.keep_unresolved_any = v;
    }
    if let Some(v) = map.get("skipUnsupportedMethods").and_then(Value::as_bool) {
        out.skip_unsupported_methods = v;
    }
    if let Some(names) = map.get("registry").and_then(Value::as_array) {
        let mut include_extra = false;
        for name in names {
            let s = name.as_str().ok_or("registry entry must be string")?;
            if pools.extra.get_message_by_name(s).is_some() {
                include_extra = true;
            } else if pools.base.get_message_by_name(s).is_none() {
                return Err(format!("unknown registry message \"{s}\""));
            }
        }
        if include_extra {
            out.registry.push(pools.extra.clone());
        }
    }
    Ok(out)
}

fn serialize_protobuf_error(err: &ProtobufError) -> Value {
    match err {
        ProtobufError::UnsupportedMethodKind {
            service,
            method,
            method_kind,
        } => json!({
            "kind": "unsupportedMethodKind",
            "service": service,
            "method": method,
            "methodKind": method_kind.to_string(),
        }),
        ProtobufError::UnknownMethod { service, method } => json!({
            "kind": "unknownMethod",
            "service": service,
            "method": method,
        }),
        ProtobufError::WrongMethodKind {
            service,
            method,
            method_kind,
        } => json!({
            "kind": "wrongMethodKind",
            "service": service,
            "method": method,
            "methodKind": method_kind.to_string(),
        }),
        ProtobufError::Encode {
            message,
            service,
            method,
            ..
        } => json!({
            "kind": "encode",
            "service": service,
            "method": method,
            "messageType": message,
        }),
        ProtobufError::Decode {
            message,
            service,
            method,
            ..
        } => json!({
            "kind": "decode",
            "service": service,
            "method": method,
            "messageType": message,
        }),
        ProtobufError::Rpc(RpcError::Channel(e)) => {
            let mut map = Map::from_iter([
                ("kind".into(), "channel".into()),
                ("errorType".into(), e.error_type.as_str().into()),
            ]);
            if let Some(code) = e.close_code {
                map.insert("closeCode".into(), code.into());
            }
            if e.is_final {
                map.insert("final".into(), true.into());
            }
            Value::Object(map)
        }
        _ => json!({ "kind": "other" }),
    }
}

impl ClientDriver {
    pub(crate) fn protobuf_call(&mut self, op: &Value) -> Result<(), String> {
        let rf = req_str(op, "ref")?;
        let service_name = req_str(op, "service")?;
        let method = req_str(op, "method")?;
        let style = req_str(op, "style")?;
        let retry = op.get("retry").and_then(Value::as_bool).unwrap_or(false);

        let pools = pools();
        let svc_desc = pools
            .base
            .get_service_by_name(service_name)
            .ok_or_else(|| format!("unknown protobuf service \"{service_name}\""))?;
        let method_desc = svc_desc
            .methods()
            .find(|m| m.name() == method)
            .ok_or_else(|| format!("unknown protobuf method \"{service_name}/{method}\""))?;

        let opts = build_service_options(op.get("options"), pools)?;
        let client: Arc<dyn DXLinkClient> = self.client.clone();
        let svc = match DynamicService::new(client, svc_desc, opts) {
            Ok(s) => s,
            Err(e) => {
                push(
                    &self.events,
                    json!({"event":"protobufSetupError","ref":rf,"error":serialize_protobuf_error(&e)}),
                );
                return Ok(());
            }
        };

        let input_desc = method_desc.input();
        let (mut stream, input_tx) = match style {
            "unary" | "serverStream" => {
                let req_val = op.get("request").cloned().unwrap_or_else(|| json!({}));
                let req = DynamicMessage::deserialize(input_desc.clone(), req_val)
                    .map_err(|e| format!("invalid protobuf request JSON: {e}"))?;
                match svc.call(method, req, CallOptions { retry }) {
                    Ok(s) => (s, None),
                    Err(e) => {
                        push(
                            &self.events,
                            json!({"event":"protobufSetupError","ref":rf,"error":serialize_protobuf_error(&e)}),
                        );
                        return Ok(());
                    }
                }
            }
            "bidi" => {
                let (tx, rx) = mpsc::unbounded_channel();
                match svc.bidi_streaming(method, ProtoInputStream(rx)) {
                    Ok(s) => (s, Some(tx)),
                    Err(e) => {
                        push(
                            &self.events,
                            json!({"event":"protobufSetupError","ref":rf,"error":serialize_protobuf_error(&e)}),
                        );
                        return Ok(());
                    }
                }
            }
            other => return Err(format!("unknown protobuf style \"{other}\"")),
        };

        let (cancel_tx, mut cancel_rx) = oneshot::channel::<()>();
        let (ev, r) = (Arc::clone(&self.events), rf.to_owned());
        let print_opts = SerializeOptions::new().skip_default_fields(false);
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    biased;
                    _ = &mut cancel_rx => { drop(stream); return; }
                    item = stream.next() => match item {
                        Some(Ok(msg)) => {
                            let val = msg
                                .serialize_with_options(serde_json::value::Serializer, &print_opts)
                                .expect("serialize decoded protobuf message");
                            push(&ev, json!({"event":"protobufItem","ref":r,"value":val}));
                        }
                        Some(Err(e)) => {
                            push(&ev, json!({"event":"protobufError","ref":r,"error":serialize_protobuf_error(&e)}));
                            return;
                        }
                        None => {
                            push(&ev, json!({"event":"protobufEnd","ref":r}));
                            return;
                        }
                    }
                }
            }
        });
        self.refs.insert(
            rf.to_owned(),
            RefEntry::Protobuf {
                input_tx,
                input_desc,
                cancel_tx: Some(cancel_tx),
            },
        );
        Ok(())
    }
}
