use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use dxlink_rs::core::{
    ChannelMessage, ChannelOptions, ChannelState, DXLinkChannel, DXLinkClient, ErrorType, LogLevel,
};
use dxlink_rs::dom::DXLinkDepthOfMarket;
use dxlink_rs::feed::DXLinkFeed;
use dxlink_rs::indichart::{DXLinkIndiChart, IndicatorsParameters};
use dxlink_rs::rpc::{RpcError, RpcService};
use dxlink_rs::websocket::{ClientConfig, DXLinkWebSocketClient};
use serde::Deserialize;
use serde_json::{Map, Value, json};
use tokio::sync::{mpsc, oneshot};

use crate::serialize as ser;
use crate::services::expand_subs;

pub(crate) type EventLog = Arc<Mutex<Vec<Value>>>;

#[derive(Default, Deserialize)]
#[serde(default, rename_all = "camelCase")]
struct ConfigInput {
    keepalive_interval: Option<f64>,
    keepalive_timeout: Option<f64>,
    accept_keepalive_timeout: Option<f64>,
    action_timeout: Option<f64>,
    max_reconnect_attempts: Option<u32>,
    max_reconnect_delay: Option<f64>,
}

pub(crate) enum RefEntry {
    Channel(Arc<dyn DXLinkChannel>),
    Feed(DXLinkFeed),
    Dom(DXLinkDepthOfMarket),
    Chart(DXLinkIndiChart),
    Rpc {
        input_tx: Option<mpsc::UnboundedSender<Result<Value, RpcError>>>,
        cancel_tx: Option<oneshot::Sender<()>>,
    },
    #[cfg(feature = "protobuf")]
    Protobuf {
        input_tx: Option<mpsc::UnboundedSender<prost_reflect::DynamicMessage>>,
        input_desc: prost_reflect::MessageDescriptor,
        cancel_tx: Option<oneshot::Sender<()>>,
    },
}

pub(crate) struct ClientDriver {
    default_url: String,
    pub(crate) client: Arc<DXLinkWebSocketClient>,
    pub(crate) events: EventLog,
    pub(crate) refs: BTreeMap<String, RefEntry>,
    pub(crate) rpc_services: BTreeMap<String, RpcService>,
}

macro_rules! ref_getter {
    ($vis:vis $fn_name:ident, $variant:ident, $ty:ty, $label:literal) => {
        $vis fn $fn_name(&self, r: &str) -> Result<&$ty, String> {
            match self.refs.get(r) {
                Some(RefEntry::$variant(v)) => Ok(v),
                _ => Err(format!("unknown {} ref \"{r}\"", $label)),
            }
        }
    };
}

impl ClientDriver {
    pub(crate) fn new(config_val: Option<&Value>, default_url: String) -> Self {
        let mut cfg = ClientConfig {
            log_level: LogLevel::Error,
            ..ClientConfig::default()
        };
        if let Some(val) = config_val
            && let Ok(i) = serde_json::from_value::<ConfigInput>(val.clone())
        {
            let s = Duration::from_secs_f64;
            cfg.keepalive_interval = i.keepalive_interval.map_or(cfg.keepalive_interval, s);
            cfg.keepalive_timeout = i.keepalive_timeout.map_or(cfg.keepalive_timeout, s);
            cfg.accept_keepalive_timeout = i
                .accept_keepalive_timeout
                .map_or(cfg.accept_keepalive_timeout, s);
            cfg.action_timeout = i.action_timeout.map_or(cfg.action_timeout, s);
            cfg.max_reconnect_attempts = i.max_reconnect_attempts;
            cfg.max_reconnect_delay = i.max_reconnect_delay.map_or(cfg.max_reconnect_delay, s);
        }

        let client = Arc::new(DXLinkWebSocketClient::new(cfg));
        let events: EventLog = Arc::new(Mutex::new(Vec::new()));

        let ev = Arc::clone(&events);
        client.add_connection_state_change_listener(Box::new(move |s, p| {
            push(&ev, json!({"event":"connectionState","state":ser::conn_state_str(s),"prev":ser::conn_state_str(p)}));
        }));
        let ev = Arc::clone(&events);
        client.add_auth_state_change_listener(Box::new(move |s, p| {
            push(&ev, json!({"event":"authState","state":ser::auth_state_str(s),"prev":ser::auth_state_str(p)}));
        }));
        let ev = Arc::clone(&events);
        client.add_error_listener(Box::new(move |e| {
            push(
                &ev,
                json!({"event":"clientError","error":ser::dxlink_error(e)}),
            );
        }));

        Self {
            default_url,
            client,
            events,
            refs: BTreeMap::new(),
            rpc_services: BTreeMap::new(),
        }
    }

    pub(crate) fn events(&self) -> Value {
        Value::Array(self.events.lock().unwrap().clone())
    }

    pub(crate) fn destroy(&mut self) {
        for entry in self.refs.values_mut() {
            match entry {
                RefEntry::Rpc { cancel_tx, .. } => {
                    if let Some(tx) = cancel_tx.take() {
                        let _ = tx.send(());
                    }
                }
                #[cfg(feature = "protobuf")]
                RefEntry::Protobuf { cancel_tx, .. } => {
                    if let Some(tx) = cancel_tx.take() {
                        let _ = tx.send(());
                    }
                }
                _ => {}
            }
        }
        self.client.disconnect();
    }

    pub(crate) fn execute(&mut self, op: &Value) -> Result<(), String> {
        let name = req_str(op, "op")?;
        let r = op.get("ref").and_then(Value::as_str);
        let rf = || r.ok_or_else(|| format!("missing string \"ref\" in {op}"));
        match name {
            "setAuthToken" => self.client.set_auth_token(req_str(op, "token")?),
            "connect" => {
                let url = op
                    .get("url")
                    .and_then(Value::as_str)
                    .unwrap_or(&self.default_url);
                self.client.connect(url);
            }
            "reconnect" => self.client.reconnect(),
            "disconnect" => self.client.disconnect(),
            "state" => self.record_state(),
            "openChannel" => self.open_channel(op)?,
            "channelSend" => self.channel_send(op, r)?,
            "channelError" => self.channel_error(op, r)?,
            "channelClose" => self.ref_channel(rf()?)?.close(),
            "openFeed" => self.open_feed(op)?,
            "feedConfigure" => self.feed_configure(op)?,
            "feedAdd" => self.ref_feed(rf()?)?.add_subscriptions(expand_subs(op)?),
            "feedRemove" => self.ref_feed(rf()?)?.remove_subscriptions(expand_subs(op)?),
            "feedClear" => self.ref_feed(rf()?)?.clear_subscriptions(),
            "feedClose" => self.ref_feed(rf()?)?.close(),
            "feedSubscriptions" => {
                let id = rf()?;
                let subs = self.ref_feed(id)?.subscriptions();
                push(
                    &self.events,
                    json!({"event":"feedSubscriptions","ref":id,"subscriptions":subs}),
                );
            }
            "openDom" => self.open_dom(op)?,
            "domConfigure" => self.dom_configure(op)?,
            "domClose" => self.ref_dom(rf()?)?.close(),
            "openChart" => self.open_chart(op)?,
            "chartSetup" => self.chart_setup(op)?,
            "chartSubscribe" => self.chart_subscribe(op)?,
            "chartUpdateParameters" => {
                let p: IndicatorsParameters = parse_field(op, "indicatorsParameters", json!({}))?;
                self.ref_chart(rf()?)?.update_indicators_parameters(p);
            }
            "chartRemoveIndicators" => {
                let names: Vec<String> = parse_field(op, "indicators", json!([]))?;
                if let Err(e) = self.ref_chart(rf()?)?.remove_indicators(names) {
                    self.push_op_error(name, r, &e.to_string());
                }
            }
            "chartClose" => self.ref_chart(rf()?)?.close(),
            "rpcCall" => self.rpc_call(op)?,
            #[cfg(feature = "protobuf")]
            "protobufCall" => self.protobuf_call(op)?,
            "rpcInput" => self.rpc_input(op)?,
            "rpcInputEnd" => self.rpc_input_end(op)?,
            "rpcInputError" => self.rpc_input_error(op)?,
            "rpcCancel" => self.rpc_cancel(op)?,
            other => return Err(format!("unknown client op \"{other}\"")),
        }
        Ok(())
    }

    fn push_op_error(&self, op: &str, ref_name: Option<&str>, message: &str) {
        let mut obj = Map::from_iter([
            ("event".into(), "opError".into()),
            ("op".into(), op.into()),
            ("error".into(), json!({"message": message})),
        ]);
        if let Some(r) = ref_name {
            obj.insert("ref".into(), r.into());
        }
        push(&self.events, Value::Object(obj));
    }

    fn record_state(&self) {
        let mut channels = Map::new();
        for (rf, entry) in &self.refs {
            let st = match entry {
                RefEntry::Channel(c) => Some(c.state()),
                RefEntry::Feed(f) => Some(f.state()),
                RefEntry::Dom(d) => Some(d.state()),
                RefEntry::Chart(c) => Some(c.state()),
                RefEntry::Rpc { .. } => None,
                #[cfg(feature = "protobuf")]
                RefEntry::Protobuf { .. } => None,
            };
            if let Some(s) = st {
                channels.insert(rf.clone(), ser::chan_state_str(s).into());
            }
        }
        push(
            &self.events,
            json!({
                "event": "state",
                "connectionState": ser::conn_state_str(self.client.connection_state()),
                "authState": ser::auth_state_str(self.client.auth_state()),
                "connectionDetails": ser::connection_details(&self.client.connection_details()),
                "channels": Value::Object(channels),
            }),
        );
    }

    pub(crate) fn state_listener(
        &self,
        rf: &str,
    ) -> Box<dyn Fn(ChannelState, ChannelState) + Send + Sync> {
        let (ev, r) = (Arc::clone(&self.events), rf.to_owned());
        Box::new(move |s, p| {
            push(
                &ev,
                json!({"event":"channelState","ref":r,"state":ser::chan_state_str(s),"prev":ser::chan_state_str(p)}),
            );
        })
    }

    pub(crate) fn attach_channel_error(&self, rf: &str, ch: &Arc<dyn DXLinkChannel>) {
        let (ev, r) = (Arc::clone(&self.events), rf.to_owned());
        ch.add_error_listener(Box::new(move |e| {
            push(
                &ev,
                json!({"event":"channelError","ref":r,"error":ser::dxlink_error(e)}),
            );
        }));
    }

    fn open_channel(&mut self, op: &Value) -> Result<(), String> {
        let rf = req_str(op, "ref")?;
        let params = op
            .get("parameters")
            .and_then(Value::as_object)
            .cloned()
            .unwrap_or_default();
        let reconnect = op
            .get("options")
            .and_then(|o| o.get("reconnect"))
            .and_then(Value::as_bool)
            .unwrap_or(true);
        let ch = self.client.open_channel(
            req_str(op, "service")?,
            params,
            ChannelOptions { reconnect },
        );
        let ch_id = ch.id();
        ch.add_state_change_listener(self.state_listener(rf));
        self.attach_channel_error(rf, &ch);
        let (ev, r) = (Arc::clone(&self.events), rf.to_owned());
        ch.add_message_listener(Box::new(move |m| {
            push(
                &ev,
                json!({"event":"channelMessage","ref":r,"message":ser::channel_message(ch_id, m)}),
            );
        }));
        self.refs.insert(rf.to_owned(), RefEntry::Channel(ch));
        Ok(())
    }

    fn channel_send(&self, op: &Value, r: Option<&str>) -> Result<(), String> {
        let ch = self.ref_channel(req_str(op, "ref")?)?;
        let mut map = op
            .get("message")
            .and_then(Value::as_object)
            .cloned()
            .ok_or("channelSend missing message")?;
        let ty = map
            .remove("type")
            .and_then(|v| v.as_str().map(str::to_owned))
            .ok_or("channelSend missing type")?;
        if let Err(e) = ch.send(ChannelMessage::new(ty, map)) {
            self.push_op_error("channelSend", r, &e.to_string());
        }
        Ok(())
    }

    fn channel_error(&self, op: &Value, r: Option<&str>) -> Result<(), String> {
        let ch = self.ref_channel(req_str(op, "ref")?)?;
        if let Err(e) = ch.send_error(
            ErrorType::from_wire(req_str(op, "error")?),
            req_str(op, "message")?,
        ) {
            self.push_op_error("channelError", r, &e.to_string());
        }
        Ok(())
    }

    ref_getter!(ref_channel, Channel, Arc<dyn DXLinkChannel>, "channel");
    ref_getter!(pub(crate) ref_feed, Feed, DXLinkFeed, "feed");
    ref_getter!(pub(crate) ref_dom, Dom, DXLinkDepthOfMarket, "dom");
    ref_getter!(pub(crate) ref_chart, Chart, DXLinkIndiChart, "chart");
}

pub(crate) fn push(events: &EventLog, val: Value) {
    events.lock().unwrap().push(val);
}

pub(crate) fn req_str<'a>(val: &'a Value, field: &str) -> Result<&'a str, String> {
    val.get(field)
        .and_then(Value::as_str)
        .ok_or_else(|| format!("missing string \"{field}\" in {val}"))
}

pub(crate) fn parse_field<T: serde::de::DeserializeOwned>(
    val: &Value,
    field: &str,
    default: Value,
) -> Result<T, String> {
    serde_json::from_value(val.get(field).cloned().unwrap_or(default))
        .map_err(|e| format!("invalid {field}: {e}"))
}
