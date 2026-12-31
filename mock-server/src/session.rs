use std::collections::HashMap;

use serde_json::{Value, json};

use super::feed::Feed;
use super::services::{Chart, Rpc, dom, validate_source};
use super::{Auth, Options, TIMEOUT_SECONDS, closed, error};

enum Channel {
    Feed(Feed),
    Dom,
    Chart(Chart),
    Rpc(Rpc),
}

#[derive(Default, PartialEq)]
enum Phase {
    #[default]
    AwaitSetup,
    AwaitToken,
    Authorized,
    Rejected,
}

#[derive(Default)]
pub(super) struct Session {
    phase: Phase,
    channels: HashMap<u64, Channel>,
}

impl Session {
    pub fn started(&self) -> bool {
        self.phase != Phase::AwaitSetup
    }

    pub fn rejected(&self) -> bool {
        self.phase == Phase::Rejected
    }

    pub fn handle(&mut self, request: &Value, options: Options) -> Vec<Value> {
        let Some(ch) = request["channel"].as_u64() else {
            return vec![error(0, "INVALID_MESSAGE", "Missing channel")];
        };
        let kind = request["type"].as_str().unwrap_or_default();
        let auth_state = |state: &str| json!({"channel":0,"type":"AUTH_STATE","state":state});
        match (ch, kind) {
            (0, "SETUP") if !self.started() => {
                let public = options.auth == Auth::Public;
                self.phase = if public {
                    Phase::Authorized
                } else {
                    Phase::AwaitToken
                };
                return vec![
                    json!({"channel":0, "type":"SETUP", "version":"1.0-mock",
                        "keepaliveTimeout":TIMEOUT_SECONDS,"acceptKeepaliveTimeout":TIMEOUT_SECONDS}),
                    auth_state(if public { "AUTHORIZED" } else { "UNAUTHORIZED" }),
                ];
            }
            (0, "AUTH") if self.started() => {
                if options.auth == Auth::Reject
                    || request["token"].as_str().is_none_or(str::is_empty)
                {
                    self.phase = Phase::Rejected;
                    return vec![
                        error(0, "UNAUTHORIZED", "Invalid token"),
                        auth_state("UNAUTHORIZED"),
                    ];
                }
                self.phase = Phase::Authorized;
                return vec![auth_state("AUTHORIZED")];
            }
            (0, "KEEPALIVE") => return vec![],
            _ if self.phase != Phase::Authorized => {
                return vec![error(ch, "UNAUTHORIZED", "Login required")];
            }
            (0, _) => return vec![error(0, "BAD_ACTION", "Expected a service channel")],
            (_, "CHANNEL_REQUEST") => return self.open(ch, request),
            (_, "CHANNEL_CANCEL") => {
                self.channels.remove(&ch);
                return vec![closed(ch)];
            }
            _ => {}
        }

        match (self.channels.get_mut(&ch), kind) {
            (Some(Channel::Feed(feed)), "FEED_SETUP") => vec![feed.setup(ch, request)],
            (Some(Channel::Feed(feed)), "FEED_SUBSCRIPTION") => {
                feed.subscribe(ch, request, options.behaviour)
            }
            (Some(Channel::Dom), "DOM_SETUP") => dom(ch, request),
            (Some(Channel::Chart(chart)), _) => chart.handle(ch, kind, request),
            (Some(Channel::Rpc(rpc)), "CHANNEL_DATA") => {
                let mut frames = rpc.call(ch, &request["payload"]);
                if !matches!(rpc, Rpc::Talk) {
                    self.channels.remove(&ch);
                    frames.push(closed(ch));
                }
                frames
            }
            _ => vec![error(ch, "BAD_ACTION", "Unexpected channel message")],
        }
    }

    fn open(&mut self, ch: u64, request: &Value) -> Vec<Value> {
        if self.channels.contains_key(&ch) {
            return vec![error(ch, "BAD_ACTION", "Channel already open")];
        }
        let service = request["service"].as_str().unwrap_or_default();
        let mut params = request["parameters"].clone();
        let channel = match service {
            "FEED" => {
                if !params.is_object() {
                    params = json!({});
                }
                params["subFormat"] = json!("LIST");
                Channel::Feed(Feed::default())
            }
            "DOM" => {
                if let Err(err) = validate_source(ch, &params["sources"]) {
                    return vec![err, closed(ch)];
                }
                Channel::Dom
            }
            "INDICHART" => Channel::Chart(Chart::new(&params["indicators"])),
            _ => match Rpc::new(service, &params["methodName"]) {
                Some(rpc) => Channel::Rpc(rpc),
                None => {
                    return vec![
                        error(ch, "BAD_ACTION", "Unsupported service or method"),
                        closed(ch),
                    ];
                }
            },
        };
        self.channels.insert(ch, channel);
        vec![
            json!({"channel":ch,"type":"CHANNEL_OPENED","version":1,"service":service,"parameters":params}),
        ]
    }
}
