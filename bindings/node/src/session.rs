use super::*;

#[derive(Deserialize)]
pub(super) struct Options {
    url: String,
    token: String,
    #[serde(deserialize_with = "seconds")]
    keepalive: std::time::Duration,
    #[serde(default, rename = "maxPending")]
    pub(super) max_pending: Option<usize>,
}

#[derive(Deserialize)]
pub(super) struct Command {
    id: u32,
    #[serde(default)]
    close: bool,
    contract: Option<FeedContract>,
    fields: Option<BTreeMap<String, Vec<String>>>,
    #[serde(default)]
    add: Vec<FeedSubscription>,
    #[serde(default)]
    remove: Vec<FeedSubscription>,
}

pub(super) async fn run(
    options: Options,
    producer: Arc<Producer>,
    mut stop: oneshot::Receiver<()>,
    mut commands: tokio::sync::mpsc::Receiver<Command>,
) {
    use dxlink_rs::{AuthState, ClientConfig, ConnectionState};
    let client = DXLinkWebSocketClient::new(ClientConfig {
        keepalive_interval: options.keepalive,
        // The caller owns token refresh and replay.
        max_reconnect_attempts: Some(0),
        connector_factory: producer.connector_factory(),
        ..Default::default()
    });
    client.add_error_listener(producer.errors());
    let state = producer.clone();
    client.add_connection_state_change_listener(Box::new(move |next, _| {
        if next == ConnectionState::NotConnected {
            state.send(Delivery::Signal("closed".into()));
        }
    }));
    let auth = producer.clone();
    client.add_auth_state_change_listener(Box::new(move |next, _| {
        match next {
            AuthState::Authorized => auth.send(Delivery::Signal("authorized".into())),
            AuthState::Unauthorized => auth.send(Delivery::Signal("unauthorized".into())),
            AuthState::Authorizing => true,
        };
    }));
    client.set_auth_token(&options.token);
    client.connect(&options.url);
    let mut feeds = BTreeMap::<u32, DXLinkFeed>::new();
    loop {
        let cmd = tokio::select! {
            _ = &mut stop => break,
            Some(cmd) = commands.recv() => cmd,
        };
        let id = cmd.id;
        if cmd.close {
            if let Some(feed) = feeds.remove(&id) {
                feed.close();
            }
        } else if let Some(contract) = cmd.contract {
            // The caller already batches subscription commands.
            let feed = DXLinkFeed::new(
                &client,
                contract,
                FeedOptions {
                    batch_subscriptions_time: std::time::Duration::ZERO,
                    ..Default::default()
                },
            );
            feed.channel().add_error_listener(producer.errors());
            let config = producer.clone();
            feed.add_config_change_listener(Box::new(move |cfg| {
                config.send(Delivery::Signal(
                    serde_json::json!({
                        "channel": id, "type": "FEED_CONFIG", "dataFormat": cfg.data_format,
                        "aggregationPeriod": cfg.aggregation_period.unwrap_or_default(),
                        "eventFields": cfg.event_fields,
                    })
                    .to_string(),
                ));
            }));
            let data = producer.clone();
            feed.add_event_listener(Box::new(move |events| {
                let groups = events
                    .chunk_by(values::same_layout)
                    .map(|rows| Packed::new(rows, false));
                data.send(Delivery::Batch(Some(id), groups.collect()));
            }));
            feed.configure(FeedAcceptConfig {
                accept_data_format: Some(FeedDataFormat::Compact),
                accept_event_fields: cmd.fields,
                ..Default::default()
            });
            if let Some(previous) = feeds.insert(id, feed) {
                previous.close();
            }
        } else if let Some(feed) = feeds.get(&id) {
            if !cmd.remove.is_empty() {
                feed.remove_subscriptions(cmd.remove);
            }
            if !cmd.add.is_empty() {
                feed.add_subscriptions(cmd.add);
            }
        } else {
            producer.send(Delivery::Error(format!("Unknown channel {id}")));
        }
    }
    for feed in feeds.values() {
        feed.close();
    }
    client.close();
}

fn seconds<'de, D: serde::Deserializer<'de>>(
    value: D,
) -> std::result::Result<std::time::Duration, D::Error> {
    std::time::Duration::try_from_secs_f64(f64::deserialize(value)?)
        .ok()
        .filter(|duration| !duration.is_zero())
        .ok_or_else(|| serde::de::Error::custom("Invalid keepalive"))
}
