use std::collections::BTreeMap;
use std::env;
use std::error::Error;
use std::time::Duration;

use dxlink_rs::feed::events::{EventType, MarketEvent};
use dxlink_rs::{
    ClientConfig, DXLinkClient, DXLinkFeed, DXLinkWebSocketClient, FeedAcceptConfig, FeedContract,
    FeedDataFormat, FeedOptions, FeedSubscription,
};
use tokio::sync::mpsc;
use tokio::time::{Instant, timeout};
use tracing::{info, warn};

const PUBLIC_DEMO_URL: &str = "wss://demo.dxfeed.com/market-data/dxlink-ws";
const RUN_DURATION: Duration = Duration::from_secs(10);
const TARGET_QUOTES: usize = 5;

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    tracing_subscriber::fmt::init();

    let url = env::var("DXLINK_WS_URL").unwrap_or_else(|_| PUBLIC_DEMO_URL.to_owned());
    let token = env::var("DXLINK_API_TOKEN").unwrap_or_default();

    info!("Connecting to DXLink server: {url}");
    let client = DXLinkWebSocketClient::new(ClientConfig::default());
    client.add_error_listener(Box::new(|err| {
        warn!("DXLink error ({:?}): {}", err.error_type, err.message);
    }));
    if !token.is_empty() {
        client.set_auth_token(&token);
    }
    client.connect(&url);

    let feed = DXLinkFeed::new(&client, FeedContract::Auto, FeedOptions::default());
    let mut fields = BTreeMap::new();
    for event_type in [EventType::Quote, EventType::Trade] {
        fields.insert(
            event_type.as_str().to_owned(),
            event_type
                .fields()
                .iter()
                .map(|s| (*s).to_owned())
                .collect(),
        );
    }
    feed.configure(FeedAcceptConfig {
        accept_aggregation_period: Some(0.1),
        accept_data_format: Some(FeedDataFormat::Compact),
        accept_event_fields: Some(fields),
    });

    let (tx, mut rx) = mpsc::unbounded_channel();
    feed.add_event_listener(Box::new(move |batch| {
        for raw in batch {
            if let Ok(event) = MarketEvent::try_from(raw) {
                let _ = tx.send(event);
            }
        }
    }));

    feed.add_subscriptions([
        FeedSubscription::new("Quote", "AAPL"),
        FeedSubscription::new("Trade", "AAPL"),
        FeedSubscription::new("Quote", "MSFT"),
        FeedSubscription::new("Quote", "BTC/USD:GDAX"),
    ]);

    let deadline = Instant::now() + RUN_DURATION;
    let mut quotes_seen = 0usize;
    while quotes_seen < TARGET_QUOTES {
        let Some(remaining) = deadline.checked_duration_since(Instant::now()) else {
            break;
        };
        match timeout(remaining, rx.recv()).await {
            Ok(Some(MarketEvent::Quote(q))) => {
                println!(
                    "Quote: {} - Bid: {:?} x {:?}, Ask: {:?} x {:?}",
                    q.event_symbol, q.bid_price, q.bid_size, q.ask_price, q.ask_size
                );
                quotes_seen += 1;
            }
            Ok(Some(MarketEvent::Trade(t))) => {
                println!(
                    "Trade: {} - Price: {:?}, Size: {:?}, Volume: {:?}",
                    t.event_symbol, t.price, t.size, t.day_volume
                );
            }
            Ok(Some(other)) => {
                println!("Event: {other:?}");
            }
            Ok(None) | Err(_) => break,
        }
    }

    feed.close();
    client.disconnect();
    Ok(())
}
