use dxlink_rs::{
    DXLinkClient, DXLinkFeed, DXLinkWebSocketClient, FeedAcceptConfig, FeedContract,
    FeedDataFormat, FeedOptions, FeedSubscription,
};
use serde::Deserialize;
use std::sync::Mutex;

const FNV_OFFSET: u32 = 0x811c_9dc5;
const FNV_PRIME: u32 = 0x0100_0193;

#[derive(Deserialize)]
struct SubSpec {
    #[serde(rename = "type")]
    event_type: String,
    symbol: String,
}

fn fnv1a_bytes(mut h: u32, bytes: &[u8]) -> u32 {
    for &b in bytes {
        h = (h ^ u32::from(b)).wrapping_mul(FNV_PRIME);
    }
    h
}

fn fnv1a_event(h: u32, event_type: &str, event_symbol: &str) -> u32 {
    let h = fnv1a_bytes(h, event_type.as_bytes());
    let h = (h ^ 0x1f).wrapping_mul(FNV_PRIME);
    let h = fnv1a_bytes(h, event_symbol.as_bytes());
    (h ^ 0x1e).wrapping_mul(FNV_PRIME)
}

async fn run_capture(mut args: impl Iterator<Item = String>) {
    let url = args.next().unwrap();
    let expected_events: usize = args.next().unwrap().parse().unwrap();
    let format = match args.next().unwrap().as_str() {
        "FULL" => FeedDataFormat::Full,
        _ => FeedDataFormat::Compact,
    };
    let subs_json = args.next().unwrap();
    let subs: Vec<SubSpec> = serde_json::from_str(&subs_json).unwrap();

    let client = DXLinkWebSocketClient::new(Default::default());
    client.connect(&url);
    let feed = DXLinkFeed::new(&client, FeedContract::Auto, FeedOptions::default());
    feed.configure(FeedAcceptConfig {
        accept_data_format: Some(format),
        ..Default::default()
    });
    let state = Mutex::new((0usize, FNV_OFFSET));
    feed.add_event_listener(Box::new(move |batch| {
        let mut state = state.lock().unwrap();
        let (received, checksum) = &mut *state;
        for event in batch {
            *checksum = fnv1a_event(
                *checksum,
                event.event_type(),
                event.event_symbol().unwrap_or(""),
            );
            *received += 1;
            if *received == expected_events {
                println!("ACK {received} {checksum}");
            }
        }
    }));
    feed.add_subscriptions(
        subs.into_iter()
            .map(|s| FeedSubscription::new(s.event_type, s.symbol)),
    );
    std::future::pending::<()>().await;
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let mut args = std::env::args().skip(1).peekable();
    if args.peek().map(String::as_str) == Some("--capture") {
        args.next();
        run_capture(args).await;
        return;
    }

    let url = args.next().unwrap();
    let [width, warm, pings, bulk, cycle, symbol_count, scale]: [usize; 7] = args
        .map(|arg| arg.parse().unwrap())
        .collect::<Vec<_>>()
        .try_into()
        .unwrap();
    let symbols: Vec<_> = (0..symbol_count).map(|i| format!("SYM{i}")).collect();
    let projections = [
        ("Quote", "bidPrice"),
        ("Trade", "price"),
        ("Greeks", "delta"),
    ];
    let client = DXLinkWebSocketClient::new(Default::default());
    client.connect(&url);
    let feed = DXLinkFeed::new(&client, FeedContract::Auto, FeedOptions::default());
    feed.configure(FeedAcceptConfig {
        accept_data_format: Some(FeedDataFormat::Compact),
        ..Default::default()
    });
    let state = Mutex::new((0usize, 0i64));
    feed.add_event_listener(Box::new(move |batch| {
        let mut state = state.lock().unwrap();
        let (n, sum) = &mut *state;
        let (kind, key) = projections[*n % projections.len()];
        assert_eq!(batch.len(), width);
        for (i, event) in batch.iter().enumerate() {
            assert_eq!(event.event_type(), kind);
            assert_eq!(
                event.event_symbol().unwrap(),
                symbols[(*n % cycle + i) % symbol_count]
            );
            *sum += (event.get_f64(key).unwrap() * scale as f64).round() as i64;
        }
        *n += 1;
        if (warm..=warm + pings).contains(n) || *n == warm + pings + bulk {
            println!("ACK {n} {sum}");
        }
    }));
    feed.add_subscriptions(projections.map(|(kind, _)| FeedSubscription::new(kind, "SYM0")));
    std::future::pending::<()>().await;
}
