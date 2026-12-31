use dxlink_rs::{
    DXLinkClient, DXLinkFeed, DXLinkWebSocketClient, FeedAcceptConfig, FeedContract,
    FeedDataFormat, FeedOptions, FeedSubscription,
};
use std::sync::Mutex;

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let mut args = std::env::args().skip(1);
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
