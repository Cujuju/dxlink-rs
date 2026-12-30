use std::collections::HashSet;

use dxlink_rs::feed::events::event_flags::{SNAPSHOT_BEGIN, SNAPSHOT_END, SNAPSHOT_SNIP};
use dxlink_rs::{ChannelState, ErrorType};

use super::*;

/// Every type the demo answers with a snapshot. `Candle` and `TimeAndSale` are in `history`.
const EQUITY_TYPES: [EventType; 7] = [
    EventType::Quote,
    EventType::Trade,
    EventType::TradeETH,
    EventType::Summary,
    EventType::Profile,
    EventType::Underlying,
    EventType::Series,
];
const OPTION_TYPES: [EventType; 2] = [EventType::Greeks, EventType::TheoPrice];

/// Wire names this crate also accepts but the demo does not serve.
const ALTERNATE_WIRE_NAMES: [&str; 2] = ["orderSide", "VWAP"];

/// The server drops names it does not know, which would leave a field empty without any error.
pub(super) fn assert_server_knows_our_fields(feed: &DXLinkFeed, types: &[EventType]) {
    let config = feed.config();
    for event_type in types {
        let served = config
            .event_fields
            .get(event_type.as_str())
            .unwrap_or_else(|| panic!("no field list for {event_type:?}"));
        let unknown: Vec<_> = event_type
            .fields()
            .iter()
            .filter(|f| !ALTERNATE_WIRE_NAMES.contains(f))
            .filter(|f| !served.iter().any(|s| s == *f))
            .collect();
        assert!(unknown.is_empty(), "{event_type:?}: unknown {unknown:?}");
    }
}

async fn every_served_type_arrives(format: FeedDataFormat) {
    let (client, errors) = connect_client();
    let option = listed_option(&client).await;
    let types: Vec<EventType> = EQUITY_TYPES
        .into_iter()
        .chain(OPTION_TYPES)
        .chain([EventType::Order])
        .collect();
    let config = match format {
        FeedDataFormat::Full => full_config(),
        FeedDataFormat::Compact => compact_config(&types),
    };
    let (feed, mut stream) = open_feed(&client, FeedContract::Auto, config);
    let feed_errors = channel_errors(&feed);
    feed.add_subscriptions(
        EQUITY_TYPES
            .map(|t| FeedSubscription::new(t.as_str(), EQUITY))
            .into_iter()
            .chain(OPTION_TYPES.map(|t| FeedSubscription::new(t.as_str(), &option)))
            .chain([FeedSubscription::indexed("Order", EQUITY, ORDER_SOURCE)]),
    );

    let mut missing: HashSet<EventType> = types.iter().copied().collect();
    let events = collect_until(&mut stream, |e| {
        missing.remove(&e.event_type());
        missing.is_empty()
    })
    .await;

    println!("--- {format:?}: {} events, option {option}", events.len());
    assert!(missing.is_empty(), "never arrived: {missing:?}");
    assert_eq!(feed.config().data_format, format);
    assert_server_knows_our_fields(&feed, &types);
    assert_no_errors(&feed_errors);
    assert_no_errors(&errors);
}

#[tokio::test]
#[ignore = "needs network access to the dxFeed demo server"]
async fn every_served_type_arrives_as_compact() {
    every_served_type_arrives(FeedDataFormat::Compact).await;
}

#[tokio::test]
#[ignore = "needs network access to the dxFeed demo server"]
async fn every_served_type_arrives_as_full() {
    every_served_type_arrives(FeedDataFormat::Full).await;
}

#[tokio::test]
#[ignore = "needs network access to the dxFeed demo server"]
async fn every_contract_delivers() {
    let (client, errors) = connect_client();
    for contract in [
        FeedContract::Auto,
        FeedContract::Ticker,
        FeedContract::Stream,
        FeedContract::History,
    ] {
        let (event_type, subscription) = if contract == FeedContract::History {
            let candles = FeedSubscription::time_series("Candle", "AAPL{=d}", history_start());
            (EventType::Candle, candles)
        } else {
            (EventType::Quote, FeedSubscription::new("Quote", EQUITY))
        };
        let (feed, mut stream) = open_feed(&client, contract, compact_config(&[event_type]));
        let feed_errors = channel_errors(&feed);
        feed.add_subscriptions([subscription]);
        expect_event(&mut stream, event_type).await;
        println!("--- {contract:?} delivered {event_type:?}");
        assert_no_errors(&feed_errors);
    }
    assert_no_errors(&errors);
}

#[tokio::test]
#[ignore = "needs network access to the dxFeed demo server"]
async fn order_book_events_form_a_snapshot() {
    let (client, errors) = connect_client();
    let config = compact_config(&[EventType::Order]);
    let (feed, mut stream) = open_feed(&client, FeedContract::Auto, config);
    let feed_errors = channel_errors(&feed);
    feed.add_subscriptions([FeedSubscription::indexed("Order", EQUITY, ORDER_SOURCE)]);

    let snapshot_ends = |e: &MarketEvent| {
        matches!(e, MarketEvent::Order(o)
            if o.event_flags.unwrap_or(0) & (SNAPSHOT_END | SNAPSHOT_SNIP) != 0)
    };
    let events = collect_until(&mut stream, snapshot_ends).await;
    assert!(
        events.iter().any(snapshot_ends),
        "snapshot never ended after {} orders",
        events.len()
    );
    let orders: Vec<_> = events
        .iter()
        .filter_map(|e| match e {
            MarketEvent::Order(o) => Some(o),
            _ => None,
        })
        .collect();
    assert_ne!(orders[0].event_flags.unwrap_or(0) & SNAPSHOT_BEGIN, 0);
    for order in &orders {
        assert_eq!(order.source.as_deref(), Some(ORDER_SOURCE));
        assert!(order.index.is_some(), "order without index: {order:?}");
    }
    let sides: HashSet<_> = orders
        .iter()
        .filter_map(|o| o.order_side.as_deref())
        .collect();
    println!("--- {} orders, sides {sides:?}", orders.len());
    assert!(
        sides.contains("BUY") && sides.contains("SELL"),
        "orders lack a side: {sides:?}"
    );
    assert_no_errors(&feed_errors);
    assert_no_errors(&errors);
}

#[tokio::test]
#[ignore = "needs network access to the dxFeed demo server"]
async fn subscribing_again_after_clearing_delivers_again() {
    /// Lets the batched removal reach the server before subscribing again.
    const REMOVAL_SENT: Duration = Duration::from_secs(1);

    let (client, errors) = connect_client();
    let (feed, mut stream) = open_feed(&client, FeedContract::Ticker, full_config());
    let quotes = [EQUITY, OTHER_EQUITY].map(|s| FeedSubscription::new("Quote", s));
    feed.add_subscriptions(quotes.clone());
    expect_event(&mut stream, EventType::Quote).await;

    feed.clear_subscriptions();
    assert!(feed.subscriptions().is_empty());
    tokio::time::sleep(REMOVAL_SENT).await;
    let mut fresh = feed.event_stream(StreamPolicy::Unbounded);
    feed.add_subscriptions(quotes);

    let mut missing = HashSet::from([EQUITY, OTHER_EQUITY]);
    collect_until(&mut fresh, |e| {
        if let MarketEvent::Quote(q) = e {
            missing.remove(q.event_symbol.as_str());
        }
        missing.is_empty()
    })
    .await;
    assert!(
        missing.is_empty(),
        "no quote after resubscribing: {missing:?}"
    );
    assert_no_errors(&errors);
}

#[tokio::test]
#[ignore = "needs network access to the dxFeed demo server"]
async fn rejected_subscription_reports_an_error_and_spares_the_channel() {
    let (client, errors) = connect_client();
    let (feed, mut stream) = open_feed(&client, FeedContract::Auto, full_config());
    let feed_errors = channel_errors(&feed);
    // The demo requires a source for order events.
    feed.add_subscriptions([FeedSubscription::new("Order", EQUITY)]);
    let deadline = Instant::now() + RESPONSE_LIMIT;
    while feed_errors.lock().unwrap().is_empty() && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    {
        let feed_errors = feed_errors.lock().unwrap();
        println!("--- {feed_errors:?}");
        let rejection = feed_errors.first().expect("no rejection");
        assert_eq!(rejection.error_type, ErrorType::BadAction);
    }
    assert_eq!(feed.state(), ChannelState::Opened);
    feed.add_subscriptions([FeedSubscription::new("Quote", EQUITY)]);
    expect_event(&mut stream, EventType::Quote).await;
    assert_no_errors(&errors);
}
