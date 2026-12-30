use dxlink_rs::dom::{DXLinkDepthOfMarket, DomAcceptConfig, DomOptions, DomOrder, DomParameters};
use dxlink_rs::{ChannelState, ErrorType};
use tokio::sync::mpsc;
use tokio::time::timeout;

use super::*;

const DEPTH_LIMIT: u32 = 3;
/// Well-formed but unknown. The demo rejects longer names as malformed, with a different error.
const UNKNOWN_SOURCE: &str = "zzz";

fn open_book(client: &DXLinkWebSocketClient, source: &str) -> DXLinkDepthOfMarket {
    let parameters = DomParameters {
        symbol: EQUITY.to_owned(),
        sources: vec![source.to_owned()],
    };
    DXLinkDepthOfMarket::new(client, parameters, DomOptions::default())
}

fn prices(side: &[DomOrder]) -> Vec<f64> {
    side.iter()
        .map(|order| {
            assert!(order.size.is_some_and(|size| size > 0.0), "{order:?}");
            order.price.expect("level without price")
        })
        .collect()
}

#[tokio::test]
#[ignore = "needs network access to the dxFeed demo server"]
async fn order_book_respects_the_requested_depth() {
    let (client, errors) = connect_client();
    let book = open_book(&client, ORDER_SOURCE);
    let (tx, mut rx) = mpsc::unbounded_channel();
    book.add_snapshot_listener(Box::new(move |_, bids, asks| {
        let _ = tx.send((bids.to_vec(), asks.to_vec()));
    }));
    book.configure(DomAcceptConfig {
        accept_depth_limit: Some(DEPTH_LIMIT),
        accept_order_fields: Some(vec!["price".to_owned(), "size".to_owned()]),
        ..DomAcceptConfig::default()
    });

    // A snapshot with the default depth can be queued before the server applies ours.
    let (bids, asks) = timeout(RESPONSE_LIMIT, async {
        loop {
            let (bids, asks) = rx.recv().await.expect("book closed");
            let within_limit = bids.len().max(asks.len()) <= DEPTH_LIMIT as usize;
            if within_limit && book.config().depth_limit == Some(DEPTH_LIMIT) {
                return (bids, asks);
            }
        }
    })
    .await
    .expect("no snapshot with the requested depth");
    let (bids, asks) = (prices(&bids), prices(&asks));
    println!("--- bids {bids:?} asks {asks:?}");
    assert!(!bids.is_empty() && !asks.is_empty());
    assert!(bids.is_sorted_by(|a, b| a > b), "bids fall away: {bids:?}");
    assert!(asks.is_sorted_by(|a, b| a < b), "asks rise away: {asks:?}");
    assert_no_errors(&errors);
}

#[tokio::test]
#[ignore = "needs network access to the dxFeed demo server"]
async fn unknown_book_source_is_rejected() {
    let (client, errors) = connect_client();
    let book = open_book(&client, UNKNOWN_SOURCE);
    let (tx, mut rx) = mpsc::unbounded_channel();
    book.channel().add_error_listener(Box::new(move |err| {
        let _ = tx.send(err.clone());
    }));
    let err = timeout(RESPONSE_LIMIT, rx.recv())
        .await
        .expect("no rejection")
        .expect("channel dropped");
    println!("--- {err:?}");
    assert_eq!(err.error_type, ErrorType::BadAction);
    let deadline = Instant::now() + RESPONSE_LIMIT;
    while book.state() != ChannelState::Closed && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(book.state(), ChannelState::Closed);
    assert_no_errors(&errors);
}
