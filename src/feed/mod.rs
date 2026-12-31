//! FEED service and typed market events.

mod codec;
mod compact;
mod event;
pub mod events;
mod service;
mod state;
mod stream;
mod subscription_map;
mod subscriptions;
mod types;

#[cfg(test)]
mod batch_tests;
#[cfg(test)]
mod tests;

pub use event::FeedEvent;
pub use service::{DXLinkFeed, FeedEventListener};
pub use stream::FeedEventStream;
pub use types::{
    FeedAcceptConfig, FeedConfig, FeedContract, FeedDataFormat, FeedOptions, FeedSubscription,
    StreamPolicy,
};
