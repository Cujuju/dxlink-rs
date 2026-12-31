//! Core states, errors, traits, scheduler, logger, listener registry, and effect dispatcher.

mod dispatcher;
mod listeners;
mod logger;
mod scheduler;
mod traits;
mod types;
pub(crate) mod wire_num;

#[cfg(test)]
pub(crate) mod testing;
#[cfg(test)]
mod tests;

pub(crate) use dispatcher::{Dispatcher, Effects, push_send};
pub use listeners::ListenerId;
pub(crate) use listeners::{Delivery, Listeners, distribute};
pub use logger::{LogLevel, Logger, loggable_url};
pub use scheduler::{DefaultScheduler, Scheduler};
pub use traits::{DXLinkChannel, DXLinkClient};
pub use types::{
    AuthState, ChannelMessage, ChannelNotReady, ChannelOptions, ChannelState, ConnectionDetails,
    ConnectionState, DXLinkError, ErrorType, SendErrorFailure,
};
