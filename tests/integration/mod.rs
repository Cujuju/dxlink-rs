//! End-to-end integration tests for the 0.4 DXLink public API over localhost WebSockets.

mod lifecycle;
mod live;
mod mock_server;
mod session;
mod standalone;

// Share the unpublished server without adding it to the client's dependency graph.
#[path = "../../mock-server/src/lib.rs"]
pub mod server;
