//! Binance Spot public market data connector.
//!
//! Initial protocol core: SBE depth and WebSocket API SBE snapshots.
//! Single-instrument writer, bootstrap and bounded supervisor are available; Freshness, publication and full acceptance remain pending.

pub mod bootstrap;
pub mod depth;
pub mod retry;
pub mod sbe;
pub mod snapshot;
pub mod snapshot_session;
pub mod supervisor;
pub mod sync;
pub mod websocket;
pub mod writer;
