//! Binance Spot public market data connector.
//!
//! Initial protocol core: SBE depth and WebSocket API SBE snapshots.

pub mod bootstrap;
pub mod depth;
pub mod sbe;
pub mod snapshot;
pub mod snapshot_session;
pub mod sync;
pub mod websocket;
pub mod writer;
