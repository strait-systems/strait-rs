//! Binance Spot public market data connector.
//!
//! Initial protocol core: SBE depth and WebSocket API SBE snapshots.
//! Enable `spot-sbe-stream` for one BTCUSDT depth connection. Recovery and book integration remain planned.

pub mod depth;
pub mod sbe;
pub mod snapshot;
pub mod sync;
pub mod websocket;
