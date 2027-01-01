//! Exchange-specific public market data connectors.
//!
//! Initial development focuses on Binance Spot and USD-M perpetual futures.
//! Additional exchanges are introduced after the Binance pipeline is proven.

pub mod binance;
pub mod pipeline;
pub mod websocket;
