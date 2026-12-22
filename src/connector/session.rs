//! Shared connector coordination. Product code owns protocol and recovery decisions.
//!
//! Module boundaries only. Execution and delivery are not implemented yet.

mod buffer;
mod control;
mod execution;
mod queue;
