//! Local delivery and coordination within one pipeline. Product code owns protocol and recovery decisions.
//!
//! Local depth delivery is available. Pipeline execution remains planned.

mod buffer;
mod control;
mod execution;
pub mod queue;
