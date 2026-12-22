//! Execution resources for dedicated workers. The caller assigns worker roles.
//!
//! Module boundaries only. Execution and delivery are not implemented yet.

mod affinity;
mod memory;
mod numa;
mod worker;
