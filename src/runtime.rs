//! One worker runs one pipeline on one OS thread. The pipeline schedules its
//! nonblocking depth readers, bounded local FIFOs and single writer together.

mod affinity;
mod memory;
mod numa;
mod worker;

pub use affinity::{Placement, PlacementError};
pub use worker::{JoinOutcome, PendingJoin, Startup, StopToken, Worker, WorkerExit};
