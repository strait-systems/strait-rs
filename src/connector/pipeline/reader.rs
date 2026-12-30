//! A stable reader slot can survive multiple connection generations.
use super::{Control, queue::Source};
use std::time::Instant;

/// A complete depth payload and its receipt time before FIFO admission.
/// Keep the original source on late completions so the slot can reject stale input.
#[derive(Debug)]
pub struct DepthMessage {
    pub source: Source,
    pub received_at: Instant,
    pub payload: Vec<u8>,
}

/// Outcome of a reader control operation returned in [`Control::Ready`].
#[derive(Debug)]
pub enum ReaderEvent {
    /// Report the generation that disconnected. The slot ignores stale reports.
    Disconnected(Source),
    /// Request a newer generation after external cleanup and supervisor admission.
    /// The next poll's source identifies the installed generation, even on rejection.
    Reconnect {
        /// The retired source the slot must still hold for replacement to succeed.
        retired: Source,
        /// Proposed generation for the same reader, strictly newer than `retired.generation`.
        generation: u64,
    },
    /// The reader completed local work, so the slot reports `Ready(())`
    /// without changing connection state. Waiting for work is idle.
    Progress,
}

/// All operations must be bounded and nonblocking. Errors stop the pipeline.
pub trait Reader {
    type Error;

    /// Poll one complete message for this active source. Arm input wakeups
    /// before reporting no input. Never wait for a message to arrive.
    fn poll_depth(&mut self, source: Source) -> Result<Option<DepthMessage>, Self::Error>;

    /// Service connection events even when full or retired. Arm control
    /// wakeups before reporting idle. Never read depth in this method.
    fn poll_control(&mut self, _source: Source) -> Result<Control<ReaderEvent>, Self::Error> {
        Ok(Control::Idle)
    }

    /// Stop depth production for this generation. Keep control available for reconnect admission.
    fn stop_generation(&mut self, source: Source);
}
