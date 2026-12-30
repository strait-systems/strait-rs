//! One worker-local writer owns ordered application and publication.
use super::{
    Control,
    queue::{DepthInput, Loss, ReaderQueue, Source},
};

/// All operations must be bounded and nonblocking. Errors stop the pipeline.
pub trait Writer {
    type Error;

    /// Finish one ordered update through publication before returning.
    /// The source FIFO excludes this input. Use its remaining backlog for
    /// freshness and capture its cutoff only when starting a rebuild.
    fn process_depth(&mut self, input: DepthInput, queue: &ReaderQueue) -> Result<(), Self::Error>;

    /// Service timers and recovery even without new depth. Arm wakeups before idle.
    /// Each visit supplies the current reader's FIFO, including retired sources.
    /// Use [`ReaderQueue::rebuild_cutoff`] to start recovery on a continuous source.
    fn poll_control(&mut self, _queue: &ReaderQueue) -> Result<Control<()>, Self::Error> {
        Ok(Control::Idle)
    }

    /// Publish Invalid for dependent books and clear their recovery state.
    fn invalidate_source(&mut self, source: Source, loss: Loss) -> Result<(), Self::Error>;

    /// Invalidate remaining output and cancel writer work before readers stop.
    fn shutdown(&mut self);
}
