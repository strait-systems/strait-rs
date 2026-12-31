//! Each reader can deliver only into its own FIFO.
use super::{
    Control, Reader, ReaderEvent, SetupError, Writer,
    queue::{Loss, ReaderConfig, ReaderQueue, ReceiveOutcome},
};

/// Pairs a reader with its dedicated FIFO across connection generations.
/// Only this slot coordinates queue loss, writer invalidation and reader shutdown.
#[derive(Debug)]
pub(super) struct ReaderSlot<R> {
    reader: R,
    queue: ReaderQueue,
    /// A lost FIFO can still have a running producer if writer invalidation failed.
    generation_stopped: bool,
}

impl<R> ReaderSlot<R> {
    /// Bind the reader to its configuration index and reserve its FIFO before polling.
    pub(super) fn reserve(
        slot_index: usize,
        config: ReaderConfig,
        reader: R,
    ) -> Result<Self, SetupError> {
        let queue = ReaderQueue::reserve(slot_index, config)
            .map_err(|source| SetupError::Queue { slot_index, source })?;
        Ok(Self {
            reader,
            queue,
            generation_stopped: false,
        })
    }

    pub(super) fn queue(&self) -> &ReaderQueue {
        &self.queue
    }
}

impl<R: Reader> ReaderSlot<R> {
    /// Stop the installed generation once, after source invalidation or writer shutdown.
    pub(super) fn stop_if_active(&mut self) {
        if !self.generation_stopped {
            self.reader.stop_generation(self.queue.source());
            self.generation_stopped = true;
        }
    }

    /// Handle one connection event even when the FIFO is full or retired.
    /// Report progress to the scheduler even if the event was stale.
    pub(super) fn poll_control<W: Writer<Error = R::Error>>(
        &mut self,
        writer: &mut W,
    ) -> Result<Control<()>, R::Error> {
        let event = match self.reader.poll_control(self.queue.source())? {
            Control::Ready(event) => event,
            Control::Idle => return Ok(Control::Idle),
            Control::IdleUntil(deadline) => return Ok(Control::IdleUntil(deadline)),
        };
        match event {
            ReaderEvent::Disconnected(source) => {
                if let Some(loss) = self.queue.disconnect(source) {
                    self.retire_source(writer, loss)?;
                }
            }
            ReaderEvent::Reconnect {
                retired,
                generation,
            } => {
                // The queue accepts a newer generation only if it still holds this retired source.
                if self.queue.replace_retired(retired, generation) {
                    self.generation_stopped = false;
                }
            }
            ReaderEvent::Progress => {}
        }
        Ok(Control::Ready(()))
    }

    /// Admit the first read before starting the phase clock. The exclusive borrow
    /// keeps that decision valid until the first poll. Recheck after each input.
    pub(super) fn receive_steps<W: Writer<Error = R::Error>>(
        &mut self,
        writer: &mut W,
    ) -> Option<impl FnMut() -> Result<bool, R::Error>> {
        if !self.queue.can_receive() {
            return None;
        }
        let mut first = true;
        Some(move || {
            if !first && !self.queue.can_receive() {
                return Ok(false);
            }
            first = false;
            self.poll_and_enqueue(writer)
        })
    }

    /// Poll once after admission and retire the source on delivery loss.
    /// Any consumed message counts as progress, including ignored or lost inputs.
    fn poll_and_enqueue<W: Writer<Error = R::Error>>(
        &mut self,
        writer: &mut W,
    ) -> Result<bool, R::Error> {
        let Some(message) = self.reader.poll_depth(self.queue.source())? else {
            return Ok(false);
        };
        if let ReceiveOutcome::Lost(loss) =
            self.queue
                .receive(message.source, message.received_at, message.payload)
        {
            self.retire_source(writer, loss)?;
        }
        Ok(true)
    }

    /// Retired generations can retain queued inputs but cannot deliver them.
    pub(super) fn can_process(&self) -> bool {
        self.queue.depth() > 0 && !self.generation_stopped
    }

    /// Deliver the oldest input to the writer. Return false if the FIFO is empty
    /// or a loss has blocked delivery until reconnection.
    pub(super) fn process_depth<W: Writer<Error = R::Error>>(
        &mut self,
        writer: &mut W,
    ) -> Result<bool, R::Error> {
        if let Ok(Some(input)) = self.queue.dequeue() {
            writer.process_depth(input, &self.queue)?;
            return Ok(true);
        }
        Ok(false)
    }

    /// Retire the current source after the queue has recorded a loss.
    /// Invalidate all dependent books and stop depth production for this
    /// generation. Reader control remains available for reconnection.
    fn retire_source<W: Writer<Error = R::Error>>(
        &mut self,
        writer: &mut W,
        loss: Loss,
    ) -> Result<(), R::Error> {
        // On error, pipeline shutdown must invalidate all output before stopping this reader.
        writer.invalidate_source(self.queue.source(), loss)?;
        self.stop_if_active();
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use crate::connector::pipeline::{
        Pipeline,
        queue::{Limits, ReaderConfig, Source},
    };

    #[test]
    fn exact_fit_preserves_slots_generations_and_individual_shares() {
        let limits = |items, retained_bytes| Limits {
            items,
            retained_bytes,
        };
        let readers = [
            ReaderConfig::new(17, limits(1, 4)).unwrap(),
            ReaderConfig::new(3, limits(2, 5)).unwrap(),
        ];
        let mut pipeline =
            Pipeline::new(limits(3, 9), readers.map(|config| (config, ())).into(), ()).unwrap();
        let now = std::time::Instant::now();
        for (slot_index, generation, bytes) in [(0, 17, 1), (1, 3, 5)] {
            let source = Source {
                slot_index,
                generation,
            };
            let queue = &mut pipeline.slots[slot_index].queue;
            queue.enqueue(source, now, vec![0; bytes]).unwrap();
            assert!(!queue.can_receive());
        }
        assert_eq!(pipeline.queues().len(), 2);
    }
}
