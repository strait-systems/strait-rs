//! Retained pre-SPSC implementation for reproducible benchmark comparison only.
#![allow(dead_code)]
use super::{Failure, Generation};
use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::{AtomicU8, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::Mutex;
use tokio::sync::Notify;

#[derive(Clone, Copy, Debug)]
pub struct QueueLimits {
    pub messages: usize,
    /// Sum of Vec capacities, not just lengths; excludes preallocated queue slots.
    pub retained_bytes: usize,
    pub message_bytes: usize,
}

#[derive(Debug)]
pub struct SessionInput {
    pub generation: Generation,
    pub received_at: Instant,
    pub payload: Vec<u8>,
}

impl SessionInput {
    pub fn age_at(&self, process_at: Instant) -> Option<Duration> {
        process_at.checked_duration_since(self.received_at)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum QueueError {
    #[error("invalid queue limits or reservation failed")]
    Configuration,
    #[error("input belongs to another generation")]
    WrongGeneration,
    #[error("generation retired: {0:?}")]
    Retired(Failure),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct QueueSnapshot {
    pub messages: usize,
    pub retained_bytes: usize,
    pub oldest_age: Option<Duration>,
}

struct Pending {
    data: VecDeque<SessionInput>,
    bytes: usize,
    last_received: Option<Instant>,
}

struct Shared {
    generation: Generation,
    limits: QueueLimits,
    pending: Mutex<Pending>,
    // Safe atomic enum code, first terminal cause wins. This is not data publication.
    failure: AtomicU8,
    failed: Notify,
}

impl Shared {
    fn cause(&self) -> Option<Failure> {
        match self.failure.load(Ordering::Acquire) {
            0 => None,
            1 => Some(Failure::QueueCount),
            2 => Some(Failure::QueueBytes),
            3 => Some(Failure::Oversized),
            5 => Some(Failure::ReceiverGone),
            6 => Some(Failure::ProducerGone),
            7 => Some(Failure::InvalidTime),
            _ => Some(Failure::Transport),
        }
    }

    fn retire(&self, cause: Failure) -> QueueError {
        let code = match cause {
            Failure::QueueCount => 1,
            Failure::QueueBytes => 2,
            Failure::Oversized => 3,
            Failure::ReceiverGone => 5,
            Failure::ProducerGone => 6,
            Failure::InvalidTime => 7,
            _ => 8,
        };
        if self
            .failure
            .compare_exchange(0, code, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
        {
            self.failed.notify_waiters();
        }
        QueueError::Retired(self.cause().unwrap_or(Failure::Transport))
    }

    fn check(&self) -> Result<(), QueueError> {
        self.cause()
            .map_or(Ok(()), |cause| Err(QueueError::Retired(cause)))
    }
}

// SessionInput admission owns a payload while waiting for metadata access. Cancelling
// that future must not silently lose an increment while leaving the source usable.
struct Admission<'a> {
    shared: &'a Shared,
    armed: bool,
}
impl Admission<'_> {
    fn disarm(&mut self) {
        self.armed = false;
    }
}
impl Drop for Admission<'_> {
    fn drop(&mut self) {
        if self.armed {
            self.shared.retire(Failure::ProducerGone);
        }
    }
}

/// Sole data producer. Intentionally not Clone; calls require exclusive access.
pub struct InputSender(Arc<Shared>);
/// Sole data consumer. Empty queues return None; input-arrival wakeup is not provided yet.
pub struct InputReceiver(Arc<Shared>);
/// Watchdog observation independent of input arrivals or dequeue progress.
#[derive(Clone)]
pub struct QueueMonitor(Arc<Shared>);

pub fn queue(
    generation: Generation,
    limits: QueueLimits,
) -> Result<(InputSender, InputReceiver, QueueMonitor), QueueError> {
    if limits.messages == 0
        || limits.message_bytes == 0
        || limits.retained_bytes == 0
        || limits.message_bytes > limits.retained_bytes
    {
        return Err(QueueError::Configuration);
    }
    let mut data = VecDeque::new();
    data.try_reserve_exact(limits.messages)
        .map_err(|_| QueueError::Configuration)?;
    let shared = Arc::new(Shared {
        generation,
        limits,
        pending: Mutex::new(Pending {
            data,
            bytes: 0,
            last_received: None,
        }),
        failure: AtomicU8::new(0),
        failed: Notify::new(),
    });
    Ok((
        InputSender(shared.clone()),
        InputReceiver(shared.clone()),
        QueueMonitor(shared),
    ))
}

impl InputSender {
    /// Consumes input on failure too; callers must stop this source, never retry/skip.
    /// Cancellation while awaiting metadata ownership fences the generation.
    pub fn push(
        &mut self,
        input: SessionInput,
    ) -> impl std::future::Future<Output = Result<(), QueueError>> + '_ {
        let shared = &*self.0;
        let mut admission = Admission {
            shared,
            armed: true,
        };
        async move {
            shared.check()?;
            if input.generation != shared.generation {
                admission.disarm();
                return Err(QueueError::WrongGeneration);
            }
            if input.payload.len() > shared.limits.message_bytes {
                return Err(shared.retire(Failure::Oversized));
            }
            if input.payload.capacity() > shared.limits.retained_bytes {
                return Err(shared.retire(Failure::QueueBytes));
            }
            let mut pending = shared.pending.lock().await;
            admission.disarm();
            shared.check()?;
            if pending
                .last_received
                .is_some_and(|last| input.received_at < last)
            {
                return Err(shared.retire(Failure::InvalidTime));
            }
            if pending.data.len() == shared.limits.messages {
                return Err(shared.retire(Failure::QueueCount));
            }
            let bytes = pending
                .bytes
                .checked_add(input.payload.capacity())
                .filter(|bytes| *bytes <= shared.limits.retained_bytes)
                .ok_or_else(|| shared.retire(Failure::QueueBytes))?;
            pending.bytes = bytes;
            pending.last_received = Some(input.received_at);
            pending.data.push_back(input);
            Ok(())
        }
    }
}

impl InputReceiver {
    /// Returns None only for an empty, non-retired queue.
    pub async fn pop(&mut self) -> Result<Option<SessionInput>, QueueError> {
        self.0.check()?;
        let mut pending = self.0.pending.lock().await;
        self.0.check()?;
        let input = pending.data.pop_front();
        if let Some(input) = &input {
            pending.bytes -= input.payload.capacity();
        }
        Ok(input)
    }
}

impl QueueMonitor {
    /// Independent terminal notification. Register before rechecking the sticky cause
    /// so failure racing registration cannot be missed. Multiple observers are safe.
    pub async fn wait_failure(&self) -> Failure {
        let notified = self.0.failed.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if let Some(cause) = self.failure() {
            return cause;
        }
        notified.await;
        self.failure().unwrap_or(Failure::Transport)
    }

    pub fn failure(&self) -> Option<Failure> {
        self.0.cause()
    }

    /// External lifecycle failure fences this generation independently of capacity.
    pub fn retire(&self) {
        self.0.retire(Failure::Transport);
    }

    /// None means a concurrent queue operation; retry on a later watchdog tick.
    /// Observation never blocks a producer or retires it solely for missed sampling.
    pub fn snapshot(&self, now: Instant) -> Result<Option<QueueSnapshot>, QueueError> {
        self.0.check()?;
        let pending = match self.0.pending.try_lock() {
            Ok(pending) => pending,
            Err(_) => return Ok(None),
        };
        self.0.check()?;
        let oldest_age = match pending.data.front() {
            Some(input) => match now.checked_duration_since(input.received_at) {
                Some(age) => Some(age),
                // The caller sampled now before acquiring metadata, while a reader
                // may have enqueued a newer message. That race is unknown, not failure.
                None => return Ok(None),
            },
            None => None,
        };
        Ok(Some(QueueSnapshot {
            messages: pending.data.len(),
            retained_bytes: pending.bytes,
            oldest_age,
        }))
    }
}

impl Drop for InputSender {
    fn drop(&mut self) {
        self.0.retire(Failure::ProducerGone);
    }
}
impl Drop for InputReceiver {
    fn drop(&mut self) {
        self.0.retire(Failure::ReceiverGone);
    }
}
