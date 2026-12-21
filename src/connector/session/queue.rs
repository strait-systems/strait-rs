use super::{Failure, Generation, Payload};
use rtrb::{Consumer, Producer, RingBuffer};
use std::sync::Arc;
use std::sync::atomic::{AtomicU8, AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::Notify;

#[derive(Clone, Copy, Debug)]
pub struct QueueLimits {
    pub messages: usize,
    /// Sum of trusted backing-storage charges, not just view lengths; excludes preallocated queue slots.
    pub retained_bytes: usize,
    pub message_bytes: usize,
}

/// Raw session payload with source generation and local receive timing.
/// Product decoders validate its message kind and contents.
#[derive(Debug)]
pub struct SessionInput {
    pub generation: Generation,
    pub received_at: Instant,
    pub payload: Payload,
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

// Metadata never grants access to payload storage. SeqCst revisions bracket each
// endpoint operation; a monitor accepts only a stable, even revision pair.
struct Shared {
    generation: Generation,
    limits: QueueLimits,
    origin: Instant,
    times: Box<[AtomicU64]>,
    occupied_bytes: AtomicUsize,
    enqueued: AtomicUsize,
    dequeued: AtomicUsize,
    produced_bytes: AtomicUsize,
    consumed_bytes: AtomicUsize,
    producer_revision: AtomicUsize,
    consumer_revision: AtomicUsize,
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
            9 => Some(Failure::CounterExhausted),
            10 => Some(Failure::Deadline),
            11 => Some(Failure::ChildExited),
            12 => Some(Failure::SupervisorGone),
            13 => Some(Failure::Cancelled),
            14 => Some(Failure::PeerClosed),
            15 => Some(Failure::Protocol),
            16 => Some(Failure::Authentication),
            17 => Some(Failure::RateLimited),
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
            Failure::CounterExhausted => 9,
            Failure::Deadline => 10,
            Failure::ChildExited => 11,
            Failure::SupervisorGone => 12,
            Failure::Cancelled => 13,
            Failure::PeerClosed => 14,
            Failure::Protocol => 15,
            Failure::Authentication => 16,
            Failure::RateLimited => 17,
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

#[derive(Default)]
struct Progress {
    count: usize,
    bytes: usize,
    slot: usize,
}

/// Exclusive, non-cloneable producer. No shared mutable payload storage is exposed.
pub struct InputSender(
    Arc<Shared>,
    Producer<SessionInput>,
    Progress,
    Option<Instant>,
);
/// Exclusive, non-cloneable consumer. Empty pop returns None without busy polling.
pub struct InputReceiver(Arc<Shared>, Consumer<SessionInput>, Progress);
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
        || limits.retained_bytes > usize::MAX / 2
        || limits
            .messages
            .checked_mul(std::mem::size_of::<SessionInput>())
            .is_none_or(|bytes| bytes > isize::MAX as usize)
    {
        return Err(QueueError::Configuration);
    }
    let mut times = Vec::new();
    times
        .try_reserve_exact(limits.messages)
        .map_err(|_| QueueError::Configuration)?;
    times.resize_with(limits.messages, || AtomicU64::new(0));
    let (producer, consumer) = RingBuffer::new(limits.messages);
    let shared = Arc::new(Shared {
        generation,
        limits,
        origin: Instant::now(),
        times: times.into_boxed_slice(),
        occupied_bytes: AtomicUsize::new(0),
        enqueued: AtomicUsize::new(0),
        dequeued: AtomicUsize::new(0),
        produced_bytes: AtomicUsize::new(0),
        consumed_bytes: AtomicUsize::new(0),
        producer_revision: AtomicUsize::new(0),
        consumer_revision: AtomicUsize::new(0),
        failure: AtomicU8::new(0),
        failed: Notify::new(),
    });
    Ok((
        InputSender(shared.clone(), producer, Progress::default(), None),
        InputReceiver(shared.clone(), consumer, Progress::default()),
        QueueMonitor(shared),
    ))
}

// Signed nanoseconds relative to setup; checked +/-292-year range, no rounding.
fn offset(origin: Instant, time: Instant) -> Option<i64> {
    if time >= origin {
        i64::try_from(time.duration_since(origin).as_nanos()).ok()
    } else {
        i64::try_from(origin.duration_since(time).as_nanos())
            .ok()?
            .checked_neg()
    }
}
fn advance_slot(slot: usize, capacity: usize) -> usize {
    if slot == capacity - 1 { 0 } else { slot + 1 }
}
fn next(
    progress: &Progress,
    bytes: usize,
    shared: &Shared,
) -> Result<(usize, usize, usize), QueueError> {
    let count = progress.count.checked_add(1);
    let total = progress.bytes.checked_add(bytes);
    match (count, total) {
        (Some(count), Some(total)) => count
            .checked_mul(2)
            .map(|revision| (count, total, revision))
            .ok_or_else(|| shared.retire(Failure::CounterExhausted)),
        _ => Err(shared.retire(Failure::CounterExhausted)),
    }
}

impl InputSender {
    /// Immediately-ready compatibility API. Dropping an unpolled admission fences
    /// the source. Once polled, admission has no suspension/cancellation point.
    pub fn push(
        &mut self,
        input: SessionInput,
    ) -> impl std::future::Future<Output = Result<(), QueueError>> + '_ {
        let shared = &*self.0;
        let producer = &mut self.1;
        let progress = &mut self.2;
        let last = &mut self.3;
        let mut admission = Admission {
            shared,
            armed: true,
        };
        async move {
            admission.disarm();
            enqueue(shared, producer, progress, last, input)
        }
    }

    pub fn try_push(&mut self, input: SessionInput) -> Result<(), QueueError> {
        enqueue(&self.0, &mut self.1, &mut self.2, &mut self.3, input)
    }
}

fn enqueue(
    shared: &Shared,
    producer: &mut Producer<SessionInput>,
    progress: &mut Progress,
    last: &mut Option<Instant>,
    input: SessionInput,
) -> Result<(), QueueError> {
    shared.check()?;
    if input.generation != shared.generation {
        return Err(QueueError::WrongGeneration);
    }
    if input.payload.len() > shared.limits.message_bytes {
        return Err(shared.retire(Failure::Oversized));
    }
    let bytes = input.payload.retained_bytes();
    if bytes > shared.limits.retained_bytes {
        return Err(shared.retire(Failure::QueueBytes));
    }
    if last.is_some_and(|last| input.received_at < last) {
        return Err(shared.retire(Failure::InvalidTime));
    }
    let time = offset(shared.origin, input.received_at)
        .ok_or_else(|| shared.retire(Failure::InvalidTime))?;
    let (count, total, revision) = next(progress, bytes, shared)?;
    if producer.slots() == 0 {
        return Err(shared.retire(Failure::QueueCount));
    }
    shared
        .producer_revision
        .store(revision - 1, Ordering::SeqCst);
    // A sole producer reserves <=limit bytes; consumer only subtracts. With the
    // setup half-usize bound this fetch_add cannot wrap, even on failed admission.
    let prior = shared.occupied_bytes.fetch_add(bytes, Ordering::AcqRel);
    if prior > shared.limits.retained_bytes - bytes {
        shared.occupied_bytes.fetch_sub(bytes, Ordering::AcqRel);
        return Err(shared.retire(Failure::QueueBytes));
    }
    shared.times[progress.slot].store(u64::from_ne_bytes(time.to_ne_bytes()), Ordering::SeqCst);
    let received_at = input.received_at;
    if producer.push(input).is_err() {
        shared.occupied_bytes.fetch_sub(bytes, Ordering::AcqRel);
        return Err(shared.retire(Failure::QueueCount));
    }
    *last = Some(received_at);
    progress.count = count;
    progress.bytes = total;
    progress.slot = advance_slot(progress.slot, shared.limits.messages);
    shared.produced_bytes.store(total, Ordering::SeqCst);
    shared.enqueued.store(count, Ordering::SeqCst);
    shared.producer_revision.store(revision, Ordering::SeqCst);
    Ok(())
}

impl InputReceiver {
    pub fn monitor(&self) -> QueueMonitor {
        QueueMonitor(self.0.clone())
    }
    pub async fn pop(&mut self) -> Result<Option<SessionInput>, QueueError> {
        self.try_pop()
    }

    pub fn try_pop(&mut self) -> Result<Option<SessionInput>, QueueError> {
        self.0.check()?;
        let bytes = match self.1.peek() {
            Ok(input) => input.payload.retained_bytes(),
            Err(_) => return Ok(None),
        };
        let (count, total, revision) = next(&self.2, bytes, &self.0)?;
        self.0
            .consumer_revision
            .store(revision - 1, Ordering::SeqCst);
        // Only this endpoint consumes, so a successful peek cannot become empty.
        let input = self
            .1
            .pop()
            .map_err(|_| self.0.retire(Failure::Transport))?;
        self.0.occupied_bytes.fetch_sub(bytes, Ordering::AcqRel);
        self.2.count = count;
        self.2.bytes = total;
        self.2.slot = advance_slot(self.2.slot, self.0.limits.messages);
        self.0.consumed_bytes.store(total, Ordering::SeqCst);
        self.0.dequeued.store(count, Ordering::SeqCst);
        self.0.consumer_revision.store(revision, Ordering::SeqCst);
        Ok(Some(input))
    }
}

impl QueueMonitor {
    pub fn generation(&self) -> Generation {
        self.0.generation
    }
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
    pub fn retire(&self) {
        self.0.retire(Failure::Transport);
    }

    /// Sticky control path, independent of data queue capacity.
    pub fn retire_with(&self, cause: Failure) {
        self.0.retire(cause);
    }

    /// Bounded, non-retrying observation. Overlapping endpoint operations yield None.
    pub fn snapshot(&self, now: Instant) -> Result<Option<QueueSnapshot>, QueueError> {
        self.snapshot_observed(now, || {})
    }

    fn snapshot_observed(
        &self,
        now: Instant,
        mut checkpoint: impl FnMut(),
    ) -> Result<Option<QueueSnapshot>, QueueError> {
        self.0.check()?;
        checkpoint();
        let shared = &self.0;
        let p = shared.producer_revision.load(Ordering::SeqCst);
        checkpoint();
        let c = shared.consumer_revision.load(Ordering::SeqCst);
        checkpoint();
        if p & 1 != 0 || c & 1 != 0 {
            return Ok(None);
        }
        let enqueued = shared.enqueued.load(Ordering::SeqCst);
        checkpoint();
        let dequeued = shared.dequeued.load(Ordering::SeqCst);
        checkpoint();
        let produced_bytes = shared.produced_bytes.load(Ordering::SeqCst);
        checkpoint();
        let consumed_bytes = shared.consumed_bytes.load(Ordering::SeqCst);
        checkpoint();
        let stamp = shared.times[dequeued % shared.limits.messages].load(Ordering::SeqCst);
        checkpoint();
        let p_end = shared.producer_revision.load(Ordering::SeqCst);
        checkpoint();
        let c_end = shared.consumer_revision.load(Ordering::SeqCst);
        checkpoint();
        if p_end != p || c_end != c {
            return Ok(None);
        }
        shared.check()?;
        let Some(messages) = enqueued.checked_sub(dequeued) else {
            return Ok(None);
        };
        let Some(retained_bytes) = produced_bytes.checked_sub(consumed_bytes) else {
            return Ok(None);
        };
        if messages > shared.limits.messages || retained_bytes > shared.limits.retained_bytes {
            return Ok(None);
        }
        let oldest_age = if messages == 0 {
            None
        } else {
            let Some(now) = offset(shared.origin, now) else {
                return Ok(None);
            };
            let stamp = i64::from_ne_bytes(stamp.to_ne_bytes());
            let Ok(nanos) = u64::try_from(i128::from(now) - i128::from(stamp)) else {
                return Ok(None);
            };
            Some(Duration::from_nanos(nanos))
        };
        Ok(Some(QueueSnapshot {
            messages,
            retained_bytes,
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::num::NonZeroU64;
    fn generation() -> Generation {
        Generation::new(NonZeroU64::new(1).unwrap())
    }
    fn limits() -> QueueLimits {
        QueueLimits {
            messages: 2,
            retained_bytes: 8,
            message_bytes: 4,
        }
    }
    fn input(at: Instant, value: u8) -> SessionInput {
        SessionInput {
            generation: generation(),
            received_at: at,
            payload: vec![value; 4].into(),
        }
    }

    #[tokio::test]
    async fn fifo_and_age_without_arrivals_or_processing() {
        let (mut tx, mut rx, monitor) = queue(generation(), limits()).unwrap();
        let start = Instant::now();
        tx.push(input(start, 1)).await.unwrap();
        tx.push(input(start + Duration::from_millis(2), 2))
            .await
            .unwrap();
        let sample = monitor
            .snapshot(start + Duration::from_millis(10))
            .unwrap()
            .unwrap();
        assert_eq!(
            sample,
            QueueSnapshot {
                messages: 2,
                retained_bytes: 8,
                oldest_age: Some(Duration::from_millis(10))
            }
        );
        assert_eq!(rx.pop().await.unwrap().unwrap().payload[0], 1);
        assert_eq!(
            monitor
                .snapshot(start + Duration::from_millis(10))
                .unwrap()
                .unwrap()
                .oldest_age,
            Some(Duration::from_millis(8))
        );
        assert_eq!(rx.pop().await.unwrap().unwrap().payload[0], 2);
        assert_eq!(monitor.snapshot(start).unwrap().unwrap().oldest_age, None);
    }

    #[tokio::test]
    async fn full_queue_fails_independently_and_fences_pending_data() {
        let (mut tx, mut rx, monitor) = queue(generation(), limits()).unwrap();
        let now = Instant::now();
        for n in 0..2 {
            tx.push(input(now, n)).await.unwrap();
        }
        assert_eq!(
            tx.push(input(now, 3)).await,
            Err(QueueError::Retired(Failure::QueueCount))
        );
        assert_eq!(monitor.failure(), Some(Failure::QueueCount));
        assert!(rx.pop().await.is_err());
        drop(rx);
        assert_eq!(monitor.failure(), Some(Failure::QueueCount));
    }

    #[tokio::test]
    async fn capacity_not_length_is_charged() {
        let (mut tx, _rx, monitor) = queue(generation(), limits()).unwrap();
        let mut value = input(Instant::now(), 0);
        value.payload = Vec::with_capacity(9).into();
        assert_eq!(
            tx.push(value).await,
            Err(QueueError::Retired(Failure::QueueBytes))
        );
        assert_eq!(monitor.failure(), Some(Failure::QueueBytes));
    }

    #[test]
    fn small_shared_view_cannot_bypass_backing_limit() {
        let (mut tx, _rx, monitor) = queue(generation(), limits()).unwrap();
        let backing = Payload::from(vec![7; 4096]);
        let payload = backing.slice(0..1).unwrap();
        drop(backing);
        assert_eq!(payload.len(), 1);
        assert_eq!(
            tx.try_push(SessionInput {
                generation: generation(),
                received_at: Instant::now(),
                payload
            }),
            Err(QueueError::Retired(Failure::QueueBytes))
        );
        assert_eq!(monitor.failure(), Some(Failure::QueueBytes));
    }

    #[test]
    fn byte_budget_is_released_on_pop_and_failure_is_explicit() {
        let configured = QueueLimits {
            messages: 3,
            ..limits()
        };
        let (mut tx, mut rx, monitor) = queue(generation(), configured).unwrap();
        let now = Instant::now();
        tx.try_push(input(now, 1)).unwrap();
        tx.try_push(input(now, 2)).unwrap();
        rx.try_pop().unwrap().unwrap();
        tx.try_push(input(now, 3)).unwrap();
        assert_eq!(monitor.snapshot(now).unwrap().unwrap().retained_bytes, 8);
        assert_eq!(
            tx.try_push(input(now, 4)),
            Err(QueueError::Retired(Failure::QueueBytes))
        );
        assert_eq!(monitor.failure(), Some(Failure::QueueBytes));
        assert!(rx.try_pop().is_err());
    }

    #[tokio::test]
    async fn wrong_generation_does_not_poison_current_source() {
        let (mut tx, _rx, monitor) = queue(generation(), limits()).unwrap();
        let mut value = input(Instant::now(), 0);
        value.generation = generation().successor().unwrap();
        assert_eq!(tx.push(value).await, Err(QueueError::WrongGeneration));
        assert_eq!(monitor.failure(), None);
    }

    #[tokio::test]
    async fn unpolled_admission_cancellation_is_terminal() {
        let (mut tx, _rx, monitor) = queue(generation(), limits()).unwrap();
        drop(tx.push(input(Instant::now(), 0)));
        assert_eq!(monitor.failure(), Some(Failure::ProducerGone));
    }

    #[tokio::test]
    async fn independent_failure_notification_is_sticky() {
        let (mut tx, _rx, monitor) = queue(generation(), limits()).unwrap();
        let observer = monitor.clone();
        let waiter = tokio::spawn(async move { observer.wait_failure().await });
        tokio::task::yield_now().await;
        for _ in 0..2 {
            tx.push(input(Instant::now(), 0)).await.unwrap();
        }
        assert!(tx.push(input(Instant::now(), 0)).await.is_err());
        assert_eq!(waiter.await.unwrap(), Failure::QueueCount);
        assert_eq!(monitor.wait_failure().await, Failure::QueueCount);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn cross_thread_fifo_and_monitoring_do_not_retire_healthy_input() {
        let (mut tx, mut rx, monitor) = queue(
            generation(),
            QueueLimits {
                messages: 1000,
                retained_bytes: 8000,
                message_bytes: 8,
            },
        )
        .unwrap();
        let ready = Arc::new(tokio::sync::Semaphore::new(0));
        let producer_ready = ready.clone();
        let (done, completed) = tokio::sync::oneshot::channel();
        let producer = tokio::spawn(async move {
            for n in 0u64..1000 {
                tx.push(SessionInput {
                    generation: generation(),
                    received_at: Instant::now(),
                    payload: n.to_le_bytes().to_vec().into(),
                })
                .await
                .unwrap();
                producer_ready.add_permits(1);
            }
            completed.await.unwrap();
        });
        for n in 0u64..1000 {
            ready.acquire().await.unwrap().forget();
            let value = rx.pop().await.unwrap().unwrap();
            assert_eq!(value.payload.as_ref(), &n.to_le_bytes());
            let _ = monitor.snapshot(Instant::now()).unwrap();
        }
        assert_eq!(monitor.failure(), None);
        done.send(()).unwrap();
        producer.await.unwrap();
    }

    #[tokio::test]
    async fn sample_race_and_endpoint_loss() {
        let (mut tx, rx, monitor) = queue(generation(), limits()).unwrap();
        let earlier = Instant::now();
        tx.push(input(earlier + Duration::from_millis(1), 0))
            .await
            .unwrap();
        assert_eq!(monitor.snapshot(earlier).unwrap(), None);
        assert_eq!(monitor.failure(), None);
        drop(rx);
        assert_eq!(monitor.wait_failure().await, Failure::ReceiverGone);
        assert!(tx.push(input(Instant::now(), 0)).await.is_err());
        let (tx, mut rx, monitor) = queue(generation(), limits()).unwrap();
        drop(tx);
        assert_eq!(monitor.wait_failure().await, Failure::ProducerGone);
        assert!(rx.pop().await.is_err());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn concurrent_wraparound_preserves_payload_and_observations() {
        let (mut tx, mut rx, monitor) = queue(
            generation(),
            QueueLimits {
                messages: 2,
                retained_bytes: 16,
                message_bytes: 8,
            },
        )
        .unwrap();
        let permits = Arc::new(tokio::sync::Semaphore::new(2));
        let ready = Arc::new(tokio::sync::Semaphore::new(0));
        let free = permits.clone();
        let available = ready.clone();
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let stop_monitor = stop.clone();
        let observer = std::thread::spawn(move || {
            let mut observations = 0;
            while !stop_monitor.load(Ordering::Acquire) {
                if let Some(sample) = monitor.snapshot(Instant::now()).unwrap() {
                    assert!(sample.messages <= 2);
                    assert_eq!(sample.retained_bytes, sample.messages * 8);
                    assert_eq!(sample.oldest_age.is_some(), sample.messages != 0);
                    observations += 1;
                }
                std::thread::yield_now();
            }
            observations
        });
        let (done, completed) = tokio::sync::oneshot::channel();
        let producer = tokio::spawn(async move {
            for n in 0u64..20000 {
                free.acquire().await.unwrap().forget();
                tx.try_push(SessionInput {
                    generation: generation(),
                    received_at: Instant::now(),
                    payload: n.to_le_bytes().to_vec().into(),
                })
                .unwrap();
                available.add_permits(1);
            }
            completed.await.unwrap();
        });
        for n in 0u64..20000 {
            ready.acquire().await.unwrap().forget();
            let value = rx.try_pop().unwrap().unwrap();
            assert_eq!(value.payload.as_ref(), &n.to_le_bytes());
            permits.add_permits(1);
        }
        stop.store(true, Ordering::Release);
        observer.join().unwrap();
        done.send(()).unwrap();
        producer.await.unwrap();
    }

    #[test]
    fn monitor_interleavings_at_each_read_and_ring_wrap() {
        for step in 0..12 {
            for consume in [false, true] {
                let (mut tx, mut rx, monitor) = queue(generation(), limits()).unwrap();
                let start = Instant::now();
                // Exercise reused slots, not only the first pass over the ring.
                for _ in 0..8 {
                    tx.try_push(input(start, 0)).unwrap();
                    rx.try_pop().unwrap().unwrap();
                }
                tx.try_push(input(start, 1)).unwrap();
                let mut checkpoint = 0;
                let sample = monitor
                    .snapshot_observed(start + Duration::from_secs(1), || {
                        if checkpoint == step {
                            if consume {
                                rx.try_pop().unwrap().unwrap();
                            } else {
                                tx.try_push(input(start + Duration::from_millis(1), 2))
                                    .unwrap();
                            }
                        }
                        checkpoint += 1;
                    })
                    .unwrap();
                if let Some(sample) = sample {
                    assert!(sample.messages <= 2);
                    assert_eq!(sample.retained_bytes, sample.messages * 4);
                    match sample.messages {
                        0 => assert_eq!(sample.oldest_age, None),
                        _ => assert_eq!(sample.oldest_age, Some(Duration::from_secs(1))),
                    }
                }
            }
        }
    }

    #[test]
    fn in_progress_metadata_and_counter_exhaustion_fail_closed() {
        let (mut tx, _rx, monitor) = queue(generation(), limits()).unwrap();
        monitor.0.producer_revision.store(1, Ordering::SeqCst);
        assert_eq!(monitor.snapshot(Instant::now()).unwrap(), None);
        monitor.0.producer_revision.store(0, Ordering::SeqCst);
        monitor.0.consumer_revision.store(1, Ordering::SeqCst);
        assert_eq!(monitor.snapshot(Instant::now()).unwrap(), None);
        monitor.0.consumer_revision.store(0, Ordering::SeqCst);
        tx.2.count = usize::MAX / 2;
        assert_eq!(
            tx.try_push(input(Instant::now(), 0)),
            Err(QueueError::Retired(Failure::CounterExhausted))
        );
    }

    #[tokio::test]
    async fn invalid_limits_oversize_and_clock_reversal() {
        assert!(
            queue(
                generation(),
                QueueLimits {
                    messages: 0,
                    ..limits()
                }
            )
            .is_err()
        );
        let (mut tx, _rx, _) = queue(generation(), limits()).unwrap();
        let now = Instant::now();
        let mut value = input(now, 0);
        value.payload = vec![0; 5].into();
        assert_eq!(
            tx.push(value).await,
            Err(QueueError::Retired(Failure::Oversized))
        );
        let (mut tx, _rx, _) = queue(generation(), limits()).unwrap();
        tx.push(input(now + Duration::from_secs(1), 0))
            .await
            .unwrap();
        assert_eq!(
            tx.push(input(now, 0)).await,
            Err(QueueError::Retired(Failure::InvalidTime))
        );
    }
}
