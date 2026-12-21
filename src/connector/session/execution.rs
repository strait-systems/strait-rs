//! Paired-thread execution probe. Synthetic sources only: no sockets or book callbacks.
//! Startup/termination are independent of data capacity. See execution evidence docs.
mod placement;

pub(crate) fn place_reader(placement: Placement) -> Result<(), ExecutionFailure> {
    placement.validate()?;
    placement::bind(placement, true).map(|_| ())
}
pub(crate) fn place_writer(placement: Placement) -> Result<(), ExecutionFailure> {
    placement.validate()?;
    placement::bind(placement, false).map(|_| ())
}
pub use placement::Placement;

use super::{
    Backlog, Failure, Generation, InputReceiver, InputSender, QueueLimits, QueueMonitor,
    SessionInput, queue,
};
use std::{
    num::{NonZeroU64, NonZeroUsize},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
        mpsc,
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};
use tokio::sync::watch;

#[derive(Clone, Debug)]
pub struct ProbeConfig {
    pub sources: usize,
    pub messages_per_source: usize,
    pub payload_bytes: usize,
    /// Independent scheduled arrival of each burst, not consumer-paced.
    pub period: Duration,
    pub burst: NonZeroUsize,
    pub queue: QueueLimits,
    pub max_total_queue_bytes: usize,
    pub messages_per_turn: NonZeroUsize,
    pub max_turn_time: Duration,
    pub control_interval: Duration,
    pub max_queue_age: Duration,
    pub idle_after_input: Duration,
    pub startup_timeout: Duration,
    pub placement: Placement,
    pub fault: Option<ProbeFault>,
}

/// Fault injection for the synthetic probe, never a production configuration.
#[derive(Clone, Copy, Debug)]
pub enum ProbeFault {
    ReaderPanic { source: usize, after: usize },
    WriterPanic { after: usize },
    WriterNoDequeue,
    ReaderStartupFailure,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum ExecutionFailure {
    #[error("invalid or over-limit configuration")]
    Configuration,
    #[error("unsupported strict affinity platform")]
    UnsupportedAffinity,
    #[error("affinity setup or readback failed")]
    Affinity,
    #[error("reader and writer select the same physical core")]
    SamePhysicalCore,
    #[error("thread creation failed")]
    ThreadSpawn,
    #[error("reader runtime creation failed")]
    Runtime,
    #[error("reader exited unexpectedly or panicked")]
    ReaderExited,
    #[error("writer exited unexpectedly or panicked")]
    WriterExited,
    #[error("startup deadline elapsed")]
    StartupTimeout,
    #[error("queue failed: {0:?}")]
    Queue(Failure),
}

#[derive(Clone, Copy)]
enum Signal {
    Pending,
    Run(Instant),
    Stop,
}
struct Control {
    stop: AtomicBool,
    running: AtomicBool,
    reader_done: AtomicBool,
    processed: AtomicUsize,
    attempted: AtomicUsize,
    signal: watch::Sender<Signal>,
    failure: Mutex<Option<ExecutionFailure>>,
    reader_cpu_time: Mutex<Option<Duration>>,
}
impl Control {
    fn stop(&self) {
        self.stop.store(true, Ordering::Release);
        self.signal.send_replace(Signal::Stop);
    }
    fn fail(&self, failure: ExecutionFailure) {
        self.failure
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get_or_insert(failure);
        self.stop();
    }
    fn failure(&self) -> Option<ExecutionFailure> {
        *self.failure.lock().unwrap_or_else(|p| p.into_inner())
    }
}

#[derive(Clone, Copy, Debug)]
pub struct Sample {
    pub source: usize,
    pub sequence: usize,
    pub receive_lateness: Duration,
    pub residence: Duration,
}
#[derive(Debug)]
pub struct WriterReport {
    pub reader_cpu_time: Option<Duration>,
    pub writer_cpu_time: Option<Duration>,
    pub failure: Option<ExecutionFailure>,
    pub completed: bool,
    pub samples: Vec<Sample>,
    pub control_checks: usize,
    pub backlog_over_limit: usize,
    pub backlog_unknown: usize,
    pub idle_rounds: usize,
    pub reader_cpu: Option<usize>,
    pub writer_cpu: Option<usize>,
}

/// A caller retains this owner until join succeeds. Timeout never consumes handles.
/// Drop requests cancellation only; use join to confirm reclamation. Known probe
/// threads are cooperative, but an OS scheduling stall cannot be forcibly cancelled.
#[must_use = "request shutdown and join the owned threads"]
pub struct ProbeRun {
    control: Arc<Control>,
    reader: Option<JoinHandle<()>>,
    writer: Option<JoinHandle<WriterReport>>,
}
impl ProbeRun {
    pub fn request_stop(&self) {
        self.control.stop();
    }
    pub fn failure(&self) -> Option<ExecutionFailure> {
        self.control.failure()
    }
    pub fn attempted(&self) -> usize {
        self.control.attempted.load(Ordering::Acquire)
    }
    pub fn processed(&self) -> usize {
        self.control.processed.load(Ordering::Acquire)
    }

    /// Blocking caller-side wait; never call from the reader runtime or writer.
    /// On timeout this owner still holds both handles; caller may retry after stop.
    pub fn join(&mut self, timeout: Duration) -> Result<WriterReport, JoinFailure> {
        let deadline = Instant::now()
            .checked_add(timeout)
            .ok_or(JoinFailure::Timeout)?;
        while !self.reader.as_ref().is_none_or(JoinHandle::is_finished)
            || !self.writer.as_ref().is_none_or(JoinHandle::is_finished)
        {
            if Instant::now() >= deadline {
                return Err(JoinFailure::Timeout);
            }
            thread::sleep(Duration::from_millis(1));
        }
        if self
            .reader
            .take()
            .is_some_and(|reader| reader.join().is_err())
        {
            self.control.fail(ExecutionFailure::ReaderExited);
        }
        let Some(writer) = self.writer.take() else {
            return Err(JoinFailure::AlreadyJoined);
        };
        let mut report = writer
            .join()
            .map_err(|_| JoinFailure::Failed(ExecutionFailure::WriterExited))?;
        report.reader_cpu_time = *self
            .control
            .reader_cpu_time
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        report.failure = self.failure();
        report.completed &= report.failure.is_none();
        Ok(report)
    }
}
impl Drop for ProbeRun {
    fn drop(&mut self) {
        self.control.stop();
        // Explicit join is necessary to prove termination; Drop cannot forcibly
        // terminate or wait without bound for an OS thread. See scope limitations.
    }
}
#[derive(Debug, thiserror::Error)]
pub enum JoinFailure {
    #[error("join deadline elapsed; handles remain owned")]
    Timeout,
    #[error("already joined")]
    AlreadyJoined,
    #[error("execution failed: {0}")]
    Failed(ExecutionFailure),
}

fn validate(c: &ProbeConfig) -> Result<usize, ExecutionFailure> {
    let total = c
        .sources
        .checked_mul(c.messages_per_source)
        .ok_or(ExecutionFailure::Configuration)?;
    let bytes = c
        .sources
        .checked_mul(c.queue.retained_bytes)
        .ok_or(ExecutionFailure::Configuration)?;
    if c.sources == 0
        || c.sources > 64
        || total > 2_000_000
        || c.payload_bytes < 24
        || c.payload_bytes > c.queue.message_bytes
        || bytes > c.max_total_queue_bytes
        || c.period.is_zero()
        || c.control_interval.is_zero()
        || c.max_turn_time.is_zero()
        || c.max_queue_age.is_zero()
        || c.startup_timeout.is_zero()
        || Instant::now().checked_add(c.startup_timeout).is_none()
        || Instant::now().checked_add(c.idle_after_input).is_none()
    {
        return Err(ExecutionFailure::Configuration);
    }
    // Bound scheduled-duration arithmetic before tasks start; no truncation/wrap.
    let bursts = c.messages_per_source.div_ceil(c.burst.get());
    let ticks = u32::try_from(bursts).map_err(|_| ExecutionFailure::Configuration)?;
    let span = c
        .period
        .checked_mul(ticks)
        .ok_or(ExecutionFailure::Configuration)?;
    if span > Duration::from_secs(60) || c.idle_after_input > Duration::from_secs(60) {
        return Err(ExecutionFailure::Configuration);
    }
    Instant::now()
        .checked_add(span)
        .ok_or(ExecutionFailure::Configuration)?;
    c.placement.validate()?;
    Ok(total)
}

/// Owns two threads and one bounded SPSC per synthetic source. Configuration caps
/// are probe resource limits, not supported production capacity claims.
pub fn start_probe(config: ProbeConfig) -> Result<ProbeRun, StartFailure> {
    let deadline = Instant::now()
        .checked_add(config.startup_timeout)
        .ok_or(StartFailure {
            cause: ExecutionFailure::Configuration,
            run: None,
        })?;
    let total = validate(&config).map_err(|cause| StartFailure { cause, run: None })?;
    let mut senders = Vec::with_capacity(config.sources);
    let mut receivers = Vec::with_capacity(config.sources);
    let mut monitors = Vec::with_capacity(config.sources);
    for source in 0..config.sources {
        let generation =
            Generation::new(NonZeroU64::new(source as u64 + 1).ok_or(StartFailure {
                cause: ExecutionFailure::Configuration,
                run: None,
            })?);
        let (tx, rx, monitor) = queue(generation, config.queue).map_err(|_| StartFailure {
            cause: ExecutionFailure::Configuration,
            run: None,
        })?;
        senders.push((generation, tx));
        receivers.push(rx);
        monitors.push(monitor);
    }
    let mut samples = Vec::new();
    samples.try_reserve_exact(total).map_err(|_| StartFailure {
        cause: ExecutionFailure::Configuration,
        run: None,
    })?;
    let (signal, _) = watch::channel(Signal::Pending);
    let control = Arc::new(Control {
        stop: AtomicBool::new(false),
        running: AtomicBool::new(false),
        reader_done: AtomicBool::new(false),
        processed: AtomicUsize::new(0),
        attempted: AtomicUsize::new(0),
        signal,
        failure: Mutex::new(None),
        reader_cpu_time: Mutex::new(None),
    });
    let (ready_tx, ready_rx) = mpsc::sync_channel(2);
    let reader_control = control.clone();
    let reader_config = config.clone();
    let reader_ready = ready_tx.clone();
    if Instant::now() >= deadline {
        return Err(StartFailure {
            cause: ExecutionFailure::StartupTimeout,
            run: None,
        });
    }
    let reader = thread::Builder::new()
        .name("strait-reader-probe".into())
        .spawn(move || {
            let cpu_start = placement::thread_cpu_time();
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                if matches!(reader_config.fault, Some(ProbeFault::ReaderStartupFailure)) {
                    return Err(ExecutionFailure::Runtime);
                }
                let cpu = placement::bind(reader_config.placement, true)?;
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .map_err(|_| ExecutionFailure::Runtime)?;
                let _ = reader_ready.send(());
                runtime.block_on(reader_loop(senders, reader_config, reader_control.clone()));
                Ok::<_, ExecutionFailure>(cpu)
            }));
            *reader_control
                .reader_cpu_time
                .lock()
                .unwrap_or_else(|p| p.into_inner()) =
                cpu_start.and_then(|start| placement::thread_cpu_time()?.checked_sub(start));
            match result {
                Ok(Ok(_)) => {}
                Ok(Err(cause)) => reader_control.fail(cause),
                Err(_) => reader_control.fail(ExecutionFailure::ReaderExited),
            }
        })
        .map_err(|_| StartFailure {
            cause: ExecutionFailure::ThreadSpawn,
            run: None,
        })?;
    let writer_control = control.clone();
    let writer_config = config.clone();
    let writer = thread::Builder::new()
        .name("strait-writer-probe".into())
        .spawn(move || {
            let cpu_start = placement::thread_cpu_time();
            let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let cpu = placement::bind(writer_config.placement, false)?;
                let _ = ready_tx.send(());
                Ok::<_, ExecutionFailure>(writer_loop(
                    receivers,
                    monitors,
                    writer_config,
                    writer_control.clone(),
                    samples,
                    cpu,
                ))
            }));
            let cpu_time =
                cpu_start.and_then(|start| placement::thread_cpu_time()?.checked_sub(start));
            match outcome {
                Ok(Ok(mut report)) => {
                    report.writer_cpu_time = cpu_time;
                    report
                }
                Ok(Err(cause)) => {
                    writer_control.fail(cause);
                    empty_report()
                }
                Err(_) => {
                    writer_control.fail(ExecutionFailure::WriterExited);
                    empty_report()
                }
            }
        });
    let mut run = ProbeRun {
        control,
        reader: Some(reader),
        writer: None,
    };
    match writer {
        Ok(writer) => run.writer = Some(writer),
        Err(_) => {
            run.control.fail(ExecutionFailure::ThreadSpawn);
            return Err(StartFailure {
                cause: ExecutionFailure::ThreadSpawn,
                run: Some(Box::new(run)),
            });
        }
    }
    for _ in 0..2 {
        if ready_rx
            .recv_timeout(deadline.saturating_duration_since(Instant::now()))
            .is_err()
        {
            let cause = run.failure().unwrap_or(ExecutionFailure::StartupTimeout);
            run.control.fail(cause);
            return Err(StartFailure {
                cause,
                run: Some(Box::new(run)),
            });
        }
    }
    run.control.signal.send_replace(Signal::Run(Instant::now()));
    run.control.running.store(true, Ordering::Release);
    Ok(run)
}

pub struct StartFailure {
    pub cause: ExecutionFailure,
    pub run: Option<Box<ProbeRun>>,
}
impl std::fmt::Debug for StartFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StartFailure")
            .field("cause", &self.cause)
            .field("owns_threads", &self.run.is_some())
            .finish()
    }
}
fn empty_report() -> WriterReport {
    WriterReport {
        reader_cpu_time: None,
        writer_cpu_time: None,
        failure: None,
        completed: false,
        samples: Vec::new(),
        control_checks: 0,
        backlog_over_limit: 0,
        backlog_unknown: 0,
        idle_rounds: 0,
        reader_cpu: None,
        writer_cpu: None,
    }
}

async fn reader_loop(
    senders: Vec<(Generation, InputSender)>,
    config: ProbeConfig,
    control: Arc<Control>,
) {
    let mut signal = control.signal.subscribe();
    let origin = loop {
        let current = *signal.borrow_and_update();
        match current {
            Signal::Stop => return,
            Signal::Run(at) => break at,
            Signal::Pending => {
                if signal.changed().await.is_err() {
                    return;
                }
            }
        }
    };
    let mut tasks = tokio::task::JoinSet::new();
    for (source, (generation, mut tx)) in senders.into_iter().enumerate() {
        let c = config.clone();
        let source_control = control.clone();
        tasks.spawn(async move {
            let mut turn_start = Instant::now();
            for sequence in 0..c.messages_per_source {
                if source_control.stop.load(Ordering::Acquire) { return Ok(tx); }
                let tick = u32::try_from(sequence / c.burst.get())
                    .map_err(|_| Failure::CounterExhausted)?;
                let due = origin + c.period * tick;
                if sequence % c.burst.get() == 0 {
                    tokio::time::sleep_until(tokio::time::Instant::from_std(due)).await;
                }
                if matches!(c.fault, Some(ProbeFault::ReaderPanic { source: target, after }) if source == target && sequence == after) {
                    panic!("injected reader fault");
                }
                let received_at = Instant::now();
                let lateness = u64::try_from(received_at.saturating_duration_since(due).as_nanos()).map_err(|_| Failure::InvalidTime)?;
                source_control.attempted.fetch_add(1, Ordering::Relaxed);
                let mut payload = vec![0; c.payload_bytes];
                payload[..8].copy_from_slice(&(source as u64).to_le_bytes());
                payload[8..16].copy_from_slice(&(sequence as u64).to_le_bytes());
                payload[16..24].copy_from_slice(&lateness.to_le_bytes());
                tx.try_push(SessionInput {
                    generation,
                    received_at,
                    payload: payload.into(),
                })
                .map_err(|error| match error {
                    super::QueueError::Retired(cause) => cause,
                    _ => Failure::Transport,
                })?;
                if (sequence + 1) % c.burst.get() == 0
                    || (sequence + 1) % c.messages_per_turn.get() == 0
                    || turn_start.elapsed() >= c.max_turn_time {
                    tokio::task::yield_now().await;
                    turn_start = Instant::now();
                }
            }
            Ok::<_, Failure>(tx)
        });
    }
    let mut retained = Vec::with_capacity(config.sources);
    loop {
        if tasks.is_empty() {
            control.reader_done.store(true, Ordering::Release);
            if matches!(*signal.borrow(), Signal::Stop) {
                break;
            }
            if signal.changed().await.is_err() {
                break;
            }
            continue;
        }
        tokio::select! {
            biased;
            changed = signal.changed() => if changed.is_err() || matches!(*signal.borrow(), Signal::Stop) { break; },
            result = tasks.join_next() => match result {
                Some(Ok(Ok(tx))) => retained.push(tx),
                Some(Ok(Err(cause))) => { control.fail(ExecutionFailure::Queue(cause)); break; },
                Some(Err(_)) => { control.fail(ExecutionFailure::ReaderExited); break; },
                None => {},
            }
        }
    }
    tasks.abort_all();
    while tasks.join_next().await.is_some() {}
    // Producers are dropped only after cancellation/failure is visible to writer.
}

fn increment(counter: &mut usize, control: &Control) {
    if let Some(next) = counter.checked_add(1) {
        *counter = next;
    } else {
        control.fail(ExecutionFailure::Queue(Failure::CounterExhausted));
    }
}

fn writer_loop(
    mut receivers: Vec<InputReceiver>,
    monitors: Vec<QueueMonitor>,
    c: ProbeConfig,
    control: Arc<Control>,
    samples: Vec<Sample>,
    cpu: Option<usize>,
) -> WriterReport {
    let mut report = WriterReport {
        samples,
        writer_cpu: cpu,
        reader_cpu: match c.placement {
            Placement::Unpinned => None,
            Placement::LinuxCores { reader, .. } => Some(reader),
        },
        ..empty_report()
    };
    while !control.running.load(Ordering::Acquire) && !control.stop.load(Ordering::Acquire) {
        std::hint::spin_loop();
    }
    let mut last_check = Instant::now();
    let mut drained_since = None;
    let mut expected = vec![0usize; c.sources];
    let total = c.sources * c.messages_per_source;
    while !control.stop.load(Ordering::Acquire) {
        let mut work = 0;
        for (source, rx) in receivers.iter_mut().enumerate() {
            let turn = Instant::now();
            for _ in 0..c.messages_per_turn.get() {
                if matches!(c.fault, Some(ProbeFault::WriterNoDequeue)) {
                    break;
                }
                if control.stop.load(Ordering::Acquire) || turn.elapsed() >= c.max_turn_time {
                    break;
                }
                if matches!(c.fault, Some(ProbeFault::WriterNoDequeue)) {
                    break;
                }
                match rx.try_pop() {
                    Ok(Some(input)) => {
                        let process_at = Instant::now();
                        let sequence = expected[source];
                        if input.payload.len() != c.payload_bytes
                            || input.payload[..8] != (source as u64).to_le_bytes()
                            || input.payload[8..16] != (sequence as u64).to_le_bytes()
                        {
                            control.fail(ExecutionFailure::Queue(Failure::Transport));
                            break;
                        }
                        let Some(residence) = input.age_at(process_at) else {
                            control.fail(ExecutionFailure::Queue(Failure::InvalidTime));
                            break;
                        };
                        expected[source] += 1;
                        if matches!(c.fault, Some(ProbeFault::WriterPanic { after }) if report.samples.len() == after)
                        {
                            panic!("injected writer fault");
                        }
                        let mut lateness = [0; 8];
                        lateness.copy_from_slice(&input.payload[16..24]);
                        report.samples.push(Sample {
                            source,
                            sequence,
                            receive_lateness: Duration::from_nanos(u64::from_le_bytes(lateness)),
                            residence,
                        });
                        work += 1;
                    }
                    Ok(None) => break,
                    Err(super::QueueError::Retired(cause)) => {
                        if !control.stop.load(Ordering::Acquire) {
                            control.fail(ExecutionFailure::Queue(cause));
                        }
                        break;
                    }
                    Err(_) => {
                        control.fail(ExecutionFailure::WriterExited);
                        break;
                    }
                }
            }
            if last_check.elapsed() >= c.control_interval {
                increment(&mut report.control_checks, &control);
                for monitor in &monitors {
                    match monitor.backlog_at(Instant::now(), c.max_queue_age) {
                        Ok(Backlog::OverLimit) => {
                            increment(&mut report.backlog_over_limit, &control)
                        }
                        Ok(Backlog::Unknown) => increment(&mut report.backlog_unknown, &control),
                        Err(_) if !control.stop.load(Ordering::Acquire) => {
                            control.fail(ExecutionFailure::WriterExited)
                        }
                        _ => {}
                    }
                }
                last_check = Instant::now();
            }
        }
        control
            .processed
            .store(report.samples.len(), Ordering::Release);
        if work == 0 {
            increment(&mut report.idle_rounds, &control);
            std::hint::spin_loop();
        }
        if control.reader_done.load(Ordering::Acquire) && report.samples.len() == total {
            let drained = drained_since.get_or_insert_with(Instant::now);
            if drained.elapsed() >= c.idle_after_input {
                report.completed = true;
                control.stop();
            }
        }
    }
    report
}

#[cfg(test)]
mod tests {
    use super::*;
    fn config() -> ProbeConfig {
        ProbeConfig {
            sources: 2,
            messages_per_source: 32,
            payload_bytes: 32,
            period: Duration::from_millis(1),
            burst: NonZeroUsize::new(4).unwrap(),
            queue: QueueLimits {
                messages: 128,
                retained_bytes: 4096,
                message_bytes: 32,
            },
            max_total_queue_bytes: 8192,
            messages_per_turn: NonZeroUsize::new(8).unwrap(),
            max_turn_time: Duration::from_micros(100),
            control_interval: Duration::from_micros(100),
            max_queue_age: Duration::from_millis(10),
            idle_after_input: Duration::from_millis(5),
            startup_timeout: Duration::from_secs(2),
            placement: Placement::Unpinned,
            fault: None,
        }
    }
    #[test]
    fn paired_threads_deliver_fifo_and_check_controls_when_idle() {
        let mut run = start_probe(config()).unwrap();
        let report = run.join(Duration::from_secs(3)).unwrap();
        assert!(report.completed);
        assert_eq!(report.failure, None);
        assert_eq!(report.samples.len(), 64);
        assert_eq!(run.attempted(), 64);
        assert!(report.control_checks > 0);
        assert!(report.idle_rounds > 0);
        assert!(report.reader_cpu.is_none() && report.writer_cpu.is_none());
    }
    #[test]
    fn idle_stop_is_bounded_and_join_timeout_keeps_handles() {
        let mut c = config();
        c.messages_per_source = 0;
        c.idle_after_input = Duration::from_secs(1);
        let mut run = start_probe(c).unwrap();
        assert!(matches!(
            run.join(Duration::ZERO),
            Err(JoinFailure::Timeout)
        ));
        assert!(run.reader.is_some() && run.writer.is_some());
        run.request_stop();
        let report = run.join(Duration::from_secs(2)).unwrap();
        assert!(!report.completed);
        assert_eq!(report.failure, None);
        assert!(matches!(
            run.join(Duration::ZERO),
            Err(JoinFailure::AlreadyJoined)
        ));
    }
    #[test]
    fn reader_and_writer_panics_stop_the_pair() {
        for fault in [
            ProbeFault::ReaderPanic {
                source: 0,
                after: 0,
            },
            ProbeFault::WriterPanic { after: 0 },
        ] {
            let mut c = config();
            c.fault = Some(fault);
            let mut run = start_probe(c).unwrap();
            let report = run.join(Duration::from_secs(2)).unwrap();
            assert!(report.failure.is_some());
            assert!(!report.completed);
        }
    }
    #[test]
    fn full_queue_fails_and_stops_without_control_capacity() {
        let mut c = config();
        c.queue.messages = 1;
        c.messages_per_turn = NonZeroUsize::new(1).unwrap();
        c.fault = Some(ProbeFault::WriterNoDequeue);
        c.messages_per_source = 10000;
        c.burst = NonZeroUsize::new(10000).unwrap();
        let mut run = start_probe(c).unwrap();
        let report = run.join(Duration::from_secs(2)).unwrap();
        assert!(report.failure.is_some());
        assert!(!report.completed);
    }
    #[test]
    fn startup_failure_retains_ownership_for_cleanup() {
        let mut c = config();
        c.fault = Some(ProbeFault::ReaderStartupFailure);
        let mut error = start_probe(c).err().unwrap();
        assert_eq!(error.cause, ExecutionFailure::Runtime);
        let mut run = error.run.take().unwrap();
        let report = run.join(Duration::from_secs(2)).unwrap();
        assert!(!report.completed);
        assert_eq!(report.failure, Some(ExecutionFailure::Runtime));
    }

    #[test]
    fn invalid_configuration_never_starts_threads() {
        let mut c = config();
        c.sources = 0;
        let error = start_probe(c).err().unwrap();
        assert_eq!(error.cause, ExecutionFailure::Configuration);
        assert!(error.run.is_none());
    }
    #[cfg(not(target_os = "linux"))]
    #[test]
    fn strict_affinity_is_never_silently_ignored() {
        let mut c = config();
        c.placement = Placement::LinuxCores {
            reader: 0,
            writer: 1,
        };
        let error = start_probe(c).err().unwrap();
        assert_eq!(error.cause, ExecutionFailure::UnsupportedAffinity);
        assert!(error.run.is_none());
    }
}
