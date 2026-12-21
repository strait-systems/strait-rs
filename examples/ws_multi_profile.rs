//! Bounded local multi-connection load experiment; no TLS/book/capacity claim.
#[path = "support/pair_allocations.rs"]
mod allocations;
use futures_util::{SinkExt, StreamExt};
use serde::Serialize;
use std::{
    num::{NonZeroU64, NonZeroUsize},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};
use strait::connector::session::{
    Generation, QueueLimits,
    execution::Placement,
    transport::{ApplicationKind, Config, Outputs, ReaderThread, Session},
};
use tokio::sync::watch;
use tokio_tungstenite::{
    accept_async_with_config,
    tungstenite::{Message, client::IntoClientRequest, protocol::WebSocketConfig},
};

type ProbeResult<T> = Result<T, String>;
#[derive(Clone, Debug, Serialize)]
struct Settings {
    scenario: String,
    layout: String,
    writers: usize,
    duration_ms: usize,
    payload_bytes: usize,
    reader_turn: usize,
    reader_turn_us: u64,
    writer_work_ns: u64,
    hot_burst: usize,
}
#[derive(Clone, Copy)]
struct Plan {
    id: usize,
    count: usize,
    burst: usize,
}
impl Plan {
    fn due(self, sequence: usize) -> Duration {
        Duration::from_millis((sequence / self.burst) as u64)
    }
}
impl Settings {
    fn parse(args: &[String]) -> ProbeResult<Self> {
        if args.len() > 9 {
            return Err("too many arguments".into());
        }
        let number = |n: usize, default: usize| -> ProbeResult<usize> {
            args.get(n).map_or(Ok(default), |s| {
                s.parse().map_err(|_| "invalid integer".into())
            })
        };
        let result = Self {
            scenario: args.first().cloned().unwrap_or("mixed".into()),
            layout: args.get(1).cloned().unwrap_or("shared".into()),
            writers: number(2, 1)?,
            duration_ms: number(3, 500)?,
            payload_bytes: number(4, 100)?,
            reader_turn: number(5, 32)?,
            reader_turn_us: number(6, 50)? as u64,
            writer_work_ns: number(7, 0)? as u64,
            hot_burst: number(8, 32)?,
        };
        if !["hot", "mixed", "burst"].contains(&result.scenario.as_str())
            || !["shared", "dedicated"].contains(&result.layout.as_str())
            || !(1..=10000).contains(&result.duration_ms)
            || !(16..=8192).contains(&result.payload_bytes)
            || !(1..=512).contains(&result.reader_turn)
            || !(1..=1000).contains(&result.reader_turn_us)
            || result.writer_work_ns > 1_000_000
            || !(1..=512).contains(&result.hot_burst)
        {
            return Err("settings outside bounded probe range".into());
        }
        let plans = result.plans();
        if result.writers == 0
            || result.writers > plans.len()
            || plans.iter().map(|p| p.count).sum::<usize>() > 2_000_000
        {
            return Err("writer count or sample budget exceeded".into());
        }
        Ok(result)
    }
    fn plans(&self) -> Vec<Plan> {
        let connections = if self.scenario == "hot" { 1 } else { 4 };
        (0..connections)
            .map(|id| {
                let burst = if self.scenario == "mixed" && id > 0 {
                    1
                } else {
                    self.hot_burst
                };
                Plan {
                    id,
                    burst,
                    count: self.duration_ms * burst,
                }
            })
            .collect()
    }
}

#[derive(Debug, Default, Serialize)]
struct Distribution {
    samples: usize,
    p50_us: f64,
    p99_us: f64,
    p999_us: f64,
    max_us: f64,
}
fn distribution(mut values: Vec<u64>) -> Distribution {
    if values.is_empty() {
        return Distribution::default();
    }
    values.sort_unstable();
    let p = |n: usize| values[(values.len() * n).div_ceil(1000).saturating_sub(1)] as f64 / 1000.0;
    Distribution {
        samples: values.len(),
        p50_us: p(500),
        p99_us: p(990),
        p999_us: p(999),
        max_us: *values.last().unwrap() as f64 / 1000.0,
    }
}
fn ns(duration: Duration) -> ProbeResult<u64> {
    u64::try_from(duration.as_nanos()).map_err(|_| "duration overflow".into())
}

#[derive(Default, Serialize)]
struct SourceResult {
    id: usize,
    planned: usize,
    attempted: usize,
    sent: usize,
    last_send_offset_ns: Option<u64>,
    send_lateness: Distribution,
    ping_rtt: Distribution,
    error: Option<String>,
}
#[derive(Default, Serialize)]
struct ConnectionResult {
    id: usize,
    expected: usize,
    processed: usize,
    last_dequeue_offset_ns: Option<u64>,
    queue: Distribution,
    schedule_to_receive: Distribution,
    schedule_to_dequeue: Distribution,
    sampled_peak_messages: usize,
    sampled_peak_bytes: usize,
    unknown_samples: usize,
    error: Option<String>,
}
#[derive(Serialize)]
struct Summary {
    settings: Settings,
    success: bool,
    cleanup_complete: bool,
    elapsed_ms: u128,
    load_elapsed_ms: Option<u128>,
    reader_reports: Vec<String>,
    sources: Vec<SourceResult>,
    connections: Vec<ConnectionResult>,
    error: Option<String>,
}

async fn source(
    listener: std::net::TcpListener,
    plan: Plan,
    size: usize,
    mut origin: watch::Receiver<Option<Instant>>,
    ready: Arc<AtomicUsize>,
    mut stop: watch::Receiver<bool>,
) -> SourceResult {
    let mut result = SourceResult {
        id: plan.id,
        planned: plan.count,
        ..Default::default()
    };
    let mut lateness = Vec::with_capacity(plan.count);
    let mut pings = Vec::with_capacity(1001);
    let work = async {
        let listener = tokio::net::TcpListener::from_std(listener).map_err(|e| e.to_string())?;
        let (stream, _) = listener.accept().await.map_err(|e| e.to_string())?;
        stream.set_nodelay(true).map_err(|e| e.to_string())?;
        let mut socket = accept_async_with_config(
            stream,
            Some(
                WebSocketConfig::default()
                    .read_buffer_size(4096)
                    .write_buffer_size(128 * 1024)
                    .max_write_buffer_size(512 * 1024)
                    .max_frame_size(Some(128))
                    .max_message_size(Some(128)),
            ),
        )
        .await
        .map_err(|e| e.to_string())?;
        ready.fetch_add(1, Ordering::Release);
        let start = loop {
            if let Some(start) = *origin.borrow_and_update() {
                break start;
            }
            origin.changed().await.map_err(|_| "origin owner lost")?;
        };
        let mut sequence = 0usize;
        let mut pending_ping: Option<Instant> = None;
        let mut next_ping = start;
        let mut turn = 0;
        loop {
            // This is a full-loop RTT, including source scheduling/write delay.
            let next_due = start + plan.due(sequence.min(plan.count));
            tokio::select! {
                biased;
                incoming = socket.next() => match incoming {
                    Some(Ok(Message::Pong(bytes))) if bytes.as_ref() == b"probe" => {
                        let sent = pending_ping.take().ok_or("unsolicited pong")?;
                        if pings.len() == 1001 { return Err("Ping sample budget".into()); }
                        pings.push(ns(sent.elapsed())?);
                    },
                    Some(Ok(Message::Close(_))) => { let _ = socket.flush().await; break; },
                    Some(Ok(_)) => return Err("unexpected source input".into()),
                    Some(Err(e)) => return Err(e.to_string()),
                    None => return Err("source EOF before close".into()),
                },
                _ = tokio::time::sleep_until(tokio::time::Instant::from_std(next_due)), if sequence < plan.count => {
                    if pending_ping.is_none() && Instant::now() >= next_ping {
                        pending_ping = Some(Instant::now());
                        socket.send(Message::Ping(b"probe".as_slice().into())).await.map_err(|e| e.to_string())?;
                        next_ping = Instant::now() + Duration::from_millis(20);
                    }
                    // Feed at most 32 messages from this already-due burst, then
                    // flush once. Never wait for future arrivals to form a batch.
                    let end = (sequence + 32).min((sequence/plan.burst + 1)*plan.burst).min(plan.count);
                    let before = sequence;
                    while sequence < end {
                        let at = Instant::now();
                        result.attempted += 1;
                        lateness.push(ns(at.saturating_duration_since(next_due))?);
                        let mut payload = vec![7; size];
                        payload[..8].copy_from_slice(&(plan.id as u64).to_le_bytes());
                        payload[8..16].copy_from_slice(&(sequence as u64).to_le_bytes());
                        socket.feed(Message::Binary(payload.into())).await.map_err(|e| e.to_string())?;
                        sequence += 1;
                    }
                    socket.flush().await.map_err(|e| e.to_string())?;
                    result.sent += sequence - before;
                    result.last_send_offset_ns = Some(ns(start.elapsed())?);
                },
            }
            // Bound source turns too; a busy test generator must not monopolize its runtime.
            turn += 1;
            if turn == 32 {
                tokio::task::yield_now().await;
                turn = 0;
            }
            if sequence == plan.count && pending_ping.is_none() {
                // One terminal marker per source; no more Ping is sent after data ends.
                ready.fetch_add(1, Ordering::Release);
                // Wait for client shutdown without incrementing the marker again.
                match socket.next().await {
                    Some(Ok(Message::Close(_))) => {
                        let _ = socket.flush().await;
                    }
                    Some(Err(error)) => return Err(error.to_string()),
                    None => return Err("source EOF before close".into()),
                    _ => return Err("unexpected terminal source input".into()),
                }
                break;
            }
        }
        if result.sent != plan.count {
            return Err("source closed before all planned data".into());
        }
        Ok::<_, String>(())
    };
    result.error = tokio::select! {
        biased;
        _ = stopped(&mut stop) => Some("source cancelled".into()),
        result = tokio::time::timeout(Duration::from_secs(20), work) => match result {
            Ok(result) => result.err(), Err(_) => Some("source deadline".into()),
        },
    };
    result.send_lateness = distribution(lateness);
    result.ping_rtt = distribution(pings);
    result
}

async fn stopped(stop: &mut watch::Receiver<bool>) {
    loop {
        if *stop.borrow_and_update() {
            return;
        }
        if stop.changed().await.is_err() {
            return;
        }
    }
}

fn writer(
    mut inputs: Vec<(Plan, Outputs)>,
    origin: Instant,
    size: usize,
    work_ns: u64,
    stop: Arc<AtomicBool>,
    done: Arc<AtomicUsize>,
) -> Vec<ConnectionResult> {
    struct Samples {
        queue: Vec<u64>,
        receive: Vec<u64>,
        total: Vec<u64>,
    }
    let mut samples: Vec<_> = inputs
        .iter()
        .map(|(p, _)| Samples {
            queue: Vec::with_capacity(p.count),
            receive: Vec::with_capacity(p.count),
            total: Vec::with_capacity(p.count),
        })
        .collect();
    let mut results: Vec<_> = inputs
        .iter()
        .map(|(p, _)| ConnectionResult {
            id: p.id,
            expected: p.count,
            ..Default::default()
        })
        .collect();
    let deadline = Instant::now() + Duration::from_secs(15);
    let mut last_sample = Instant::now();
    let mut first = 0usize;
    while !stop.load(Ordering::Acquire)
        && results
            .iter()
            .any(|r| r.processed < r.expected && r.error.is_none())
    {
        if Instant::now() >= deadline {
            break;
        }
        for offset in 0..inputs.len() {
            let i = (first + offset) % inputs.len();
            if results[i].error.is_some() || results[i].processed == results[i].expected {
                continue;
            }
            let (plan, output) = &mut inputs[i];
            let turn = Instant::now();
            for _ in 0..32 {
                if turn.elapsed() >= Duration::from_micros(50) {
                    break;
                }
                match output.input.try_pop() {
                    Ok(Some(input)) => {
                        let at = Instant::now();
                        let sequence = results[i].processed;
                        if input.payload.len() != size
                            || input.payload[..8] != (plan.id as u64).to_le_bytes()
                            || input.payload[8..16] != (sequence as u64).to_le_bytes()
                        {
                            results[i].error = Some("FIFO/content mismatch".into());
                            break;
                        }
                        let due = origin + plan.due(sequence);
                        let values = input.age_at(at).and_then(|queue| {
                            Some((
                                ns(queue).ok()?,
                                ns(input.received_at.checked_duration_since(due)?).ok()?,
                                ns(at.checked_duration_since(due)?).ok()?,
                            ))
                        });
                        let Some((queue, receive, total)) = values else {
                            results[i].error = Some("invalid time".into());
                            break;
                        };
                        samples[i].queue.push(queue);
                        samples[i].receive.push(receive);
                        samples[i].total.push(total);
                        results[i].processed += 1;
                        let Ok(offset) = ns(at.saturating_duration_since(origin)) else {
                            results[i].error = Some("offset overflow".into());
                            break;
                        };
                        results[i].last_dequeue_offset_ns = Some(offset);
                        if work_ns != 0 {
                            let start = Instant::now();
                            while start.elapsed().as_nanos() < u128::from(work_ns) {
                                std::hint::spin_loop();
                            }
                        }
                        if results[i].processed == results[i].expected {
                            break;
                        }
                    }
                    Ok(None) => break,
                    Err(error) => {
                        results[i].error = Some(error.to_string());
                        break;
                    }
                }
            }
        }
        first = (first + 1) % inputs.len();
        if last_sample.elapsed() >= Duration::from_millis(1) {
            for (i, (_, output)) in inputs.iter().enumerate() {
                match output.monitor.snapshot(Instant::now()) {
                    Ok(Some(snapshot)) => {
                        results[i].sampled_peak_messages =
                            results[i].sampled_peak_messages.max(snapshot.messages);
                        results[i].sampled_peak_bytes =
                            results[i].sampled_peak_bytes.max(snapshot.retained_bytes);
                    }
                    Ok(None) => results[i].unknown_samples += 1,
                    Err(_) => {} // Terminal cause is captured by dequeue/session reports.
                }
            }
            last_sample = Instant::now();
        }
        std::hint::spin_loop();
    }
    done.fetch_add(1, Ordering::Release);
    // Keep receivers alive until the reader has fenced and joined. Sorting is
    // deferred too, so completed writers do not perturb ongoing measurements.
    while !stop.load(Ordering::Acquire) && Instant::now() < deadline {
        std::hint::spin_loop();
    }
    for (r, s) in results.iter_mut().zip(samples) {
        if r.processed != r.expected && r.error.is_none() {
            r.error = Some("writer cancelled/deadline".into());
        }
        r.queue = distribution(s.queue);
        r.schedule_to_receive = distribution(s.receive);
        r.schedule_to_dequeue = distribution(s.total);
    }
    results
}

#[derive(Default)]
struct Handles {
    readers: Vec<ReaderThread>,
    writers: Vec<JoinHandle<Vec<ConnectionResult>>>,
    server: Option<JoinHandle<Vec<SourceResult>>>,
    server_stop: Option<watch::Sender<bool>>,
    writer_stop: Arc<AtomicBool>,
    writer_done: Arc<AtomicUsize>,
}
impl Handles {
    fn stop(&self) {
        for reader in &self.readers {
            reader.request_stop();
        }
        self.writer_stop.store(true, Ordering::Release);
    }
    fn finish(&mut self, summary: &mut Summary) {
        for reader in &self.readers {
            reader.request_stop();
        }
        for reader in &mut self.readers {
            match reader.join(Duration::from_secs(3)) {
                Ok(reports) => {
                    for report in reports {
                        summary.reader_reports.push(match report {
                            Ok(r) => format!(
                                "{:?}:admitted={}:pings={}:close={}",
                                r.failure, r.admitted, r.pings, r.close_completed
                            ),
                            Err(e) => format!("child:{e:?}"),
                        });
                    }
                }
                Err(e) => {
                    summary.cleanup_complete = false;
                    summary.error.get_or_insert(e.to_string());
                }
            }
        }
        self.writer_stop.store(true, Ordering::Release);
        // Readers close first, allowing servers to acknowledge close and return results.
        let deadline = Instant::now() + Duration::from_secs(3);
        while self.server.as_ref().is_some_and(|s| !s.is_finished()) && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(1));
        }
        if self.server.as_ref().is_some_and(|s| !s.is_finished())
            && let Some(stop) = &self.server_stop
        {
            stop.send_replace(true);
        }
        for handle in self.writers.drain(..) {
            match handle.join() {
                Ok(mut r) => summary.connections.append(&mut r),
                Err(_) => {
                    summary.error.get_or_insert("writer panic".into());
                }
            }
        }
        if let Some(handle) = self.server.take() {
            match handle.join() {
                Ok(r) => summary.sources = r,
                Err(_) => {
                    summary.error.get_or_insert("server panic".into());
                }
            }
        }
    }
}
impl Drop for Handles {
    fn drop(&mut self) {
        self.stop();
        if let Some(stop) = &self.server_stop {
            stop.send_replace(true);
        }
    }
}

fn run(settings: Settings) -> Summary {
    let start = Instant::now();
    let mut summary = Summary {
        settings: settings.clone(),
        success: false,
        cleanup_complete: true,
        elapsed_ms: 0,
        load_elapsed_ms: None,
        reader_reports: Vec::new(),
        sources: Vec::new(),
        connections: Vec::new(),
        error: None,
    };
    let mut handles = Handles::default();
    let plans = settings.plans();
    let count = plans.len();
    let ready = Arc::new(AtomicUsize::new(0));
    let work = (|| -> ProbeResult<()> {
        let mut listeners = Vec::with_capacity(count);
        let mut sessions = Vec::with_capacity(count);
        let mut outputs = Vec::with_capacity(count);
        for plan in &plans {
            let listener = std::net::TcpListener::bind("127.0.0.1:0").map_err(|e| e.to_string())?;
            listener.set_nonblocking(true).map_err(|e| e.to_string())?;
            let request = format!(
                "ws://127.0.0.1:{}/",
                listener.local_addr().map_err(|e| e.to_string())?.port()
            )
            .into_client_request()
            .map_err(|e| e.to_string())?;
            let config = Config {
                queue: QueueLimits {
                    messages: 2048,
                    retained_bytes: 2048 * settings.payload_bytes,
                    message_bytes: settings.payload_bytes,
                },
                read_buffer_bytes: 16384,
                max_frame_bytes: settings.payload_bytes,
                max_message_bytes: settings.payload_bytes,
                max_write_bytes: 4096,
                dial_timeout: Duration::from_secs(3),
                idle_timeout: Duration::from_secs(3),
                control_timeout: Duration::from_secs(1),
                close_timeout: Duration::from_millis(200),
                check_interval: Duration::from_millis(1),
                max_queue_age: Duration::from_secs(1),
                messages_per_turn: NonZeroUsize::new(settings.reader_turn).unwrap(),
                max_turn_time: Duration::from_micros(settings.reader_turn_us),
                application: ApplicationKind::Binary,
            };
            let (session, output) = Session::new(
                request,
                Generation::new(NonZeroU64::new(plan.id as u64 + 1).unwrap()),
                config,
            )
            .map_err(|e| e.to_string())?;
            sessions.push(session);
            outputs.push((*plan, output));
            listeners.push(listener);
        }
        let (origin_tx, origin_rx) = watch::channel(None);
        let (stop_tx, stop_rx) = watch::channel(false);
        handles.server_stop = Some(stop_tx);
        let server_ready = ready.clone();
        let server_plans = plans.clone();
        let size = settings.payload_bytes;
        handles.server = Some(
            thread::Builder::new()
                .name("multi-source".into())
                .spawn(move || {
                    let runtime = tokio::runtime::Builder::new_current_thread()
                        .enable_all()
                        .build()
                        .expect("source runtime");
                    runtime.block_on(async move {
                        let mut tasks = tokio::task::JoinSet::new();
                        for (listener, plan) in listeners.into_iter().zip(server_plans) {
                            tasks.spawn(source(
                                listener,
                                plan,
                                size,
                                origin_rx.clone(),
                                server_ready.clone(),
                                stop_rx.clone(),
                            ));
                        }
                        let mut reports = Vec::with_capacity(count);
                        while let Some(report) = tasks.join_next().await {
                            if let Ok(report) = report {
                                reports.push(report);
                            }
                        }
                        reports
                    })
                })
                .map_err(|e| e.to_string())?,
        );
        if settings.layout == "shared" {
            handles.readers.push(
                ReaderThread::start(sessions, count, count * 2048 * size, Placement::Unpinned)
                    .map_err(|e| e.to_string())?,
            );
        } else {
            for session in sessions {
                handles.readers.push(
                    ReaderThread::start(vec![session], 1, 2048 * size, Placement::Unpinned)
                        .map_err(|e| e.to_string())?,
                );
            }
        }
        let setup_deadline = Instant::now() + Duration::from_secs(4);
        while ready.load(Ordering::Acquire) != count {
            if Instant::now() >= setup_deadline {
                return Err("setup barrier deadline".into());
            }
            if outputs.iter().any(|(_, o)| o.monitor.failure().is_some()) {
                return Err("session failed during setup".into());
            }
            thread::sleep(Duration::from_millis(1));
        }
        let origin = Instant::now() + Duration::from_millis(20);
        let mut groups: Vec<Vec<_>> = (0..settings.writers).map(|_| Vec::new()).collect();
        for (i, output) in outputs.into_iter().enumerate() {
            groups[i % settings.writers].push(output);
        }
        for group in groups {
            let stop = handles.writer_stop.clone();
            let done = handles.writer_done.clone();
            let work_ns = settings.writer_work_ns;
            handles.writers.push(
                thread::Builder::new()
                    .name("multi-writer".into())
                    .spawn(move || writer(group, origin, size, work_ns, stop, done))
                    .map_err(|e| e.to_string())?,
            );
        }
        origin_tx.send_replace(Some(origin));
        let deadline =
            origin + Duration::from_millis(settings.duration_ms as u64) + Duration::from_secs(4);
        while ready.load(Ordering::Acquire) != count * 2
            || handles.writer_done.load(Ordering::Acquire) != settings.writers
        {
            if Instant::now() >= deadline {
                return Err("load/completion deadline (partial counts retained)".into());
            }
            if handles.server.as_ref().is_some_and(|s| s.is_finished()) {
                return Err("source exited before completion barrier".into());
            }
            thread::sleep(Duration::from_millis(1));
        }
        summary.load_elapsed_ms = Some(origin.elapsed().as_millis());
        Ok(())
    })();
    summary.error = work.err();
    handles.finish(&mut summary);
    summary.connections.sort_by_key(|r| r.id);
    summary.sources.sort_by_key(|r| r.id);
    summary.success = summary.error.is_none()
        && summary.cleanup_complete
        && summary.sources.len() == count
        && summary.connections.len() == count
        && summary
            .sources
            .iter()
            .all(|r| r.error.is_none() && r.sent == r.planned)
        && summary
            .connections
            .iter()
            .all(|r| r.error.is_none() && r.processed == r.expected)
        && summary
            .reader_reports
            .iter()
            .all(|r| r.starts_with("Cancelled:"));
    summary.elapsed_ms = start.elapsed().as_millis();
    summary
}

fn main() -> Result<(), String> {
    let settings = Settings::parse(&std::env::args().skip(1).collect::<Vec<_>>())?;
    let instrumented = std::env::var_os("STRAIT_PROFILE_ALLOCATIONS").is_some();
    if instrumented {
        allocations::start();
    }
    let start = Instant::now();
    let summary = run(settings);
    if instrumented {
        allocations::report(
            "multi_all_threads_setup_load_cleanup",
            summary.connections.iter().map(|r| r.processed as u64).sum(),
            start.elapsed(),
        );
    }
    println!(
        "{}",
        serde_json::to_string(&summary).map_err(|e| e.to_string())?
    );
    if summary.success {
        Ok(())
    } else {
        Err("probe failed; partial counts and failures are in JSON".into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mixed_layouts_join_all_sources_and_preserve_each_fifo() {
        for (layout, writers) in [
            ("shared", 1),
            ("dedicated", 1),
            ("shared", 4),
            ("dedicated", 4),
        ] {
            let args = [
                "mixed",
                layout,
                &writers.to_string(),
                "20",
                "100",
                "8",
                "10",
            ]
            .into_iter()
            .map(str::to_owned)
            .collect::<Vec<_>>();
            let summary = run(Settings::parse(&args).unwrap());
            assert!(
                summary.success,
                "{}",
                serde_json::to_string(&summary).unwrap()
            );
            assert!(summary.cleanup_complete);
            assert_eq!(summary.connections[0].processed, 640);
            assert!(summary.connections[1..].iter().all(|c| c.processed == 20));
            assert!(summary.sources.iter().all(|s| s.ping_rtt.samples > 0));
        }
    }

    #[test]
    fn overloaded_writer_is_failure_with_partial_delivery_evidence() {
        let args = ["hot", "shared", "1", "100", "4096", "32", "50", "1000000"]
            .into_iter()
            .map(str::to_owned)
            .collect::<Vec<_>>();
        let summary = run(Settings::parse(&args).unwrap());
        assert!(!summary.success);
        assert!(summary.cleanup_complete);
        assert_eq!(summary.connections.len(), 1);
        assert!(summary.connections[0].processed < 3200);
        assert!(!summary.reader_reports.is_empty());
        assert_eq!(summary.sources.len(), 1); // Cancellation retains source counters too.
    }
}
