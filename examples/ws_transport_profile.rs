//! Local TCP receive→SPSC probe. No exchange/TLS/book/publication performance claim.
#[path = "support/pair_allocations.rs"]
mod allocations;
use futures_util::{SinkExt, StreamExt};
use std::{
    hint::black_box,
    num::{NonZeroU64, NonZeroUsize},
    time::{Duration, Instant},
};
use strait::connector::session::{
    Failure, Generation, QueueLimits,
    execution::Placement,
    transport::{ApplicationKind, Config, ReaderThread, Session},
};
use tokio_tungstenite::{
    accept_async,
    tungstenite::{Message, client::IntoClientRequest},
};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let count: usize = std::env::args().nth(1).map_or(Ok(10000), |s| s.parse())?;
    let size: usize = std::env::args().nth(2).map_or(Ok(100), |s| s.parse())?;
    if !(1..=1_000_000).contains(&count) || !(8..=8192).contains(&size) {
        return Err("invalid count/size".into());
    }
    let instrumented = std::env::var_os("STRAIT_PROFILE_ALLOCATIONS").is_some();
    let mut samples = Vec::with_capacity(count);
    if instrumented {
        allocations::start();
    }
    let start = Instant::now();
    let listener = std::net::TcpListener::bind("127.0.0.1:0")?;
    listener.set_nonblocking(true)?;
    let port = listener.local_addr()?.port();
    let server = std::thread::spawn(move || -> Result<(), String> {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|e| e.to_string())?;
        runtime.block_on(async move {
            let listener =
                tokio::net::TcpListener::from_std(listener).map_err(|e| e.to_string())?;
            let (stream, _) = listener.accept().await.map_err(|e| e.to_string())?;
            stream.set_nodelay(true).map_err(|e| e.to_string())?;
            let mut ws = accept_async(stream).await.map_err(|e| e.to_string())?;
            let origin = tokio::time::Instant::now();
            for n in 0..count {
                if n % 32 == 0 {
                    tokio::time::sleep_until(origin + Duration::from_millis((n / 32) as u64)).await;
                }
                let mut bytes = vec![7; size];
                bytes[..8].copy_from_slice(&(n as u64).to_le_bytes());
                ws.send(Message::Binary(bytes.into()))
                    .await
                    .map_err(|e| e.to_string())?;
            }
            while let Some(message) = ws.next().await {
                if matches!(message, Ok(Message::Close(_))) {
                    let _ = ws.flush().await;
                    break;
                }
                message.map_err(|e| e.to_string())?;
            }
            Ok(())
        })
    });
    let config = Config {
        queue: QueueLimits {
            messages: 4096,
            retained_bytes: 4096 * size,
            message_bytes: size,
        },
        read_buffer_bytes: 16384,
        max_frame_bytes: size,
        max_message_bytes: size,
        max_write_bytes: 4096,
        dial_timeout: Duration::from_secs(3),
        idle_timeout: Duration::from_secs(3),
        control_timeout: Duration::from_secs(1),
        close_timeout: Duration::from_millis(200),
        check_interval: Duration::from_millis(1),
        max_queue_age: Duration::from_secs(1),
        messages_per_turn: NonZeroUsize::new(32).unwrap(),
        max_turn_time: Duration::from_micros(50),
        application: ApplicationKind::Binary,
    };
    let (session, mut outputs) = Session::new(
        format!("ws://127.0.0.1:{port}/").into_client_request()?,
        Generation::new(NonZeroU64::new(1).unwrap()),
        config,
    )?;
    let mut reader = ReaderThread::start(vec![session], 1, 4096 * size, Placement::Unpinned)?;
    let deadline = start + Duration::from_secs(40);
    let outcome = (|| -> Result<(), Box<dyn std::error::Error>> {
        while samples.len() < count {
            if Instant::now() > deadline {
                return Err("probe deadline".into());
            }
            match outputs.input.try_pop()? {
                Some(input) => {
                    let at = Instant::now();
                    if input.payload.len() != size
                        || input.payload[..8] != (samples.len() as u64).to_le_bytes()
                    {
                        return Err("delivery mismatch".into());
                    }
                    samples.push(
                        at.checked_duration_since(input.received_at)
                            .ok_or("clock")?,
                    );
                    black_box(input);
                }
                None => std::hint::spin_loop(),
            }
        }
        Ok(())
    })();
    reader.request_stop();
    let reports = reader.join(Duration::from_secs(4))?;
    server
        .join()
        .map_err(|_| "server panic")?
        .map_err(std::io::Error::other)?;
    let elapsed = start.elapsed();
    if instrumented {
        allocations::report(
            "tcp_all_threads_including_setup_cleanup",
            samples.len() as u64,
            elapsed,
        );
    }
    outcome?;
    let report = reports
        .into_iter()
        .next()
        .ok_or("missing report")?
        .map_err(|cause| format!("reader task failed: {cause:?}"))?;
    if report.failure != Failure::Cancelled || report.admitted != count as u64 {
        return Err("delivery failed".into());
    }
    samples.sort_unstable();
    let p = |n: usize| samples[((samples.len() * n).div_ceil(1000) - 1).min(samples.len() - 1)];
    println!(
        "offered={count} admitted={} processed={} size={size} elapsed_ms={} instrumented={instrumented} placement=unpinned tls=false queue_p50_us={:.3} queue_p99_us={:.3} queue_p999_us={:.3} max_us={:.3}",
        report.admitted,
        samples.len(),
        elapsed.as_millis(),
        p(500).as_secs_f64() * 1e6,
        p(990).as_secs_f64() * 1e6,
        p(999).as_secs_f64() * 1e6,
        samples.last().unwrap().as_secs_f64() * 1e6
    );
    Ok(())
}
