#[allow(dead_code)]
#[path = "../examples/support/spot_bootstrap_fixture.rs"]
mod bootstrap_fixture;
#[path = "../examples/support/spot_writer_fixture.rs"]
mod fixture;
#[path = "../examples/support/spot_supervisor_fixture.rs"]
mod supervisor_fixture;
use std::{
    sync::Arc,
    time::{Duration, Instant},
};
use strait::connector::binance::spot::{
    bootstrap::{Admission, Requests},
    retry,
    snapshot_session::Budget,
    supervisor::{BuildError, Cause, Phase, Supervisor},
};
#[tokio::test]
async fn reconnect_joins_old_epoch_and_resets_only_after_progress() {
    for large in [false, true] {
        let stats = supervisor_fixture::run(large, false).await;
        assert_eq!(
            (
                stats.attempts,
                stats.factory_calls,
                stats.generation,
                stats.cycle,
                stats.requests,
                stats.received
            ),
            (2, 2, 8, 43, 2, 64)
        );
        assert!(stats.reset);
        assert_eq!(stats.cause, Cause::Cancelled);
        assert!(!stats.elapsed.is_zero());
    }
}
#[tokio::test]
async fn authentication_is_terminal_not_a_retry_loop() {
    let stats = supervisor_fixture::run(false, true).await;
    assert_eq!(
        (
            stats.attempts,
            stats.factory_calls,
            stats.generation,
            stats.cycle,
            stats.requests
        ),
        (1, 1, 7, 42, 0)
    );
    assert!(!stats.reset);
    assert_eq!(stats.cause, Cause::Authentication);
}
fn budgets() -> (Arc<Budget>, Arc<Admission>) {
    (
        Budget::new(1, 8, 1000, Duration::from_secs(60)).unwrap(),
        Admission::new(1, 8, Duration::from_secs(60)).unwrap(),
    )
}
#[test]
fn injected_clock_retry_exhaustion_and_cancelled_backoff() {
    let (budget, admission) = budgets();
    let mut policy = supervisor_fixture::settings();
    policy.max_retries = 2;
    let mut owner = Supervisor::with_jitter(
        bootstrap_fixture::config(false),
        policy,
        |_| Err::<Requests, _>(BuildError::Transient),
        budget,
        admission,
        || Some(u64::MAX),
    )
    .unwrap();
    let mut now = Instant::now();
    for index in 1..=3 {
        let status = owner.poll(now);
        assert_eq!(status.attempts, index);
        if index < 3 {
            assert_eq!(status.phase, Phase::Backoff);
            assert_eq!(status.failures, index as u32);
            now = status.next_attempt.unwrap();
        } else {
            assert_eq!(status.phase, Phase::Stopped);
            assert_eq!(status.cause, Some(Cause::RetryExhausted));
        }
    }
    let (budget, admission) = budgets();
    let mut owner = Supervisor::with_jitter(
        bootstrap_fixture::config(false),
        supervisor_fixture::settings(),
        |_| Err::<Requests, _>(BuildError::Transient),
        budget,
        admission,
        || Some(u64::MAX),
    )
    .unwrap();
    let at = Instant::now();
    assert_eq!(owner.poll(at).phase, Phase::Backoff);
    owner.request_stop();
    assert_eq!(
        owner.poll(at + Duration::from_secs(1)).phase,
        Phase::Stopped
    );
    assert_eq!(owner.status().attempts, 1);
}
#[test]
fn permanent_setup_shared_halt_and_identity_exhaustion() {
    for halt in [false, true] {
        let (budget, admission) = budgets();
        if halt {
            budget.halt();
        }
        let mut owner = Supervisor::new(
            bootstrap_fixture::config(false),
            supervisor_fixture::settings(),
            |_| Err::<Requests, _>(BuildError::Permanent),
            budget,
            admission,
        )
        .unwrap();
        let status = owner.poll(Instant::now());
        assert_eq!(status.phase, Phase::Stopped);
        assert_eq!(
            status.cause,
            Some(if halt {
                Cause::RateLimited
            } else {
                Cause::Configuration
            })
        );
    }
    let (budget, admission) = budgets();
    let mut base = bootstrap_fixture::config(false);
    base.writer.sync_cycle = strait::connector::binance::spot::sync::SyncCycle::new(
        std::num::NonZeroU64::new(u64::MAX).unwrap(),
    );
    let mut owner = Supervisor::with_jitter(
        base,
        supervisor_fixture::settings(),
        |_| Err::<Requests, _>(BuildError::Transient),
        budget,
        admission,
        || Some(u64::MAX),
    )
    .unwrap();
    let status = owner.poll(Instant::now());
    let status = owner.poll(status.next_attempt.unwrap());
    assert_eq!(status.cause, Some(Cause::IdentityExhausted));
    assert_eq!(status.attempts, 1);
    let _ = retry::EntropyJitter::new().unwrap();
}

#[tokio::test]
async fn overdue_join_retains_owner_and_never_starts_replacement() {
    use futures_util::{SinkExt, StreamExt};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::{net::TcpListener, sync::watch};
    use tokio_tungstenite::{
        accept_async,
        tungstenite::{Message, client::IntoClientRequest},
    };
    let raw = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let raw_address = raw.local_addr().unwrap();
    let api = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let api_address = api.local_addr().unwrap();
    let (fail, mut fail_rx) = watch::channel(false);
    let (release, mut release_rx) = watch::channel(false);
    let raw_server = tokio::spawn(async move {
        let mut ws = accept_async(raw.accept().await.unwrap().0).await.unwrap();
        ws.send(Message::Binary(
            include_bytes!("fixtures/binance/spot/depth.bin")
                .as_slice()
                .into(),
        ))
        .await
        .unwrap();
        while !*fail_rx.borrow_and_update() {
            fail_rx.changed().await.unwrap();
        }
        drop(ws); // Retire depth while snapshot close remains deliberately blocked.
    });
    let api_server = tokio::spawn(async move {
        let mut ws = accept_async(api.accept().await.unwrap().0).await.unwrap();
        let Message::Text(request) = ws.next().await.unwrap().unwrap() else {
            panic!("request expected");
        };
        let request: serde_json::Value = serde_json::from_str(&request).unwrap();
        let id = request["id"].as_str().unwrap();
        let mut bytes = include_bytes!("fixtures/binance/spot/snapshot.bin").to_vec();
        bytes[52..60].copy_from_slice(&101_i64.to_le_bytes());
        let mut reply = bytes[..34].to_vec();
        reply.push(id.len() as u8);
        reply.extend_from_slice(id.as_bytes());
        reply.extend_from_slice(&bytes[40..]);
        ws.send(Message::Binary(reply.into())).await.unwrap();
        while !*release_rx.borrow_and_update() {
            release_rx.changed().await.unwrap();
        }
        while let Some(item) = ws.next().await {
            match item {
                Ok(Message::Close(_)) => {
                    let _ = ws.flush().await;
                    break;
                }
                Err(_) => break,
                _ => {}
            }
        }
    });
    let count = Arc::new(AtomicUsize::new(0));
    let calls = count.clone();
    let factory = move |_| {
        calls.fetch_add(1, Ordering::Relaxed);
        Ok(Requests {
            depth: format!("ws://{raw_address}/ws/btcusdt@depth")
                .into_client_request()
                .unwrap(),
            snapshot: format!("ws://{api_address}/")
                .into_client_request()
                .unwrap(),
        })
    };
    let mut base = bootstrap_fixture::config(false);
    base.snapshot.close_timeout = Duration::from_secs(2);
    let mut policy = supervisor_fixture::settings();
    policy.join_timeout = Duration::from_millis(10);
    let (budget, admission) = budgets();
    let mut owner =
        Supervisor::with_jitter(base, policy, factory, budget, admission, || Some(u64::MAX))
            .unwrap();
    let deadline = Instant::now() + Duration::from_secs(3);
    while owner.poll(Instant::now()).phase != Phase::Following {
        assert!(Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    fail.send_replace(true);
    while owner.poll(Instant::now()).phase != Phase::Joining {
        assert!(Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    let overdue = owner.poll(Instant::now() + Duration::from_millis(100));
    assert!(overdue.join_overdue);
    assert_eq!(overdue.phase, Phase::Joining);
    assert_eq!(count.load(Ordering::Relaxed), 1);
    release.send_replace(true);
    loop {
        let status = owner.poll(Instant::now() + Duration::from_millis(100));
        if status.phase == Phase::Stopped {
            assert_eq!(status.cause, Some(Cause::JoinTimeout));
            break;
        }
        assert!(Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    assert_eq!(count.load(Ordering::Relaxed), 1);
    raw_server.await.unwrap();
    api_server.await.unwrap();
}

#[test]
fn typed_control_failure_survives_a_full_depth_queue() {
    use std::num::NonZeroU64;
    use strait::connector::session::{
        Failure, Generation, Payload, QueueError, QueueLimits, SessionInput, queue,
    };
    for cause in [
        Failure::Protocol,
        Failure::Authentication,
        Failure::RateLimited,
    ] {
        let generation = Generation::new(NonZeroU64::new(1).unwrap());
        let (mut tx, mut rx, monitor) = queue(
            generation,
            QueueLimits {
                messages: 1,
                retained_bytes: 1,
                message_bytes: 1,
            },
        )
        .unwrap();
        tx.try_push(SessionInput {
            generation,
            received_at: Instant::now(),
            payload: Payload::from_static(b"x"),
        })
        .unwrap();
        monitor.retire_with(cause);
        assert_eq!(monitor.failure(), Some(cause));
        assert!(matches!(rx.try_pop(),Err(QueueError::Retired(value)) if value==cause));
    }
}
#[test]
fn backwards_management_clock_and_late_timer_do_not_restart() {
    let (budget, admission) = budgets();
    let mut owner = Supervisor::with_jitter(
        bootstrap_fixture::config(false),
        supervisor_fixture::settings(),
        |_| Err::<Requests, _>(BuildError::Transient),
        budget,
        admission,
        || Some(u64::MAX),
    )
    .unwrap();
    let now = Instant::now();
    owner.poll(now);
    assert_eq!(
        owner.poll(now - Duration::from_nanos(1)).cause,
        Some(Cause::Clock)
    );
    let status = owner.poll(now + Duration::from_secs(1));
    assert_eq!(status.phase, Phase::Stopped);
    assert_eq!(status.attempts, 1);
}

#[test]
fn generation_exhaustion_never_wraps() {
    use std::num::NonZeroU64;
    use strait::connector::session::Generation;
    let (budget, admission) = budgets();
    let mut base = bootstrap_fixture::config(false);
    base.writer.generation = Generation::new(NonZeroU64::new(u64::MAX).unwrap());
    let mut owner = Supervisor::with_jitter(
        base,
        supervisor_fixture::settings(),
        |_| Err::<Requests, _>(BuildError::Transient),
        budget,
        admission,
        || Some(u64::MAX),
    )
    .unwrap();
    let status = owner.poll(Instant::now());
    let terminal = owner.poll(status.next_attempt.unwrap());
    assert_eq!(terminal.cause, Some(Cause::IdentityExhausted));
    assert_eq!(terminal.token.connection_generation.get(), u64::MAX);
    assert_eq!(terminal.attempts, 1);
}

#[test]
fn base_symbol_is_normalized_before_cloning_attempts() {
    let (budget, admission) = budgets();
    let mut base = bootstrap_fixture::config(false);
    let mut symbol = String::with_capacity(65);
    symbol.push_str("BTCUSDT");
    base.writer.symbol = symbol.into_boxed_str();
    assert_eq!(base.writer.symbol.len(), 7);
    assert!(
        Supervisor::with_jitter(
            base,
            supervisor_fixture::settings(),
            |_| Err::<Requests, _>(BuildError::Permanent),
            budget,
            admission,
            || Some(u64::MAX)
        )
        .is_ok()
    );
}

#[tokio::test]
async fn manager_detects_expired_writer_evidence_before_following_and_joins_before_retry() {
    use futures_util::{SinkExt, StreamExt};
    use strait::connector::{binance::spot::writer::FreshnessReason, session::Failure};
    use tokio::net::TcpListener;
    use tokio_tungstenite::{
        accept_async,
        tungstenite::{Message, client::IntoClientRequest},
    };
    let raw = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let api = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let raw_address = raw.local_addr().unwrap();
    let api_address = api.local_addr().unwrap();
    let (established, established_rx) = tokio::sync::oneshot::channel();
    let raw_task = tokio::spawn(async move {
        let (stream, _) = raw.accept().await.unwrap();
        let mut socket = accept_async(stream).await.unwrap();
        let _ = established.send(());
        while let Some(message) = socket.next().await {
            match message {
                Ok(Message::Close(_)) => {
                    let _ = socket.flush().await;
                    break;
                }
                Err(_) => break,
                _ => {}
            }
        }
    });
    let api_task = tokio::spawn(async move {
        // Snapshot need not return; manager detection must not wait for it.
        if let Ok((stream, _)) = api.accept().await
            && let Ok(mut socket) = accept_async(stream).await
        {
            while let Some(message) = socket.next().await {
                match message {
                    Ok(Message::Close(_)) => {
                        let _ = socket.flush().await;
                        break;
                    }
                    Err(_) => break,
                    _ => {}
                }
            }
        }
    });
    let factory = move |_| {
        Ok(Requests {
            depth: format!("ws://{raw_address}/ws/btcusdt@depth")
                .into_client_request()
                .unwrap(),
            snapshot: format!("ws://{api_address}/")
                .into_client_request()
                .unwrap(),
        })
    };
    let base = bootstrap_fixture::config(false);
    let timeout = base.writer.freshness.observation_timeout;
    let (budget, admission) = budgets();
    let mut owner = Supervisor::with_jitter(
        base,
        supervisor_fixture::settings(),
        factory,
        budget,
        admission,
        || Some(u64::MAX),
    )
    .unwrap();
    let deadline = Instant::now() + Duration::from_secs(3);
    loop {
        owner.poll(Instant::now());
        if owner
            .writer_status()
            .is_some_and(|status| status.freshness.is_some())
        {
            break;
        }
        assert!(Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    tokio::time::timeout(Duration::from_secs(2), established_rx)
        .await
        .unwrap()
        .unwrap();
    // Deterministic injected manager time simulates a non-advancing writer record.
    let expired = Instant::now() + timeout + Duration::from_millis(1);
    let status = owner.poll(expired);
    assert_eq!(status.phase, Phase::Joining);
    assert_eq!(status.cause, Some(Cause::WriterWatchdog));
    assert_eq!(status.attempts, 1);
    let writer = owner.writer_status().unwrap();
    assert_eq!(
        writer.freshness_at(expired).reason,
        Some(FreshnessReason::Invalid)
    );
    assert!(writer.failure.is_some());
    loop {
        let status = owner.poll(expired);
        assert_eq!(status.attempts, 1);
        if status.phase == Phase::Backoff {
            break;
        }
        assert_eq!(status.phase, Phase::Joining);
        assert!(Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    let report = owner.last_attempt().unwrap();
    assert_eq!(report.failure, Failure::Deadline);
    assert_eq!(owner.status().cause, Some(Cause::WriterWatchdog));
    owner.request_stop();
    assert_eq!(
        owner.poll(expired + Duration::from_secs(1)).phase,
        Phase::Stopped
    );
    tokio::time::timeout(Duration::from_secs(2), raw_task)
        .await
        .unwrap()
        .unwrap();
    api_task.abort();
    let _ = api_task.await;
}
