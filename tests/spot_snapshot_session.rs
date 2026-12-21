#[path = "../examples/support/spot_writer_fixture.rs"]
mod fixture;
use futures_util::{SinkExt, StreamExt};
use std::{
    num::NonZeroUsize,
    time::{Duration, Instant},
};
use strait::connector::{
    binance::spot::{
        snapshot_session::{Budget, Config, Session},
        writer::{RecoveryLimits, WriterPhase, WriterThread},
    },
    session::{Failure, QueueLimits, execution::Placement, queue},
};
use tokio::{net::TcpListener, sync::watch};
use tokio_tungstenite::{
    accept_async,
    tungstenite::{Message, client::IntoClientRequest},
};
fn config() -> Config {
    Config {
        depth_limit: 100,
        read_buffer_bytes: 4096,
        max_frame_bytes: 4096,
        max_message_bytes: 4096,
        max_write_bytes: 4096,
        dial_timeout: Duration::from_secs(2),
        response_timeout: Duration::from_millis(100),
        control_timeout: Duration::from_millis(100),
        idle_timeout: Duration::from_secs(1),
        close_timeout: Duration::from_millis(30),
        max_session_age: Duration::from_secs(3),
        min_request_interval: Duration::from_millis(1),
        max_requests: 3,
        messages_per_turn: NonZeroUsize::new(4).unwrap(),
    }
}
fn snapshot(id: &str, sequence: i64) -> Vec<u8> {
    let mut bytes = include_bytes!("fixtures/binance/spot/snapshot.bin").to_vec();
    bytes[52..60].copy_from_slice(&sequence.to_le_bytes());
    let mut result = bytes[..34].to_vec();
    result.push(u8::try_from(id.len()).unwrap());
    result.extend_from_slice(id.as_bytes());
    result.extend_from_slice(&bytes[40..]);
    result
}
fn setup() -> (
    strait::connector::session::InputSender,
    WriterThread,
    strait::connector::binance::spot::writer::WriterObserver,
    strait::connector::binance::spot::writer::SnapshotPort,
) {
    let (writer, inputs) = fixture::prepare(false, 8);
    let config = writer.current_config();
    drop(writer);
    let (mut tx, rx, _monitor) = queue(
        config.generation,
        QueueLimits {
            messages: 16,
            retained_bytes: 65536,
            message_bytes: 4096,
        },
    )
    .unwrap();
    for input in inputs {
        tx.try_push(input).unwrap();
    }
    let (thread, observer, port) = WriterThread::start(
        config,
        RecoveryLimits {
            messages: 16,
            retained_bytes: 65536,
            max_attempts: 3,
            retry_interval: Duration::from_millis(1),
            timeout: Duration::from_secs(3),
            replay_per_turn: 2,
        },
        rx,
        Placement::Unpinned,
    )
    .unwrap();
    (tx, thread, observer, port)
}
#[tokio::test]
async fn persistent_snapshot_session_retries_old_snapshot_and_flushes_pong() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let mut ws = accept_async(listener.accept().await.unwrap().0)
            .await
            .unwrap();
        let mut requests = Vec::new();
        let mut pongs = 0;
        while let Some(item) = ws.next().await {
            match item.unwrap() {
                Message::Text(text) => {
                    let request: serde_json::Value = serde_json::from_str(&text).unwrap();
                    assert_eq!(request["method"], "depth");
                    assert_eq!(request["params"]["symbol"], "BTCUSDT");
                    let id = request["id"].as_str().unwrap();
                    requests.push(id.to_owned());
                    ws.send(Message::Ping(b"snapshot".as_slice().into()))
                        .await
                        .unwrap();
                    ws.send(Message::Binary(
                        snapshot(id, if requests.len() == 1 { 100 } else { 101 }).into(),
                    ))
                    .await
                    .unwrap();
                }
                Message::Pong(bytes) => {
                    assert_eq!(&bytes[..], b"snapshot");
                    pongs += 1;
                }
                Message::Close(_) => {
                    let _ = ws.flush().await;
                    break;
                }
                _ => {}
            }
        }
        (requests, pongs)
    });
    let (_tx, mut writer, observer, port) = setup();
    let session = Session::new(
        format!("ws://{address}/").into_client_request().unwrap(),
        config(),
        port,
        Budget::new(1, 1, 100, Duration::from_secs(60)).unwrap(),
    )
    .unwrap();
    let (stop, stop_rx) = watch::channel(false);
    let task = tokio::spawn(session.run(stop_rx));
    let deadline = Instant::now() + Duration::from_secs(2);
    while observer.current().phase != WriterPhase::Following {
        assert!(
            observer.current().failure.is_none(),
            "{:?}",
            observer.current()
        );
        assert!(Instant::now() < deadline);
        tokio::task::yield_now().await;
    }
    stop.send_replace(true);
    let report = tokio::time::timeout(Duration::from_secs(2), task)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(report.failure, Failure::Cancelled);
    assert_eq!(report.requests, 2);
    assert_eq!(report.responses, 2);
    let (requests, pongs) = server.await.unwrap();
    assert_eq!(requests, vec!["s1", "s2"]);
    assert_eq!(pongs, 2);
    let result = writer.join(Duration::from_secs(2)).unwrap();
    assert_eq!(result.received, 8);
    assert_eq!(result.replayed, 8);
    assert_eq!(
        result
            .recovery
            .writer()
            .diagnostic_book()
            .best_bid()
            .unwrap()
            .quantity
            .units(),
        1250
    );
}
#[tokio::test]
async fn response_blackhole_text_oversize_and_wrong_correlation_fail_without_depth() {
    for mode in 0..6 {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let mut ws = accept_async(listener.accept().await.unwrap().0)
                .await
                .unwrap();
            let _ = ws.next().await.unwrap().unwrap();
            match mode {
                0 => {
                    tokio::time::sleep(Duration::from_millis(300)).await;
                }
                1 => {
                    ws.send(Message::Text("{}".into())).await.unwrap();
                }
                2 => {
                    ws.send(Message::Binary(vec![0; 4097].into()))
                        .await
                        .unwrap();
                }
                5 => {
                    let mut event = Vec::new();
                    for value in [8_u16, 610, 3, 5] {
                        event.extend_from_slice(&value.to_le_bytes());
                    }
                    event.extend_from_slice(&0_i64.to_le_bytes());
                    ws.send(Message::Binary(event.into())).await.unwrap();
                }
                4 => {
                    let bytes = include_bytes!("fixtures/binance/spot/rate-limit.bin");
                    let mut response = bytes[..34].to_vec();
                    response.push(2);
                    response.extend_from_slice(b"s1");
                    response.extend_from_slice(&bytes[40..]);
                    ws.send(Message::Binary(response.into())).await.unwrap();
                }
                _ => {
                    ws.send(Message::Binary(snapshot("wrong", 101).into()))
                        .await
                        .unwrap();
                    tokio::time::sleep(Duration::from_millis(150)).await;
                }
            }
        });
        let (_tx, mut writer, observer, port) = setup();
        let session = Session::new(
            format!("ws://{address}/").into_client_request().unwrap(),
            config(),
            port,
            Budget::new(1, 1, 100, Duration::from_secs(60)).unwrap(),
        )
        .unwrap();
        let (_stop, rx) = watch::channel(false);
        let report = tokio::time::timeout(Duration::from_secs(2), session.run(rx))
            .await
            .unwrap();
        assert!(observer.current().failure.is_some());
        assert_eq!(report.requests, 1);
        if mode == 0 {
            assert_eq!(report.failure, Failure::Deadline);
        }
        if mode == 5 {
            assert_eq!(report.failure, Failure::PeerClosed);
        }
        if mode == 4 {
            assert!(report.rate_limited);
        }
        if mode == 2 {
            assert_eq!(report.failure, Failure::Oversized);
        }
        writer.join(Duration::from_secs(2)).unwrap();
        server.await.unwrap();
    }
}
#[tokio::test]
async fn abort_and_rejected_endpoint_fence_writer() {
    for abort in [false, true] {
        let (_tx, mut writer, observer, port) = setup();
        let result = Session::new(
            "ws://example.com/".into_client_request().unwrap(),
            config(),
            port,
            Budget::new(1, 1, 100, Duration::from_secs(60)).unwrap(),
        );
        assert!(result.is_err());
        assert!(observer.current().failure.is_some());
        writer.join(Duration::from_secs(2)).unwrap();
        if abort {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let (_tx, mut writer, observer, port) = setup();
            let session = Session::new(
                format!("ws://{address}/").into_client_request().unwrap(),
                config(),
                port,
                Budget::new(1, 1, 100, Duration::from_secs(60)).unwrap(),
            )
            .unwrap();
            let (_stop, rx) = watch::channel(false);
            let task = tokio::spawn(session.run(rx));
            let (_socket, _) = listener.accept().await.unwrap();
            task.abort();
            assert!(task.await.unwrap_err().is_cancelled());
            writer.join(Duration::from_secs(2)).unwrap();
            assert!(observer.current().failure.is_some());
        }
    }
}

#[tokio::test]
async fn ip_rate_limit_fences_other_active_budget_sessions() {
    use std::sync::Arc;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let barrier = Arc::new(tokio::sync::Barrier::new(2));
        let mut tasks = Vec::new();
        for index in 0..2 {
            let socket = listener.accept().await.unwrap().0;
            let barrier = barrier.clone();
            tasks.push(tokio::spawn(async move {
                let mut ws = accept_async(socket).await.unwrap();
                let _ = ws.next().await.unwrap().unwrap();
                barrier.wait().await;
                if index == 0 {
                    let bytes = include_bytes!("fixtures/binance/spot/rate-limit.bin");
                    let mut response = bytes[..34].to_vec();
                    response.push(2);
                    response.extend_from_slice(b"s1");
                    response.extend_from_slice(&bytes[40..]);
                    ws.send(Message::Binary(response.into())).await.unwrap();
                } else {
                    let _ = ws.next().await;
                }
            }));
        }
        for task in tasks {
            task.await.unwrap();
        }
    });
    let budget = Budget::new(2, 2, 100, Duration::from_secs(60)).unwrap();
    let mut writers = Vec::new();
    let mut sources = Vec::new();
    let mut sessions = Vec::new();
    let (_stop, rx) = watch::channel(false);
    for _ in 0..2 {
        let (tx, writer, observer, port) = setup();
        sources.push(tx);
        writers.push((writer, observer));
        let session = Session::new(
            format!("ws://{address}/").into_client_request().unwrap(),
            config(),
            port,
            budget.clone(),
        )
        .unwrap();
        sessions.push(tokio::spawn(session.run(rx.clone())));
    }
    let mut limited = 0;
    for task in sessions {
        let report = tokio::time::timeout(Duration::from_secs(2), task)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(report.failure, Failure::RateLimited);
        limited += usize::from(report.rate_limited);
    }
    assert_eq!(limited, 1);
    for (mut writer, observer) in writers {
        writer.join(Duration::from_secs(2)).unwrap();
        assert!(observer.current().failure.is_some());
    }
    server.await.unwrap();
}
