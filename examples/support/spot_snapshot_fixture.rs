//! Loopback startup/catch-up workload. Includes book setup and teardown; no live venue.
use super::fixture;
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
#[derive(Debug)]
pub struct Stats {
    pub catchup: Duration,
    pub requests: u64,
    pub responses: u64,
    pub inputs: u64,
    pub replayed: u64,
}
pub async fn run(large: bool) -> Stats {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let mut ws = accept_async(listener.accept().await.unwrap().0)
            .await
            .unwrap();
        let mut requests = 0;
        while let Some(item) = ws.next().await {
            match item.unwrap() {
                Message::Text(text) => {
                    let json: serde_json::Value = serde_json::from_str(&text).unwrap();
                    let id = json["id"].as_str().unwrap();
                    requests += 1;
                    let mut bytes = if large {
                        include_bytes!("../../tests/fixtures/binance/spot/snapshot-10000.bin")
                            .to_vec()
                    } else {
                        include_bytes!("../../tests/fixtures/binance/spot/snapshot.bin").to_vec()
                    };
                    bytes[52..60].copy_from_slice(
                        &(if requests == 1 { 100_i64 } else { 101_i64 }).to_le_bytes(),
                    );
                    let mut response = bytes[..34].to_vec();
                    response.push(id.len() as u8);
                    response.extend_from_slice(id.as_bytes());
                    response.extend_from_slice(&bytes[40..]);
                    ws.send(Message::Binary(response.into())).await.unwrap();
                }
                Message::Close(_) => {
                    let _ = ws.flush().await;
                    break;
                }
                _ => {}
            }
        }
        assert_eq!(requests, 2);
    });
    let (writer, inputs) = fixture::prepare(large, 32);
    let config = writer.current_config();
    drop(writer);
    let (mut tx, rx, _monitor) = queue(
        config.generation,
        QueueLimits {
            messages: 64,
            retained_bytes: 262144,
            message_bytes: 4096,
        },
    )
    .unwrap();
    for input in inputs {
        tx.try_push(input).unwrap();
    }
    let (mut writer, observer, port) = WriterThread::start(
        config,
        RecoveryLimits {
            messages: 64,
            retained_bytes: 262144,
            max_attempts: 3,
            retry_interval: Duration::from_micros(1),
            timeout: Duration::from_secs(5),
            replay_per_turn: 8,
        },
        rx,
        Placement::Unpinned,
    )
    .unwrap();
    let config = Config {
        depth_limit: if large { 5000 } else { 100 },
        read_buffer_bytes: 4096,
        max_frame_bytes: 200000,
        max_message_bytes: 200000,
        max_write_bytes: 4096,
        dial_timeout: Duration::from_secs(2),
        response_timeout: Duration::from_secs(2),
        control_timeout: Duration::from_secs(1),
        idle_timeout: Duration::from_secs(5),
        close_timeout: Duration::from_millis(100),
        max_session_age: Duration::from_secs(10),
        min_request_interval: Duration::from_micros(1),
        max_requests: 3,
        messages_per_turn: NonZeroUsize::new(8).unwrap(),
    };
    let session = Session::new(
        format!("ws://{address}/").into_client_request().unwrap(),
        config,
        port,
        Budget::new(1, 1, 1000, Duration::from_secs(60)).unwrap(),
    )
    .unwrap();
    let (stop, stop_rx) = watch::channel(false);
    let start = Instant::now();
    let task = tokio::spawn(session.run(stop_rx));
    tokio::time::timeout(Duration::from_secs(5), async {
        while observer.current().phase != WriterPhase::Following {
            assert!(
                observer.current().failure.is_none(),
                "{:?}",
                observer.current()
            );
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let catchup = start.elapsed();
    stop.send_replace(true);
    let report = task.await.unwrap();
    assert_eq!(report.failure, Failure::Cancelled);
    server.await.unwrap();
    let result = writer.join(Duration::from_secs(2)).unwrap();
    assert_eq!(result.received, 32);
    assert_eq!(result.replayed, 32);
    Stats {
        catchup,
        requests: report.requests,
        responses: report.responses,
        inputs: result.received,
        replayed: result.replayed,
    }
}
