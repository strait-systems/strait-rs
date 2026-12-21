//! Full local raw-depth/snapshot bootstrap fixture. Synthetic server work included.
use super::fixture;
use futures_util::{SinkExt, StreamExt};
use std::{
    num::NonZeroUsize,
    time::{Duration, Instant},
};
use strait::connector::{
    binance::spot::{
        bootstrap::{Admission, Bootstrap, Config, Requests},
        snapshot_session,
        writer::{RecoveryLimits, WriterPhase},
    },
    session::{Failure, QueueLimits, execution::Placement, transport},
};
use tokio::net::TcpListener;
use tokio_tungstenite::{
    accept_async,
    tungstenite::{Message, client::IntoClientRequest},
};
#[derive(Clone, Copy, PartialEq)]
pub enum Fault {
    None,
    DepthHandshake,
    SnapshotBlackhole,
    NoDepth,
    MalformedDepth,
    UpdateOrder,
    PingFlood,
    ServerShutdown,
}
pub struct Stats {
    pub startup: Duration,
    pub depth: u64,
    pub requests: u64,
    pub responses: u64,
    pub inputs: u64,
    pub best_bid: u128,
    pub failure: Failure,
    pub child_exits: u32,
}
pub fn config(large: bool) -> Config {
    let (writer, _) = fixture::prepare(large, 0);
    let writer = writer.current_config();
    Config {
        writer,
        recovery: RecoveryLimits {
            messages: 64,
            retained_bytes: 262144,
            max_attempts: 3,
            retry_interval: Duration::from_micros(1),
            timeout: Duration::from_secs(5),
            replay_per_turn: 8,
        },
        depth: transport::Config {
            queue: QueueLimits {
                messages: 64,
                retained_bytes: 262144,
                message_bytes: 4096,
            },
            read_buffer_bytes: 4096,
            max_frame_bytes: 4096,
            max_message_bytes: 4096,
            max_write_bytes: 4096,
            dial_timeout: Duration::from_secs(2),
            idle_timeout: Duration::from_secs(5),
            control_timeout: Duration::from_secs(1),
            close_timeout: Duration::from_millis(50),
            check_interval: Duration::from_millis(5),
            max_queue_age: Duration::from_secs(1),
            messages_per_turn: NonZeroUsize::new(8).unwrap(),
            max_turn_time: Duration::from_micros(50),
            application: transport::ApplicationKind::Binary,
        },
        snapshot: snapshot_session::Config {
            depth_limit: if large { 5000 } else { 100 },
            read_buffer_bytes: 4096,
            max_frame_bytes: 200000,
            max_message_bytes: 200000,
            max_write_bytes: 4096,
            dial_timeout: Duration::from_secs(2),
            response_timeout: Duration::from_millis(300),
            control_timeout: Duration::from_secs(1),
            idle_timeout: Duration::from_secs(5),
            close_timeout: Duration::from_millis(50),
            max_session_age: Duration::from_secs(10),
            min_request_interval: Duration::from_micros(1),
            max_requests: 3,
            messages_per_turn: NonZeroUsize::new(8).unwrap(),
        },
        placement: Placement::Unpinned,
        startup_timeout: Duration::from_secs(3),
        max_session_age: Duration::from_secs(10),
    }
}
pub async fn run(large: bool, fault: Fault) -> Stats {
    let depth = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let depth_address = depth.local_addr().unwrap();
    let snapshot = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let snapshot_address = snapshot.local_addr().unwrap();
    let (writer, inputs) = fixture::prepare(large, 32);
    drop(writer);
    let depth_server = tokio::spawn(async move {
        let socket = depth.accept().await.unwrap().0;
        if fault == Fault::DepthHandshake {
            drop(socket);
            return;
        }
        let mut ws = accept_async(socket).await.unwrap();
        if fault == Fault::ServerShutdown {
            let _ = ws
                .send(Message::Text(
                    r#"{"e":"serverShutdown","E":1770123456789}"#.into(),
                ))
                .await;
        } else if fault == Fault::PingFlood {
            for _ in 0..6 {
                if ws
                    .send(Message::Ping(b"flood".as_slice().into()))
                    .await
                    .is_err()
                {
                    break;
                }
            }
        } else if fault == Fault::MalformedDepth {
            let _ = ws.send(Message::Binary(vec![0].into())).await;
        } else if fault != Fault::NoDepth {
            for mut input in inputs {
                if fault == Fault::UpdateOrder {
                    // The first range is snapshot-covered. Corrupt every range so replay
                    // encounters a repeated bid as soon as it advances the book.
                    let mut bytes = input.payload.as_ref().to_vec();
                    bytes.copy_within(38..46, 54);
                    input.payload = bytes.into();
                }
                if ws
                    .send(Message::Binary(input.payload.into_bytes()))
                    .await
                    .is_err()
                {
                    break;
                }
            }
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
    let snapshot_server = tokio::spawn(async move {
        let Ok(Ok((socket, _))) =
            tokio::time::timeout(Duration::from_secs(1), snapshot.accept()).await
        else {
            return 0;
        };
        let Ok(mut ws) = accept_async(socket).await else {
            return 0;
        };
        let mut requests = 0;
        while let Some(item) = ws.next().await {
            match item {
                Ok(Message::Text(text)) => {
                    requests += 1;
                    if fault == Fault::SnapshotBlackhole {
                        continue;
                    }
                    let json: serde_json::Value = serde_json::from_str(&text).unwrap();
                    let id = json["id"].as_str().unwrap();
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
                    if ws.send(Message::Binary(response.into())).await.is_err() {
                        break;
                    }
                }
                Ok(Message::Close(_)) => {
                    let _ = ws.flush().await;
                    break;
                }
                Err(_) => break,
                _ => {}
            }
        }
        requests
    });
    let mut config = config(large);
    if fault != Fault::None {
        config.startup_timeout = Duration::from_millis(500);
    }
    let start = Instant::now();
    let mut bootstrap = Bootstrap::start(
        config,
        Requests {
            depth: format!("ws://{depth_address}/ws/btcusdt@depth")
                .into_client_request()
                .unwrap(),
            snapshot: format!("ws://{snapshot_address}/ws-api/v3")
                .into_client_request()
                .unwrap(),
        },
        snapshot_session::Budget::new(1, 1, 1000, Duration::from_secs(60)).unwrap(),
        Admission::new(1, 1, Duration::from_secs(60)).unwrap(),
    )
    .unwrap();
    if fault == Fault::None {
        assert!(matches!(
            bootstrap.join(Duration::ZERO),
            Err(strait::connector::binance::spot::bootstrap::Error::Timeout)
        ));
    }
    let deadline = Instant::now() + Duration::from_secs(4);
    loop {
        let status = bootstrap.status();
        if status.failure.is_some() {
            assert!(fault != Fault::None, "{status:?}");
            break;
        }
        if status.phase == WriterPhase::Following && bootstrap.received() == 32 {
            assert!(fault == Fault::None);
            break;
        }
        assert!(Instant::now() < deadline);
        tokio::task::yield_now().await;
    }
    let startup = start.elapsed();
    if fault == Fault::None {
        bootstrap.request_stop();
    }
    let result = tokio::task::spawn_blocking(move || bootstrap.join(Duration::from_secs(3)))
        .await
        .unwrap()
        .unwrap();
    depth_server.await.unwrap();
    let server_requests = snapshot_server.await.unwrap();
    let requests = result.io.snapshot.as_ref().map_or(0, |r| r.requests);
    if fault == Fault::UpdateOrder {
        use strait::connector::binance::spot::supervisor::{Cause, Disposition, classify};
        assert_eq!(classify(&result), Disposition::Retry(Cause::UpdateOrder));
    }
    if fault == Fault::None {
        assert_eq!(requests, server_requests);
    } else {
        assert!(server_requests <= requests);
    }
    Stats {
        startup,
        depth: result.io.depth.as_ref().map_or(0, |r| r.admitted),
        requests,
        responses: result.io.snapshot.as_ref().map_or(0, |r| r.responses),
        inputs: result.writer.received,
        best_bid: result
            .writer
            .recovery
            .writer()
            .diagnostic_book()
            .best_bid()
            .map_or(0, |l| l.quantity.units()),
        failure: result.io.failure,
        child_exits: result.io.child_exits,
    }
}
