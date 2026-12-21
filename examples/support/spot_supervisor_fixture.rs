//! Local reconnect/stable-progress scenario; no live venue and no detached children.
use super::{bootstrap_fixture, fixture};
use futures_util::{SinkExt, StreamExt};
use std::{
    num::NonZeroU64,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use strait::connector::{
    binance::spot::{
        bootstrap::{Admission, Requests},
        retry,
        snapshot_session::Budget,
        supervisor::{BuildError, Cause, Phase, Supervisor},
        sync::CycleToken,
    },
    session::Generation,
};
use tokio::net::TcpListener;
use tokio_tungstenite::{
    accept_async, accept_hdr_async,
    tungstenite::{
        Message,
        client::IntoClientRequest,
        handshake::server::{ErrorResponse, Request, Response},
    },
};
pub struct Stats {
    pub elapsed: Duration,
    pub attempts: u64,
    pub received: u64,
    pub generation: u64,
    pub cycle: u64,
    pub requests: u64,
    pub factory_calls: usize,
    pub cause: Cause,
    pub reset: bool,
}
pub fn settings() -> retry::Config {
    retry::Config {
        initial_delay: Duration::from_millis(1),
        max_delay: Duration::from_millis(10),
        max_retries: 3,
        window: Duration::from_secs(60),
        attempts_per_window: 8,
        stable_interval: Duration::from_millis(5),
        progress_timeout: Duration::from_millis(500),
        join_timeout: Duration::from_secs(1),
    }
}
#[allow(clippy::result_large_err)] // tungstenite mandates its unboxed HTTP ErrorResponse callback type.
pub async fn run(large: bool, auth: bool) -> Stats {
    let depth = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let depth_address = depth.local_addr().unwrap();
    let api = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let api_address = api.local_addr().unwrap();
    let (start_progress, mut progress_rx) = tokio::sync::watch::channel(false);
    let depth_server = tokio::spawn(async move {
        let socket = depth.accept().await.unwrap().0;
        let result = accept_hdr_async(
            socket,
            move |_: &Request, _: Response| -> Result<Response, ErrorResponse> {
                Err(Response::builder()
                    .status(if auth { 401 } else { 503 })
                    .body(Some("fixture".into()))
                    .unwrap())
            },
        )
        .await;
        assert!(result.is_err());
        if auth {
            return;
        }
        let mut ws = accept_async(depth.accept().await.unwrap().0).await.unwrap();
        let (writer, inputs) = fixture::prepare(large, 64);
        drop(writer);
        for (index, input) in inputs.into_iter().enumerate() {
            if index == 32 {
                while !*progress_rx.borrow_and_update() {
                    progress_rx.changed().await.unwrap();
                }
            }
            if index >= 32 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            ws.send(Message::Binary(input.payload.into_bytes()))
                .await
                .unwrap();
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
    let api_server = tokio::spawn(async move {
        let mut ws = accept_async(api.accept().await.unwrap().0).await.unwrap();
        let mut count = 0;
        while let Some(item) = ws.next().await {
            match item {
                Ok(Message::Text(text)) => {
                    count += 1;
                    let json: serde_json::Value = serde_json::from_str(&text).unwrap();
                    let id = json["id"].as_str().unwrap();
                    let mut bytes = if large {
                        include_bytes!("../../tests/fixtures/binance/spot/snapshot-10000.bin")
                            .to_vec()
                    } else {
                        include_bytes!("../../tests/fixtures/binance/spot/snapshot.bin").to_vec()
                    };
                    bytes[52..60].copy_from_slice(
                        &(if count == 1 { 100_i64 } else { 101_i64 }).to_le_bytes(),
                    );
                    let mut response = bytes[..34].to_vec();
                    response.push(id.len() as u8);
                    response.extend_from_slice(id.as_bytes());
                    response.extend_from_slice(&bytes[40..]);
                    ws.send(Message::Binary(response.into())).await.unwrap();
                }
                Ok(Message::Close(_)) => {
                    let _ = ws.flush().await;
                    break;
                }
                Err(_) => break,
                _ => {}
            }
        }
        count
    });
    let mut base = bootstrap_fixture::config(large);
    base.writer.generation = Generation::new(NonZeroU64::new(7).unwrap());
    base.writer.sync_cycle = strait::connector::binance::spot::sync::SyncCycle::new(
        std::num::NonZeroU64::new(42).unwrap(),
    );
    let tokens = Arc::new(Mutex::new(Vec::with_capacity(2)));
    let recorded = tokens.clone();
    let factory = move |token: CycleToken| -> Result<Requests, BuildError> {
        recorded.lock().unwrap().push(token);
        Ok(Requests {
            depth: format!("ws://{depth_address}/ws/btcusdt@depth")
                .into_client_request()
                .unwrap(),
            snapshot: format!("ws://{api_address}/ws-api/v3")
                .into_client_request()
                .unwrap(),
        })
    };
    let mut owner = Supervisor::with_jitter(
        base,
        settings(),
        factory,
        Budget::new(1, 2, 1000, Duration::from_secs(60)).unwrap(),
        Admission::new(1, 8, Duration::from_secs(60)).unwrap(),
        || Some(u64::MAX),
    )
    .unwrap();
    let start = Instant::now();
    let deadline = start + Duration::from_secs(5);
    let mut reset = false;
    let mut stop = false;
    loop {
        let status = owner.poll(Instant::now());
        if !auth && status.phase == Phase::Following {
            start_progress.send_replace(true);
        }
        if !auth && status.attempts == 2 && status.phase == Phase::Starting {
            assert_eq!(status.failures, 1);
        }

        if !auth
            && status.phase == Phase::Following
            && status.attempts == 2
            && owner.received() == 64
            && status.failures == 0
        {
            reset = true;
            if !stop {
                owner.request_stop();
                stop = true;
            }
        }
        if status.phase == Phase::Stopped {
            break;
        }
        assert!(Instant::now() < deadline, "{status:?}");
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    let status = owner.status();
    let elapsed = start.elapsed();
    let summary = owner.last_attempt().unwrap();
    depth_server.await.unwrap();
    let requests = if auth {
        api_server.abort();
        let _ = api_server.await;
        0
    } else {
        api_server.await.unwrap()
    };
    let calls = tokens.lock().unwrap();
    assert_eq!(
        calls[0],
        CycleToken {
            connection_generation: strait::connector::session::Generation::new(
                std::num::NonZeroU64::new(7).unwrap()
            ),
            sync_cycle: strait::connector::binance::spot::sync::SyncCycle::new(
                std::num::NonZeroU64::new(42).unwrap()
            )
        }
    );
    if !auth {
        assert_eq!(
            calls[1],
            CycleToken {
                connection_generation: strait::connector::session::Generation::new(
                    std::num::NonZeroU64::new(8).unwrap()
                ),
                sync_cycle: strait::connector::binance::spot::sync::SyncCycle::new(
                    std::num::NonZeroU64::new(43).unwrap()
                )
            }
        );
    }
    Stats {
        elapsed,
        attempts: status.attempts,
        received: summary.received,
        generation: status.token.connection_generation.get(),
        cycle: status.token.sync_cycle.get(),
        requests,
        factory_calls: calls.len(),
        cause: status.cause.unwrap(),
        reset,
    }
}
