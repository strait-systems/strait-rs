use futures_util::{SinkExt, StreamExt};
use std::{
    num::{NonZeroU64, NonZeroUsize},
    time::Duration,
};
use strait::connector::session::{
    Failure, Generation, Phase, QueueError, QueueLimits,
    execution::Placement,
    transport::{ApplicationKind, Config, ReaderThread, Session},
};
use tokio::{net::TcpListener, sync::watch};
use tokio_tungstenite::{
    accept_async,
    tungstenite::{Message, client::IntoClientRequest},
};

fn config() -> Config {
    Config {
        queue: QueueLimits {
            messages: 128,
            retained_bytes: 128 * 1024,
            message_bytes: 1024,
        },
        read_buffer_bytes: 4096,
        max_frame_bytes: 1024,
        max_message_bytes: 1024,
        max_write_bytes: 4096,
        dial_timeout: Duration::from_secs(2),
        idle_timeout: Duration::from_secs(2),
        control_timeout: Duration::from_secs(1),
        close_timeout: Duration::from_millis(100),
        check_interval: Duration::from_millis(5),
        max_queue_age: Duration::from_secs(1),
        messages_per_turn: NonZeroUsize::new(8).unwrap(),
        max_turn_time: Duration::from_micros(50),
        application: ApplicationKind::Binary,
    }
}
fn session(port: u16, config: Config) -> (Session, strait::connector::session::transport::Outputs) {
    Session::new(
        format!("ws://127.0.0.1:{port}/")
            .into_client_request()
            .unwrap(),
        Generation::new(NonZeroU64::new(1).unwrap()),
        config,
    )
    .unwrap()
}
async fn established(status: &mut strait::connector::session::StatusReceiver) {
    tokio::time::timeout(Duration::from_secs(3), async {
        while status.current().phase != Phase::Established {
            assert!(status.current().failure.is_none());
            status.changed().await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn fifo_ping_and_cancel_on_dedicated_reader() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (session, mut out) = session(listener.local_addr().unwrap().port(), config());
    let mut reader =
        ReaderThread::start(vec![session], 1, 128 * 1024, Placement::Unpinned).unwrap();
    assert!(matches!(
        reader.join(Duration::ZERO),
        Err(strait::connector::session::transport::ReaderThreadError::Timeout)
    ));
    let (pong_sent, pong_received) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(async move {
        let mut ws = accept_async(listener.accept().await.unwrap().0)
            .await
            .unwrap();
        for n in 0..32u64 {
            ws.send(Message::Binary(n.to_le_bytes().to_vec().into()))
                .await
                .unwrap();
        }
        ws.send(Message::Ping(b"ping".as_slice().into()))
            .await
            .unwrap();
        match ws.next().await.unwrap().unwrap() {
            Message::Pong(bytes) => {
                assert_eq!(&bytes[..], b"ping");
                let _ = pong_sent.send(());
            }
            other => panic!("unexpected {other:?}"),
        }
        while let Some(result) = ws.next().await {
            if matches!(result, Ok(Message::Close(_))) {
                let _ = ws.flush().await;
                break;
            }
        }
    });
    established(&mut out.status).await;
    tokio::time::timeout(Duration::from_secs(3), async {
        let mut next = 0u64;
        while next < 32 {
            match out.input.try_pop().unwrap() {
                Some(input) => {
                    assert_eq!(&input.payload[..], &next.to_le_bytes());
                    next += 1;
                }
                None => tokio::task::yield_now().await,
            }
        }
        // Server must receive automatic pong while the data stream is idle.
        while out
            .monitor
            .snapshot(std::time::Instant::now())
            .unwrap()
            .is_none()
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    tokio::time::timeout(Duration::from_secs(3), pong_received)
        .await
        .unwrap()
        .unwrap();
    reader.request_stop();
    server.await.unwrap();
    let reports = reader.join(Duration::from_secs(3)).unwrap();
    let report = reports.into_iter().next().unwrap().unwrap();
    assert_eq!(report.failure, Failure::Cancelled);
    assert_eq!(report.admitted, 32);
    assert_eq!(report.pings, 1);
    assert_eq!(out.status.current().phase, Phase::Stopped);
    assert_eq!(out.monitor.failure(), Some(Failure::Cancelled));
}

#[tokio::test]
async fn full_queue_and_oversize_fence_without_control_queue() {
    for oversize in [false, true] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut c = config();
        c.queue.messages = 1;
        let (session, mut out) = session(listener.local_addr().unwrap().port(), c);
        let (_stop, cancel) = watch::channel(false);
        let client = tokio::spawn(session.run(cancel));
        let mut ws = accept_async(listener.accept().await.unwrap().0)
            .await
            .unwrap();
        if oversize {
            ws.send(Message::Binary(vec![7; 1025].into()))
                .await
                .unwrap();
        } else {
            ws.send(Message::Binary(vec![1].into())).await.unwrap();
            ws.send(Message::Binary(vec![2].into())).await.unwrap();
        }
        let report = tokio::time::timeout(Duration::from_secs(3), client)
            .await
            .unwrap()
            .unwrap();
        let cause = if oversize {
            Failure::Oversized
        } else {
            Failure::QueueCount
        };
        assert_eq!(report.failure, cause);
        assert_eq!(out.monitor.failure(), Some(cause));
        assert!(matches!(out.input.try_pop(), Err(QueueError::Retired(e)) if e == cause));
    }
}

#[tokio::test]
async fn blackhole_and_handshake_deadline_and_abort_are_fenced() {
    for handshake in [false, true] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut c = config();
        c.dial_timeout = Duration::from_millis(200);
        c.idle_timeout = Duration::from_millis(200);
        let (session, out) = session(listener.local_addr().unwrap().port(), c);
        let (_stop, cancel) = watch::channel(false);
        let client = tokio::spawn(session.run(cancel));
        let stream = listener.accept().await.unwrap().0;
        let (_raw, _ws) = if handshake {
            (Some(stream), None)
        } else {
            (None, Some(accept_async(stream).await.unwrap()))
        };
        let report = tokio::time::timeout(Duration::from_secs(3), client)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(report.failure, Failure::Deadline);
        assert_eq!(out.status.current().failure, Some(Failure::Deadline));
        assert_eq!(out.monitor.failure(), Some(Failure::Deadline));
    }
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (session, mut out) = session(listener.local_addr().unwrap().port(), config());
    let (_stop, cancel) = watch::channel(false);
    let client = tokio::spawn(session.run(cancel));
    let _ws = accept_async(listener.accept().await.unwrap().0)
        .await
        .unwrap();
    established(&mut out.status).await;
    client.abort();
    assert!(client.await.is_err());
    assert_eq!(out.monitor.failure(), Some(Failure::ChildExited));
    assert_eq!(out.status.current().failure, Some(Failure::ChildExited));
}

#[test]
fn rejects_remote_plaintext_and_bad_limits() {
    for endpoint in ["ws://example.com/", "ws://localhost/", "http://127.0.0.1/"] {
        assert!(
            Session::new(
                endpoint.into_client_request().unwrap(),
                Generation::new(NonZeroU64::new(1).unwrap()),
                config()
            )
            .is_err()
        );
    }
    let mut c = config();
    c.max_write_bytes = 0;
    assert!(
        Session::new(
            "wss://example.com/".into_client_request().unwrap(),
            Generation::new(NonZeroU64::new(1).unwrap()),
            c
        )
        .is_err()
    );
}

#[tokio::test]
async fn fragmented_binary_and_text_then_clean_close() {
    use tokio_tungstenite::tungstenite::protocol::frame::{
        Frame,
        coding::{Data, OpCode},
    };
    for kind in [ApplicationKind::Binary, ApplicationKind::Text] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut c = config();
        c.application = kind;
        let (session, mut out) = session(listener.local_addr().unwrap().port(), c);
        let (_stop, cancel) = watch::channel(false);
        let client = tokio::spawn(session.run(cancel));
        let mut server = accept_async(listener.accept().await.unwrap().0)
            .await
            .unwrap();
        let opcode = match kind {
            ApplicationKind::Binary => Data::Binary,
            ApplicationKind::Text => Data::Text,
        };
        server
            .send(Message::Frame(Frame::message(
                vec![0xe2],
                OpCode::Data(opcode),
                false,
            )))
            .await
            .unwrap();
        server
            .send(Message::Frame(Frame::message(
                vec![0x82, 0xac],
                OpCode::Data(Data::Continue),
                true,
            )))
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                if let Some(input) = out.input.try_pop().unwrap() {
                    assert_eq!(&input.payload[..], "€".as_bytes());
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        server.close(None).await.unwrap();
        let report = tokio::time::timeout(Duration::from_secs(3), client)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(report.failure, Failure::PeerClosed);
        assert_eq!(report.admitted, 1);
        assert_eq!(out.status.current().phase, Phase::Stopped);
    }
}

#[tokio::test]
async fn full_connection_does_not_cancel_healthy_neighbor() {
    let noisy = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let healthy = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut c = config();
    c.queue.messages = 1;
    let (a, a_out) = session(noisy.local_addr().unwrap().port(), c);
    let (b, mut b_out) = session(healthy.local_addr().unwrap().port(), config());
    let mut reader = ReaderThread::start(vec![a, b], 2, 256 * 1024, Placement::Unpinned).unwrap();
    let mut noisy = accept_async(noisy.accept().await.unwrap().0).await.unwrap();
    let mut healthy = accept_async(healthy.accept().await.unwrap().0)
        .await
        .unwrap();
    for _ in 0..16 {
        if noisy.send(Message::Binary(vec![7].into())).await.is_err() {
            break;
        }
    }
    healthy
        .send(Message::Binary(b"healthy".as_slice().into()))
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(3), async {
        while a_out.monitor.failure().is_none() {
            tokio::task::yield_now().await;
        }
        loop {
            if let Some(input) = b_out.input.try_pop().unwrap() {
                assert_eq!(&input.payload[..], b"healthy");
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(a_out.monitor.failure(), Some(Failure::QueueCount));
    assert_eq!(b_out.monitor.failure(), None);
    reader.request_stop();
    let reports = reader.join(Duration::from_secs(3)).unwrap();
    assert_eq!(reports[0].as_ref().unwrap().failure, Failure::QueueCount);
    assert_eq!(reports[1].as_ref().unwrap().failure, Failure::Cancelled);
}

#[tokio::test]
async fn abrupt_peer_and_cancellation_during_handshake() {
    for case in 0..3 {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (session, out) = session(listener.local_addr().unwrap().port(), config());
        let (stop, cancel) = watch::channel(false);
        let client = tokio::spawn(session.run(cancel));
        let raw = listener.accept().await.unwrap().0;
        let expected = if case == 0 {
            let ws = accept_async(raw).await.unwrap();
            drop(ws); // No WebSocket close handshake.
            Failure::PeerClosed
        } else {
            if case == 1 {
                stop.send_replace(true);
            } else {
                drop(stop);
            }
            // Keep the accepted TCP stream alive until cancellation is reported.
            let report = tokio::time::timeout(Duration::from_secs(3), client)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(report.failure, Failure::Cancelled);
            assert_eq!(out.status.current().phase, Phase::Stopped);
            drop(raw);
            continue;
        };
        let report = tokio::time::timeout(Duration::from_secs(3), client)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(report.failure, expected);
        assert_eq!(out.monitor.failure(), Some(expected));
    }
}
