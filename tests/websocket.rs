#[path = "support/idle.rs"]
mod idle;
#[path = "support/websocket.rs"]
mod support;
use std::{
    io::{Read, Write},
    net::TcpListener,
    sync::mpsc::{SyncSender, sync_channel},
    thread,
    time::{Duration, Instant},
};
use strait::{
    connector::{
        pipeline::{
            Control, IdleStrategy, Pipeline, Reader, ReaderEvent, Writer,
            queue::{DepthInput, Limits, Loss, ReaderConfig, ReaderQueue, Source},
        },
        websocket::{Disconnect, TransportError, WebSocketReader},
    },
    runtime::{Worker, WorkerExit},
};
use support::{LIMITS, SOURCE, WAIT, pair, runtime};
use tokio_tungstenite::tungstenite::Message;

#[test]
fn rejects_invalid_settings_and_times_out_a_silent_upgrade() {
    let driver = runtime();
    for endpoint in [
        "http://127.0.0.1/",
        "ws://localhost/",
        "ws://192.0.2.1/",
        "wss://key@example.com/",
        "ws://127.0.0.1:0/",
        "ws://127.0.0.1:65536/",
    ] {
        assert_eq!(
            driver
                .block_on(WebSocketReader::connect(SOURCE, endpoint, LIMITS))
                .err(),
            Some(TransportError::Configuration)
        );
    }
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("ws://{}/", listener.local_addr().unwrap());
    let mut limits = LIMITS;
    limits.frame_bytes = 0;
    assert_eq!(
        driver
            .block_on(WebSocketReader::connect(SOURCE, &endpoint, limits))
            .err(),
        Some(TransportError::Configuration)
    );
    limits = LIMITS;
    limits.dial_timeout = Duration::from_millis(50);
    assert_eq!(
        driver
            .block_on(WebSocketReader::connect(SOURCE, &endpoint, limits))
            .err(),
        Some(TransportError::Timeout)
    );
}

fn await_loss(reader: &mut WebSocketReader) -> Disconnect {
    let deadline = Instant::now() + WAIT;
    loop {
        assert!(Instant::now() < deadline);
        if let Control::Ready(ReaderEvent::Disconnected(source)) =
            reader.poll_control(SOURCE).unwrap()
        {
            assert_eq!(source, SOURCE);
            reader.stop_generation(source);
            assert!(matches!(reader.poll_control(source), Ok(Control::Idle)));
            return reader.disconnect_reason().unwrap();
        }
        assert!(reader.poll_depth(SOURCE).unwrap().is_none());
        thread::park_timeout(Duration::from_millis(10));
    }
}

#[test]
fn bounds_frames_and_reassembled_messages_and_rejects_text() {
    let driver = runtime();
    let mut limits = LIMITS;
    limits.frame_bytes = 4;
    limits.message_bytes = 6;
    for (wire, reason) in [
        (&[0x82, 5, 1, 2, 3, 4, 5][..], Disconnect::Oversized),
        (
            &[0x02, 4, 1, 2, 3, 4, 0x80, 3, 5, 6, 7],
            Disconnect::Oversized,
        ),
        (&[0x81, 1, b'a'], Disconnect::Protocol),
        (&[0x80, 0], Disconnect::Protocol),
    ] {
        let (mut server, mut reader) = pair(&driver, limits);
        server.get_mut().write_all(wire).unwrap();
        assert_eq!(await_loss(&mut reader), reason);
    }
}

#[test]
fn generation_mismatch_and_shutdown_cannot_deliver_input() {
    let driver = runtime();
    let (mut server, mut reader) = pair(&driver, LIMITS);
    let stale = Source {
        generation: 6,
        ..SOURCE
    };
    assert_eq!(
        reader.poll_depth(stale).unwrap_err(),
        TransportError::WrongSource
    );
    reader.stop_generation(stale);
    assert!(matches!(
        reader.poll_control(SOURCE),
        Ok(Control::IdleUntil(_))
    ));
    server.send(Message::binary(vec![1])).unwrap();
    reader.stop_generation(SOURCE);
    assert!(reader.poll_depth(SOURCE).unwrap().is_none());
    assert!(matches!(reader.poll_control(SOURCE), Ok(Control::Idle)));
}

#[test]
fn idle_deadline_and_abrupt_eof_retire_the_connection() {
    let driver = runtime();
    let mut limits = LIMITS;
    limits.idle_timeout = Duration::from_millis(20);
    let (_server, mut reader) = pair(&driver, limits);
    assert_eq!(await_loss(&mut reader), Disconnect::Idle);
    let (server, mut reader) = pair(&driver, LIMITS);
    drop(server);
    assert!(matches!(
        await_loss(&mut reader),
        Disconnect::ConnectionLost
    ));
}

/// Report delivery and invalidation in worker order without blocking it.
struct Recorder(SyncSender<Option<Vec<u8>>>);

impl Writer for Recorder {
    type Error = TransportError;
    fn process_depth(&mut self, input: DepthInput, _: &ReaderQueue) -> Result<(), Self::Error> {
        self.0.try_send(Some(input.payload().to_vec())).unwrap();
        Ok(())
    }
    fn invalidate_source(&mut self, source: Source, loss: Loss) -> Result<(), Self::Error> {
        assert_eq!((source, loss), (SOURCE, Loss::Disconnected));
        self.0.try_send(None).unwrap();
        Ok(())
    }
    fn shutdown(&mut self) {}
}

/// Start the real pipeline after the upgrade, keeping the driver on the caller.
fn start_pipeline(
    reader: WebSocketReader,
    writer: impl Writer<Error = TransportError> + Send + 'static,
    strategy: IdleStrategy,
) -> Worker<TransportError> {
    let mut worker = Worker::spawn(move |_| {
        let limits = Limits {
            items: 2,
            retained_bytes: 16384,
        };
        let config = ReaderConfig::new(SOURCE.generation, limits).unwrap();
        Ok(Pipeline::new(limits, vec![(config, reader)], writer)
            .unwrap()
            .with_idle_strategy(strategy)
            .into_run())
    })
    .unwrap();
    assert_eq!(
        worker.startup_until(Instant::now() + WAIT),
        strait::runtime::Startup::Ready
    );
    worker
}

#[test]
fn pipeline_wakes_for_fragmented_depth_ping_and_close() {
    for strategy in [
        IdleStrategy::Park,
        IdleStrategy::BusyPoll,
        IdleStrategy::PollThenPark {
            idle_poll_duration: Duration::from_micros(20),
        },
    ] {
        check_control_delivery(strategy);
    }
}

/// Exercise control replies, ordered delivery and invalidation for each wait mode.
fn check_control_delivery(strategy: IdleStrategy) {
    let driver = runtime();
    let (mut server, reader) = pair(&driver, LIMITS);
    let (sender, events) = sync_channel(3);
    let worker = start_pipeline(reader, Recorder(sender), strategy);
    server
        .get_mut()
        .write_all(&[0x02, 2, 1, 2, 0x89, 1, 42, 0x80, 1, 3])
        .unwrap();
    assert_eq!(server.read().unwrap(), Message::Pong(vec![42].into()));
    assert_eq!(events.recv_timeout(WAIT).unwrap(), Some(vec![1, 2, 3]));
    server.send(Message::binary(vec![4])).unwrap();
    assert_eq!(events.recv_timeout(WAIT).unwrap(), Some(vec![4]));
    server.close(None).unwrap();
    assert_eq!(events.recv_timeout(WAIT).unwrap(), None);
    assert!(matches!(server.read(), Ok(Message::Close(_))));
    assert_eq!(
        worker
            .shutdown()
            .unwrap()
            .wait_until(Instant::now() + WAIT)
            .unwrap()
            .unwrap(),
        WorkerExit::Finished(Ok(()))
    );
}

#[test]
fn failed_tls_and_http_upgrade_do_not_fall_back() {
    let driver = runtime();
    for (scheme, expected) in [
        ("ws", TransportError::Upgrade),
        ("wss", TransportError::Connection),
    ] {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = format!("{scheme}://{}/", listener.local_addr().unwrap());
        let server = thread::spawn(move || {
            let (mut tcp, _) = listener.accept().unwrap();
            tcp.set_read_timeout(Some(WAIT)).unwrap();
            let mut request = [0; 4096];
            assert!(tcp.read(&mut request).unwrap() > 0);
            tcp.write_all(b"HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\n\r\n")
                .unwrap();
        });
        assert_eq!(
            driver
                .block_on(WebSocketReader::connect(SOURCE, &endpoint, LIMITS))
                .err(),
            Some(expected)
        );
        server.join().unwrap();
    }
}

#[test]
fn cancelling_upgrade_drops_the_socket() {
    let driver = runtime();
    driver.block_on(async {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("ws://{}/", listener.local_addr().unwrap());
        let mut dialing = Box::pin(WebSocketReader::connect(SOURCE, &endpoint, LIMITS));
        let (tcp, _) = tokio::select! {
            accepted=listener.accept()=>accepted.unwrap(),
            _=&mut dialing=>panic!("upgrade unexpectedly completed"),
        };
        drop(dialing);
        tokio::time::timeout(WAIT, async {
            let mut buffer = [0; 1024];
            loop {
                tcp.readable().await.unwrap();
                match tcp.try_read(&mut buffer) {
                    Ok(0) => break,
                    Ok(_) => continue,
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => continue,
                    Err(error) => panic!("{error}"),
                }
            }
        })
        .await
        .unwrap();
    });
}

#[test]
fn empty_continuations_yield_before_the_final_fragment() {
    let driver = runtime();
    let (mut server, mut reader) = pair(&driver, LIMITS);
    let mut wire = vec![0; 32768];
    wire[0] = 0x02;
    wire.extend_from_slice(&[0x80, 1, 9]);
    server.get_mut().write_all(&wire).unwrap();
    assert!(reader.poll_depth(SOURCE).unwrap().is_none());
    let deadline = Instant::now() + WAIT;
    loop {
        assert!(Instant::now() < deadline);
        if let Some(message) = reader.poll_depth(SOURCE).unwrap() {
            assert_eq!(message.payload, [9]);
            break;
        }
        thread::park_timeout(Duration::from_millis(10));
    }
}

const WARMUP: usize = 1_000;
const TOTAL: usize = WARMUP + 10_000;
const PERIOD: Duration = Duration::from_micros(200);

/// Retain receipt and writer entry times without a channel operation per frame.
struct ArrivalRecorder {
    arrivals: Vec<(Instant, Instant)>,
    done: SyncSender<Vec<(Instant, Instant)>>,
}

impl Writer for ArrivalRecorder {
    type Error = TransportError;

    /// Check the sequence before handing off the complete sample set.
    fn process_depth(&mut self, input: DepthInput, _: &ReaderQueue) -> Result<(), Self::Error> {
        let entry = Instant::now();
        assert_eq!(input.payload().len(), 98);
        assert_eq!(
            input.payload()[..8],
            (self.arrivals.len() as u64).to_le_bytes()
        );
        self.arrivals.push((input.received_at(), entry));
        if self.arrivals.len() == TOTAL {
            self.done
                .try_send(std::mem::take(&mut self.arrivals))
                .unwrap();
        }
        Ok(())
    }

    fn invalidate_source(&mut self, source: Source, loss: Loss) -> Result<(), Self::Error> {
        panic!("unexpected loss on {source:?}: {loss:?}")
    }

    fn shutdown(&mut self) {}
}

#[test]
#[ignore = "release-only independent WebSocket arrivals"]
fn scheduled_websocket_arrivals() {
    let strategy = idle::idle_strategy();
    let driver = runtime();
    let (mut server, reader) = pair(&driver, LIMITS);
    let (done, results) = sync_channel(1);
    let writer = ArrivalRecorder {
        arrivals: Vec::with_capacity(TOTAL),
        done,
    };
    let worker = start_pipeline(reader, writer, strategy);
    let mut writes = Vec::with_capacity(TOTAL);
    let mut frame = [0_u8; 100];
    frame[..2].copy_from_slice(&[0x82, 98]);
    let start = Instant::now();
    for sequence in 0..TOTAL {
        frame[2..10].copy_from_slice(&(sequence as u64).to_le_bytes());
        let scheduled = start + PERIOD * sequence as u32;
        if let Some(delay) = scheduled.checked_duration_since(Instant::now()) {
            thread::sleep(delay);
        }
        writes.push((scheduled, Instant::now()));
        server.get_mut().write_all(&frame).unwrap();
    }
    let arrivals = results.recv_timeout(WAIT).unwrap();
    assert_eq!(
        worker
            .shutdown()
            .unwrap()
            .wait_until(Instant::now() + WAIT)
            .unwrap()
            .unwrap(),
        WorkerExit::Finished(Ok(()))
    );
    let elapsed = arrivals.last().unwrap().1 - start;
    println!(
        "{strategy:?} delivered={} elapsed={elapsed:?}",
        arrivals.len()
    );
    let mut samples: [Vec<Duration>; 4] =
        std::array::from_fn(|_| Vec::with_capacity(TOTAL - WARMUP));
    for ((scheduled, write), (receipt, entry)) in writes.into_iter().zip(arrivals).skip(WARMUP) {
        samples[0].push(write - scheduled);
        samples[1].push(receipt - write);
        samples[2].push(entry - receipt);
        samples[3].push(entry - scheduled);
    }
    for (label, mut durations) in ["sender", "write_to_receipt", "fifo", "scheduled_to_writer"]
        .into_iter()
        .zip(samples)
    {
        durations.sort_unstable();
        let quantiles = [500, 950, 990, 999, 1000]
            .map(|rank| durations[(rank * durations.len()).div_ceil(1000) - 1]);
        println!("{label} p50/95/99/99.9/max={quantiles:?}");
    }
}
