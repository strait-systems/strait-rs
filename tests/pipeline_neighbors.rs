//! Loopback WebSocket frames and real reader FIFOs. No exchange or live book.
use std::{
    io::ErrorKind,
    net::{TcpListener, TcpStream},
    thread,
    time::{Duration, Instant},
};
use strait::connector::pipeline::queue::{Limits, ReaderQueue, Source};
use tokio_tungstenite::tungstenite::{
    Error, Message, WebSocket,
    protocol::{Role, WebSocketConfig},
};

const PERIOD: Duration = Duration::from_micros(200);
const BATCH: usize = 32;
const BTC: u8 = 0;
const ETH: u8 = 1;

#[derive(Debug, Clone, Copy)]
enum Layout {
    Shared,
    Split,
    Workers,
}

type Socket = WebSocket<TcpStream>;

fn loopback() -> (Socket, Socket) {
    let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
    let client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    let (server, peer) = listener.accept().unwrap();
    assert_eq!(peer, client.local_addr().unwrap());
    server.set_nodelay(true).unwrap();
    server
        .set_write_timeout(Some(Duration::from_secs(2)))
        .unwrap();
    client.set_nonblocking(true).unwrap();
    let config = WebSocketConfig::default()
        .max_frame_size(Some(4096))
        .max_message_size(Some(4096));
    (
        WebSocket::from_raw_socket(server, Role::Server, Some(config)),
        WebSocket::from_raw_socket(client, Role::Client, Some(config)),
    )
}

fn frame(instrument: u8, sequence: u32) -> Message {
    let mut payload = vec![instrument; if instrument == BTC { 2098 } else { 98 }];
    payload[1..5].copy_from_slice(&sequence.to_le_bytes());
    Message::Binary(payload.into())
}

#[derive(Default)]
struct Samples {
    delivered: [u32; 2],
    scheduled: Vec<Duration>,
    residence: Vec<Duration>,
}

fn receive(
    mut sockets: Vec<Socket>,
    expected: u32,
    start: Instant,
    warmup: u32,
    ticks: u32,
) -> Samples {
    let limits = Limits {
        items: BATCH,
        retained_bytes: BATCH * 4096,
    };
    let mut queues: Vec<_> = (0..sockets.len())
        .map(|slot_index| {
            ReaderQueue::new(
                Source {
                    slot_index,
                    generation: 1,
                },
                limits,
            )
            .unwrap()
        })
        .collect();
    let sources: Vec<_> = queues.iter().map(ReaderQueue::source).collect();
    let mut samples = Samples {
        scheduled: Vec::with_capacity(ticks as usize),
        residence: Vec::with_capacity(ticks as usize),
        ..Samples::default()
    };
    let deadline = start + PERIOD * ticks + Duration::from_secs(5);
    let mut remaining = expected;
    while remaining > 0 {
        assert!(Instant::now() < deadline, "undelivered frames: {remaining}");
        for ((socket, queue), source) in sockets.iter_mut().zip(&mut queues).zip(&sources) {
            while queue.can_receive() {
                match socket.read() {
                    Ok(Message::Binary(bytes)) => {
                        let received_at = Instant::now();
                        queue.enqueue(*source, received_at, bytes.into()).unwrap();
                    }
                    Err(Error::Io(error)) if error.kind() == ErrorKind::WouldBlock => break,
                    unexpected => panic!("unexpected loopback read: {unexpected:?}"),
                }
            }
        }
        // One frame per reader per round, preserving order within each FIFO.
        while queues.iter().any(|queue| queue.depth() > 0) {
            for queue in &mut queues {
                let Some(input) = queue.dequeue().unwrap() else {
                    continue;
                };
                let dequeued = Instant::now();
                let payload = input.payload();
                let instrument = payload[0];
                let sequence = u32::from_le_bytes(payload[1..5].try_into().unwrap());
                let count = &mut samples.delivered[usize::from(instrument)];
                assert_eq!(sequence, *count);
                *count += 1;
                remaining -= 1;
                if instrument == ETH && sequence >= warmup {
                    samples
                        .scheduled
                        .push(dequeued - (start + PERIOD * sequence));
                    samples.residence.push(dequeued - input.received_at());
                }
            }
        }
    }
    samples
}

fn run(layout: Layout, burst: u32, warmup: u32, measured: u32) {
    let ticks = warmup + measured;
    let (mut sender, receiver) = loopback();
    let mut receivers = vec![receiver];
    let mut eth_sender = match layout {
        Layout::Shared => None,
        _ => {
            let (sender, receiver) = loopback();
            receivers.push(receiver);
            Some(sender)
        }
    };
    let start = Instant::now() + Duration::from_millis(10);
    let workers = if matches!(layout, Layout::Workers) {
        let eth = receivers.pop().unwrap();
        vec![(receivers, ticks * burst), (vec![eth], ticks)]
    } else {
        vec![(receivers, ticks * (burst + 1))]
    };
    let handles: Vec<_> = workers
        .into_iter()
        .map(|(sockets, expected)| {
            thread::spawn(move || receive(sockets, expected, start, warmup, ticks))
        })
        .collect();

    for tick in 0..ticks {
        let scheduled = start + PERIOD * tick;
        while Instant::now() < scheduled {
            std::hint::spin_loop();
        }
        for offset in 0..burst {
            sender.write(frame(BTC, tick * burst + offset)).unwrap();
        }
        // Keep BTC ahead of ETH at the sender in every layout.
        if let Some(eth) = &mut eth_sender {
            if burst > 0 {
                sender.flush().unwrap();
            }
            eth.send(frame(ETH, tick)).unwrap();
        } else {
            sender.send(frame(ETH, tick)).unwrap();
        }
    }

    let mut delivered = [0; 2];
    for handle in handles {
        let mut samples = handle.join().unwrap();
        for (total, count) in delivered.iter_mut().zip(samples.delivered) {
            *total += count;
        }
        if samples.delivered[1] > 0 {
            for (stage, times) in [
                ("scheduled", &mut samples.scheduled),
                ("fifo", &mut samples.residence),
            ] {
                assert_eq!(times.len(), measured as usize);
                times.sort_unstable();
                let percentiles = [500, 950, 990, 999, 1000]
                    .map(|rank| times[(times.len() * rank).div_ceil(1000) - 1].as_nanos());
                println!(
                    "{layout:?} burst={burst} ETH n={measured} {stage} p50/p95/p99/p99.9/max ns={percentiles:?}"
                );
            }
        }
    }
    assert_eq!(delivered, [ticks * burst, ticks]);
}

#[test]
fn ordered_delivery_during_neighbor_bursts() {
    for layout in [Layout::Shared, Layout::Split, Layout::Workers] {
        run(layout, 32, 2, 16);
    }
}

#[test]
#[ignore = "release-only loopback latency experiment"]
fn neighbor_latency() {
    for burst in [0, 8, 32] {
        for layout in [Layout::Shared, Layout::Split, Layout::Workers] {
            run(layout, burst, 1000, 10_000);
        }
    }
}
