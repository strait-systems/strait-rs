//! Offline tungstenite receive comparison. Not a network or end-to-end latency test.
#[path = "support/pair_allocations.rs"]
mod allocations;
use std::{hint::black_box, io::Cursor, time::Instant};
use tokio_tungstenite::tungstenite::{
    Message, WebSocket,
    protocol::{Role, WebSocketConfig},
};

struct ProbeStream<'a>(Cursor<&'a [u8]>);
impl std::io::Read for ProbeStream<'_> {
    fn read(&mut self, output: &mut [u8]) -> std::io::Result<usize> {
        std::io::Read::read(&mut self.0, output)
    }
}
impl std::io::Write for ProbeStream<'_> {
    fn write(&mut self, input: &[u8]) -> std::io::Result<usize> {
        Ok(input.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let retain: usize = std::env::args()
        .nth(1)
        .map_or(Ok(10000), |arg| arg.parse())?;
    if retain > 10000 {
        return Err("retain window exceeds 10000".into());
    }
    let instrumented = std::env::var_os("STRAIT_PROFILE_ALLOCATIONS").is_some();
    for size in [100usize, 4096] {
        let count = 10000;
        let mut wire = Vec::with_capacity(count * (size + 4));
        for _ in 0..count {
            wire.push(0x82);
            if size < 126 {
                wire.push(u8::try_from(size)?);
            } else {
                wire.push(126);
                wire.extend_from_slice(&u16::try_from(size)?.to_be_bytes());
            }
            wire.resize(wire.len() + size, 7);
        }
        for copy in [false, true, true, false] {
            if instrumented {
                allocations::start();
            }
            let start = Instant::now();
            let (mut tx, mut rx) = rtrb::RingBuffer::new(retain.max(1));
            let mut queued = 0;
            let mut socket = WebSocket::from_raw_socket(
                ProbeStream(Cursor::new(wire.as_slice())),
                Role::Client,
                Some(
                    WebSocketConfig::default()
                        .read_buffer_size(16384)
                        .max_frame_size(Some(8192))
                        .max_message_size(Some(8192)),
                ),
            );
            for _ in 0..count {
                let Message::Binary(payload) = socket.read()? else {
                    return Err("expected binary".into());
                };
                let payload = if copy {
                    bytes::Bytes::copy_from_slice(&payload)
                } else {
                    payload
                };
                if retain > 0 && queued == retain {
                    black_box(rx.pop().map_err(|_| "probe empty")?);
                    queued -= 1;
                }
                tx.push(payload).map_err(|_| "probe full")?;
                queued += 1;
                if retain == 0 {
                    black_box(rx.pop().map_err(|_| "probe empty")?);
                    queued -= 1;
                }
            }
            drop(socket);
            let read_elapsed = start.elapsed();
            let label = if copy { "copy_queued" } else { "native_queued" };
            // Snapshot with the queue still holding messages; ring storage is included.
            allocations::report(label, count as u64, read_elapsed);
            println!(
                "payload_bytes={size} retained_payloads={queued} mode={label} instrumented={instrumented}"
            );
            for _ in 0..queued {
                black_box(rx.pop().map_err(|_| "probe empty")?);
            }
            drop(tx);
            drop(rx);
        }
    }
    Ok(())
}
