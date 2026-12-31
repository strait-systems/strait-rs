//! Closed-loop transport cost including a single server write per burst.
#[path = "websocket.rs"]
mod websocket;
use std::{hint::black_box, io::Write, net::TcpStream, thread, time::Instant};
use strait::connector::{
    pipeline::{Control, Reader},
    websocket::WebSocketReader,
};
use tokio::runtime::Runtime;
use tokio_tungstenite::tungstenite::WebSocket;
use websocket::{LIMITS, SOURCE, WAIT};

/// Retain the driver and prebuilt server frames across measured turns.
pub struct Burst {
    server: WebSocket<TcpStream>,
    reader: WebSocketReader,
    wire: Vec<u8>,
    messages: u8,
    payload_bytes: usize,
    _driver: Runtime,
}

impl Burst {
    /// Encode short or 16-bit-length server frames with an order marker.
    pub fn new(messages: u8, payload_bytes: u16) -> Self {
        let driver = websocket::runtime();
        let (server, reader) = websocket::pair(&driver, LIMITS);
        let mut wire = Vec::new();
        for sequence in 0..messages {
            wire.push(0x82);
            if payload_bytes <= 125 {
                wire.push(payload_bytes as u8);
            } else {
                wire.push(126);
                wire.extend_from_slice(&payload_bytes.to_be_bytes());
            }
            wire.resize(wire.len() + usize::from(payload_bytes), sequence);
        }
        Self {
            server,
            reader,
            wire,
            messages,
            payload_bytes: usize::from(payload_bytes),
            _driver: driver,
        }
    }

    /// Validate every delivered payload and drop it on the receiving thread.
    pub fn transfer(&mut self) {
        let deadline = Instant::now() + WAIT;
        self.server.get_mut().write_all(&self.wire).unwrap();
        for sequence in 0..self.messages {
            loop {
                assert!(matches!(
                    self.reader.poll_control(SOURCE),
                    Ok(Control::IdleUntil(_))
                ));
                if let Some(message) = self.reader.poll_depth(SOURCE).unwrap() {
                    assert_eq!(message.payload.len(), self.payload_bytes);
                    assert_eq!(message.payload.first(), Some(&sequence));
                    black_box(message);
                    break;
                }
                let remaining = deadline
                    .checked_duration_since(Instant::now())
                    .expect("stalled receiver");
                thread::park_timeout(remaining);
            }
        }
    }
}
