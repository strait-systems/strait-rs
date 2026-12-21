//! Regression coverage for receive-buffer reserve experiments.
use std::io::{self, Cursor, Read, Write};
use tokio_tungstenite::tungstenite::{
    Error, Message, WebSocket,
    protocol::{Role, WebSocketConfig},
};
struct Chunks {
    input: Cursor<Vec<u8>>,
    step: usize,
    block: bool,
    output: Vec<u8>,
}
impl Read for Chunks {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        if self.block {
            self.block = false;
            return Err(io::ErrorKind::WouldBlock.into());
        }
        self.block = true;
        let n = out.len().min(self.step);
        self.input.read(&mut out[..n])
    }
}
impl Write for Chunks {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        self.output.extend_from_slice(data);
        Ok(data.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
fn frame(wire: &mut Vec<u8>, opcode: u8, data: &[u8]) {
    wire.push(opcode);
    if data.len() < 126 {
        wire.push(data.len() as u8);
    } else {
        wire.push(126);
        wire.extend_from_slice(&(data.len() as u16).to_be_bytes());
    }
    wire.extend_from_slice(data);
}
fn socket(
    wire: Vec<u8>,
    step: usize,
    buffer: usize,
    frame_limit: usize,
    message_limit: usize,
) -> WebSocket<Chunks> {
    WebSocket::from_raw_socket(
        Chunks {
            input: Cursor::new(wire),
            step,
            block: true,
            output: Vec::new(),
        },
        Role::Client,
        Some(
            WebSocketConfig::default()
                .read_buffer_size(buffer)
                .max_frame_size(Some(frame_limit))
                .max_message_size(Some(message_limit)),
        ),
    )
}
fn next(ws: &mut WebSocket<Chunks>) -> Result<Message, Error> {
    for _ in 0..100000 {
        match ws.read() {
            Err(Error::Io(e)) if e.kind() == io::ErrorKind::WouldBlock => {}
            result => return result,
        }
    }
    panic!("bounded retry limit reached");
}
#[test]
fn partial_reads_would_block_and_exact_limits() {
    for step in [1, 2, 7, 64, 8192] {
        for buffer in [1, 14, 128, 16384] {
            let mut wire = Vec::new();
            let sizes = [0, 1, 100, 125, 126, 4096, 8192];
            for size in sizes {
                frame(&mut wire, 0x82, &vec![7; size]);
            }
            let mut ws = socket(wire, step, buffer, 8192, 8192);
            for size in sizes {
                let Message::Binary(data) = next(&mut ws).unwrap() else {
                    panic!("expected binary")
                };
                assert_eq!(data.as_ref(), vec![7; size]);
            }
        }
    }
}
#[test]
fn fragmented_with_ping_and_split_utf8() {
    for step in [1, 7, 4096] {
        let mut wire = Vec::new();
        frame(&mut wire, 0x02, b"abc");
        frame(&mut wire, 0x89, b"p");
        frame(&mut wire, 0x80, b"def");
        frame(&mut wire, 0x01, &[0xe2]);
        frame(&mut wire, 0x80, &[0x82, 0xac]);
        let mut ws = socket(wire, step, 14, 16, 16);
        assert!(matches!(next(&mut ws).unwrap(), Message::Ping(_)));
        assert_eq!(next(&mut ws).unwrap().into_data().as_ref(), b"abcdef");
        assert_eq!(next(&mut ws).unwrap().into_text().unwrap().as_str(), "€");
        assert!(!ws.get_ref().output.is_empty());
    }
}
#[test]
fn oversized_frame_and_assembled_message_rejected() {
    let mut wire = Vec::new();
    frame(&mut wire, 0x82, &[7; 17]);
    assert!(matches!(
        next(&mut socket(wire, 1, 1, 16, 32)),
        Err(Error::Capacity(_))
    ));
    let mut wire = Vec::new();
    frame(&mut wire, 0x02, b"abc");
    frame(&mut wire, 0x80, b"def");
    assert!(matches!(
        next(&mut socket(wire, 1, 1, 16, 5)),
        Err(Error::Capacity(_))
    ));
}
#[test]
fn partial_payload_eof_is_error() {
    let mut wire = vec![0x82, 100];
    wire.extend([7; 20]);
    assert!(next(&mut socket(wire, 7, 14, 128, 128)).is_err());
}
