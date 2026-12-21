//! Version-specific regression evidence for tungstenite 0.28 receive ownership.
use std::io::Cursor;
use tokio_tungstenite::tungstenite::{
    Message, WebSocket,
    protocol::{Role, WebSocketConfig},
};

#[test]
fn unfragmented_messages_share_the_configured_read_allocation() {
    let mut wire = Vec::new();
    for value in [1, 2] {
        wire.extend_from_slice(&[0x82, 100]);
        wire.extend([value; 100]);
    }
    let mut socket = WebSocket::from_raw_socket(
        Cursor::new(wire),
        Role::Client,
        Some(WebSocketConfig::default().read_buffer_size(65536)),
    );
    let Message::Binary(first) = socket.read().unwrap() else {
        panic!("binary expected")
    };
    let Message::Binary(second) = socket.read().unwrap() else {
        panic!("binary expected")
    };
    assert_eq!(first.len(), 100);
    assert_eq!(second.as_ptr() as usize - first.as_ptr() as usize, 102);
    assert!(!first.is_unique());
    drop(socket);
    assert!(!first.is_unique()); // The other message still shares this allocation.
    drop(second);
    assert!(first.is_unique());
    // Recover the now-exclusive Vec for inspection only; production must not rely
    // on this introspection while the read buffer or other messages still share it.
    let recovered: Vec<u8> = first.into();
    assert!(recovered.capacity() >= 65536);
}

#[test]
fn fragmented_binary_uses_a_separate_assembly_allocation() {
    // Non-final binary fragment, followed by final continuation.
    let mut wire = vec![0x02, 100];
    wire.extend([1; 100]);
    wire.extend_from_slice(&[0x80, 100]);
    wire.extend([2; 100]);
    let mut socket = WebSocket::from_raw_socket(
        Cursor::new(wire),
        Role::Client,
        Some(WebSocketConfig::default().read_buffer_size(65536)),
    );
    let Message::Binary(payload) = socket.read().unwrap() else {
        panic!("binary expected")
    };
    assert_eq!(payload.len(), 200);
    assert!(payload.is_unique()); // Assembled Vec, not a slice of the socket read buffer.
    assert_eq!(&payload[..100], &[1; 100]);
    assert_eq!(&payload[100..], &[2; 100]);
    let recovered: Vec<u8> = payload.into();
    assert!(recovered.capacity() >= 200);
}
