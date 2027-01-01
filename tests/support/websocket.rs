//! A real HTTP upgrade and local server. The Tokio driver stays alive while
//! the client is polled on a separate, synchronous pipeline thread.
use std::{
    net::{TcpListener, TcpStream},
    thread,
    time::Duration,
};
use strait::connector::{
    pipeline::queue::Source,
    websocket::{Limits, WebSocketReader},
};
use tokio::runtime::{Builder, Runtime};
use tokio_tungstenite::tungstenite::{WebSocket, accept};

pub const SOURCE: Source = Source {
    slot_index: 0,
    generation: 7,
};
pub const WAIT: Duration = Duration::from_secs(5);
pub const LIMITS: Limits = Limits {
    frame_bytes: 4096,
    message_bytes: 4096,
    dial_timeout: WAIT,
    idle_timeout: WAIT,
    pong_flush_timeout: WAIT,
};

pub fn runtime() -> Runtime {
    Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap()
}

pub fn pair(runtime: &Runtime, limits: Limits) -> (WebSocket<TcpStream>, WebSocketReader) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("ws://{}/depth", listener.local_addr().unwrap());
    let server = thread::spawn(move || {
        let (tcp, _) = listener.accept().unwrap();
        tcp.set_read_timeout(Some(WAIT)).unwrap();
        tcp.set_write_timeout(Some(WAIT)).unwrap();
        tcp.set_nodelay(true).unwrap();
        accept(tcp).unwrap()
    });
    let reader = runtime
        .block_on(WebSocketReader::connect(SOURCE, &endpoint, limits))
        .unwrap();
    (server.join().unwrap(), reader)
}
