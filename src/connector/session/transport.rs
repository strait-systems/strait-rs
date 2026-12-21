//! Single-attempt supervised receive transport. Does not establish subscription/book validity.
use super::{
    Backlog, Failure, Generation, InputReceiver, InputSender, Lifecycle, Payload, Phase,
    QueueError, QueueLimits, QueueMonitor, SessionInput, StatusReceiver, queue,
};
use futures_util::{Sink, Stream, StreamExt};
use std::{future::poll_fn, num::NonZeroUsize, task::Poll, time::Duration};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    sync::watch,
    time::{Instant, MissedTickBehavior},
};
use tokio_tungstenite::{
    WebSocketStream, connect_async_with_config,
    tungstenite::{Error, Message, handshake::client::Request, protocol::WebSocketConfig},
};

mod thread;
pub use thread::{ReaderThread, ReaderThreadError};

#[derive(Clone, Copy, Debug)]
pub enum ApplicationKind {
    Binary,
    Text,
}

/// Explicit test/operating settings, not certified production budgets.
#[derive(Clone, Debug)]
pub struct Config {
    pub queue: QueueLimits,
    pub read_buffer_bytes: usize,
    pub max_frame_bytes: usize,
    pub max_message_bytes: usize,
    pub max_write_bytes: usize,
    pub dial_timeout: Duration,
    pub idle_timeout: Duration,
    pub control_timeout: Duration,
    pub close_timeout: Duration,
    pub check_interval: Duration,
    pub max_queue_age: Duration,
    pub messages_per_turn: NonZeroUsize,
    pub max_turn_time: Duration,
    pub application: ApplicationKind,
}

impl Config {
    fn validate(&self) -> Result<(), ConfigurationError> {
        if self.read_buffer_bytes == 0
            || self.max_frame_bytes == 0
            || self.max_message_bytes == 0
            || self.max_write_bytes < 131
            || self.max_frame_bytes > self.max_message_bytes
            || self.max_message_bytes > self.queue.message_bytes
            || [
                self.read_buffer_bytes,
                self.max_frame_bytes,
                self.max_message_bytes,
                self.max_write_bytes,
            ]
            .into_iter()
            .any(|n| n > isize::MAX as usize / 4)
            || [
                self.dial_timeout,
                self.idle_timeout,
                self.control_timeout,
                self.close_timeout,
                self.check_interval,
                self.max_queue_age,
                self.max_turn_time,
            ]
            .into_iter()
            .any(|d| d.is_zero() || Instant::now().checked_add(d).is_none())
        {
            return Err(ConfigurationError);
        }
        Ok(())
    }
    fn websocket(&self) -> WebSocketConfig {
        WebSocketConfig::default()
            .read_buffer_size(self.read_buffer_bytes)
            .write_buffer_size(0)
            .max_write_buffer_size(self.max_write_bytes)
            .max_frame_size(Some(self.max_frame_bytes))
            .max_message_size(Some(self.max_message_bytes))
    }
}

#[derive(Debug, thiserror::Error)]
#[error("invalid transport configuration or endpoint (TLS required except literal loopback)")]
pub struct ConfigurationError;

pub(crate) fn validate_endpoint(request: &Request) -> Result<(), ConfigurationError> {
    let uri = request.uri();
    let loopback = uri
        .host()
        .and_then(|s| s.trim_matches(['[', ']']).parse::<std::net::IpAddr>().ok())
        .is_some_and(|ip| ip.is_loopback());
    if uri.host().is_none()
        || !(uri.scheme_str() == Some("wss") || (uri.scheme_str() == Some("ws") && loopback))
    {
        return Err(ConfigurationError);
    }
    Ok(())
}

pub struct Outputs {
    pub input: InputReceiver,
    pub monitor: QueueMonitor,
    pub status: StatusReceiver,
}

/// Owns one request, lifecycle and exclusive queue producer. Drop fences even if its
/// future is aborted/panics. Caller must await the task/thread before replacement.
pub struct Session {
    request: Option<Request>,
    config: Config,
    lifecycle: Lifecycle,
    tx: InputSender,
    monitor: QueueMonitor,
    finished: bool,
    spot_controls: bool,
}

#[derive(Debug)]
pub struct Report {
    pub failure: Failure,
    pub admitted: u64,
    pub admitted_bytes: u64,
    pub pings: u64,
    pub pongs: u64,
    pub last_message: Option<std::time::Instant>,
    pub close_completed: bool,
}

impl Session {
    /// Product opt-in: raw Spot stream sends no controls except automatic Pong.
    pub(crate) fn limit_spot_pongs(mut self) -> Self {
        self.spot_controls = true;
        self
    }

    /// Request headers are built/resolved by the product adapter during setup.
    /// Plain ws is allowed only for a literal loopback address, never DNS localhost.
    pub fn new(
        request: Request,
        generation: Generation,
        config: Config,
    ) -> Result<(Self, Outputs), ConfigurationError> {
        config.validate()?;
        validate_endpoint(&request)?;
        let (tx, input, monitor) =
            queue(generation, config.queue).map_err(|_| ConfigurationError)?;
        let (lifecycle, status) = Lifecycle::new(generation);
        Ok((
            Self {
                request: Some(request),
                config,
                lifecycle,
                tx,
                monitor: monitor.clone(),
                finished: false,
                spot_controls: false,
            },
            Outputs {
                input,
                monitor,
                status,
            },
        ))
    }

    pub async fn run(mut self, mut stop: watch::Receiver<bool>) -> Report {
        let mut report = Report {
            failure: Failure::Transport,
            admitted: 0,
            admitted_bytes: 0,
            pings: 0,
            pongs: 0,
            last_message: None,
            close_completed: false,
        };
        let request = self.request.take().expect("single owned request");
        let connected = tokio::select! {
            biased;
            _ = stopped(&mut stop) => Err(Failure::Cancelled),
            failure = self.monitor.wait_failure() => Err(failure),
            result = tokio::time::timeout(self.config.dial_timeout,
                connect_async_with_config(request, Some(self.config.websocket()), true)) =>
                match result {
                    Ok(Ok((socket, _))) => Ok(socket),
                    Ok(Err(error)) => Err(classify(error)),
                    Err(_) => Err(Failure::Deadline),
                },
        };
        match connected {
            Ok(mut socket) => {
                self.lifecycle
                    .advance(Phase::Established)
                    .expect("owned forward transition");
                report.failure = self.receive(&mut socket, &mut stop, &mut report).await;
                self.fence(report.failure);
                report.failure = self.monitor.failure().unwrap_or(report.failure);
                // Data is fenced first. Only teardown may await a whole close operation.
                if matches!(report.failure, Failure::Cancelled | Failure::PeerClosed) {
                    report.close_completed =
                        tokio::time::timeout(self.config.close_timeout, async {
                            // PeerClosed may be the *other* socket's source failure.
                            // Initiate this socket's close too; do not wait for a peer
                            // that was never told to close.
                            match socket.close(None).await {
                                Ok(()) => {}
                                Err(Error::ConnectionClosed | Error::AlreadyClosed) => {
                                    return Ok::<_, Error>(());
                                }
                                Err(error) => return Err(error),
                            }
                            while let Some(message) = socket.next().await {
                                match message {
                                    Ok(Message::Close(_)) | Err(Error::ConnectionClosed) => break,
                                    Err(error) => return Err(error),
                                    _ => {}
                                }
                            }
                            Ok::<_, Error>(())
                        })
                        .await
                        .is_ok_and(|r| r.is_ok());
                }
            }
            Err(cause) => {
                report.failure = cause;
                self.fence(cause);
                report.failure = self.monitor.failure().unwrap_or(cause);
            }
        }
        self.lifecycle
            .advance(Phase::Stopped)
            .expect("fenced before stop");
        self.finished = true;
        report
    }

    fn fence(&mut self, cause: Failure) {
        self.monitor.retire_with(cause);
        self.lifecycle.fail(self.monitor.failure().unwrap_or(cause));
    }

    async fn receive<S: AsyncRead + AsyncWrite + Unpin>(
        &mut self,
        socket: &mut WebSocketStream<S>,
        stop: &mut watch::Receiver<bool>,
        report: &mut Report,
    ) -> Failure {
        let Some(idle_at) = Instant::now().checked_add(self.config.idle_timeout) else {
            return Failure::InvalidTime;
        };
        let Some(write_at) = Instant::now().checked_add(self.config.control_timeout) else {
            return Failure::InvalidTime;
        };
        let Some(check_at) = Instant::now().checked_add(self.config.check_interval) else {
            return Failure::InvalidTime;
        };
        let idle = tokio::time::sleep_until(idle_at);
        let write_deadline = tokio::time::sleep_until(write_at);
        tokio::pin!(idle, write_deadline);
        let mut check = tokio::time::interval_at(check_at, self.config.check_interval);
        check.set_missed_tick_behavior(MissedTickBehavior::Skip);
        let mut ping_times = [None; 5];
        let mut ping_slot = 0;
        let mut flush_pending = false;
        let mut turn = Instant::now();
        let mut messages = 0usize;
        // Register failure/cancellation once, rather than rearming Notify/watch for each message.
        let monitor = self.monitor.clone();
        let failure = monitor.wait_failure();
        let cancelled = stopped(stop);
        tokio::pin!(failure, cancelled);
        loop {
            let event = tokio::select! {
                biased;
                _ = &mut cancelled => return Failure::Cancelled,
                cause = &mut failure => return cause,
                _ = &mut idle => return Failure::Deadline,
                _ = &mut write_deadline, if flush_pending => return Failure::Deadline,
                _ = check.tick() => {
                    match self.monitor.backlog_at(std::time::Instant::now(), self.config.max_queue_age) {
                        Ok(Backlog::OverLimit) => return Failure::Deadline,
                        Err(QueueError::Retired(cause)) => return cause,
                        Err(_) => return Failure::Transport,
                        _ => {}, // Unknown never establishes health/freshness.
                    }
                    continue;
                },
                event = poll_fn(|cx| {
                    if flush_pending {
                        match std::pin::Pin::new(&mut *socket).poll_flush(cx) {
                            Poll::Ready(Ok(())) => return Poll::Ready(Ok(Event::Flushed)),
                            Poll::Ready(Err(error)) => return Poll::Ready(Err(error)),
                            Poll::Pending => {}, // Still poll inbound on a blocked write.
                        }
                    }
                    std::pin::Pin::new(&mut *socket).poll_next(cx).map(|item| match item {
                        Some(Ok(message)) => Ok(Event::Message(message)),
                        Some(Err(error)) => Err(error),
                        None => Err(Error::ConnectionClosed),
                    })
                }) => event,
            };
            match event {
                Err(error) => return classify(error),
                Ok(Event::Flushed) => flush_pending = false,
                Ok(Event::Message(message)) => {
                    let received_at = std::time::Instant::now();
                    report.last_message = Some(received_at);
                    let Some(next_idle) = Instant::now().checked_add(self.config.idle_timeout)
                    else {
                        return Failure::InvalidTime;
                    };
                    idle.as_mut().reset(next_idle);
                    let payload = match (self.config.application, message) {
                        (ApplicationKind::Binary, Message::Binary(bytes)) => Some(bytes),
                        (ApplicationKind::Text, Message::Text(text)) => Some(text.into()),
                        (ApplicationKind::Binary, Message::Text(text)) if self.spot_controls => {
                            return if spot_shutdown(&text) {
                                Failure::PeerClosed
                            } else {
                                Failure::Protocol
                            };
                        }
                        (_, Message::Ping(_)) => {
                            if self.spot_controls {
                                if ping_times[ping_slot].is_some_and(|at| {
                                    received_at
                                        .checked_duration_since(at)
                                        .is_none_or(|age| age < Duration::from_secs(1))
                                }) {
                                    return Failure::Protocol;
                                }
                                ping_times[ping_slot] = Some(received_at);
                                ping_slot = (ping_slot + 1) % ping_times.len();
                            }
                            let Some(next) = report.pings.checked_add(1) else {
                                return Failure::CounterExhausted;
                            };
                            report.pings = next;
                            if !flush_pending {
                                let Some(next_write) =
                                    Instant::now().checked_add(self.config.control_timeout)
                                else {
                                    return Failure::InvalidTime;
                                };
                                write_deadline.as_mut().reset(next_write);
                                flush_pending = true;
                            }
                            None
                        }
                        (_, Message::Pong(_)) => {
                            let Some(next) = report.pongs.checked_add(1) else {
                                return Failure::CounterExhausted;
                            };
                            report.pongs = next;
                            None
                        }
                        (_, Message::Close(_)) => return Failure::PeerClosed,
                        _ => return Failure::Protocol,
                    };
                    if let Some(bytes) = payload {
                        let size = bytes.len();
                        let payload =
                            match Payload::copy_from_bytes(bytes, self.config.max_message_bytes) {
                                Ok(value) => value,
                                Err(_) => return Failure::Oversized,
                            };
                        if let Err(error) = self.tx.try_push(SessionInput {
                            generation: self.lifecycle.current().generation,
                            received_at,
                            payload,
                        }) {
                            return match error {
                                QueueError::Retired(cause) => cause,
                                _ => Failure::Transport,
                            };
                        }
                        let Some(next) = report.admitted.checked_add(1) else {
                            return Failure::CounterExhausted;
                        };
                        report.admitted = next;
                        let Some(next) = report.admitted_bytes.checked_add(size as u64) else {
                            return Failure::CounterExhausted;
                        };
                        report.admitted_bytes = next;
                    }
                }
            }
            messages += 1;
            if messages >= self.config.messages_per_turn.get()
                || turn.elapsed() >= self.config.max_turn_time
            {
                tokio::task::yield_now().await;
                messages = 0;
                turn = Instant::now();
            }
        }
    }
}

impl Drop for Session {
    fn drop(&mut self) {
        if !self.finished {
            self.fence(Failure::ChildExited);
        }
    }
}

enum Event {
    Flushed,
    Message(Message),
}
fn spot_shutdown(text: &str) -> bool {
    #[derive(serde::Deserialize)]
    struct Event<'a> {
        #[serde(borrow)]
        e: &'a str,
        #[serde(rename = "E")]
        _event_time: u64,
    }
    serde_json::from_str::<Event<'_>>(text).is_ok_and(|event| event.e == "serverShutdown")
}
pub(crate) fn classify(error: Error) -> Failure {
    use tokio_tungstenite::tungstenite::error::ProtocolError;
    match error {
        Error::Capacity(_) => Failure::Oversized,
        Error::ConnectionClosed
        | Error::AlreadyClosed
        | Error::Protocol(ProtocolError::ResetWithoutClosingHandshake) => Failure::PeerClosed,
        // tokio-rustls returns certificate/protocol failures as InvalidData I/O.
        Error::Io(error)
            if matches!(
                error.kind(),
                std::io::ErrorKind::InvalidData
                    | std::io::ErrorKind::InvalidInput
                    | std::io::ErrorKind::PermissionDenied
            ) =>
        {
            Failure::Protocol
        }
        Error::Io(_) => Failure::Transport,
        Error::Http(response) => match response.status().as_u16() {
            401 | 403 => Failure::Authentication,
            418 | 429 => Failure::RateLimited,
            408 | 500..=599 => Failure::Transport,
            _ => Failure::Protocol,
        },
        _ => Failure::Protocol,
    }
}
async fn stopped(stop: &mut watch::Receiver<bool>) {
    loop {
        if *stop.borrow_and_update() {
            return;
        }
        if stop.changed().await.is_err() {
            return;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn retry_classification_preserves_http_and_abrupt_peer_failures() {
        for (status, expected) in [
            (401, Failure::Authentication),
            (403, Failure::Authentication),
            (429, Failure::RateLimited),
            (418, Failure::RateLimited),
            (503, Failure::Transport),
            (408, Failure::Transport),
            (400, Failure::Protocol),
            (404, Failure::Protocol),
        ] {
            let response = tokio_tungstenite::tungstenite::http::Response::builder()
                .status(status)
                .body(None)
                .unwrap();
            assert_eq!(classify(Error::Http(Box::new(response))), expected);
        }
        assert_eq!(
            classify(Error::Io(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "fixture TLS validation failure"
            ))),
            Failure::Protocol
        );
        assert_eq!(
            classify(Error::Protocol(
                tokio_tungstenite::tungstenite::error::ProtocolError::ResetWithoutClosingHandshake
            )),
            Failure::PeerClosed
        );
    }

    use futures_util::SinkExt;
    use std::{num::NonZeroU64, task::Context};
    use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
    use tokio_tungstenite::tungstenite::{client::IntoClientRequest, protocol::Role};

    struct BlockWrites(tokio::io::DuplexStream);
    impl AsyncRead for BlockWrites {
        fn poll_read(
            mut self: std::pin::Pin<&mut Self>,
            cx: &mut Context<'_>,
            out: &mut ReadBuf<'_>,
        ) -> Poll<std::io::Result<()>> {
            std::pin::Pin::new(&mut self.0).poll_read(cx, out)
        }
    }
    impl AsyncWrite for BlockWrites {
        fn poll_write(
            self: std::pin::Pin<&mut Self>,
            _: &mut Context<'_>,
            _: &[u8],
        ) -> Poll<std::io::Result<usize>> {
            Poll::Pending
        }
        fn poll_flush(
            self: std::pin::Pin<&mut Self>,
            _: &mut Context<'_>,
        ) -> Poll<std::io::Result<()>> {
            Poll::Pending
        }
        fn poll_shutdown(
            self: std::pin::Pin<&mut Self>,
            _: &mut Context<'_>,
        ) -> Poll<std::io::Result<()>> {
            Poll::Pending
        }
    }
    #[tokio::test]
    async fn blocked_pong_flush_keeps_reading_and_has_its_own_deadline() {
        let config = Config {
            queue: QueueLimits {
                messages: 8,
                retained_bytes: 1024,
                message_bytes: 128,
            },
            read_buffer_bytes: 128,
            max_frame_bytes: 128,
            max_message_bytes: 128,
            max_write_bytes: 512,
            dial_timeout: Duration::from_secs(1),
            idle_timeout: Duration::from_secs(1),
            control_timeout: Duration::from_millis(20),
            close_timeout: Duration::from_millis(20),
            check_interval: Duration::from_millis(2),
            max_queue_age: Duration::from_secs(1),
            messages_per_turn: NonZeroUsize::new(2).unwrap(),
            max_turn_time: Duration::from_micros(50),
            application: ApplicationKind::Binary,
        };
        let (mut session, mut outputs) = Session::new(
            "ws://127.0.0.1/".into_client_request().unwrap(),
            Generation::new(NonZeroU64::new(1).unwrap()),
            config.clone(),
        )
        .unwrap();
        let (client, server) = tokio::io::duplex(1024);
        let mut client = WebSocketStream::from_raw_socket(
            BlockWrites(client),
            Role::Client,
            Some(config.websocket()),
        )
        .await;
        let mut server = WebSocketStream::from_raw_socket(server, Role::Server, None).await;
        server
            .send(Message::Ping(b"p".as_slice().into()))
            .await
            .unwrap();
        server
            .send(Message::Binary(b"data".as_slice().into()))
            .await
            .unwrap();
        let (_stop, mut cancel) = watch::channel(false);
        let mut report = Report {
            failure: Failure::Transport,
            admitted: 0,
            admitted_bytes: 0,
            pings: 0,
            pongs: 0,
            last_message: None,
            close_completed: false,
        };
        let cause = tokio::time::timeout(
            Duration::from_secs(2),
            session.receive(&mut client, &mut cancel, &mut report),
        )
        .await
        .unwrap();
        assert_eq!(cause, Failure::Deadline);
        assert_eq!(report.pings, 1);
        assert_eq!(report.admitted, 1);
        assert_eq!(
            &outputs.input.try_pop().unwrap().unwrap().payload[..],
            b"data"
        );
    }
}
