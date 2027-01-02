//! One binary depth connection per pipeline reader. Dial on a running Tokio
//! runtime and keep its I/O driver alive until the pipeline stops. No read task,
//! subscription, retry, or book state is owned by the transport.

use super::pipeline::{Control, DepthMessage, Reader, ReaderEvent, queue::Source};
use futures_util::{Sink, Stream};
use std::{
    cell::Cell,
    io,
    net::IpAddr,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll, Wake, Waker},
    thread::{self, Thread},
    time::{Duration, Instant},
};
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    net::TcpStream,
};
use tokio_tungstenite::{
    MaybeTlsStream, WebSocketStream, client_async_tls_with_config,
    tungstenite::{
        Error, Message, client::IntoClientRequest, error::ProtocolError,
        handshake::client::Request, http::Uri, protocol::WebSocketConfig,
    },
};

/// Per-connection bounds, separate from the pipeline's retained FIFO capacity.
#[derive(Debug, Clone, Copy)]
pub struct Limits {
    pub frame_bytes: usize,
    /// Total payload across all fragments of one message.
    pub message_bytes: usize,
    /// One deadline covers resolution, TCP, TLS and HTTP upgrade.
    pub dial_timeout: Duration,
    /// Maximum silence between complete messages, including control frames.
    pub idle_timeout: Duration,
    /// Maximum time to flush a queued pong.
    pub pong_flush_timeout: Duration,
}

impl Limits {
    /// Reject inconsistent size limits and zero or unrepresentable timeouts before dialing.
    fn validate(&self) -> Result<(), TransportError> {
        if self.frame_bytes == 0
            || self.frame_bytes > self.message_bytes
            || self.message_bytes > isize::MAX as usize / 4
        {
            return Err(TransportError::Configuration);
        }

        let now = Instant::now();
        for timeout in [
            self.dial_timeout,
            self.idle_timeout,
            self.pong_flush_timeout,
        ] {
            if timeout.is_zero() || now.checked_add(timeout).is_none() {
                return Err(TransportError::Configuration);
            }
        }
        Ok(())
    }

    /// Apply the frame and message limits with buffering for automatic control replies.
    fn websocket_config(&self) -> WebSocketConfig {
        const READ_BUFFER_BYTES: usize = 8 * 1024;
        const MAX_WRITE_BUFFER_BYTES: usize = 1024;

        WebSocketConfig::default()
            .read_buffer_size(READ_BUFFER_BYTES)
            .write_buffer_size(0)
            .max_write_buffer_size(MAX_WRITE_BUFFER_BYTES)
            .max_frame_size(Some(self.frame_bytes))
            .max_message_size(Some(self.message_bytes))
    }
}

/// Validated TCP destination borrowing the host from the upgrade request.
struct DialTarget<'a> {
    host: &'a str,
    port: u16,
}

impl<'a> DialTarget<'a> {
    /// Reject invalid authorities and restrict plaintext to literal loopback addresses.
    fn from_uri(uri: &'a Uri) -> Result<Self, TransportError> {
        let authority = uri.authority().ok_or(TransportError::Configuration)?;
        let raw_host = authority.host();
        let host = raw_host
            .strip_prefix('[')
            .and_then(|inner| inner.strip_suffix(']'))
            .unwrap_or(raw_host);
        let default_port = match uri.scheme_str() {
            Some("wss") => 443,
            Some("ws")
                if host
                    .parse::<IpAddr>()
                    .is_ok_and(|address| address.is_loopback()) =>
            {
                80
            }
            _ => return Err(TransportError::Configuration),
        };
        let explicit_port = authority.port_u16();
        if authority.as_str().contains('@')
            || host.is_empty()
            || explicit_port == Some(0)
            || (authority.as_str().len() != raw_host.len() && explicit_port.is_none())
        {
            return Err(TransportError::Configuration);
        }
        Ok(Self {
            host,
            port: explicit_port.unwrap_or(default_port),
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum TransportError {
    #[error("invalid WebSocket limits or endpoint")]
    Configuration,
    #[error("connection deadline expired")]
    Timeout,
    #[error("connection or handshake failed")]
    Connection,
    #[error("WebSocket upgrade rejected")]
    Upgrade,
    #[error("reader installed in the wrong slot or generation")]
    WrongSource,
}

/// Bounded failure reason for the retiring generation. Never retains peer text.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Disconnect {
    PeerClose,
    ConnectionLost,
    Protocol,
    Oversized,
    Idle,
    PongFlushTimeout,
    /// Another Ping would require a reply sooner than the venue allows.
    PongRateLimit,
}

/// Allow a single underlying read per poll. Even a stream of empty continuation
/// frames must yield to neighboring readers. The next poll gets a fresh allowance.
struct Socket {
    tcp: TcpStream,
    /// Disabled during the handshake, then reset at each pipeline poll.
    read_used: Cell<Option<bool>>,
}

impl AsyncRead for Socket {
    fn poll_read(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if let Some(used) = self.read_used.get() {
            if used {
                context.waker().wake_by_ref();
                return Poll::Pending;
            }
            self.read_used.set(Some(true));
        }
        Pin::new(&mut self.tcp).poll_read(context, buffer)
    }
}

impl AsyncWrite for Socket {
    fn poll_write(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.tcp).poll_write(context, bytes)
    }
    fn poll_flush(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.tcp).poll_flush(context)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.tcp).poll_shutdown(context)
    }
}

/// Translate reactor readiness into the pipeline worker's park token.
struct WorkerWake(Thread);

impl Wake for WorkerWake {
    fn wake(self: Arc<Self>) {
        self.0.unpark();
    }
    fn wake_by_ref(self: &Arc<Self>) {
        self.0.unpark();
    }
}

type StreamSocket = WebSocketStream<MaybeTlsStream<Socket>>;

/// Owns the socket and all outbound control traffic for one immutable source.
/// Poll exclusively on the pipeline worker, starting with control.
pub struct WebSocketReader {
    source: Source,
    stream: Option<StreamSocket>,
    limits: Limits,
    idle_deadline: Instant,
    pong_flush_deadline: Option<Instant>,
    /// Optional spacing between a completed flush and admission of the next reply.
    minimum_pong_interval: Duration,
    last_pong_flush: Option<Instant>,
    worker_waker: Option<Waker>,
    disconnect: Option<Disconnect>,
}

impl WebSocketReader {
    /// Dial once. Dropping this future cancels the attempt. No redirects, proxies
    /// or credential headers. Plaintext requires a literal loopback address.
    pub async fn connect(
        source: Source,
        endpoint: &str,
        limits: Limits,
    ) -> Result<Self, TransportError> {
        let request = endpoint
            .into_client_request()
            .map_err(|_| TransportError::Configuration)?;
        Self::connect_request(source, request, limits, Duration::ZERO).await
    }

    /// Dial a connector-owned upgrade request once. Product code binds any
    /// credentials to its fixed TLS origin and supplies its control traffic policy.
    pub(super) async fn connect_request(
        source: Source,
        request: Request,
        limits: Limits,
        minimum_pong_interval: Duration,
    ) -> Result<Self, TransportError> {
        limits.validate()?;
        let target = DialTarget::from_uri(request.uri())?;
        let config = limits.websocket_config();

        // Share one deadline across DNS, TCP, TLS and upgrade, ending the URI borrow after TCP.
        let deadline = tokio::time::Instant::now()
            .checked_add(limits.dial_timeout)
            .ok_or(TransportError::Configuration)?;
        let tcp = tokio::time::timeout_at(deadline, TcpStream::connect((target.host, target.port)))
            .await
            .map_err(|_| TransportError::Timeout)?
            .map_err(|_| TransportError::Connection)?;
        tcp.set_nodelay(true)
            .map_err(|_| TransportError::Connection)?;
        let socket = Socket {
            tcp,
            read_used: Cell::new(None),
        };
        let upgrade = client_async_tls_with_config(request, socket, Some(config), None);
        let (stream, _) = tokio::time::timeout_at(deadline, upgrade)
            .await
            .map_err(|_| TransportError::Timeout)?
            .map_err(|error| match error {
                Error::Http(_) | Error::Protocol(_) | Error::HttpFormat(_) => {
                    TransportError::Upgrade
                }
                _ => TransportError::Connection,
            })?;
        let idle_deadline = Instant::now()
            .checked_add(limits.idle_timeout)
            .ok_or(TransportError::Configuration)?;
        Ok(Self {
            source,
            stream: Some(stream),
            limits,
            idle_deadline,
            pong_flush_deadline: None,
            minimum_pong_interval,
            last_pong_flush: None,
            worker_waker: None,
            disconnect: None,
        })
    }

    pub fn disconnect_reason(&self) -> Option<Disconnect> {
        self.disconnect
    }

    /// Record the disconnect for the next control poll, before draining any queued depth.
    /// With no receive progress and an empty FIFO, the scheduler skips that poll this
    /// round. Leave a wake token so the worker won't sleep before the next round.
    fn fail(&mut self, reason: Disconnect) {
        self.disconnect = Some(reason);
        thread::current().unpark();
    }

    /// Report disconnects and check the idle and Pong flush deadlines even when the FIFO is full.
    /// When `poll_depth` reads a Ping, tungstenite queues the matching Pong. This method
    /// polls the flush without blocking or reading new messages. If the flush is pending,
    /// ask the scheduler to recheck by the earlier deadline.
    fn control(&mut self, now: Instant) -> Control<ReaderEvent> {
        let Some(stream) = self.stream.as_mut() else {
            return Control::Idle;
        };
        if self.disconnect.is_none() {
            if now >= self.idle_deadline {
                self.disconnect = Some(Disconnect::Idle);
            } else if let Some(deadline) = self.pong_flush_deadline {
                if now >= deadline {
                    self.disconnect = Some(Disconnect::PongFlushTimeout);
                } else {
                    let waker = self.worker_waker.get_or_insert_with(create_worker_waker);
                    stream.get_ref().get_ref().read_used.set(Some(false));
                    match Pin::new(stream).poll_flush(&mut Context::from_waker(waker)) {
                        Poll::Ready(Ok(())) => {
                            self.pong_flush_deadline = None;
                            if !self.minimum_pong_interval.is_zero() {
                                self.last_pong_flush = Some(Instant::now());
                            }
                            return Control::Ready(ReaderEvent::Progress);
                        }
                        Poll::Ready(Err(_)) => self.disconnect = Some(Disconnect::ConnectionLost),
                        Poll::Pending => {
                            return Control::IdleUntil(deadline.min(self.idle_deadline));
                        }
                    }
                }
            } else {
                return Control::IdleUntil(self.idle_deadline);
            }
        }
        Control::Ready(ReaderEvent::Disconnected(self.source))
    }
}

fn create_worker_waker() -> Waker {
    Waker::from(Arc::new(WorkerWake(thread::current())))
}

impl Reader for WebSocketReader {
    type Error = TransportError;

    fn poll_control(&mut self, source: Source) -> Result<Control<ReaderEvent>, Self::Error> {
        if source != self.source {
            return Err(TransportError::WrongSource);
        }
        Ok(self.control(Instant::now()))
    }

    /// Deliver one complete binary message. Yield after each control frame so
    /// the scheduler accounts for control traffic even without depth activity.
    fn poll_depth(&mut self, source: Source) -> Result<Option<DepthMessage>, Self::Error> {
        if source != self.source {
            return Err(TransportError::WrongSource);
        }
        let Some(stream) = self.stream.as_mut() else {
            return Ok(None);
        };
        if self.disconnect.is_some() || self.pong_flush_deadline.is_some() {
            return Ok(None);
        }
        let waker = self.worker_waker.get_or_insert_with(create_worker_waker);
        stream.get_ref().get_ref().read_used.set(Some(false));
        let mut context = Context::from_waker(waker);
        let message = match Pin::new(&mut *stream).poll_next(&mut context) {
            Poll::Pending => return Ok(None),
            Poll::Ready(message) => message,
        };
        let received_at = Instant::now();
        let Some(deadline) = received_at.checked_add(self.limits.idle_timeout) else {
            return Err(TransportError::Configuration);
        };
        self.idle_deadline = deadline;
        match message {
            Some(Ok(Message::Binary(bytes))) => {
                return Ok(Some(DepthMessage {
                    source,
                    received_at,
                    payload: bytes.into(),
                }));
            }
            Some(Ok(Message::Ping(_))) => {
                // tungstenite has queued the reply. Retire before any further I/O
                // if flushing it would violate the configured spacing.
                if self.last_pong_flush.is_some_and(|last_flush| {
                    received_at.duration_since(last_flush) < self.minimum_pong_interval
                }) {
                    self.fail(Disconnect::PongRateLimit);
                    return Ok(None);
                }
                self.pong_flush_deadline = Some(
                    received_at
                        .checked_add(self.limits.pong_flush_timeout)
                        .ok_or(TransportError::Configuration)?,
                );
                waker.wake_by_ref();
            }
            Some(Ok(Message::Pong(_))) => waker.wake_by_ref(),
            Some(Ok(Message::Close(_))) => {
                // Best effort only. Invalidation cannot wait for the peer to read.
                let _ = Pin::new(stream).poll_flush(&mut context);
                self.fail(Disconnect::PeerClose);
            }
            Some(Err(Error::Capacity(_))) => self.fail(Disconnect::Oversized),
            Some(Err(
                Error::Protocol(ProtocolError::ResetWithoutClosingHandshake)
                | Error::Io(_)
                | Error::ConnectionClosed
                | Error::AlreadyClosed,
            ))
            | None => self.fail(Disconnect::ConnectionLost),
            _ => self.fail(Disconnect::Protocol),
        }
        Ok(None)
    }

    /// Cancellation aborts I/O immediately after writer invalidation.
    fn stop_generation(&mut self, source: Source) {
        if source == self.source {
            self.stream = None;
        }
    }
}
