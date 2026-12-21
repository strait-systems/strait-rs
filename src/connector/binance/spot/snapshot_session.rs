//! Persistent, single-instrument WebSocket API snapshot session. No book mutation.
//! See docs/spot-snapshot-session.md for admission scope and readiness limits.
use super::{
    websocket::SnapshotRequest,
    writer::{Seed, SnapshotPort, SnapshotTicket},
};
use crate::connector::session::{
    Failure, Payload, QueueMonitor,
    transport::{ConfigurationError, classify, validate_endpoint},
};
use futures_util::{Sink, Stream, StreamExt};
use std::{
    collections::VecDeque,
    future::poll_fn,
    sync::{Arc, Mutex},
    task::Poll,
    time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    sync::{OwnedSemaphorePermit, Semaphore, watch},
    time::Instant,
};
use tokio_tungstenite::{
    WebSocketStream, connect_async_with_config,
    tungstenite::{Error, Message, handshake::client::Request, protocol::WebSocketConfig},
};

/// Share one reserved budget across every snapshot session in the process.
/// This does not account for other programs/REST traffic sharing the source IP.
pub struct Budget {
    slots: Arc<Semaphore>,
    state: Mutex<BudgetState>,
    weight: u32,
    dials: usize,
    window: Duration,
    halted: watch::Sender<bool>,
}
struct BudgetState {
    events: VecDeque<(Instant, u32, bool)>,
    weight: u32,
    dials: usize,
}
impl Budget {
    pub fn new(
        connections: usize,
        dials: usize,
        weight: u32,
        window: Duration,
    ) -> Result<Arc<Self>, ConfigurationError> {
        if connections == 0
            || connections > Semaphore::MAX_PERMITS
            || dials == 0
            || weight < 2
            || window.is_zero()
            || Instant::now().checked_add(window).is_none()
        {
            return Err(ConfigurationError);
        }
        let mut events = VecDeque::new();
        events
            .try_reserve_exact(weight as usize / 2)
            .map_err(|_| ConfigurationError)?;
        Ok(Arc::new(Self {
            slots: Arc::new(Semaphore::new(connections)),
            state: Mutex::new(BudgetState {
                events,
                weight: 0,
                dials: 0,
            }),
            weight,
            dials,
            window,
            halted: watch::channel(false).0,
        }))
    }
    /// A correlated 429/418 latches this budget closed. A manager must honor the
    /// server cooldown before constructing a replacement; there is no auto-reset.
    pub fn halt(&self) {
        self.halted.send_replace(true);
    }
    pub fn is_halted(&self) -> bool {
        *self.halted.borrow()
    }
    pub(crate) fn has_capacity(&self) -> bool {
        self.slots.available_permits() != 0
    }
    async fn wait_halt(&self) {
        let mut receiver = self.halted.subscribe();
        loop {
            if *receiver.borrow_and_update() {
                return;
            }
            if receiver.changed().await.is_err() {
                return;
            }
        }
    }
    // Recovery/control path only. No await or I/O while holding this short lock.
    fn admit(&self, now: Instant, cost: u32, dial: bool) -> Result<Option<Instant>, Failure> {
        if self.is_halted() {
            return Err(Failure::RateLimited);
        }
        if cost > self.weight {
            return Err(Failure::Protocol);
        }
        let mut state = self.state.lock().map_err(|_| Failure::Transport)?;
        while state.events.front().is_some_and(|(at, _, _)| {
            now.checked_duration_since(*at)
                .is_some_and(|age| age >= self.window)
        }) {
            let (_, weight, was_dial) = state.events.pop_front().expect("checked front");
            state.weight -= weight;
            state.dials -= usize::from(was_dial);
        }
        if cost > self.weight - state.weight || (dial && state.dials >= self.dials) {
            return state
                .events
                .front()
                .map(|(at, _, _)| at.checked_add(self.window).ok_or(Failure::InvalidTime))
                .transpose()
                .map(|at| at.or(Some(now)));
        }
        state.weight += cost;
        state.dials += usize::from(dial);
        state.events.push_back((now, cost, dial));
        Ok(None)
    }
}
#[derive(Clone, Debug)]
pub struct Config {
    pub depth_limit: u16,
    pub read_buffer_bytes: usize,
    pub max_frame_bytes: usize,
    pub max_message_bytes: usize,
    pub max_write_bytes: usize,
    pub dial_timeout: Duration,
    pub response_timeout: Duration,
    pub control_timeout: Duration,
    pub idle_timeout: Duration,
    pub close_timeout: Duration,
    pub max_session_age: Duration,
    pub min_request_interval: Duration,
    pub max_requests: u64,
    pub messages_per_turn: std::num::NonZeroUsize,
}
impl Config {
    fn validate(&self, port: &SnapshotPort) -> Result<(), ConfigurationError> {
        if !(1..=5000).contains(&self.depth_limit)
            || self.read_buffer_bytes == 0
            || self.max_frame_bytes == 0
            || self.max_frame_bytes > self.max_message_bytes
            || self.max_message_bytes > port.max_payload_bytes()
            || self.max_message_bytes > port.decode_limits().max_message_bytes
            || self.max_write_bytes < 2048
            || [
                self.read_buffer_bytes,
                self.max_message_bytes,
                self.max_write_bytes,
            ]
            .into_iter()
            .any(|n| n > isize::MAX as usize / 4)
            || self.max_requests == 0
            || self.max_session_age > Duration::from_secs(24 * 3600)
            || [
                self.dial_timeout,
                self.response_timeout,
                self.control_timeout,
                self.idle_timeout,
                self.close_timeout,
                self.max_session_age,
                self.min_request_interval,
            ]
            .into_iter()
            .any(|d| d.is_zero() || Instant::now().checked_add(d).is_none())
            || SnapshotRequest::new("s1", port.symbol(), self.depth_limit).is_err()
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
    fn weight(&self) -> u32 {
        match self.depth_limit {
            1..=100 => 5,
            101..=500 => 25,
            501..=1000 => 50,
            _ => 250,
        }
    }
}
#[derive(Debug)]
pub struct Report {
    pub failure: Failure,
    pub requests: u64,
    pub responses: u64,
    pub pings: u64,
    pub close_completed: bool,
    pub rate_limited: bool,
}
/// One task owns read, request writes, automatic Pong flush and close. Drop fences
/// dependent depth even if the future is never polled, aborted or panics.
pub struct Session {
    request: Option<Request>,
    config: Config,
    port: SnapshotPort,
    monitor: QueueMonitor,
    budget: Arc<Budget>,
    _slot: OwnedSemaphorePermit,
    finished: bool,
}
#[derive(Debug, thiserror::Error)]
pub enum StartError {
    #[error(transparent)]
    Configuration(#[from] ConfigurationError),
    #[error("snapshot connection admission exhausted")]
    Admission,
    #[error("snapshot budget halted")]
    RateLimited,
}
impl Session {
    pub fn new(
        request: Request,
        config: Config,
        port: SnapshotPort,
        budget: Arc<Budget>,
    ) -> Result<Self, StartError> {
        validate_endpoint(&request)?;
        config.validate(&port)?;
        if config.weight() > budget.weight {
            return Err(ConfigurationError.into());
        }
        if budget.is_halted() {
            return Err(StartError::RateLimited);
        }
        let slot = budget
            .slots
            .clone()
            .try_acquire_owned()
            .map_err(|_| StartError::Admission)?;
        let monitor = port.source();
        Ok(Self {
            request: Some(request),
            config,
            port,
            monitor,
            budget,
            _slot: slot,
            finished: false,
        })
    }
    pub async fn run(mut self, mut stop: watch::Receiver<bool>) -> Report {
        let mut report = Report {
            failure: Failure::Transport,
            requests: 0,
            responses: 0,
            pings: 0,
            close_completed: false,
            rate_limited: false,
        };
        let monitor = self.monitor.clone();
        let work = async {
            // Admission wait is inside the dial deadline and remains cancellable.
            loop {
                match self.budget.admit(Instant::now(), 2, true)? {
                    None => break,
                    Some(at) => tokio::time::sleep_until(at).await,
                }
            }
            let request = self.request.take().expect("single session request");
            connect_async_with_config(request, Some(self.config.websocket()), true)
                .await
                .map(|(socket, _)| socket)
                .map_err(classify)
        };
        let connected = tokio::select! {biased;
            _=stopped(&mut stop)=>Err(Failure::Cancelled),
            _=self.budget.wait_halt()=>Err(Failure::RateLimited),
            cause=monitor.wait_failure()=>Err(cause),
            result=tokio::time::timeout(self.config.dial_timeout,work)=>result.unwrap_or(Err(Failure::Deadline)),
        };
        match connected {
            Ok(mut socket) => {
                report.failure = self.drive(&mut socket, &mut stop, &mut report).await;
                self.monitor.retire_with(report.failure);
                report.failure = self.monitor.failure().unwrap_or(report.failure);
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
                            while let Some(item) = socket.next().await {
                                match item {
                                    Ok(Message::Close(_)) | Err(Error::ConnectionClosed) => break,
                                    Err(e) => return Err(e),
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
                if cause == Failure::RateLimited {
                    self.budget.halt();
                    report.rate_limited = true;
                }
                self.monitor.retire_with(cause);
                report.failure = self.monitor.failure().unwrap_or(cause);
            }
        }
        self.finished = true;
        report
    }
    async fn drive<S: AsyncRead + AsyncWrite + Unpin>(
        &mut self,
        socket: &mut WebSocketStream<S>,
        stop: &mut watch::Receiver<bool>,
        report: &mut Report,
    ) -> Failure {
        let started = Instant::now();
        let Some(expiry) = started.checked_add(self.config.max_session_age) else {
            return Failure::InvalidTime;
        };
        let Some(mut idle_at) = started.checked_add(self.config.idle_timeout) else {
            return Failure::InvalidTime;
        };
        let mut next_request = started;
        let mut pending: Option<(SnapshotTicket, String, Instant)> = None;
        let mut last_sent = None;
        let mut outbound: Option<Message> = None;
        let mut flush = false;
        let mut write_at = expiry;
        let mut turns = 0usize;
        loop {
            let now = Instant::now();
            if now >= expiry
                || now >= idle_at
                || ((flush || outbound.is_some()) && now >= write_at)
                || pending
                    .as_ref()
                    .is_some_and(|(_, _, deadline)| now >= *deadline)
            {
                return Failure::Deadline;
            }
            let ticket = self
                .port
                .request()
                .filter(|ticket| Some(*ticket) != last_sent);
            let mut wake = expiry;
            if pending.is_none()
                && outbound.is_none()
                && !flush
                && let Some(ticket) = ticket
            {
                if now < next_request {
                    wake = next_request;
                } else {
                    match self.budget.admit(now, self.config.weight(), false) {
                        Err(cause) => return cause,
                        Ok(Some(at)) => {
                            wake = at;
                        }
                        Ok(None) => {
                            if report.requests >= self.config.max_requests {
                                return Failure::CounterExhausted;
                            }
                            // Recovery only; ID is unique for this one-cycle connection.
                            let id = format!("s{}", ticket.attempt);
                            let mut bytes = Vec::with_capacity(1024);
                            if SnapshotRequest::new(
                                &id,
                                self.port.symbol(),
                                self.config.depth_limit,
                            )
                            .and_then(|r| r.encode(&mut bytes))
                            .is_err()
                                || bytes.len() + 32 > self.config.max_write_bytes
                            {
                                return Failure::Transport;
                            }
                            let Ok(text) = String::from_utf8(bytes) else {
                                return Failure::Transport;
                            };
                            outbound = Some(Message::Text(text.into()));
                            let Some(response_at) = now.checked_add(self.config.response_timeout)
                            else {
                                return Failure::InvalidTime;
                            };
                            pending = Some((ticket, id, response_at));
                            last_sent = Some(ticket);
                            report.requests += 1;
                            next_request = match now.checked_add(self.config.min_request_interval) {
                                Some(at) => at,
                                None => return Failure::InvalidTime,
                            };
                            write_at = match now.checked_add(self.config.control_timeout) {
                                Some(at) => at,
                                None => return Failure::InvalidTime,
                            };
                        }
                    }
                }
            }
            let response_at = pending.as_ref().map_or(expiry, |(_, _, at)| *at);
            let deadline = [
                expiry,
                idle_at,
                response_at,
                if flush || outbound.is_some() {
                    write_at
                } else {
                    expiry
                },
                wake,
            ]
            .into_iter()
            .min()
            .expect("nonempty deadlines");
            let event = tokio::select! {biased;
                _=stopped(stop)=>return Failure::Cancelled,
                _=self.budget.wait_halt()=>return Failure::RateLimited,
                cause=self.monitor.wait_failure()=>return cause,
                _=tokio::time::sleep_until(deadline)=>continue,
                changed=self.port.changed()=>{if changed.is_err(){return Failure::SupervisorGone;}continue;},
                event=poll_fn(|cx| {
                    if outbound.is_some() {
                        match std::pin::Pin::new(&mut *socket).poll_ready(cx) {
                            Poll::Ready(Ok(()))=>{
                                let message=outbound.take().expect("queued message");
                                if let Err(e)=std::pin::Pin::new(&mut *socket).start_send(message){return Poll::Ready(Err(e));}
                                flush=true;
                            }
                            Poll::Ready(Err(e))=>return Poll::Ready(Err(e)),Poll::Pending=>{}
                        }
                    }
                    if flush {match std::pin::Pin::new(&mut *socket).poll_flush(cx) {
                        Poll::Ready(Ok(()))=>{flush=false;return Poll::Ready(Ok(None));}
                        Poll::Ready(Err(e))=>return Poll::Ready(Err(e)),Poll::Pending=>{}
                    }}
                    std::pin::Pin::new(&mut *socket).poll_next(cx).map(|item|match item {
                        Some(Ok(message))=>Ok(Some(message)),Some(Err(e))=>Err(e),None=>Err(Error::ConnectionClosed),
                    })
                })=>event,
            };
            match event {
                Err(error) => return classify(error),
                Ok(None) => {}
                Ok(Some(message)) => {
                    idle_at = match Instant::now().checked_add(self.config.idle_timeout) {
                        Some(at) => at,
                        None => return Failure::InvalidTime,
                    };
                    match message {
                        Message::Binary(bytes) => {
                            match super::snapshot::shutdown_event(&bytes) {
                                Ok(true) => return Failure::PeerClosed,
                                Ok(false) => {}
                                Err(_) => return Failure::Protocol,
                            }
                            let Some((ticket, request_id, _)) = pending.take() else {
                                return Failure::Protocol;
                            };
                            match super::snapshot::response_status(
                                &bytes,
                                &request_id,
                                self.port.decode_limits(),
                            ) {
                                Ok(429 | 418) => {
                                    report.rate_limited = true;
                                    self.budget.halt();
                                    return Failure::RateLimited;
                                }
                                Ok(200) => {}
                                Ok(401 | 403) => return Failure::Authentication,
                                Ok(408 | 500..=599) => return Failure::Transport,
                                Ok(_) | Err(_) => return Failure::Protocol,
                            }
                            let payload = match Payload::copy_from_bytes(
                                bytes,
                                self.config.max_message_bytes,
                            ) {
                                Ok(p) => p,
                                Err(_) => return Failure::Oversized,
                            };
                            if self
                                .port
                                .reply(
                                    ticket,
                                    Seed {
                                        token: ticket.cycle,
                                        request_id,
                                        payload,
                                    },
                                )
                                .is_err()
                            {
                                return Failure::Transport;
                            }
                            report.responses = match report.responses.checked_add(1) {
                                Some(n) => n,
                                None => return Failure::CounterExhausted,
                            };
                        }
                        Message::Ping(_) => {
                            report.pings = match report.pings.checked_add(1) {
                                Some(n) => n,
                                None => return Failure::CounterExhausted,
                            };
                            if !flush {
                                write_at =
                                    match Instant::now().checked_add(self.config.control_timeout) {
                                        Some(at) => at,
                                        None => return Failure::InvalidTime,
                                    };
                                flush = true;
                            }
                        }
                        Message::Pong(_) => {}
                        Message::Close(_) => return Failure::PeerClosed,
                        _ => return Failure::Protocol,
                    }
                }
            }
            turns += 1;
            if turns >= self.config.messages_per_turn.get() {
                tokio::task::yield_now().await;
                turns = 0;
            }
        }
    }
}
impl Drop for Session {
    fn drop(&mut self) {
        if !self.finished {
            self.monitor.retire_with(Failure::ChildExited);
        }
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
    fn shared_sliding_weight_and_dial_limits() {
        let window = Duration::from_secs(60);
        let now = Instant::now();
        let budget = Budget::new(1, 1, 7, window).unwrap();
        assert_eq!(budget.admit(now, 2, true).unwrap(), None);
        assert_eq!(budget.admit(now, 5, false).unwrap(), None);
        assert_eq!(budget.admit(now, 5, false).unwrap(), Some(now + window));
        assert_eq!(
            budget
                .admit(now + window - Duration::from_nanos(1), 2, true)
                .unwrap(),
            Some(now + window)
        );
        assert_eq!(budget.admit(now + window, 5, false).unwrap(), None);
        assert_eq!(budget.admit(now + window, 8, false), Err(Failure::Protocol));
        let budget = Budget::new(1, 1, 100, window).unwrap();
        assert_eq!(budget.admit(now, 2, true).unwrap(), None);
        assert_eq!(budget.admit(now, 2, true).unwrap(), Some(now + window));
        assert_eq!(budget.admit(now, 5, false).unwrap(), None);
        let slot = budget.slots.clone().try_acquire_owned().unwrap();
        assert!(budget.slots.clone().try_acquire_owned().is_err());
        drop(slot);
        assert!(budget.slots.clone().try_acquire_owned().is_ok());
        budget.halt();
        assert_eq!(budget.admit(now, 2, true), Err(Failure::RateLimited));
        assert!(Budget::new(0, 1, 100, window).is_err());
        assert!(Budget::new(1, 0, 100, window).is_err());
        assert!(Budget::new(1, 1, 100, Duration::ZERO).is_err());
    }
}
