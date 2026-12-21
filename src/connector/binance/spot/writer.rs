//! Single-instrument owner: decode → sequence decision → bounded book mutation → commit.
//! No Live/Fresh publication or automatic snapshot/recovery I/O.
use super::{
    sbe::{DecodeError, DecodeLimits, Decoder, Scales},
    snapshot::SnapshotResult,
    sync::{CycleToken, Decision, SequenceGate, SequenceState, SyncCycle, SyncError},
};
use crate::{
    book::l2::{Book, BookError},
    connector::session::{Generation, Payload, SessionInput},
};

mod freshness;
pub use freshness::{
    BacklogObservation, Freshness, FreshnessEvidence, FreshnessLimits, FreshnessReason,
    FreshnessStatus,
};
mod recovery;
mod thread;
pub use recovery::{Recovery, RecoveryLimits, RecoveryOutcome, SnapshotTicket};
pub use thread::driver::{SnapshotPort, WriterReport, WriterThread};
pub use thread::{ThreadError, WriterObserver, WriterPhase, WriterStatus};

/// Complete startup configuration accepted by [`Writer::new`].
///
/// Contains all fields of [`Settings`] plus the initial connection generation and
/// synchronization cycle. Construction moves the fixed parameters into `Settings`
/// and initializes the sequence gate with the cycle identity. The gate then owns
/// that identity; the writer does not retain a second copy in its settings.
#[derive(Clone, Debug)]
pub struct Config {
    /// Setup-owned wire symbol without spare String capacity; length is checked at entry.
    /// Convert owned configuration strings with `String::into_boxed_str`.
    pub symbol: Box<str>,
    pub generation: Generation,
    pub sync_cycle: SyncCycle,
    pub scales: Scales,
    pub decode: DecodeLimits,
    pub max_book_levels_per_side: usize,
    pub max_seed_retained_bytes: usize,
    /// Hard update-age limit, checked by `Writer::depth` at processing time as
    /// `now - received_at` (local receive time, not exchange event time).
    /// Exceeding it rejects the update and invalidates the writer; not applied to seeds.
    pub max_update_age: std::time::Duration,
    /// Freshness/watchdog policy, including checks without new depth arrivals.
    /// Backlog beyond `backlog_age` marks data Stale while ordered catch-up may
    /// continue; persistent backlog or inactivity can later invalidate the writer.
    /// Unlike the hard age limit above, becoming Stale alone does not reject an update.
    pub freshness: FreshnessLimits,
}
/// Fixed instrument parameters and limits retained by the writer after startup.
///
/// This is the subset of [`Config`] without `generation` and `sync_cycle`, exposed
/// by [`Writer::config`]. Read the current identity through [`Writer::token`]; only
/// the sequence gate owns it, so settings cannot retain an outdated cycle identity.
#[derive(Clone, Debug)]
pub struct Settings {
    /// Setup-owned wire symbol without spare String capacity; length is checked at entry.
    /// Convert owned configuration strings with `String::into_boxed_str`.
    pub symbol: Box<str>,
    pub scales: Scales,
    pub decode: DecodeLimits,
    pub max_book_levels_per_side: usize,
    pub max_seed_retained_bytes: usize,
    /// Hard update-age limit, checked by `Writer::depth` at processing time as
    /// `now - received_at` (local receive time, not exchange event time).
    /// Exceeding it rejects the update and invalidates the writer; not applied to seeds.
    pub max_update_age: std::time::Duration,
    /// Freshness/watchdog policy, including checks without new depth arrivals.
    /// Backlog beyond `backlog_age` marks data Stale while ordered catch-up may
    /// continue; persistent backlog or inactivity can later invalidate the writer.
    /// Unlike the hard age limit above, becoming Stale alone does not reject an update.
    pub freshness: FreshnessLimits,
}
impl Config {
    pub fn token(&self) -> CycleToken {
        CycleToken {
            connection_generation: self.generation,
            sync_cycle: self.sync_cycle,
        }
    }
}

/// Snapshot input used to initialize or resynchronize the local order book.
/// The payload is the raw snapshot API response, correlated by request ID and cycle.
pub struct Seed {
    pub token: CycleToken,
    pub request_id: String,
    pub payload: Payload,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum WriterError {
    #[error("invalid writer configuration/seed")]
    Configuration,
    #[error(transparent)]
    Decode(#[from] DecodeError),
    #[error(transparent)]
    Sync(#[from] SyncError),
    #[error(transparent)]
    Book(#[from] BookError),
    #[error("snapshot response was not a depth result")]
    SnapshotRejected,
    #[error("current cycle needs a snapshot")]
    SnapshotMissing,
    #[error("input too old or invalid local timestamp")]
    Age,
    #[error("source generation retired: {0:?}")]
    Source(crate::connector::session::Failure),
    #[error("writer thread unexpectedly exited")]
    Exited,
    #[error("snapshot synchronization buffer or retry budget exhausted")]
    RecoveryLimit,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Outcome {
    Applied,
    Duplicate,
    Stale,
}

pub struct Writer {
    /// Fixed instrument metadata and limits; the gate owns runtime cycle identity.
    config: Settings,
    /// SBE decoder with reusable level storage and its own copy of decode limits.
    decoder: Decoder,
    /// Sequence/cycle validation; commits progress only after successful book mutation.
    gate: SequenceGate,
    /// Local L2 book, mutated exclusively by this writer after sequence approval.
    book: Book,
    /// First terminal failure, retained for diagnosis and rejection of further inputs.
    /// Invalidating the writer also invalidates the sequence gate.
    failure: Option<WriterError>,
    /// Local receive time of the last successfully applied and committed new update,
    /// not its application time. Used for freshness and receive-time ordering checks.
    /// None until the first such update; seeds, duplicates, and stale inputs do not advance it.
    last_applied_received_at: Option<std::time::Instant>,
}
impl Writer {
    pub fn config(&self) -> &Settings {
        &self.config
    }
    /// Current runtime identity, owned by the sequence gate.
    pub fn token(&self) -> CycleToken {
        self.gate.token()
    }

    /// Return fixed settings and the current gate identity as a complete configuration.
    /// This may differ from the original configuration if the cycle has changed.
    /// Does not advance identity; reconnect callers must assign a new identity separately.
    /// Clones symbol storage; intended for setup only.
    pub fn current_config(&self) -> Config {
        let token = self.token();
        Config {
            generation: token.connection_generation,
            sync_cycle: token.sync_cycle,
            symbol: self.config.symbol.clone(),
            scales: self.config.scales,
            decode: self.config.decode,
            max_book_levels_per_side: self.config.max_book_levels_per_side,
            max_seed_retained_bytes: self.config.max_seed_retained_bytes,
            max_update_age: self.config.max_update_age,
            freshness: self.config.freshness,
        }
    }

    pub fn new(config: Config) -> Result<Self, WriterError> {
        if config.symbol.is_empty()
            || config.symbol.len() > config.decode.max_symbol_bytes
            || config.max_seed_retained_bytes == 0
            || config.max_update_age.is_zero()
            || !config
                .freshness
                .valid(std::time::Instant::now(), config.max_update_age)
            || config.decode.max_message_bytes == 0
            || config.decode.max_levels_per_message == 0
        {
            return Err(WriterError::Configuration);
        }
        Ok(Self {
            decoder: Decoder::new(config.decode)?,
            gate: SequenceGate::new(config.token()),
            book: Book::new(config.scales, config.max_book_levels_per_side)?,
            config: Settings {
                symbol: config.symbol,
                scales: config.scales,
                decode: config.decode,
                max_book_levels_per_side: config.max_book_levels_per_side,
                max_seed_retained_bytes: config.max_seed_retained_bytes,
                max_update_age: config.max_update_age,
                freshness: config.freshness,
            },
            failure: None,
            last_applied_received_at: None,
        })
    }
    /// Local receive time of the last successfully applied new depth update.
    pub fn last_applied_received_at(&self) -> Option<std::time::Instant> {
        self.last_applied_received_at
    }
    pub fn state(&self) -> SequenceState {
        self.gate.state()
    }
    pub fn failure(&self) -> Option<WriterError> {
        self.failure
    }
    /// Diagnostic owner borrow only; never a concurrently usable market view.
    pub fn diagnostic_book(&self) -> &Book {
        &self.book
    }
    pub fn invalidate(&mut self, cause: WriterError) {
        self.failure.get_or_insert(cause);
        self.gate.invalidate();
    }
    pub fn seed(&mut self, seed: &Seed) -> Result<Outcome, WriterError> {
        if seed.token != self.token() {
            return Ok(Outcome::Stale);
        }
        if let Some(cause) = self.failure {
            return Err(cause);
        }
        let result = (|| {
            if seed.payload.retained_bytes() > self.config.max_seed_retained_bytes {
                return Err(WriterError::Configuration);
            }
            let response = self.decoder.decode_snapshot(
                &seed.payload,
                &seed.request_id,
                self.config.scales,
            )?;
            let SnapshotResult::Depth(snapshot) = response.result else {
                return Err(WriterError::SnapshotRejected);
            };
            let Decision::Apply(commit) =
                self.gate.snapshot(seed.token, snapshot.last_update_id)?
            else {
                return Err(WriterError::SnapshotMissing);
            };
            self.book
                .replace(snapshot.scales, snapshot.bids, snapshot.asks)?;
            self.gate.commit(commit)?;
            Ok(Outcome::Applied)
        })();
        if let Err(cause) = result {
            self.invalidate(cause);
        }
        result
    }
    pub fn depth(
        &mut self,
        input: &SessionInput,
        now: std::time::Instant,
    ) -> Result<Outcome, WriterError> {
        if input.generation != self.token().connection_generation {
            return Ok(Outcome::Stale);
        }
        if let Some(cause) = self.failure {
            return Err(cause);
        }
        let result = (|| {
            if input
                .age_at(now)
                .is_none_or(|age| age > self.config.max_update_age)
            {
                return Err(WriterError::Age);
            }
            let update = self.decoder.decode_depth(
                &input.payload,
                &self.config.symbol,
                self.config.scales,
            )?;
            match self.gate.update(
                self.gate.token(),
                update.first_update_id,
                update.last_update_id,
            )? {
                Decision::Apply(commit) => {
                    if self
                        .last_applied_received_at
                        .is_some_and(|last| input.received_at < last)
                    {
                        return Err(WriterError::Age);
                    }
                    self.book.update(update.scales, update.bids, update.asks)?;
                    self.gate.commit(commit)?;
                    self.last_applied_received_at = Some(input.received_at);
                    Ok(Outcome::Applied)
                }
                Decision::IgnoreDuplicate => Ok(Outcome::Duplicate),
                Decision::IgnoreStaleCycle => Ok(Outcome::Stale),
                Decision::AwaitSnapshot => Err(WriterError::SnapshotMissing),
            }
        })();
        if let Err(cause) = result {
            self.invalidate(cause);
        }
        result
    }
}
