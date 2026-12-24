//! Spot-only sequence gate. No network I/O, book mutation, buffering, or publication.
//! The writer supplies the synchronous book operation. Only success advances the sequence.
//!
//! Official [Spot local order book procedure](https://github.com/binance/binance-spot-api-docs/blob/master/web-socket-streams.md#how-to-manage-a-local-order-book-correctly),
//! also referenced by [SBE Diff. Depth Streams](https://github.com/binance/binance-spot-api-docs/blob/master/sbe-market-data-streams.md#diff-depth-streams).
//! SBE `firstBookUpdateId`/`lastBookUpdateId` correspond to JSON `U`/`u`;
//! the snapshot supplies `lastUpdateId`. These are Spot rules, not USD-M `pu` rules.

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CycleToken {
    pub connection_generation: u64,
    pub sync_cycle: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SequenceState {
    AwaitingSnapshot,
    /// Snapshot installed, but no increment has bridged it yet.
    Bridging {
        last_update_id: i64,
    },
    /// Sequence valid only. This is deliberately not a consumer `Live/Fresh` status.
    Following {
        last_update_id: i64,
    },
    Invalid,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum SyncError {
    #[error("snapshot is not expected")]
    UnexpectedSnapshot,
    #[error("invalid sequence range")]
    InvalidRange,
    #[error("sequence gap")]
    Gap,
    #[error("sequence range exhausted")]
    Exhausted,
    #[error("cycle must advance before restarting")]
    ReusedCycle,
    #[error("invalid sequence requires a new cycle")]
    InvalidState,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Decision {
    IgnoreStaleCycle,
    IgnoreDuplicate,
    AwaitSnapshot,
    Applied,
}

/// One writer owns this gate. Supply only the corresponding bounded book mutation
/// as the operation, with no I/O, publication or consumer calls. Its error type must
/// preserve sequence errors as well as application failures.
#[derive(Debug)]
pub struct SequenceGate {
    token: CycleToken,
    state: SequenceState,
}

impl SequenceGate {
    pub fn new(token: CycleToken) -> Self {
        Self {
            token,
            state: SequenceState::AwaitingSnapshot,
        }
    }
    pub fn state(&self) -> SequenceState {
        self.state
    }
    pub fn token(&self) -> CycleToken {
        self.token
    }
    /// Sync cycle is monotonic for the lifetime of this instrument, across connections.
    pub fn restart(&mut self, token: CycleToken) -> Result<(), SyncError> {
        if token.connection_generation < self.token.connection_generation
            || token.sync_cycle <= self.token.sync_cycle
        {
            return Err(SyncError::ReusedCycle);
        }
        self.token = token;
        self.state = SequenceState::AwaitingSnapshot;
        Ok(())
    }
    pub fn invalidate(&mut self) {
        self.state = SequenceState::Invalid;
    }
    /// Install the current snapshot before entering Bridging.
    pub fn snapshot<E: From<SyncError>>(
        &mut self,
        token: CycleToken,
        last_update_id: i64,
        apply: impl FnOnce() -> Result<(), E>,
    ) -> Result<Decision, E> {
        if token != self.token {
            return Ok(Decision::IgnoreStaleCycle);
        }
        if self.state != SequenceState::AwaitingSnapshot {
            return Err(SyncError::UnexpectedSnapshot.into());
        }
        if last_update_id < 0 {
            self.invalidate();
            return Err(SyncError::InvalidRange.into());
        }
        self.apply(SequenceState::Bridging { last_update_id }, apply)
    }
    /// Apply exactly once for an advancing range. The writer retains inputs
    /// returned as AwaitSnapshot for bounded replay in stream order.
    pub fn update<E: From<SyncError>>(
        &mut self,
        token: CycleToken,
        first: i64,
        last: i64,
        apply: impl FnOnce() -> Result<(), E>,
    ) -> Result<Decision, E> {
        if token != self.token {
            return Ok(Decision::IgnoreStaleCycle);
        }
        if first < 0 || first > last {
            self.invalidate();
            return Err(SyncError::InvalidRange.into());
        }
        let previous = match self.state {
            SequenceState::AwaitingSnapshot => return Ok(Decision::AwaitSnapshot),
            SequenceState::Invalid => return Err(SyncError::InvalidState.into()),
            SequenceState::Bridging { last_update_id }
            | SequenceState::Following { last_update_id } => last_update_id,
        };
        // Spot procedure: discard covered ranges (u <= lastUpdateId); an
        // advancing range must cover lastUpdateId + 1, otherwise resynchronize.
        if last <= previous {
            return Ok(Decision::IgnoreDuplicate);
        }
        let Some(next) = previous.checked_add(1) else {
            self.invalidate();
            return Err(SyncError::Exhausted.into());
        };
        if first > next {
            self.invalidate();
            return Err(SyncError::Gap.into());
        }
        self.apply(
            SequenceState::Following {
                last_update_id: last,
            },
            apply,
        )
    }

    fn apply<E>(
        &mut self,
        next: SequenceState,
        apply: impl FnOnce() -> Result<(), E>,
    ) -> Result<Decision, E> {
        // Keep the cycle invalid if the book operation fails or unwinds.
        self.state = SequenceState::Invalid;
        apply()?;
        self.state = next;
        Ok(Decision::Applied)
    }
}
