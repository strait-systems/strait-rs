//! Spot-only sequence gate. No network I/O, book mutation, buffering, or publication.
//! An owning writer validates decoded inputs, applies actions, then commits the gate.
//!
//! Official [Spot local order book procedure](https://github.com/binance/binance-spot-api-docs/blob/master/web-socket-streams.md#how-to-manage-a-local-order-book-correctly),
//! also referenced by [SBE Diff. Depth Streams](https://github.com/binance/binance-spot-api-docs/blob/master/sbe-market-data-streams.md#diff-depth-streams).
//! SBE `firstBookUpdateId`/`lastBookUpdateId` correspond to JSON `U`/`u`;
//! the snapshot supplies `lastUpdateId`. These are Spot rules, not USD-M `pu` rules.

use crate::connector::session::Generation;
use std::num::NonZeroU64;

/// Instrument synchronization identity, monotonic across connection replacements.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub struct SyncCycle(NonZeroU64);

impl SyncCycle {
    pub const fn new(value: NonZeroU64) -> Self {
        Self(value)
    }

    pub const fn get(self) -> u64 {
        self.0.get()
    }

    /// Exhaustion is terminal; synchronization identities never wrap.
    pub fn successor(self) -> Option<Self> {
        self.get()
            .checked_add(1)
            .and_then(NonZeroU64::new)
            .map(Self)
    }
}

#[cfg(test)]
mod identity_tests {
    use super::SyncCycle;
    use std::num::NonZeroU64;

    #[test]
    fn cycle_advances_without_wrapping() {
        let first = SyncCycle::new(NonZeroU64::new(1).unwrap());
        let next = first.successor().unwrap();
        assert_eq!(next.get(), 2);
        assert!(next > first);
        assert!(SyncCycle::new(NonZeroU64::MAX).successor().is_none());
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CycleToken {
    pub connection_generation: Generation,
    pub sync_cycle: SyncCycle,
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
    #[error("a book action has not been committed")]
    PendingCommit,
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
    #[error("wrong commit or stale cycle")]
    WrongCommit,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Decision {
    IgnoreStaleCycle,
    IgnoreDuplicate,
    AwaitSnapshot,
    Apply(Commit),
}

/// Opaque acknowledgement for a specific inspected action in the current cycle.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Commit {
    token: CycleToken,
    state: SequenceState,
}

/// Spot snapshot/update sequence state machine; does not mutate the order book.
/// Approves at most one pending action. The owner applies it to the book, then
/// calls `commit` so confirmed sequence state advances only after successful mutation.
#[derive(Debug)]
pub struct SequenceGate {
    /// Current connection generation and synchronization cycle; fences stale inputs.
    token: CycleToken,
    /// Confirmed synchronization state and, when available, last applied update ID.
    state: SequenceState,
    /// Approved action awaiting application acknowledgement, not an input queue.
    /// Another action cannot be approved until this is committed or invalidated.
    pending: Option<Commit>,
}

impl SequenceGate {
    pub fn new(token: CycleToken) -> Self {
        Self {
            token,
            state: SequenceState::AwaitingSnapshot,
            pending: None,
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
        self.pending = None;
        Ok(())
    }
    pub fn invalidate(&mut self) {
        self.state = SequenceState::Invalid;
        self.pending = None;
    }
    /// Approve snapshot installation for the current cycle while awaiting a snapshot.
    /// Stages a transition to Bridging at the snapshot's last update ID; the owner
    /// must install the snapshot in the book before confirming the returned commit.
    /// Does not decode snapshot data or mutate the book; stale tokens are ignored.
    pub fn snapshot(
        &mut self,
        token: CycleToken,
        last_update_id: i64,
    ) -> Result<Decision, SyncError> {
        if token != self.token {
            return Ok(Decision::IgnoreStaleCycle);
        }
        if self.pending.is_some() {
            return Err(SyncError::PendingCommit);
        }
        if self.state != SequenceState::AwaitingSnapshot {
            return Err(SyncError::UnexpectedSnapshot);
        }
        if last_update_id < 0 {
            self.invalidate();
            return Err(SyncError::InvalidRange);
        }
        Ok(self.stage(SequenceState::Bridging { last_update_id }))
    }
    /// Check an incremental depth update's inclusive first/last sequence range.
    /// Decides whether to await a snapshot, ignore stale/duplicate input, or approve
    /// snapshot bridging/continued sequence progress. Gaps fail the current sequence.
    /// On Apply, the owner must mutate the book successfully before committing;
    /// this method does not decode levels or apply them to the book.
    pub fn update(
        &mut self,
        token: CycleToken,
        first: i64,
        last: i64,
    ) -> Result<Decision, SyncError> {
        if token != self.token {
            return Ok(Decision::IgnoreStaleCycle);
        }
        if self.pending.is_some() {
            return Err(SyncError::PendingCommit);
        }
        if first < 0 || first > last {
            self.invalidate();
            return Err(SyncError::InvalidRange);
        }
        let previous = match self.state {
            SequenceState::AwaitingSnapshot => return Ok(Decision::AwaitSnapshot),
            SequenceState::Invalid => return Err(SyncError::UnexpectedSnapshot),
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
            return Err(SyncError::Exhausted);
        };
        if first > next {
            self.invalidate();
            return Err(SyncError::Gap);
        }
        Ok(self.stage(SequenceState::Following {
            last_update_id: last,
        }))
    }
    fn stage(&mut self, state: SequenceState) -> Decision {
        let commit = Commit {
            token: self.token,
            state,
        };
        self.pending = Some(commit);
        Decision::Apply(commit)
    }
    /// Call only after successfully applying the entire corresponding book action.
    /// On book failure call `invalidate`; do not commit or publish a usable view.
    pub fn commit(&mut self, commit: Commit) -> Result<(), SyncError> {
        if self.pending != Some(commit) || commit.token != self.token {
            return Err(SyncError::WrongCommit);
        }
        self.state = commit.state;
        self.pending = None;
        Ok(())
    }
}
