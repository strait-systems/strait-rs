//! Immutable metadata for one instrument view. All times use the local monotonic clock.

use super::{CycleToken, InstrumentId};
use std::time::{Duration, Instant};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Validity {
    Syncing,
    Live,
    Invalid,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Freshness {
    Fresh,
    Stale(StaleReason),
    /// Missing evidence or inconsistent monotonic timestamps.
    Unknown(UnknownReason),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum UnknownReason {
    MissingDepthReceipt,
    MissingQueueEvidence,
    DepthReceivedAfterPublication,
    /// The queue head is the oldest queued message in [`QueueEvidence::OldestReceivedAt`].
    QueueHeadReceivedAfterPublication,
    ObservedBeforePublication,
}

/// The earliest expiry wins. Ties and already exceeded limits use declaration order.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StaleReason {
    Backlog,
    DepthInactive,
    ViewExpired,
}

/// An empty queue is positive evidence. Missing telemetry must fail closed.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum QueueEvidence {
    Empty,
    OldestReceivedAt(Instant),
    Unknown,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct FreshnessLimits {
    pub max_queue_age: Duration,
    pub max_depth_age: Duration,
    pub max_view_age: Duration,
}

/// Keep one counter per instrument writer, including across rebuilds and reconnects.
#[derive(Debug)]
pub struct ViewVersions {
    instrument: InstrumentId,
    limits: FreshnessLimits,
    last_version: u64,
}

impl ViewVersions {
    pub fn new(instrument: InstrumentId, limits: FreshnessLimits) -> Self {
        Self {
            instrument,
            limits,
            last_version: 0,
        }
    }

    /// Fixed for this publisher's lifetime. Capture once at subscription setup.
    pub fn limits(&self) -> FreshnessLimits {
        self.limits
    }

    /// Issue a version even for a status-only change. The writer supplies the
    /// current cycle's last accepted depth receipt, never a heartbeat or replay time.
    /// The writer must reset depth evidence when advancing the cycle and reject
    /// late inputs before issuance. This counter spans cycles and does not gate them.
    /// On exhaustion the writer must close this publisher. Versions never wrap.
    #[must_use = "close the publisher if its version space is exhausted"]
    pub fn next(
        &mut self,
        cycle: CycleToken,
        validity: Validity,
        last_depth_received_at: Option<Instant>,
        queue: QueueEvidence,
        published_at: Instant,
    ) -> Option<ViewMetadata> {
        self.last_version = self.last_version.checked_add(1)?;
        Some(ViewMetadata {
            instrument: self.instrument,
            version: self.last_version,
            cycle,
            validity,
            window: self
                .limits
                .window(last_depth_received_at, queue, published_at),
            last_depth_received_at,
            queue,
            published_at,
        })
    }
}

/// A retained copy cannot prove publisher health. Compare versions only within
/// a single subscription's publisher lifetime.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ViewMetadata {
    instrument: InstrumentId,
    version: u64,
    cycle: CycleToken,
    validity: Validity,
    window: FreshnessWindow,
    last_depth_received_at: Option<Instant>,
    queue: QueueEvidence,
    published_at: Instant,
}

impl ViewMetadata {
    pub fn instrument(&self) -> InstrumentId {
        self.instrument
    }
    pub fn version(&self) -> u64 {
        self.version
    }
    pub fn cycle(&self) -> CycleToken {
        self.cycle
    }
    pub fn validity(&self) -> Validity {
        self.validity
    }
    pub fn last_depth_received_at(&self) -> Option<Instant> {
        self.last_depth_received_at
    }
    pub fn queue(&self) -> QueueEvidence {
        self.queue
    }
    pub fn published_at(&self) -> Instant {
        self.published_at
    }

    /// Status at publication. A retained view can expire even without new messages.
    pub fn freshness(&self) -> Freshness {
        self.window.at_age(Duration::ZERO)
    }

    /// Only a newer version can establish that a backlog cleared or another
    /// update arrived. The configured limits include their exact boundary.
    pub fn freshness_at(&self, now: Instant) -> Freshness {
        let Some(age) = now.checked_duration_since(self.published_at) else {
            return Freshness::Unknown(UnknownReason::ObservedBeforePublication);
        };
        self.window.at_age(age)
    }

    /// The subscription must independently check that the publisher is alive.
    pub fn is_live_and_fresh_at(&self, now: Instant) -> bool {
        self.validity == Validity::Live && self.freshness_at(now) == Freshness::Fresh
    }
}

// Freeze the earliest expiry once. A relative duration avoids adding
// arbitrary configured limits to Instant, which can exceed its range.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum FreshnessWindow {
    Unknown(UnknownReason),
    Stale(StaleReason),
    Fresh {
        time_until_expiry: Duration,
        expiry_reason: StaleReason,
    },
}

impl FreshnessWindow {
    fn at_age(self, age: Duration) -> Freshness {
        match self {
            Self::Unknown(unknown_reason) => Freshness::Unknown(unknown_reason),
            Self::Stale(stale_reason) => Freshness::Stale(stale_reason),
            Self::Fresh {
                time_until_expiry,
                expiry_reason,
            } if age > time_until_expiry => Freshness::Stale(expiry_reason),
            Self::Fresh { .. } => Freshness::Fresh,
        }
    }
}

impl FreshnessLimits {
    fn window(
        &self,
        last_depth_received_at: Option<Instant>,
        queue: QueueEvidence,
        published_at: Instant,
    ) -> FreshnessWindow {
        let Some(depth_received_at) = last_depth_received_at else {
            return FreshnessWindow::Unknown(UnknownReason::MissingDepthReceipt);
        };
        let Some(depth_age) = published_at.checked_duration_since(depth_received_at) else {
            return FreshnessWindow::Unknown(UnknownReason::DepthReceivedAfterPublication);
        };
        let queue_time_remaining = match queue {
            QueueEvidence::Unknown => {
                return FreshnessWindow::Unknown(UnknownReason::MissingQueueEvidence);
            }
            QueueEvidence::OldestReceivedAt(oldest_received_at) => {
                let Some(queue_age) = published_at.checked_duration_since(oldest_received_at)
                else {
                    return FreshnessWindow::Unknown(
                        UnknownReason::QueueHeadReceivedAfterPublication,
                    );
                };
                let Some(queue_time_remaining) = self.max_queue_age.checked_sub(queue_age) else {
                    return FreshnessWindow::Stale(StaleReason::Backlog);
                };
                Some(queue_time_remaining)
            }
            QueueEvidence::Empty => None,
        };
        let Some(depth_time_remaining) = self.max_depth_age.checked_sub(depth_age) else {
            return FreshnessWindow::Stale(StaleReason::DepthInactive);
        };
        // Prefer backlog, then depth inactivity, then view age at equal deadlines.
        let (mut time_until_expiry, mut expiry_reason) =
            if depth_time_remaining <= self.max_view_age {
                (depth_time_remaining, StaleReason::DepthInactive)
            } else {
                (self.max_view_age, StaleReason::ViewExpired)
            };
        if let Some(queue_time_remaining) =
            queue_time_remaining.filter(|&queue_time| queue_time <= time_until_expiry)
        {
            time_until_expiry = queue_time_remaining;
            expiry_reason = StaleReason::Backlog;
        }
        FreshnessWindow::Fresh {
            time_until_expiry,
            expiry_reason,
        }
    }
}
