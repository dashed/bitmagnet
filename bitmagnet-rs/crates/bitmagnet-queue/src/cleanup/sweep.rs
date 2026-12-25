//! What follows from the end of a batch: another one at once, or a pause, and what is said about the
//! sweep. There is no clock, no database and no metric in here. The proofs in `sweep/proofs.rs` hold for
//! every state and every end.

use std::time::Duration;

#[cfg(kani)]
mod proofs;

/// The pause after a sweep, and after an error. Go has the same.
const INTERVAL: Duration = Duration::from_secs(10 * 60);

/// For a worker that is stopped without a grace: a batch needs some time.
const SHORTEST_BATCH: Duration = Duration::from_secs(1);

/// How long a batch may take in a worker whose jobs have `stop_grace` left after a stop.
///
/// PostgreSQL notices a dropped batch only after a while. It has to be over before the grace is,
/// whoever changes that.
pub(crate) fn batch_limit(stop_grace: Duration) -> Duration {
    (stop_grace / 2).max(SHORTEST_BATCH)
}

/// What a committed batch did.
#[derive(Debug, Clone, Copy)]
pub(super) struct Batch {
    deleted: u64,
    /// It was a full one, so there may be more.
    more: bool,
    /// By how many seconds the most overdue of its jobs was late.
    oldest_overdue: f64,
}

impl Batch {
    /// Takes the answer of the database. `None` if it contradicts itself: fewer than no jobs, or a full
    /// batch without a job. After one of those, the next batch would find the same, and so on for ever
    /// without a pause.
    pub(super) fn read(deleted: i64, more: bool, oldest_overdue: f64) -> Option<Self> {
        let deleted = u64::try_from(deleted).ok()?;
        (deleted > 0 || !more).then_some(Self {
            deleted,
            more,
            oldest_overdue,
        })
    }

    pub(super) const fn deleted(&self) -> u64 {
        self.deleted
    }

    pub(super) const fn more(&self) -> bool {
        self.more
    }
}

/// Why a batch has no answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Failure {
    RolledBack,
    /// Rolled back as well, as its time was up.
    TimedOut,
    /// It may have deleted something.
    Unknown,
}

/// What follows from the end of a batch.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(super) enum Next {
    /// The sweep goes on at once.
    Batch,
    /// The sweep got through: nothing overdue is left, but for what somebody had locked.
    PauseAfterSweep {
        /// The most overdue job of the whole sweep.
        oldest_overdue: f64,
    },
    /// The sweep ends here. The next one finds what is left.
    PauseAfter(Failure),
}

impl Next {
    /// How long after the end of this batch the next one is due.
    pub(super) const fn wait(self) -> Duration {
        match self {
            Self::Batch => Duration::ZERO,
            Self::PauseAfterSweep { .. } | Self::PauseAfter(_) => INTERVAL,
        }
    }
}

/// A sweep so far. It takes as many batches as there are full ones, and one more.
#[derive(Debug, Default)]
pub(super) struct Sweep {
    /// The most overdue job of its batches so far, in seconds.
    oldest_overdue: f64,
}

impl Sweep {
    /// Takes the end of a batch. Whatever ends the sweep, the next one starts from nothing.
    pub(super) fn after(&mut self, end: Result<Batch, Failure>) -> Next {
        let batch = match end {
            Ok(batch) => batch,
            Err(failure) => {
                *self = Self::default();
                return Next::PauseAfter(failure);
            }
        };
        let oldest_overdue = self.oldest_overdue.max(batch.oldest_overdue);
        if batch.more {
            self.oldest_overdue = oldest_overdue;
            return Next::Batch;
        }
        *self = Self::default();
        Next::PauseAfterSweep { oldest_overdue }
    }
}
