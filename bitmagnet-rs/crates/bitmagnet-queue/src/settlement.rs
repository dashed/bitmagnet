//! What becomes of a claimed job. This is the only place that decides it.
//!
//! A claim reads the job's row ([`Seen`]). Either the handler may run now
//! ([`Attempt`]), or the job ends at once ([`Refused`]), or it pauses because the
//! claim before was lost ([`Settlement::Pause`]). What the handler said
//! ([`Said`]) gives the [`Settlement`], which is what to write into the row.
//! `claim.rs` reads, runs and writes, and decides nothing.
//!
//! Whether the settlement was committed is another question. After a lost reply
//! nobody knows, and nothing here says that it was.
//!
//! The proofs in `settlement/proofs.rs` hold for every row and every answer.

use crate::backoff::Jitter;
use crate::pause;
use crate::QueueJobStatus;

/// The largest number that the columns `retries` and `max_retries` can hold.
const LARGEST_COUNT: i64 = i32::MAX as i64;

/// The status of a job that a claim can take.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(kani, derive(kani::Arbitrary))]
pub(crate) enum Waiting {
    /// Its handler has never failed.
    Pending,
    /// It has failed, and has been given another try.
    Retry,
}

impl Waiting {
    /// Only a pending or retry row may be claimed and settled; already-settled rows are refused.
    pub(crate) const fn of(status: QueueJobStatus) -> Option<Self> {
        match status {
            QueueJobStatus::Pending => Some(Self::Pending),
            QueueJobStatus::Retry => Some(Self::Retry),
            QueueJobStatus::Processed | QueueJobStatus::Failed => None,
        }
    }
}

/// What a claim has read in the row of its job.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(kani, derive(kani::Arbitrary))]
pub(crate) struct Seen {
    pub(crate) status: Waiting,
    pub(crate) retries: i64,
    pub(crate) max_retries: i64,
    /// Its deadline had passed.
    pub(crate) expired: bool,
    /// The claim before was lost with its process. The job had paused so often then.
    pub(crate) lost: Option<u32>,
}

/// Why a job ends without running.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Refused {
    /// A deadline doesn't move, so no later try could run it either.
    Expired,
    /// Its row has a count below zero, or one that can't be counted up. No later
    /// claim could settle it, and it would come first again each time.
    Miscounted,
}

/// What comes after a claim.
#[derive(Debug)]
pub(crate) enum Begun {
    Runs(Attempt),
    Ends {
        why: Refused,
        settlement: Settlement,
    },
    /// Its last claim was lost, and it may be why. So the others go first.
    Pauses {
        /// How often it had paused before.
        pauses: u32,
        settlement: Settlement,
    },
}

/// A run of the handler, counted. It ends the job once: [`Attempt::settle`] uses
/// it up.
#[derive(Debug)]
#[must_use]
pub(crate) struct Attempt {
    retries: u32,
    max_retries: u32,
}

/// What the handler said, without its texts and its jobs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(kani, derive(kani::Arbitrary))]
pub(crate) enum Said {
    /// The job is done, or others do what is left of it.
    Done,
    /// It failed. Another try may help.
    Again,
    /// It can never succeed.
    Never,
    /// It was not this worker's to do. Nothing has been written for it.
    Leave,
}

/// Every outcome a claimed job's handler (or batch publication step) can produce
/// across both `process_torrent` and `process_torrent_batch` workers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(kani, derive(kani::Arbitrary))]
pub(crate) enum HandlerOutcome {
    /// The handler completed without child jobs.
    Complete,
    /// The handler split the job into replacement children published in the same transaction.
    Split,
    /// A `process_torrent_batch` job's planned jobs were inserted in the claim transaction.
    BatchEnqueued,
    /// PostgreSQL refused a `process_torrent_batch` job's planned jobs (rolled back to savepoint).
    BatchRefused,
    /// The handler returned a retryable failure.
    Fail,
    /// The handler returned a terminal failure regardless of remaining retries.
    FailNow,
    /// The handler abstained without side effects, leaving the row unchanged.
    Abstain,
    /// The handler exceeded its job timeout (counted as a retryable failure).
    TimedOut,
    /// The handler panicked (counted as a retryable failure; side effects may have occurred).
    Panicked,
}

impl HandlerOutcome {
    pub(crate) const fn said(self) -> Said {
        match self {
            Self::Complete | Self::Split | Self::BatchEnqueued => Said::Done,
            Self::BatchRefused | Self::Fail | Self::TimedOut | Self::Panicked => Said::Again,
            Self::FailNow => Said::Never,
            Self::Abstain => Said::Leave,
        }
    }
}

/// What to write into the job's row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(kani, derive(kani::Arbitrary))]
pub(crate) enum Settlement {
    Processed {
        retries: i64,
    },
    Retry {
        retries: i64,
        wait_seconds: u64,
    },
    Failed {
        retries: i64,
    },
    /// The job waits, and is as it was. Its last run is no try, as nobody knows how
    /// that would have ended.
    Pause {
        seconds: u32,
    },
    /// Nothing: the row stays as the claim found it, and so does its count.
    Unchanged,
}

impl Seen {
    pub(crate) fn begin(self) -> Begun {
        let ends = |why| Begun::Ends {
            why,
            settlement: Settlement::Failed {
                retries: self.retries,
            },
        };
        if self.expired {
            return ends(Refused::Expired);
        }
        // The first run is no retry.
        let retries = match self.status {
            Waiting::Pending => self.retries,
            Waiting::Retry => self.retries.saturating_add(1),
        };
        // The stored count is looked at too, because -1 would become a zero.
        let (Some(_), Some(retries), Some(max_retries)) =
            (count(self.retries), count(retries), count(self.max_retries))
        else {
            return ends(Refused::Miscounted);
        };
        match self.lost {
            Some(pauses) => Begun::Pauses {
                pauses,
                settlement: Settlement::Pause {
                    seconds: pause::seconds(pauses),
                },
            },
            None => Begun::Runs(Attempt {
                retries,
                max_retries,
            }),
        }
    }
}

/// The number, if it counts something and the column can hold it.
fn count(stored: i64) -> Option<u32> {
    if (0..=LARGEST_COUNT).contains(&stored) {
        u32::try_from(stored).ok()
    } else {
        None
    }
}

impl Attempt {
    /// How often the job has been retried, this run included.
    pub(crate) const fn retries(&self) -> u32 {
        self.retries
    }

    pub(crate) fn settle(self, said: Said, jitter: Jitter) -> Settlement {
        let retries = i64::from(self.retries);
        match said {
            Said::Done => Settlement::Processed { retries },
            Said::Again if self.retries < self.max_retries => Settlement::Retry {
                retries,
                wait_seconds: jitter.wait_seconds(self.retries),
            },
            Said::Again | Said::Never => Settlement::Failed { retries },
            Said::Leave => Settlement::Unchanged,
        }
    }

    /// Settle this attempt from any production handler outcome of either queue worker.
    pub(crate) fn settle_outcome(self, outcome: HandlerOutcome, jitter: Jitter) -> Settlement {
        self.settle(outcome.said(), jitter)
    }
}

#[cfg(kani)]
mod proofs;
