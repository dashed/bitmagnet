//! The cleanup of finished jobs: how often, how much at once, and what is said
//! about it. Which jobs go is in `public.queue_delete_overdue_jobs()`.
//!
//! [`crate::worker::work`] does it as a step of its loop, if its program says so.
//! `docs/dev/rust-rewrite/spec/queue_cleanup.spock` is the model of the cleaners,
//! and `cleanup_owner.spock` of that step.

use std::time::{Duration, SystemTime};

use bitmagnet_db::{BoundedError, BoundedTransaction, CommitError};
use prometheus::{Gauge, IntCounter, IntCounterVec, Opts, Registry};
use sqlx::postgres::PgRow;
use sqlx::{PgPool, Row as _};
use tokio::time::Instant;

/// The pause after a sweep, and after an error. Go has the same.
const INTERVAL: Duration = Duration::from_secs(10 * 60);

/// Has a worker clean up `queue_jobs`, for all queues, and says how that goes.
#[derive(Debug, Clone)]
pub struct Cleanup {
    last_success: Gauge,
    oldest_overdue: Gauge,
    deleted: IntCounter,
    failures: IntCounterVec,
}

impl Cleanup {
    /// Registers what tells a sweep that had nothing to delete from no sweep:
    ///
    /// - `bitmagnet_queue_cleanup_last_success_timestamp_seconds`: when a sweep
    ///   last got through, so that nothing overdue was left, but for what somebody
    ///   had locked. 0 until then.
    /// - `bitmagnet_queue_cleanup_oldest_overdue_seconds`: by how much the most
    ///   overdue job was late when that sweep deleted it. Up to the ten minutes
    ///   between two sweeps is normal.
    /// - `bitmagnet_queue_cleanup_deleted_jobs_total`.
    /// - `bitmagnet_queue_cleanup_failures_total{outcome}`: batches that were
    ///   `rolled_back`, that `timed_out` and so were rolled back as well, or of
    ///   which it is `unknown` what they have deleted. The next sweep finds what
    ///   is left, so none needs a repair. But the last batch of a sweep looks
    ///   through the whole table. If that takes too long each time, jobs are
    ///   deleted late, and no sweep gets through.
    ///
    /// # Errors
    ///
    /// The registry has these already.
    pub fn register(registry: &Registry) -> Result<Self, prometheus::Error> {
        let cleanup = Self {
            last_success: Gauge::new(
                "bitmagnet_queue_cleanup_last_success_timestamp_seconds",
                "When a cleanup of finished queue jobs last got through, whether or not there was anything to delete; 0 if none has since the start",
            )?,
            oldest_overdue: Gauge::new(
                "bitmagnet_queue_cleanup_oldest_overdue_seconds",
                "By how much the most overdue job was late when the last cleanup that got through deleted it; 0 if there was none",
            )?,
            deleted: IntCounter::new(
                "bitmagnet_queue_cleanup_deleted_jobs_total",
                "Finished queue jobs that the cleanup deleted",
            )?,
            failures: IntCounterVec::new(
                Opts::new(
                    "bitmagnet_queue_cleanup_failures_total",
                    "Batches of the cleanup that failed: rolled_back, timed_out (rolled back as well), or unknown whether it deleted anything; the next one follows ten minutes later",
                ),
                &["outcome"],
            )?,
        };
        registry.register(Box::new(cleanup.last_success.clone()))?;
        registry.register(Box::new(cleanup.oldest_overdue.clone()))?;
        registry.register(Box::new(cleanup.deleted.clone()))?;
        registry.register(Box::new(cleanup.failures.clone()))?;
        for outcome in [ROLLED_BACK, TIMED_OUT, UNKNOWN] {
            cleanup.failures.with_label_values(&[outcome]);
        }
        Ok(cleanup)
    }
}

const ROLLED_BACK: &str = "rolled_back";
const TIMED_OUT: &str = "timed_out";
const UNKNOWN: &str = "unknown";

/// A sweep, which may take several batches, and the pause before the next one.
pub(crate) struct Sweeper<'a> {
    cleanup: &'a Cleanup,
    due: Instant,
    /// The most overdue job of this sweep so far, in seconds.
    oldest_overdue: f64,
}

impl<'a> Sweeper<'a> {
    /// The first sweep is due at once.
    pub(crate) fn new(cleanup: &'a Cleanup) -> Self {
        Self {
            cleanup,
            due: Instant::now(),
            oldest_overdue: 0.0,
        }
    }

    /// When the next batch is due. After a full one that is at once.
    pub(crate) const fn due(&self) -> Instant {
        self.due
    }

    /// Deletes one batch, within `limit`. Dropped before its end it is rolled
    /// back, unless its `COMMIT` was on its way.
    pub(crate) async fn batch(&mut self, pool: &PgPool, limit: Duration) {
        let until = Instant::now() + limit;
        let batch = match delete_batch(pool, until).await {
            Ok(batch) => batch,
            Err(error) => {
                let outcome = error.outcome(Instant::now() >= until);
                tracing::error!(%error, outcome, "error deleting old queue jobs");
                self.cleanup.failures.with_label_values(&[outcome]).inc();
                self.oldest_overdue = 0.0;
                self.due = Instant::now() + INTERVAL;
                return;
            }
        };
        self.cleanup.deleted.inc_by(batch.deleted);
        self.oldest_overdue = self.oldest_overdue.max(batch.oldest_overdue);
        if batch.deleted > 0 {
            tracing::debug!(
                count = batch.deleted,
                more = batch.more,
                "deleted old queue jobs"
            );
        }
        if batch.more {
            self.due = Instant::now();
            return;
        }
        self.cleanup.oldest_overdue.set(self.oldest_overdue);
        self.oldest_overdue = 0.0;
        self.cleanup.last_success.set(unix_seconds());
        self.due = Instant::now() + INTERVAL;
    }
}

struct Batch {
    deleted: u64,
    /// It was a full one, so there may be more.
    more: bool,
    oldest_overdue: f64,
}

#[derive(Debug, thiserror::Error)]
enum BatchError {
    #[error(transparent)]
    NotRun(#[from] BoundedError),
    #[error(transparent)]
    NotCommitted(#[from] CommitError),
    /// Such as from a function of another version. It may have deleted something.
    #[error("cannot read what queue_delete_overdue_jobs() returned: {0}")]
    Unreadable(#[source] sqlx::Error),
}

impl BatchError {
    /// An administrator can cancel a batch before its time is up, and the error
    /// is the same.
    const fn outcome(&self, time_is_up: bool) -> &'static str {
        match self {
            Self::NotRun(BoundedError::TimedOut)
            | Self::NotCommitted(CommitError::RolledBack(BoundedError::TimedOut))
                if time_is_up =>
            {
                TIMED_OUT
            }
            Self::NotRun(_) | Self::NotCommitted(CommitError::RolledBack(_)) => ROLLED_BACK,
            Self::NotCommitted(CommitError::Unknown(_)) | Self::Unreadable(_) => UNKNOWN,
        }
    }
}

/// The function chooses the jobs, as the worker's role may not `DELETE`.
async fn delete_batch(pool: &PgPool, until: Instant) -> Result<Batch, BatchError> {
    let rows = BoundedTransaction::begin(pool, until)
        .await?
        .fetch_all(sqlx::query(
            "SELECT deleted, more, oldest_overdue_seconds FROM public.queue_delete_overdue_jobs()",
        ))
        .await?
        .commit()
        .await?;
    read_batch(&rows).map_err(BatchError::Unreadable)
}

fn read_batch(rows: &[PgRow]) -> Result<Batch, sqlx::Error> {
    let row = rows.first().ok_or(sqlx::Error::RowNotFound)?;
    Ok(Batch {
        deleted: row.try_get::<i64, _>("deleted")?.unsigned_abs(),
        more: row.try_get("more")?,
        oldest_overdue: row.try_get("oldest_overdue_seconds")?,
    })
}

fn unix_seconds() -> f64 {
    SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs_f64()
}
