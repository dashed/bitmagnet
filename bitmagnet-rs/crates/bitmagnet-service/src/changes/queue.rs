//! The queue.

use bitmagnet_db::BoundedTransaction;
use bitmagnet_queue::JobScope;
use sqlx::Row as _;

use super::{number, steps::Steps, ChangeError};

/// The most jobs that one request deletes.
const MOST: u32 = 10_000;

/// Deletes jobs, up to a limit. One that a worker runs stays.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PurgeQueue(pub JobScope);

/// What became of the jobs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Purged {
    /// How many are gone.
    pub deleted: u64,
    /// How many are still there.
    pub left: u64,
    /// The limit was not reached. So all that were there at the beginning are gone, but for those that
    /// somebody has.
    pub done: bool,
}

impl Steps for PurgeQueue {
    type Answer = Purged;

    async fn take(
        &self,
        transaction: BoundedTransaction,
    ) -> Result<BoundedTransaction<Purged>, ChangeError> {
        let Self(jobs) = self;
        let mut deleted = 0;
        let transaction = transaction
            .fetch_all(jobs.delete_some(MOST))
            .await?
            .check(|rows| {
                deleted = rows.iter().map(|row| number(row.get(0))).sum();
                Ok::<_, ChangeError>(())
            })
            .await?;
        let counted = transaction.fetch_all(jobs.count()).await?;
        counted
            .check(|rows| {
                Ok(Purged {
                    deleted,
                    left: rows.iter().map(|row| number(row.get(0))).sum(),
                    done: deleted < MOST.into(),
                })
            })
            .await
    }
}
