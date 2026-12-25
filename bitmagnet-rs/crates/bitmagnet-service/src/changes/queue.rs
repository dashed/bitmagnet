//! The queue.

use bitmagnet_db::BoundedTransaction;
use bitmagnet_queue::JobScope;
use sqlx::Row as _;

use super::{number, Change, ChangeError};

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
    /// All that were there at the beginning are gone, but for those that somebody has. Otherwise there
    /// were more than one request deletes.
    pub done: bool,
}

impl Change for PurgeQueue {
    type Answer = Purged;

    async fn take(
        &self,
        transaction: BoundedTransaction,
    ) -> Result<BoundedTransaction<Purged>, ChangeError> {
        let Self(jobs) = self;
        let (mut deleted, mut more) = (0, false);
        let transaction = transaction
            .fetch_all(jobs.delete_some(MOST))
            .await?
            .check(|rows| {
                (deleted, more) = (number(rows[0].get(0)), rows[0].get(1));
                Ok::<_, ChangeError>(())
            })
            .await?;
        let counted = transaction.fetch_all(jobs.count()).await?;
        counted
            .check(|rows| {
                Ok(Purged {
                    deleted,
                    left: number(rows[0].get(0)),
                    done: !more,
                })
            })
            .await
    }
}
