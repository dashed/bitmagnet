//! The queue.

use bitmagnet_db::{place::Jobs, Write};
use bitmagnet_queue::JobScope;
use sqlx::Row as _;

use super::{number, Steps, Stopped};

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

impl Steps for PurgeQueue {
    type Answer = Purged;
    type End = Jobs;

    async fn take(&self, write: Write) -> Result<Write<Jobs, Purged>, Stopped> {
        let Self(jobs) = self;
        let purged = write.step(Jobs, async |mut transaction, ()| {
            let deleted = jobs.delete_some(MOST).fetch_one(&mut *transaction).await?;
            let more: bool = deleted.get(1);
            let left = jobs.count().fetch_one(&mut *transaction).await?;
            Ok::<_, Stopped>(Purged {
                deleted: number(deleted.get(0)),
                left: number(left.get(0)),
                done: !more,
            })
        });
        purged.await
    }
}
