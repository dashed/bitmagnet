//! What a user can change: which torrents there are, their tags, a new classification, and the queue.

mod delete;
mod queue;
mod reprocess;
mod tags;

use std::collections::BTreeSet;
use std::future::Future;
use std::time::Duration;

use bitmagnet_db::{BoundedError, BoundedTransaction, CommitError, PgPool};
use bitmagnet_model::InfoHash;
use sqlx::Row as _;
use tokio::time::Instant;

pub use bitmagnet_queue::{JobScope, QueueJobStatus};
pub use delete::DeleteTorrents;
pub use queue::{PurgeQueue, Purged};
pub use reprocess::{Classify, ContentSearch, ReprocessMany, ReprocessTorrents, Which};
pub use tags::{ChangeTags, Tag, TagChange};

/// Why a change was not made, or may not have been.
#[derive(Debug, thiserror::Error)]
pub enum ChangeError {
    /// These torrents are not there. Nothing has changed.
    #[error("{} torrents are not there", .0.len())]
    NotFound(Vec<InfoHash>),
    /// These torrents were deleted and imported again, so they are not those that the user saw. Nothing
    /// has changed.
    #[error("{} torrents are not those that were seen", .0.len())]
    Replaced(Vec<InfoHash>),
    /// It took too long. Nothing has changed.
    #[error("it took too long")]
    TimedOut,
    /// PostgreSQL, or the way to it, failed. Nothing has changed.
    #[error("nothing has changed: {0}")]
    Failed(#[source] sqlx::Error),
    /// Nobody knows whether everything has changed, or nothing.
    #[error("the commit has no answer: {0}")]
    Unknown(#[source] BoundedError),
}

impl From<BoundedError> for ChangeError {
    fn from(error: BoundedError) -> Self {
        match error {
            BoundedError::NoConnection | BoundedError::TimedOut | BoundedError::TooLong => {
                Self::TimedOut
            }
            BoundedError::Database(error) => Self::Failed(error),
        }
    }
}

/// Something that [`Changes::make`] can make.
///
/// The same change can be made again, for example by whoever has lost the answer: it does nothing
/// twice.
pub trait Change: Send + Sync {
    /// What whoever asked for it is told.
    type Answer: Send;

    /// Does all of it, and leaves the answer with the transaction. Only the commit gives that out.
    fn take(
        &self,
        transaction: BoundedTransaction,
    ) -> impl Future<Output = Result<BoundedTransaction<Self::Answer>, ChangeError>> + Send;
}

/// Makes changes, each as a whole or not at all.
#[derive(Debug, Clone)]
pub struct Changes {
    pool: PgPool,
    time_limit: Duration,
}

impl Changes {
    /// `pool` has the rights to make them. None takes longer than `time_limit`.
    #[must_use]
    pub const fn new(pool: PgPool, time_limit: Duration) -> Self {
        Self { pool, time_limit }
    }

    /// Makes one change, and answers when it is committed.
    ///
    /// # Errors
    ///
    /// Any but [`ChangeError::Unknown`] says that nothing has changed.
    pub async fn make<C: Change>(&self, change: &C) -> Result<C::Answer, ChangeError> {
        let until = Instant::now() + self.time_limit;
        loop {
            match self.try_once(change, until).await {
                // It has met another transaction, such as one of the crawler. PostgreSQL has ended one
                // of the two, and this one was it.
                Err(ChangeError::Failed(error)) if is_collision(&error) => {
                    tracing::debug!(%error, "a change starts again");
                }
                made => return made,
            }
        }
    }

    async fn try_once<C: Change>(
        &self,
        change: &C,
        until: Instant,
    ) -> Result<C::Answer, ChangeError> {
        let transaction = BoundedTransaction::begin(&self.pool, until).await?;
        let made = change.take(transaction).await?;
        made.commit().await.map_err(|error| match error {
            CommitError::RolledBack(error) => error.into(),
            CommitError::Unknown(error) => ChangeError::Unknown(error),
        })
    }
}

/// A deadlock, or a serialization failure.
fn is_collision(error: &sqlx::Error) -> bool {
    let code = error.as_database_error().and_then(|error| error.code());
    matches!(code.as_deref(), Some("40P01" | "40001"))
}

/// How others are kept from torrents until the transaction ends.
#[derive(Debug, Clone, Copy)]
enum Lock {
    /// Nobody can delete them. This is for a change that writes nothing of theirs.
    Stays,
    /// Nor can anybody who wants this lock too have it. Whoever writes the tags of a torrent has it, the
    /// worker as well. So two of them never wait for each other's tags, in whatever order they write.
    Alone,
}

/// What a change does if some of its torrents are gone.
#[derive(Debug, Clone, Copy)]
enum IfGone {
    /// It changes nothing, and says which.
    Refuse,
    /// It goes on with the others.
    LeaveOut,
}

/// Locks torrents, and says which of them it has.
///
/// This comes before a change writes anything that hangs on a torrent. A deletion has the torrent first
/// and takes the rest afterwards. Whoever takes a part of the rest first can wait for the deletion while
/// it waits for them.
async fn lock(
    transaction: BoundedTransaction,
    torrents: &[InfoHash],
    lock: Lock,
    if_gone: IfGone,
) -> Result<(BoundedTransaction, Vec<InfoHash>), ChangeError> {
    // In one order for all, so that two requests do not wait for each other.
    let query = match lock {
        Lock::Stays => {
            "SELECT info_hash FROM torrents WHERE info_hash = ANY($1::bytea[]) \
             ORDER BY info_hash FOR KEY SHARE"
        }
        Lock::Alone => {
            "SELECT info_hash FROM torrents WHERE info_hash = ANY($1::bytea[]) \
             ORDER BY info_hash FOR NO KEY UPDATE"
        }
    };
    let locked = transaction
        .fetch_all(sqlx::query(query).bind(bytes(torrents)))
        .await?;
    let mut there = Vec::new();
    let transaction = locked
        .check(|rows| {
            let locked: BTreeSet<Vec<u8>> = rows.iter().map(|row| row.get(0)).collect();
            let (found, gone): (Vec<_>, Vec<_>) = torrents
                .iter()
                .copied()
                .partition(|one| locked.contains(one.as_slice()));
            there = found;
            match if_gone {
                IfGone::Refuse if !gone.is_empty() => Err(ChangeError::NotFound(gone)),
                IfGone::Refuse | IfGone::LeaveOut => Ok(()),
            }
        })
        .await?;
    Ok((transaction, there))
}

fn bytes(torrents: &[InfoHash]) -> Vec<&[u8]> {
    torrents.iter().map(InfoHash::as_slice).collect()
}

/// For a number of rows, which PostgreSQL counts with a sign.
fn number(count: i64) -> u64 {
    count.try_into().unwrap_or_default()
}
