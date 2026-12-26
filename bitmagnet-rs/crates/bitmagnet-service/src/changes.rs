//! What a user can change: which torrents there are, their tags, a new classification, and the queue.

mod delete;
mod queue;
mod reprocess;
mod tags;

use std::collections::BTreeSet;
use std::sync::LazyLock;
use std::time::Duration;

use bitmagnet_common::backoff::doubled;
use bitmagnet_db::{BoundedError, Commit, OpenTransaction, PgPool, Write};
use bitmagnet_model::InfoHash;
use prometheus::{IntCounterVec, Opts};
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

/// Something that [`Changes::make`] can make, which is the only way to make it.
///
/// The same change can be made again, for example by whoever has lost the answer: it does nothing
/// twice.
pub trait Change: Steps<Told = <Self as Change>::Answer> {
    /// What whoever asked for it is told.
    type Answer: Send;
}
impl<T: Steps> Change for T {
    type Answer = T::Told;
}

mod steps {
    use std::future::Future;

    use bitmagnet_db::{place::Place, Write};

    use super::Stopped;

    /// What a change does, for nobody outside.
    pub trait Steps: Send + Sync {
        /// As [`super::Change::Answer`].
        type Told: Send;
        /// How far it goes in the order of the locks.
        type End: Place + Send;

        /// Does all of it, and leaves the answer with the transaction. Only the commit gives that out.
        fn take(
            &self,
            write: Write,
        ) -> impl Future<Output = Result<Write<Self::End, Self::Told>, Stopped>> + Send;
    }
}
use steps::Steps;

/// Why a change did not get to its commit. Nothing has changed.
#[derive(Debug)]
pub enum Stopped {
    /// Somebody else was in the way. Another try can work.
    By(Other),
    /// Return the error to the caller. A later request may still work.
    For(ChangeError),
}

/// Who was in the way of a change.
#[derive(Debug, Clone, Copy)]
pub enum Other {
    /// Each of the two waited for the other, and PostgreSQL has ended this one.
    ///
    /// All our transactions wait for locks in one order, and those of Go don't. So once Go writes nothing
    /// any more, this can't happen.
    Circle,
    /// A crawler that is writing a source of a torrent to delete.
    Scrape,
}

impl Other {
    const fn name(self) -> &'static str {
        match self {
            Self::Circle => "circle",
            Self::Scrape => "scrape",
        }
    }
}

impl From<BoundedError> for Stopped {
    fn from(error: BoundedError) -> Self {
        match error {
            BoundedError::TimedOut | BoundedError::TooLong => Self::For(ChangeError::TimedOut),
            BoundedError::NoConnection | BoundedError::Database(_) => {
                sqlx::Error::from(error).into()
            }
        }
    }
}

impl From<sqlx::Error> for Stopped {
    fn from(error: sqlx::Error) -> Self {
        let code = error.as_database_error().and_then(|error| error.code());
        match code.as_deref() {
            // A deadlock, which PostgreSQL has ended here, or a serialization failure.
            Some("40P01" | "40001") => Self::By(Other::Circle),
            // A wait for a lock that was too long, or the end of the time.
            Some("55P03" | "57014") => Self::For(ChangeError::TimedOut),
            _ => Self::For(ChangeError::Failed(error)),
        }
    }
}

static STARTED_AGAIN: LazyLock<IntCounterVec> = LazyLock::new(|| {
    let options = Opts::new(
        "bitmagnet_changes_started_again_total",
        "How often a change by a user started again, by who was in its way.",
    );
    let started_again = IntCounterVec::new(options, &["by"]).expect("the names are valid");
    bitmagnet_common::metrics::registry()
        .register(Box::new(started_again.clone()))
        .expect("nothing else has this name");
    started_again
});

/// Makes changes, each as a whole or not at all.
#[derive(Debug, Clone)]
pub struct Changes {
    pool: PgPool,
    time_limit: Duration,
}

impl Changes {
    /// `pool` has the rights to make them. None takes longer than `time_limit`.
    #[must_use]
    pub fn new(pool: PgPool, time_limit: Duration) -> Self {
        // So both are there from the start, as 0.
        for other in [Other::Circle, Other::Scrape] {
            STARTED_AGAIN.with_label_values(&[other.name()]);
        }
        Self { pool, time_limit }
    }

    /// Makes one change, and answers when it is committed.
    ///
    /// # Errors
    ///
    /// Any but [`ChangeError::Unknown`] says that nothing has changed.
    pub async fn make<C: Change>(&self, change: &C) -> Result<C::Answer, ChangeError> {
        let until = Instant::now() + self.time_limit;
        let mut tries = 0;
        loop {
            match self.try_once(change, until).await {
                Ok(answer) => return Ok(answer),
                Err(Stopped::For(error)) => return Err(error),
                Err(Stopped::By(other)) => {
                    tries += 1;
                    STARTED_AGAIN.with_label_values(&[other.name()]).inc();
                    tracing::info!(?other, tries, "a change starts again");
                    wait_after(tries, until).await;
                }
            }
        }
    }

    async fn try_once<C: Change>(&self, change: &C, until: Instant) -> Result<C::Answer, Stopped> {
        let write = Write::begin(&self.pool, until).await?;
        match change.take(write).await?.commit().await {
            Commit::Done(answer) => Ok(answer),
            Commit::RolledBack(error) => Err(error.into()),
            Commit::Unknown(error) => Err(Stopped::For(ChangeError::Unknown(error))),
        }
    }
}

/// Two that have met wait for different times, so that they don't meet again. After `until`, a try ends
/// before it begins.
async fn wait_after(tries: u32, until: Instant) {
    let longest = doubled(20, tries, 500);
    let wait = Duration::from_millis(fastrand::u64(longest / 2..=longest));
    #[expect(
        clippy::disallowed_methods,
        reason = "whoever is in the way needs a moment to end"
    )]
    tokio::time::sleep_until(until.min(Instant::now() + wait)).await;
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
/// This comes before a change writes anything that hangs on a torrent, as everywhere
/// ([`Torrents`](bitmagnet_db::place::Torrents)).
async fn lock(
    transaction: &mut OpenTransaction<'_>,
    torrents: &[InfoHash],
    lock: Lock,
    if_gone: IfGone,
) -> Result<Vec<InfoHash>, Stopped> {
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
    let rows = sqlx::query(query).bind(bytes(torrents));
    let rows = rows.fetch_all(&mut **transaction).await?;
    let locked: BTreeSet<Vec<u8>> = rows.iter().map(|row| row.get(0)).collect();
    let (there, gone): (Vec<_>, Vec<_>) = torrents
        .iter()
        .copied()
        .partition(|one| locked.contains(one.as_slice()));
    match if_gone {
        IfGone::Refuse if !gone.is_empty() => Err(Stopped::For(ChangeError::NotFound(gone))),
        IfGone::Refuse | IfGone::LeaveOut => Ok(there),
    }
}

fn bytes(torrents: &[InfoHash]) -> Vec<&[u8]> {
    torrents.iter().map(InfoHash::as_slice).collect()
}

/// For a number of rows, which PostgreSQL counts with a sign.
fn number(count: i64) -> u64 {
    count.try_into().unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn no_connection_stops_the_change_before_any_statement() {
        let stopped = Stopped::from(BoundedError::NoConnection);
        assert!(
            matches!(
                stopped,
                Stopped::For(ChangeError::Failed(sqlx::Error::PoolTimedOut))
            ),
            "{stopped:?}"
        );
        for error in [BoundedError::TimedOut, BoundedError::TooLong] {
            assert!(matches!(
                Stopped::from(error),
                Stopped::For(ChangeError::TimedOut)
            ));
        }
    }
}
