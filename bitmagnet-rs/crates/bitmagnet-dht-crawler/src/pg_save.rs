//! Tries once to save a batch in one PostgreSQL transaction, and says what became of it.

use std::ops::Range;
use std::time::Duration;

use async_trait::async_trait;
use bitmagnet_blocking::BlockError;
use bitmagnet_db::{BoundedError, CommitError, Means, SaveError};
use bitmagnet_dht::InfoHash;
use bitmagnet_queue::QueuePgError;
use sqlx::PgPool;

use self::transaction::{Attempt, PgSaver};
use crate::batch_write::DhtBatchWriter;
use crate::persist_torrent::FileListWriteMode;
use crate::pg_source_batch_writer::Scrape;
use crate::pg_torrent_batch_writer::Prepared;
use crate::{DhtSourceWrite, DhtTorrentWrite};

/// How long one try to save a batch may take. Each limit means something else when it is reached.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PgSaveLimits {
    /// For the statements. If they need longer, the batch is too much at once, and is halved.
    pub work: Duration,
    /// For each lock that somebody else has. The batch is not to blame, and waits.
    pub lock: Duration,
    /// How much later than it should an answer may come, and how long the `COMMIT` may take. After that the
    /// connection counts as broken.
    pub answer: Duration,
}

impl Default for PgSaveLimits {
    fn default() -> Self {
        Self {
            // Many times what a full batch of ordinary torrents takes, and enough for one torrent
            // with hundreds of thousands of files.
            work: Duration::from_secs(300),
            lock: Duration::from_secs(30),
            answer: Duration::from_secs(30),
        }
    }
}

/// Saves each batch in one transaction of PostgreSQL, and makes sure that a job reads its torrents.
///
/// - The rows and the jobs are made from the torrents of this batch, and from nothing else.
/// - What PostgreSQL would refuse in the batch itself is an error before the transaction begins.
/// - Each transaction has its own [`PgSaveLimits`]. A retry can refresh the rows and request jobs again.
/// - A torrent that somebody has blocked under any of its names is left out. That is asked in the transaction
///   itself, once it has written the torrents, so none that is deleted meanwhile comes back. If one is
///   blocked, the others are written once more without it.
/// - The torrents are written in the order of their info hashes. So two writers with the same torrents
///   wait for each other and don't deadlock.
/// - The rows get the time of PostgreSQL, where Go sends its own. Only the time at which a job may run
///   comes from here.
///
/// Go: `runPersistTorrents` and `persistBatch` in `internal/dhtcrawler/persist.go`.
#[derive(Clone, Debug)]
#[must_use = "the adapter must be installed as a DHT torrent batch writer"]
pub struct PgDhtTorrentBatchWriter {
    saver: PgSaver,
    write_mode: FileListWriteMode,
}

impl PgDhtTorrentBatchWriter {
    /// Wrap an already configured, application-owned pool.
    pub fn new(pool: PgPool) -> Self {
        Self {
            saver: PgSaver::new(pool),
            write_mode: FileListWriteMode::DualWrite,
        }
    }

    pub fn with_limits(self, limits: PgSaveLimits) -> Self {
        Self {
            saver: self.saver.with_limits(limits),
            ..self
        }
    }

    /// Configure whether this writer dual-writes legacy `torrent_files` rows or writes blobs only.
    pub fn with_file_list_write_mode(self, write_mode: FileListWriteMode) -> Self {
        Self { write_mode, ..self }
    }
}

#[async_trait]
impl DhtBatchWriter<DhtTorrentWrite> for PgDhtTorrentBatchWriter {
    async fn write_batch(&self, torrents: &[DhtTorrentWrite]) -> Result<Vec<InfoHash>, SaveError> {
        let mut left: Vec<_> = torrents.iter().collect();
        let mut left_out = Vec::new();
        loop {
            let prepared = Prepared::for_save_in_mode(left, self.write_mode)?;
            let blocked = match self.saver.write(&prepared).await? {
                Attempt::Blocked(blocked) => blocked,
                Attempt::NeedsJobs(pending) => {
                    let ready = pending.enqueue().await?;
                    ready.commit().await?;
                    return Ok(left_out);
                }
            };
            left = prepared.unblocked(&blocked, &mut left_out);
            if left.is_empty() {
                return Ok(left_out);
            }
        }
    }

    async fn can_save(&self) -> bool {
        self.saver.can_save().await
    }
}

/// Saves each batch in one transaction of PostgreSQL.
///
/// - What PostgreSQL would refuse in the batch itself is an error before the transaction begins.
/// - A torrent that is not in the database is left out, also one that is deleted meanwhile. The answer
///   names it, and the others are saved.
/// - All torrents are locked before the first row is written. So a save that waits for a deletion has
///   nothing yet that the deletion could wait for, and what is saved belongs to a torrent.
/// - Each call is one try, with the limits of [`PgSaveLimits`]. A batch that is saved twice counts each of
///   its torrents as seen twice.
/// - The torrents are locked and the rows are written in the order of the info hashes. So two writers with
///   the same torrents wait for each other and don't deadlock.
/// - They get the time of PostgreSQL, where Go sends its own.
///
/// Go: `runPersistSources` in `internal/dhtcrawler/persist.go`.
#[derive(Clone, Debug)]
#[must_use = "the adapter must be installed as a DHT source batch writer"]
pub struct PgDhtSourceBatchWriter {
    saver: PgSaver,
}

impl PgDhtSourceBatchWriter {
    /// Wrap an already configured, application-owned pool.
    pub fn new(pool: PgPool) -> Self {
        Self {
            saver: PgSaver::new(pool),
        }
    }

    pub fn with_limits(self, limits: PgSaveLimits) -> Self {
        Self {
            saver: self.saver.with_limits(limits),
        }
    }
}

#[async_trait]
impl DhtBatchWriter<DhtSourceWrite> for PgDhtSourceBatchWriter {
    async fn write_batch(&self, sources: &[DhtSourceWrite]) -> Result<Vec<InfoHash>, SaveError> {
        if sources.is_empty() {
            return Ok(vec![]);
        }
        let scrape = Scrape::of(sources)?;
        let saved = self.saver.scrape(&scrape).await?.commit().await?;
        Ok(scrape.missing(&saved))
    }

    async fn can_save(&self) -> bool {
        self.saver.can_save().await
    }
}

/// Why a batch is not saved, or may not be.
#[derive(Debug, thiserror::Error)]
pub(crate) enum PgSaveError {
    #[error("begin: {0}")]
    Begin(#[source] BoundedError),
    #[error("the statements take longer than {0:?}")]
    TooLong(Duration),
    #[error("insert the rows {rows:?} of {table}: {source}")]
    Insert {
        table: &'static str,
        rows: Range<usize>,
        source: BoundedError,
    },
    #[error("ask whether a torrent is blocked: {0}")]
    Filter(#[from] BlockError),
    #[error("prepare the jobs: {0}")]
    InvalidJob(#[source] QueuePgError),
    #[error("make sure of the jobs: {0}")]
    Jobs(#[source] BoundedError),
    /// Without an answer nobody can tell a slow disk from a connection that is gone. So this has the time
    /// that the `COMMIT` had, which is less than that of the statements.
    #[error("commit within {within:?}: {source}")]
    Commit {
        within: Duration,
        source: CommitError,
    },
}

impl From<PgSaveError> for SaveError {
    /// Keeps where it has failed.
    fn from(error: PgSaveError) -> Self {
        let means: Means = match &error {
            // Without an answer from the filter nobody knows whether the torrents may be saved, also while
            // it is damaged. That is not their fault.
            PgSaveError::Begin(_) | PgSaveError::Filter(_) => Self::Busy,
            PgSaveError::TooLong(_) => Self::TooMuch,
            PgSaveError::InvalidJob(_) => Self::Rejected,
            PgSaveError::Insert { source, .. } | PgSaveError::Jobs(source) => {
                Self::of_statement(source)
            }
            PgSaveError::Commit { source, .. } => Self::of_commit(source),
        };
        means(Box::new(error))
    }
}

// Only this module owns an open transaction. A torrent batch needs its own jobs before the
// caller can commit it. The caller cannot supply a different list, even after a rollback.
mod transaction {
    use std::collections::BTreeSet;
    use std::time::Duration;

    use bitmagnet_blocking::{blocked_until_the_end, BlockError};
    use bitmagnet_db::place::{Filter, Jobs, Place, Sources, Torrents};
    use bitmagnet_db::{BoundedError, CanSave, Commit, CommitError, OpenTransaction, Write};
    use bitmagnet_model::InfoHash;
    use bitmagnet_queue::{ensure_jobs_statement, QueueJob};
    use sqlx::postgres::PgRow;
    use sqlx::PgPool;
    use tokio::time::{timeout_at, Instant};

    use super::{PgSaveError, PgSaveLimits};
    use crate::pg_insert::Insert;
    use crate::pg_source_batch_writer::Scrape;
    use crate::pg_torrent_batch_writer::Prepared;

    #[must_use]
    pub(super) enum Attempt<'a> {
        /// The transaction has rolled back. Prepare the survivors again.
        Blocked(BTreeSet<InfoHash>),
        NeedsJobs(NeedsJobs<'a>),
    }

    #[must_use]
    pub(super) struct NeedsJobs<'a> {
        write: Write<Filter>,
        jobs: &'a [QueueJob],
        work_until: Instant,
        limits: PgSaveLimits,
    }

    #[must_use]
    pub(super) struct Ready<At: Place, T> {
        write: Write<At, T>,
        within: Duration,
    }

    enum InsertStepError {
        Save(PgSaveError),
        TimedOut(BoundedError),
    }

    impl From<BoundedError> for InsertStepError {
        fn from(error: BoundedError) -> Self {
            Self::TimedOut(error)
        }
    }

    impl InsertStepError {
        fn into_save_error(self, table: &'static str) -> PgSaveError {
            match self {
                Self::Save(error) => error,
                Self::TimedOut(source) => PgSaveError::Insert {
                    table,
                    rows: 0..0,
                    source,
                },
            }
        }
    }

    enum FilterStepError {
        Blocked(BTreeSet<InfoHash>),
        Save(PgSaveError),
    }

    impl From<BoundedError> for FilterStepError {
        fn from(error: BoundedError) -> Self {
            Self::Save(PgSaveError::Filter(error.into()))
        }
    }

    impl From<BlockError> for FilterStepError {
        fn from(error: BlockError) -> Self {
            Self::Save(PgSaveError::Filter(error))
        }
    }

    async fn run_inserts(
        tx: &mut OpenTransaction<'_>,
        inserts: impl IntoIterator<Item = Insert>,
        work_until: Instant,
        work: Duration,
    ) -> Result<(), InsertStepError> {
        for mut insert in inserts {
            in_time(work_until, work).map_err(InsertStepError::Save)?;
            let query = insert.query.build().persistent(false);
            tx.execute(query).await.map_err(|source| {
                InsertStepError::Save(PgSaveError::Insert {
                    table: insert.table,
                    rows: insert.rows,
                    source,
                })
            })?;
        }
        Ok(())
    }

    /// Saves batches, each try in a transaction of its own.
    #[derive(Clone, Debug)]
    pub(super) struct PgSaver {
        pool: PgPool,
        limits: PgSaveLimits,
    }

    impl PgSaver {
        pub(super) fn new(pool: PgPool) -> Self {
            Self {
                pool,
                limits: PgSaveLimits::default(),
            }
        }

        pub(super) fn with_limits(self, limits: PgSaveLimits) -> Self {
            Self { limits, ..self }
        }

        /// Whether PostgreSQL can save anything at the moment.
        pub(super) async fn can_save(&self) -> bool {
            self.pool.can_save().await
        }

        /// The transaction, and until when its statements may take.
        ///
        /// Until the `COMMIT`, an error says that nothing is saved, whether PostgreSQL hears of it or not.
        async fn begin(&self) -> Result<(Write, Instant), PgSaveError> {
            let PgSaveLimits { work, lock, answer } = self.limits;
            // One `answer` is for the connection, and one for the last statement.
            let begun_until = Instant::now() + answer;
            let until = begun_until + work + answer;
            let begun = async {
                Write::begin(&self.pool, until)
                    .await?
                    .with_limits(work, lock)
                    .await
            };
            let begun = timeout_at(begun_until, begun).await;
            let write = begun
                .unwrap_or(Err(BoundedError::TimedOut))
                .map_err(PgSaveError::Begin)?;
            Ok((write, (Instant::now() + work).min(until - answer)))
        }

        /// Write every row, then check all the names while holding the locks.
        pub(super) async fn write<'a>(
            &self,
            batch: &'a Prepared<'_>,
        ) -> Result<Attempt<'a>, PgSaveError> {
            let names = batch.names();
            let jobs = batch.jobs();
            // PostgreSQL has a limit for each statement, and none for all of them.
            let (write, work_until) = self.begin().await?;
            let work = self.limits.work;
            let write = write
                .without_a_job(Torrents, async |mut tx, ()| {
                    run_inserts(&mut tx, batch.torrent_inserts(), work_until, work).await
                })
                .await
                .map_err(|error| error.into_save_error("torrents"))?;
            let write = write
                .without_a_job(Sources, async |mut tx, ()| {
                    run_inserts(&mut tx, batch.source_inserts(), work_until, work).await
                })
                .await
                .map_err(|error| error.into_save_error("torrents_torrent_sources"))?;
            in_time(work_until, work)?;
            // Ask after writing the torrents and sources and before touching jobs. See the lock
            // order in `lock_order.spock` and the deletion race in `blocked_while_saving.spock`.
            let checked = write
                .step(Filter, async move |tx, ()| {
                    let blocked = blocked_until_the_end(tx, &names).await?;
                    if blocked.is_empty() {
                        Ok(())
                    } else {
                        Err(FilterStepError::Blocked(blocked))
                    }
                })
                .await;
            let write = match checked {
                Ok(write) => write,
                Err(FilterStepError::Blocked(blocked)) => return Ok(Attempt::Blocked(blocked)),
                Err(FilterStepError::Save(error)) => return Err(error),
            };
            Ok(Attempt::NeedsJobs(NeedsJobs {
                write,
                jobs,
                work_until,
                limits: self.limits,
            }))
        }

        /// One scrape takes one statement and asks for no job.
        pub(super) async fn scrape(
            &self,
            scrape: &Scrape,
        ) -> Result<Ready<Sources, Vec<PgRow>>, PgSaveError> {
            let Insert {
                table,
                rows,
                mut query,
            } = scrape.insert();
            let (write, _) = self.begin().await?;
            let write = write
                .without_a_job(Sources, async move |mut tx, ()| {
                    tx.fetch_all(query.build().persistent(false)).await
                })
                .await
                .map_err(|source| PgSaveError::Insert {
                    table,
                    rows,
                    source,
                })?;
            Ok(Ready {
                write,
                within: self.limits.answer,
            })
        }
    }

    fn in_time(work_until: Instant, work: Duration) -> Result<(), PgSaveError> {
        match Instant::now() < work_until {
            true => Ok(()),
            false => Err(PgSaveError::TooLong(work)),
        }
    }

    impl NeedsJobs<'_> {
        pub(super) async fn enqueue(self) -> Result<Ready<Jobs, ()>, PgSaveError> {
            let Self {
                write,
                jobs,
                work_until,
                limits,
            } = self;
            in_time(work_until, limits.work)?;
            let jobs = ensure_jobs_statement(jobs).map_err(PgSaveError::InvalidJob)?;
            let write = write
                .step(Jobs, async move |mut tx, ()| tx.execute(jobs).await)
                .await
                .map_err(PgSaveError::Jobs)?;
            Ok(Ready {
                write,
                within: limits.answer,
            })
        }
    }

    impl<At: Place, T> Ready<At, T> {
        pub(super) async fn commit(self) -> Result<T, PgSaveError> {
            let Self { write, within } = self;
            match write.within(within).commit().await {
                Commit::Done(value) => Ok(value),
                Commit::RolledBack(error) => Err(PgSaveError::Commit {
                    within,
                    source: CommitError::RolledBack(error),
                }),
                Commit::Unknown(error) => Err(PgSaveError::Commit {
                    within,
                    source: CommitError::Unknown(error),
                }),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn io() -> BoundedError {
        sqlx::Error::Io(std::io::ErrorKind::ConnectionReset.into()).into()
    }

    fn insert(source: BoundedError) -> PgSaveError {
        PgSaveError::Insert {
            table: "torrents",
            rows: 100..200,
            source,
        }
    }

    #[test]
    fn each_error_gets_its_answer() {
        let commit = |source| PgSaveError::Commit {
            within: Duration::from_secs(30),
            source,
        };
        let unknown = |error| commit(CommitError::Unknown(error));
        let rolled_back = |error| commit(CommitError::RolledBack(error));
        for (error, expected) in [
            (PgSaveError::Begin(io()), "Busy"),
            (PgSaveError::Begin(BoundedError::NoConnection), "Busy"),
            (PgSaveError::Begin(BoundedError::TimedOut), "Busy"),
            (PgSaveError::Begin(sqlx::Error::PoolTimedOut.into()), "Busy"),
            (PgSaveError::TooLong(Duration::from_secs(1)), "TooMuch"),
            (insert(BoundedError::TooLong), "TooMuch"),
            (insert(BoundedError::TimedOut), "Failed"),
            (insert(io()), "Failed"),
            (PgSaveError::Jobs(io()), "Failed"),
            (PgSaveError::Filter(BoundedError::TimedOut.into()), "Busy"),
            (
                PgSaveError::InvalidJob(QueuePgError::InvalidProducerJob("status")),
                "Rejected",
            ),
            (rolled_back(io()), "Failed"),
            (unknown(io()), "Unknown"),
            (unknown(BoundedError::TimedOut), "Unknown"),
            (unknown(BoundedError::TooLong), "Unknown"),
        ] {
            let text = error.to_string();
            let answer = format!("{:?}", SaveError::from(error));
            assert!(
                answer.starts_with(&format!("{expected}(")),
                "{text}: {answer}"
            );
        }
    }

    /// The log has nothing else to tell a slow disk by.
    #[test]
    fn a_commit_without_an_answer_says_how_long_it_had() {
        let slow = PgSaveError::Commit {
            within: Duration::from_secs(30),
            source: CommitError::Unknown(BoundedError::TimedOut),
        };
        assert_eq!(
            SaveError::from(slow).to_string(),
            "unknown whether it is saved: commit within 30s: unknown whether PostgreSQL committed: \
             the time limit was reached, or the query was canceled"
        );
    }
}
