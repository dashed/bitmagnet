//! What a stage asks the database before it can go on.
//!
//! Without an answer it can decide nothing: a hash that it drops may be a new torrent, and one that it
//! lets through may be blocked. So [`Questions::ask`] asks the same again, for as long as it takes, as a
//! save does that finds the database busy (`batch_write.rs`). Meanwhile the stage's queue fills up, the
//! stages before it wait, and [`QuestionCounts::no_answer_since`] says why.
//!
//! An answer that can't be used is something else: it would be the same the next time.

use std::error::Error;
use std::future::Future;
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use bitmagnet_db::{BoundedError, Pauses, SaveError};
use tokio::time::Instant;

/// How long the database has for an answer. The hashes of a batch are spread over all of an index, so
/// the first answers after a start can take a while. After that the connection counts as broken.
pub(crate) const ANSWER_WITHIN: Duration = Duration::from_secs(60);

type Source = Box<dyn Error + Send + Sync>;

/// Why a question to the database has no answer that helps.
#[derive(Debug, thiserror::Error)]
pub enum DhtLookupError {
    /// That says nothing about the question. The same one can have an answer later.
    #[error("the database gives no answer: {source}")]
    NoAnswer { source: Source },
    /// It would be the same the next time.
    #[error("the answer can't be used: {source}")]
    Unusable { source: Source },
}

impl DhtLookupError {
    pub(crate) fn no_answer(source: impl Into<Source>) -> Self {
        Self::NoAnswer {
            source: source.into(),
        }
    }

    pub(crate) fn unusable(source: impl Into<Source>) -> Self {
        Self::Unusable {
            source: source.into(),
        }
    }
}

impl From<BoundedError> for DhtLookupError {
    fn from(error: BoundedError) -> Self {
        match SaveError::from(error) {
            // PostgreSQL refuses a value of the statement, and would do it again.
            SaveError::Rejected(source) => Self::unusable(source),
            error => Self::no_answer(error.into_source()),
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct QuestionCounts {
    /// Questions that got no answer, each time.
    pub(crate) asked_again: u64,
    /// Since when one waits for its answer. `None` if none does, or if it is the first time.
    pub(crate) no_answer_since: Option<Instant>,
}

/// The questions of one stage.
#[derive(Default)]
pub(crate) struct Questions(Mutex<QuestionCounts>);

impl Questions {
    /// Asks until there is an answer. The error is one that can't be used.
    pub(crate) async fn ask<T, F>(
        &self,
        first_pause: Duration,
        question: impl Fn() -> F + Send + Sync,
    ) -> Result<T, Source>
    where
        F: Future<Output = Result<T, DhtLookupError>> + Send,
    {
        let mut pauses = Pauses::new(first_pause);
        loop {
            let answer = match question().await {
                Ok(answer) => Ok(answer),
                Err(DhtLookupError::Unusable { source }) => Err(source),
                Err(error @ DhtLookupError::NoAnswer { .. }) => {
                    tracing::warn!(
                        error = &error as &(dyn Error + 'static),
                        "a question of the crawler"
                    );
                    {
                        let mut counts = self.lock();
                        counts.asked_again += 1;
                        counts.no_answer_since.get_or_insert_with(Instant::now);
                    }
                    pauses.wait().await;
                    continue;
                }
            };
            self.lock().no_answer_since = None;
            return answer;
        }
    }

    pub(crate) fn counts(&self) -> QuestionCounts {
        *self.lock()
    }

    fn lock(&self) -> MutexGuard<'_, QuestionCounts> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

#[cfg(test)]
mod tests {
    use bitmagnet_db::PgPool;
    use bitmagnet_dht::InfoHash;
    use sqlx::postgres::{PgConnectOptions, PgPoolOptions, PgSslMode};
    use tokio::net::TcpListener;

    use crate::{
        CachedBlockedTorrents, DhtInfoHashBlockFilter as _, DhtTorrentTriageLookup as _,
        DhtTorrentV2Lookup as _, PgBlockedTorrents, PgDhtTorrentTriageLookup, PgDhtTorrentV2Lookup,
    };

    use super::*;

    /// A database that takes every connection, and never says a word.
    async fn silent_database() -> PgPool {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("listen");
        let address = listener.local_addr().expect("its address");
        tokio::spawn(async move {
            let mut open = Vec::new();
            loop {
                open.push(listener.accept().await.expect("a connection"));
            }
        });
        let options = PgConnectOptions::new_without_pgpass()
            .host(&address.ip().to_string())
            .port(address.port())
            .ssl_mode(PgSslMode::Disable);
        PgPoolOptions::new()
            .acquire_timeout(Duration::from_secs(30))
            .connect_lazy_with(options)
    }

    #[tokio::test(start_paused = true)]
    async fn every_question_gives_up_on_a_database_that_never_answers() {
        let pool = silent_database().await;
        let within = Duration::from_millis(20);
        let filter = PgBlockedTorrents::new(pool.clone()).with_answer_within(within);
        let cached = CachedBlockedTorrents::new(
            PgBlockedTorrents::new(pool.clone()).with_answer_within(within),
        );
        let triage = PgDhtTorrentTriageLookup::new(pool.clone()).with_answer_within(within);
        let v2 = PgDhtTorrentV2Lookup::new(pool).with_answer_within(within);
        let hashes = [InfoHash::from([1; 20])];

        let answers = async {
            [
                filter.filter(&hashes).await.map(drop),
                cached.filter(&hashes).await.map(drop),
                triage.lookup(&hashes).await.map(drop),
                triage.saved_under_other_hash(&hashes).await.map(drop),
                v2.lookup_existing_v2(&[[1; 32]]).await.map(drop),
            ]
        };
        // All five deadlines must beat this timer, which must beat the pool's own timeout.
        // Otherwise the pool could give up for us and hide a missing deadline.
        let answers = tokio::time::timeout(Duration::from_secs(5), answers);
        for answer in answers.await.expect("each gives up") {
            assert!(
                matches!(answer, Err(DhtLookupError::NoAnswer { .. })),
                "{answer:?}"
            );
        }
    }

    #[test]
    fn only_a_refused_value_would_be_refused_again() {
        let gone = sqlx::Error::Io(std::io::ErrorKind::ConnectionReset.into());
        for error in [
            BoundedError::NoConnection,
            BoundedError::TimedOut,
            BoundedError::TooLong,
            BoundedError::Database(gone),
            BoundedError::Database(sqlx::Error::PoolClosed),
        ] {
            let error = DhtLookupError::from(error);
            assert!(matches!(error, DhtLookupError::NoAnswer { .. }), "{error}");
        }
    }
}
