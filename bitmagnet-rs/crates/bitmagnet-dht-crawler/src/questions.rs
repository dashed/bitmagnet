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

use bitmagnet_common::backoff::doubled;
use bitmagnet_db::BoundedError;
use tokio::time::Instant;

use crate::pg_save::is_refused;

/// How long the database has for an answer. The hashes of a batch are spread over all of an index, so
/// the first answers after a start can take a while. After that the connection counts as broken.
pub(crate) const ANSWER_WITHIN: Duration = Duration::from_secs(60);
/// So many times the first pause is the longest.
const LONGEST_PAUSE: u64 = 30;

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
        if is_refused(&error) {
            Self::unusable(error)
        } else {
            Self::no_answer(error)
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

/// The pauses after failures in a row, each twice as long as the one before it, up to a limit.
pub(crate) struct Pauses {
    first: u64,
    failures: u32,
}

impl Pauses {
    pub(crate) fn new(first: Duration) -> Self {
        Self {
            first: u64::try_from(first.as_millis()).unwrap_or(u64::MAX),
            failures: 0,
        }
    }

    pub(crate) async fn wait(&mut self) {
        self.failures = self.failures.saturating_add(1);
        let longest = self.first.saturating_mul(LONGEST_PAUSE);
        let pause = Duration::from_millis(doubled(self.first, self.failures, longest));
        if !pause.is_zero() {
            #[expect(clippy::disallowed_methods, reason = "the shared wait after a failure")]
            tokio::time::sleep(pause).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use bitmagnet_db::PgPool;
    use bitmagnet_dht::Id20;
    use sqlx::postgres::{PgConnectOptions, PgPoolOptions, PgSslMode};
    use tokio::net::TcpListener;

    use crate::{
        DhtInfoHashBlockFilter as _, DhtTorrentTriageLookup as _, DhtTorrentV2Lookup as _,
        PgBlockedTorrents, PgDhtTorrentTriageLookup, PgDhtTorrentV2Lookup,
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
        PgPoolOptions::new().connect_lazy_with(options)
    }

    #[tokio::test]
    async fn every_question_gives_up_on_a_database_that_never_answers() {
        let pool = silent_database().await;
        let within = Duration::from_millis(20);
        let filter = PgBlockedTorrents::new(pool.clone()).with_answer_within(within);
        let triage = PgDhtTorrentTriageLookup::new(pool.clone()).with_answer_within(within);
        let v2 = PgDhtTorrentV2Lookup::new(pool).with_answer_within(within);
        let hashes = [Id20::from([1; 20])];

        let answers = async {
            [
                filter.filter(&hashes).await.map(drop),
                triage.lookup(&hashes).await.map(drop),
                triage.saved_under_other_hash(&hashes).await.map(drop),
                v2.lookup_existing_v2(&[[1; 32]]).await.map(drop),
            ]
        };
        let answers = tokio::time::timeout(Duration::from_secs(60), answers);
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
            BoundedError::TimedOut,
            BoundedError::TooLong,
            BoundedError::Database(gone),
            BoundedError::Database(sqlx::Error::PoolClosed),
        ] {
            let error = DhtLookupError::from(error);
            assert!(matches!(error, DhtLookupError::NoAnswer { .. }), "{error}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn the_pauses_double_up_to_thirty_times_the_first() {
        let mut pauses = Pauses::new(Duration::from_secs(1));
        for seconds in [1, 2, 4, 8, 16, 30, 30] {
            let before = Instant::now();
            pauses.wait().await;
            assert_eq!(before.elapsed(), Duration::from_secs(seconds));
        }
    }
}
