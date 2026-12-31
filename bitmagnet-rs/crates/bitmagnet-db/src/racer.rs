//! Reads with two statements for one question, where nobody can say beforehand which is faster.

use std::future::Future;
use std::num::NonZeroU32;
use std::pin::{pin, Pin};
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use sqlx::postgres::{PgArguments, PgPoolOptions, PgRow};
use sqlx::query::Query;
use sqlx::{PgPool, Postgres, Row as _};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::time::{sleep, timeout, timeout_at, Instant};
use tracing::warn;

use crate::{BoundedError, Reader, Snapshot};

/// PostgreSQL ignores a request to cancel that comes between the steps of a statement. So it is asked
/// again after this time, and not more often than [`CANCELS`].
const CANCELED_WITHIN: Duration = Duration::from_millis(50);
const CANCELS: usize = 20;

type Rows = Result<(Vec<PgRow>, Snapshot), BoundedError>;

/// A statement, and what PostgreSQL's planner may not use for it, such as `enable_seqscan`.
pub struct Statement<'q> {
    pub query: Query<'q, Postgres, PgArguments>,
    pub without: &'static [&'static str],
}

/// What became of the second statement of a read whose first one took long.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Second {
    Won,
    Lost,
    /// The first one was done before there was a connection for it.
    NotStarted,
    /// Neither statement had an answer, or nobody waits for one any more.
    NoAnswer,
}

/// How often a second statement had which end, for a metric.
#[derive(Debug, Default)]
pub struct SecondEnds([AtomicU64; 4]);

impl SecondEnds {
    #[must_use]
    pub const fn new() -> Self {
        Self([const { AtomicU64::new(0) }; 4])
    }

    pub fn count(&self, end: Second) {
        self.0[end as usize].fetch_add(1, Relaxed);
    }

    /// Each end by its name, which is the value of the metric's only label.
    #[must_use]
    pub fn each(&self) -> [([&'static str; 1], u64); 4] {
        [
            ("won", Second::Won),
            ("lost", Second::Lost),
            ("not_started", Second::NotStarted),
            ("no_answer", Second::NoAnswer),
        ]
        .map(|(name, end)| ([name], self.0[end as usize].load(Relaxed)))
    }
}

/// A pool for reads that may need a second statement.
///
/// The second one starts if the first one takes long. The first answer counts, and the other
/// statement is ended in PostgreSQL before anybody gets it. An error of one is no answer as long as
/// the other one may still have one.
///
/// One connection is kept for second statements, and all of them share it. So no read ever waits for a
/// connection because of the second statement of another one. And however many reads take long at once,
/// one of them has its second statement.
#[derive(Debug)]
pub struct Racer {
    pool: PgPool,
    second_after: Duration,
    report: fn(Second),
    /// One place for each read.
    reads: Arc<Semaphore>,
    /// The place of the second statement.
    second: Semaphore,
}

impl Racer {
    /// Of the connections of `pool`, one is kept for second statements, and all others are for reads. If
    /// there is only one, no read has a second statement. `pool` must not be used for anything else that
    /// takes long. `report` hears of each read whose first statement took longer than `second_after`.
    #[must_use]
    pub fn new(pool: PgPool, second_after: Duration, report: fn(Second)) -> Self {
        let connections = pool.options().get_max_connections() as usize;
        let (reads, kept) = split_connections(connections);
        if kept == 0 {
            warn!("a pool of one connection has none for a second statement, so no read has one");
        }
        Self {
            pool,
            second_after,
            report,
            reads: Arc::new(Semaphore::new(reads)),
            second: Semaphore::new(kept),
        }
    }

    /// The same with `connections` of its own to the database of `pool`. They are opened on first use.
    #[must_use]
    pub fn beside(
        pool: &PgPool,
        connections: NonZeroU32,
        second_after: Duration,
        report: fn(Second),
    ) -> Self {
        let own = PgPoolOptions::new()
            .max_connections(connections.get())
            .connect_lazy_with(pool.connect_options().as_ref().clone());
        Self::new(own, second_after, report)
    }

    /// As [`Reader::snapshot`], for a read with one statement.
    ///
    /// # Errors
    ///
    /// As [`Reader::fetch_all`].
    pub async fn snapshot(&self, until: Instant) -> Result<Snapshot, BoundedError> {
        let place = self.place(until).await?;
        let snapshot = Reader::until(&self.pool, until).snapshot().await?;
        Ok(snapshot.in_place(place))
    }

    /// The rows of the statement that answers first, and the snapshot that it saw. Both statements have
    /// to find the same rows, and both have to be done at `until`.
    ///
    /// # Errors
    ///
    /// As [`Reader::fetch_all`]. If both statements fail, it is the error of `first`.
    pub async fn fetch_all(
        &self,
        until: Instant,
        first: Statement<'_>,
        second: Statement<'_>,
    ) -> Rows {
        let place = self.place(until).await?;
        let (first_backend, snapshot) = self.begin(until, first.without).await?;
        let mut first = pin!(snapshot.fetch_all(first.query));
        #[expect(
            clippy::disallowed_methods,
            reason = "how long the first is alone, and not a time limit"
        )]
        let alone = sleep(self.second_after);
        tokio::select! {
            biased;
            answer = &mut first => {
                let (rows, snapshot) = answer?;
                return Ok((rows, snapshot.in_place(place)));
            }
            () = alone => {}
        }

        let mut report = Report(self.report, Second::NoAnswer);
        let second_backend = OnceLock::new();
        let mut second = pin!(async {
            // Given out, as its connection is in use until the first statement is over.
            let kept = timeout_at(until, self.second.acquire()).await;
            let Ok(Ok(kept)) = kept else {
                return (None, Err(BoundedError::NoConnection));
            };
            let answer = async {
                let (backend, snapshot) = self.begin(until, second.without).await?;
                let _ = second_backend.set(backend);
                snapshot.fetch_all(second.query).await
            };
            (Some(kept), answer.await)
        });
        let (rows, snapshot) = tokio::select! {
            biased;
            answer = &mut first => match answer {
                Ok((rows, snapshot)) => {
                    let Some(backend) = second_backend.get() else {
                        report.1 = Second::NotStarted;
                        return Ok((rows, snapshot.in_place(place)));
                    };
                    let over = pin!(async {
                        let (_kept, late) = second.await;
                        give_back(late).await;
                    });
                    let snapshot = end(*backend, over, snapshot).await?;
                    report.1 = Second::Lost;
                    (rows, snapshot)
                }
                Err(error) => {
                    let (_kept, answer) = second.await;
                    // The caller hears of the first error, and nobody of this one.
                    let (outcome, second_end) =
                        resolve_after_first_error(error, answer.inspect_err(warn_of));
                    report.1 = second_end;
                    outcome?
                }
            },
            (kept, answer) = &mut second => match answer {
                Ok((rows, snapshot)) => {
                    let over = pin!(async { give_back(first.await).await });
                    let snapshot = end(first_backend, over, snapshot).await?;
                    drop(kept);
                    report.1 = Second::Won;
                    (rows, snapshot)
                }
                Err(error) => {
                    warn_of(&error);
                    // Somebody else may need it now.
                    drop(kept);
                    let answer = first.await?;
                    report.1 = Second::Lost;
                    answer
                }
            },
        };
        Ok((rows, snapshot.in_place(place)))
    }

    async fn place(&self, until: Instant) -> Result<OwnedSemaphorePermit, BoundedError> {
        let place = timeout_at(until, Arc::clone(&self.reads).acquire_owned()).await;
        Ok(place
            .map_err(|_| BoundedError::NoConnection)?
            .expect("never closed"))
    }

    /// A snapshot, and the process that serves it.
    async fn begin(
        &self,
        until: Instant,
        without: &[&str],
    ) -> Result<(i32, Snapshot), BoundedError> {
        let snapshot = Reader::until(&self.pool, until).snapshot().await?;
        let query = sqlx::query(
            "SELECT pg_backend_pid(), \
             (SELECT count(set_config(name, 'off', true)) FROM unnest($1::text[]) AS name)",
        );
        let (rows, snapshot) = snapshot.fetch_all(query.bind(without)).await?;
        let row = rows
            .first()
            .ok_or(BoundedError::Database(sqlx::Error::RowNotFound))?;
        Ok((row.try_get(0)?, snapshot))
    }
}

/// Ends the statement that `backend` runs, and waits until the loser is `over`: until its connection is
/// back in the pool. If that takes too long, or PostgreSQL refuses, the caller drops `over`, which closes
/// the connection. The answer is there already, so nothing about the loser may take it away.
async fn end(
    backend: i32,
    mut over: Pin<&mut impl Future<Output = ()>>,
    mut winner: Snapshot,
) -> Result<Snapshot, BoundedError> {
    for _ in 0..CANCELS {
        // The loser gets no turn before the answer to this. So the request can't hit the next statement
        // of its connection, which is maybe somebody else's.
        let cancel = sqlx::query("SELECT pg_cancel_backend($1)").bind(backend);
        let (answer, still) = winner.attempt(cancel).await?;
        winner = still;
        if let Err(error) = answer {
            warn!(%error, "a statement could not be canceled, so its connection is closed");
            return Ok(winner);
        }
        if timeout(CANCELED_WITHIN, &mut over).await.is_ok() {
            return Ok(winner);
        }
    }
    warn!("a statement did not end when it was canceled, so its connection is closed");
    Ok(winner)
}

/// An error has given the connection back already, or closed it.
async fn give_back(late: Rows) {
    if let Ok((_, snapshot)) = late {
        let _ = snapshot.end().await;
    }
}

fn warn_of(error: &BoundedError) {
    if let BoundedError::Database(error) = error {
        warn!(%error, "the second statement of a read failed");
    }
}

/// Told when the read is over, however it ends.
struct Report(fn(Second), Second);

impl Drop for Report {
    fn drop(&mut self) {
        (self.0)(self.1);
    }
}

/// Splits a pool's connections into places for primary reads and places kept for second statements.
fn split_connections(connections: usize) -> (usize, usize) {
    let kept = usize::from(connections > 1);
    (connections - kept, kept)
}

/// Resolves the race after the first statement fails: if the second succeeds it wins; if both fail,
/// the first error is returned and the second counts as having no answer.
fn resolve_after_first_error<T, E>(first_error: E, second: Result<T, E>) -> (Result<T, E>, Second) {
    match second {
        Ok(answer) => (Ok(answer), Second::Won),
        Err(_) => (Err(first_error), Second::NoAnswer),
    }
}

#[cfg(kani)]
mod proofs {
    use super::*;

    #[kani::proof]
    fn connection_split_keeps_one_for_second_statements_whenever_possible() {
        let connections: usize = kani::any();
        let (reads, second) = split_connections(connections);

        assert!(
            reads.checked_add(second) == Some(connections),
            "every connection is assigned to either primary reads or second statements"
        );
        if connections > 1 {
            assert!(
                second == 1 && reads == connections - 1 && reads >= 1,
                "a multi-connection pool keeps one for second statements and the rest for reads"
            );
        } else {
            assert!(
                second == 0 && reads == connections,
                "a single-connection or empty pool keeps no connection for second statements"
            );
        }

        kani::cover!(connections == 0, "empty pool");
        kani::cover!(connections == 1, "single connection pool");
        kani::cover!(connections == 2, "two connection pool");
        kani::cover!(connections == usize::MAX, "maximum connections");
    }

    #[kani::proof]
    fn first_error_returns_second_answer_or_keeps_first_error() {
        let first_error: u8 = kani::any();
        let second_ok: bool = kani::any();
        let second_value: u8 = kani::any();
        let second_error: u8 = kani::any();
        let second = if second_ok {
            Ok(second_value)
        } else {
            Err(second_error)
        };

        let (outcome, reported) = resolve_after_first_error(first_error, second);

        if second_ok {
            assert!(
                outcome == Ok(second_value) && reported == Second::Won,
                "a successful second statement wins after a first error"
            );
        } else {
            assert!(
                outcome == Err(first_error) && reported == Second::NoAnswer,
                "when both fail the first error is returned and reported as no answer"
            );
        }

        kani::cover!(second_ok, "second wins after first fails");
        kani::cover!(
            !second_ok && first_error != second_error,
            "both fail keeping first error"
        );
    }

    #[kani::proof]
    fn each_second_outcome_increments_only_its_own_counter() {
        let kind: u8 = kani::any_where(|&kind| kind < 4);
        let end = match kind {
            0 => Second::Won,
            1 => Second::Lost,
            2 => Second::NotStarted,
            _ => Second::NoAnswer,
        };
        let counts = SecondEnds::new();
        counts.count(end);
        let each = counts.each();

        assert!(
            each[0].0 == ["won"] && each[0].1 == u64::from(end == Second::Won),
            "won counter matches"
        );
        assert!(
            each[1].0 == ["lost"] && each[1].1 == u64::from(end == Second::Lost),
            "lost counter matches"
        );
        assert!(
            each[2].0 == ["not_started"] && each[2].1 == u64::from(end == Second::NotStarted),
            "not_started counter matches"
        );
        assert!(
            each[3].0 == ["no_answer"] && each[3].1 == u64::from(end == Second::NoAnswer),
            "no_answer counter matches"
        );

        kani::cover!(end == Second::Won, "won");
        kani::cover!(end == Second::Lost, "lost");
        kani::cover!(end == Second::NotStarted, "not_started");
        kani::cover!(end == Second::NoAnswer, "no_answer");
    }
}
