//! A session that PostgreSQL stops in the middle of a transaction.
//!
//! Triggers stop it, so it holds what it holds there, and the statement can be one of
//! a function in PostgreSQL. Its `application_name` says where it is, which others
//! see before it commits. It goes on once `test_gate` lets it pass its nth stop.

use std::time::{Duration, Instant};

use anyhow::{ensure, Context as _, Result};

use super::database::Database;

pub(super) const TIMEOUT: Duration = Duration::from_secs(30);

pub(super) struct Session {
    name: String,
    /// The stops that it was let past.
    passed: i32,
}

/// Where a session is.
pub(super) struct Place {
    /// It isn't allowed past this stop yet.
    pub(super) is_stopped: bool,
    /// Another transaction holds it up.
    pub(super) is_blocked: bool,
    /// What it does there.
    pub(super) what: String,
    /// The first digits of the fingerprint of the job that this is about.
    pub(super) fingerprint: String,
}

impl Session {
    /// For a connection with this `application_name`, which is still to come.
    pub(super) async fn new(database: &Database, name: String) -> Result<Self> {
        sqlx::query(
            "INSERT INTO test_gate VALUES ($1, 0) ON CONFLICT (caller) DO UPDATE SET passes = 0",
        )
        .bind(&name)
        .execute(&database.pool)
        .await?;
        Ok(Self { name, passed: 0 })
    }

    pub(super) fn name(&self) -> &str {
        &self.name
    }

    /// `None` as long as it has not come to a stop.
    pub(super) async fn place(&self, database: &Database) -> Result<Option<Place>> {
        let session: Option<(String, bool)> = sqlx::query_as(
            "SELECT application_name, cardinality(pg_blocking_pids(pid)) > 0 \
             FROM pg_stat_activity \
             WHERE datname = current_database() AND application_name LIKE $1 || ' #%'",
        )
        .bind(&self.name)
        .fetch_optional(&database.pool)
        .await?;
        let Some((place, is_blocked)) = session else {
            return Ok(None);
        };
        let mut place = place.rsplit(' ');
        let fingerprint = place.next().context("a fingerprint")?.to_owned();
        let what = place.next().context("what it does")?.to_owned();
        let nth: i32 = place
            .next()
            .and_then(|nth| nth.strip_prefix('#'))
            .context("the number of its stop")?
            .parse()?;
        Ok(Some(Place {
            is_stopped: nth > self.passed,
            is_blocked,
            what,
            fingerprint,
        }))
    }

    /// Lets it past one more stop.
    pub(super) async fn pass(&mut self, database: &Database) -> Result<()> {
        self.passed += 1;
        sqlx::query("UPDATE test_gate SET passes = $2 WHERE caller = $1")
            .bind(&self.name)
            .bind(self.passed)
            .execute(&database.pool)
            .await?;
        Ok(())
    }

    /// Breaks just the connection that is stopped, leaving the worker its other
    /// connection to take back the note of the failed claim.
    pub(super) async fn kill_stopped(&self, database: &Database) -> Result<()> {
        let stop = format!("{} #{} ", self.name, self.passed + 1);
        let killed: Option<bool> = sqlx::query_scalar(
            "SELECT pg_terminate_backend((SELECT pid FROM pg_stat_activity \
             WHERE datname = current_database() AND starts_with(application_name, $1)), 10000)",
        )
        .bind(&stop)
        .fetch_one(&database.pool)
        .await?;
        ensure!(killed == Some(true), "no connection ended at {stop}");
        Ok(())
    }

    /// Breaks its connection, wherever it is, and waits until that is over.
    pub(super) async fn kill(&self, database: &Database) -> Result<()> {
        let deadline = Instant::now() + TIMEOUT;
        loop {
            let left: Vec<bool> = sqlx::query_scalar(
                "SELECT pg_terminate_backend(pid) FROM pg_stat_activity \
                 WHERE datname = current_database() \
                 AND split_part(application_name, ' #', 1) = $1",
            )
            .bind(&self.name)
            .fetch_all(&database.pool)
            .await?;
            if left.is_empty() {
                return Ok(());
            }
            ensure!(Instant::now() < deadline, "{} does not end", self.name);
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }
}
