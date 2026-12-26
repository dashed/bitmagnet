//! What a read with a time limit leaves behind in PostgreSQL. Needs a real server:
//!
//! ```sh
//! BITMAGNET_POSTGRES_DSN=postgres://... cargo test -p bitmagnet-db --test reader_pg -- --ignored
//! ```

use std::time::{Duration, Instant as Real};

use bitmagnet_db::{BoundedError, Reader};
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use sqlx::{Connection, PgConnection, PgPool, Row};
use tokio::time::Instant;

/// A query that keeps a CPU busy, and one that waits for a lock. PostgreSQL ends them differently.
const BUSY: &str = "SELECT count(*) FROM generate_series(1::bigint, 1000000000000) /* NAME */";
const LOCKED: &str = "SELECT pg_advisory_xact_lock(3519) /* NAME */";

/// How long PostgreSQL may take to notice, on a busy machine.
const SOON: Duration = Duration::from_secs(10);

struct Server {
    /// One connection, so that a read that keeps it stops the next one.
    pool: PgPool,
    admin: PgConnection,
}

impl Server {
    async fn start() -> Self {
        let options: PgConnectOptions = std::env::var("BITMAGNET_POSTGRES_DSN")
            .expect("set BITMAGNET_POSTGRES_DSN")
            .parse()
            .expect("a DSN");
        let pool = PgPoolOptions::new()
            .max_connections(1)
            .connect_with(options.clone())
            .await
            .expect("connect");
        let mut admin = PgConnection::connect_with(&options).await.expect("connect");
        sqlx::query("SELECT pg_advisory_lock(3519)")
            .execute(&mut admin)
            .await
            .expect("take the lock");
        Self { pool, admin }
    }

    async fn running(&mut self, query: &str) -> i64 {
        sqlx::query_scalar(
            "SELECT count(*) FROM pg_stat_activity WHERE state = 'active' AND query = $1",
        )
        .bind(query)
        .fetch_one(&mut self.admin)
        .await
        .expect("pg_stat_activity")
    }

    async fn wait_until_running(&mut self, query: &str, running: bool) -> Duration {
        let since = Real::now();
        while (self.running(query).await > 0) != running {
            assert!(since.elapsed() < SOON, "running is not {running}: {query}");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        since.elapsed()
    }

    /// The process of the pool's connection, and the settings that a read could leave behind.
    async fn connection(&self) -> (i32, String, String) {
        let row = sqlx::query(
            "SELECT pg_backend_pid(), current_setting('statement_timeout'), \
             current_setting('client_connection_check_interval')",
        )
        .fetch_one(&self.pool)
        .await
        .expect("the pool answers");
        (row.get(0), row.get(1), row.get(2))
    }
}

fn named(query: &str, name: &str) -> String {
    query.replace("NAME", name)
}

async fn read(pool: PgPool, limit: Duration, query: String) -> Result<usize, BoundedError> {
    Reader::until(&pool, Instant::now() + limit)
        .fetch_all(sqlx::query(sqlx::AssertSqlSafe(query)))
        .await
        .map(|rows| rows.len())
}

#[tokio::test]
#[ignore = "requires a live PostgreSQL (set BITMAGNET_POSTGRES_DSN)"]
async fn after_the_limit_the_query_is_gone() {
    let mut server = Server::start().await;
    for query in [named(BUSY, "limit"), named(LOCKED, "limit")] {
        let since = Real::now();
        let limit = Duration::from_millis(400);
        let answer = tokio::spawn(read(server.pool.clone(), limit, query.clone()));
        server.wait_until_running(&query, true).await;
        assert!(matches!(answer.await.unwrap(), Err(BoundedError::TimedOut)));
        assert!(since.elapsed() >= limit);
        server.wait_until_running(&query, false).await;
    }
}

/// The client's clock stands still, so only PostgreSQL can end the query.
#[tokio::test]
#[ignore = "requires a live PostgreSQL (set BITMAGNET_POSTGRES_DSN)"]
async fn postgresql_keeps_the_limit_by_itself() {
    let mut server = Server::start().await;
    let before = server.connection().await;
    tokio::time::pause();
    let (_running, stopped) = std::sync::mpsc::channel::<()>();
    // Tokio moves a paused clock when it has nothing to do. A blocking task is something to do.
    tokio::task::spawn_blocking(move || stopped.recv());

    for query in [named(BUSY, "frozen"), named(LOCKED, "frozen")] {
        let limit = Duration::from_millis(400);
        let answer = tokio::spawn(read(server.pool.clone(), limit, query.clone()));
        let since = Real::now();
        while !answer.is_finished() {
            assert!(since.elapsed() < SOON, "still running: {query}");
            tokio::task::yield_now().await;
        }
        let answer = answer.await.unwrap();
        assert!(matches!(answer, Err(BoundedError::TimedOut)), "{answer:?}");
        assert_eq!(server.running(&query).await, 0);
        assert_eq!(server.connection().await, before, "the same connection");
    }
}

#[tokio::test]
#[ignore = "requires a live PostgreSQL (set BITMAGNET_POSTGRES_DSN)"]
async fn after_the_caller_left_the_query_is_gone() {
    let mut server = Server::start().await;
    for query in [named(BUSY, "left"), named(LOCKED, "left")] {
        let limit = Duration::from_secs(3_600);
        let answer = tokio::spawn(read(server.pool.clone(), limit, query.clone()));
        server.wait_until_running(&query, true).await;
        answer.abort();
        // The pool has room again at once, not when PostgreSQL is done.
        assert!(answer.await.unwrap_err().is_cancelled());
        let next = read(server.pool.clone(), SOON, "SELECT 1".to_owned()).await;
        assert_eq!(next.unwrap(), 1);
        server.wait_until_running(&query, false).await;
    }
}

#[tokio::test]
#[ignore = "requires a live PostgreSQL (set BITMAGNET_POSTGRES_DSN)"]
async fn a_read_leaves_no_settings_and_no_transaction() {
    let mut server = Server::start().await;
    let before = server.connection().await;
    let read = |query: &str| read(server.pool.clone(), SOON, query.to_owned());

    let inside = Reader::until(&server.pool, Instant::now() + SOON)
        .fetch_one(sqlx::query("SHOW statement_timeout"))
        .await
        .expect("a read")
        .get::<String, _>(0);
    assert_ne!(inside, before.1);
    assert_eq!(read("SELECT generate_series(1, 3)").await.unwrap(), 3);
    assert_eq!(server.connection().await, before);

    // An error of the query is not an error of the connection.
    let failed = read("SELECT 1 / 0").await;
    assert!(
        matches!(failed, Err(BoundedError::Database(_))),
        "{failed:?}"
    );
    assert_eq!(server.connection().await, before);

    let state: String = sqlx::query_scalar("SELECT state FROM pg_stat_activity WHERE pid = $1")
        .bind(before.0)
        .fetch_one(&mut server.admin)
        .await
        .expect("pg_stat_activity");
    assert_eq!(state, "idle");
}

/// How many rows `query` has twice in one snapshot, with a change by somebody else between.
async fn twice(
    server: &mut Server,
    limit: Duration,
    query: &str,
    between: &str,
) -> Result<(usize, usize), BoundedError> {
    let query = || sqlx::query(sqlx::AssertSqlSafe(query.to_owned()));
    let snapshot = Reader::until(&server.pool, Instant::now() + limit)
        .snapshot()
        .await?;
    let (first, snapshot) = snapshot.fetch_all(query()).await?;
    sqlx::raw_sql(sqlx::AssertSqlSafe(between.to_owned()))
        .execute(&mut server.admin)
        .await
        .expect("a change by somebody else");
    let (second, snapshot) = snapshot.fetch_all(query()).await?;
    snapshot.end().await?;
    Ok((first.len(), second.len()))
}

#[tokio::test]
#[ignore = "requires a live PostgreSQL (set BITMAGNET_POSTGRES_DSN)"]
async fn a_snapshot_sees_one_moment() {
    let mut server = Server::start().await;
    let before = server.connection().await;
    let admin = |sql: &'static str| sqlx::raw_sql(sql);
    admin(
        "DROP TABLE IF EXISTS reader_snapshot;
         CREATE TABLE reader_snapshot AS SELECT generate_series(1, 3) AS number",
    )
    .execute(&mut server.admin)
    .await
    .expect("a table");

    let query = "SELECT number FROM reader_snapshot";
    let change = "DELETE FROM reader_snapshot WHERE number = 2";
    let seen = twice(&mut server, SOON, query, change).await;
    assert_eq!(seen.expect("a snapshot"), (3, 3));
    assert_eq!(
        read(server.pool.clone(), SOON, query.into()).await.unwrap(),
        2
    );
    assert_eq!(server.connection().await, before);

    let write = twice(&mut server, SOON, change, "SELECT 1").await;
    assert!(matches!(write, Err(BoundedError::Database(_))), "{write:?}");
    assert_eq!(
        read(server.pool.clone(), SOON, query.into()).await.unwrap(),
        2
    );

    admin("DROP TABLE reader_snapshot")
        .execute(&mut server.admin)
        .await
        .expect("drop the table");
}

/// Neither with a statement that writes, nor in a function that a query calls.
#[tokio::test]
#[ignore = "requires a live PostgreSQL (set BITMAGNET_POSTGRES_DSN)"]
async fn a_read_cannot_write() {
    let mut server = Server::start().await;
    let before = server.connection().await;
    sqlx::raw_sql(
        "DROP TABLE IF EXISTS reader_writes;
         CREATE TABLE reader_writes AS SELECT 1 AS number;
         CREATE OR REPLACE FUNCTION pg_temp.reader_adds() RETURNS integer LANGUAGE sql
         AS 'INSERT INTO reader_writes VALUES (2) RETURNING number'",
    )
    .execute(&server.pool)
    .await
    .expect("a table and a function");

    for write in [
        "INSERT INTO reader_writes VALUES (2) RETURNING number",
        "DELETE FROM reader_writes RETURNING number",
        "SELECT pg_temp.reader_adds()",
        "SELECT number FROM reader_writes FOR UPDATE",
    ] {
        let written = read(server.pool.clone(), SOON, write.to_owned()).await;
        let Err(BoundedError::Database(error)) = &written else {
            panic!("{write}: {written:?}")
        };
        let code = error.as_database_error().and_then(|error| error.code());
        assert_eq!(code.as_deref(), Some("25006"), "{write}: {error}");
        // From another connection.
        let numbers: Vec<i32> = sqlx::query_scalar("SELECT number FROM reader_writes")
            .fetch_all(&mut server.admin)
            .await
            .expect("the table");
        assert_eq!(numbers, [1], "{write}");
    }

    assert_eq!(server.connection().await, before, "it can write again");
    sqlx::raw_sql("DROP TABLE reader_writes")
        .execute(&server.pool)
        .await
        .expect("drop the table");
}

/// PostgreSQL ends the session between the query and the `COMMIT`.
#[tokio::test]
#[ignore = "requires a live PostgreSQL (set BITMAGNET_POSTGRES_DSN)"]
async fn a_commit_that_fails_is_an_error() {
    let server = Server::start().await;
    let snapshot = Reader::until(&server.pool, Instant::now() + SOON)
        .snapshot()
        .await
        .expect("a snapshot");
    let end_soon = "SELECT set_config('idle_in_transaction_session_timeout', '1', true)";
    let (rows, snapshot) = snapshot
        .fetch_all(sqlx::query(end_soon))
        .await
        .expect("the query itself works");
    assert_eq!(rows.len(), 1);
    tokio::time::sleep(Duration::from_millis(500)).await;

    let ended = snapshot.end().await;
    assert!(matches!(ended, Err(BoundedError::Database(_))), "{ended:?}");
    let next = read(server.pool.clone(), SOON, "SELECT 1".to_owned()).await;
    assert_eq!(next.unwrap(), 1, "the pool has another connection");
}

/// Each query ends in time, but not both, and neither does the wait for the only connection.
#[tokio::test]
#[ignore = "requires a live PostgreSQL (set BITMAGNET_POSTGRES_DSN)"]
async fn the_limit_is_for_the_whole_snapshot() {
    let mut server = Server::start().await;
    let limit = Duration::from_millis(1_000);
    let slow = "SELECT pg_sleep(0.7) /* snapshot */";
    let since = Real::now();
    let both = twice(&mut server, limit, slow, "SELECT 1").await;
    assert!(matches!(both, Err(BoundedError::TimedOut)), "{both:?}");
    assert!(since.elapsed() >= limit);
    server.wait_until_running(slow, false).await;

    let held = server.pool.acquire().await.expect("the only connection");
    let since = Real::now();
    let waited = twice(&mut server, limit, "SELECT 1", "SELECT 1").await;
    assert!(
        matches!(waited, Err(BoundedError::NoConnection)),
        "{waited:?}"
    );
    assert!(since.elapsed() >= limit);
    drop(held);
}
