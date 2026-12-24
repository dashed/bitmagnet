//! What a transaction with a time limit has written, and what its caller hears of it. Needs a real
//! server:
//!
//! ```sh
//! BITMAGNET_POSTGRES_DSN=postgres://... cargo test -p bitmagnet-db --test bounded_pg -- --ignored
//! ```

use std::time::Duration;

use bitmagnet_db::{BoundedError, BoundedTransaction};
use sqlx::postgres::PgPoolOptions;
use sqlx::{PgPool, Row};
use tokio::time::Instant;

/// How long PostgreSQL may take to notice, on a busy machine.
const SOON: Duration = Duration::from_secs(10);

/// A table of this test's own, which refuses a number that is there twice, but only at the commit.
struct Table {
    name: &'static str,
    /// One connection, so that a transaction that keeps it stops the next one.
    pool: PgPool,
    admin: PgPool,
}

impl Table {
    async fn new(name: &'static str) -> Self {
        let dsn = std::env::var("BITMAGNET_POSTGRES_DSN").expect("set BITMAGNET_POSTGRES_DSN");
        let connect = || PgPoolOptions::new().max_connections(1).connect(&dsn);
        let table = Self {
            name,
            pool: connect().await.expect("connect"),
            admin: connect().await.expect("connect"),
        };
        for sql in [
            "DROP TABLE IF EXISTS NAME",
            "CREATE TABLE NAME (number int UNIQUE DEFERRABLE INITIALLY DEFERRED)",
        ] {
            sqlx::query(table.sql(sql))
                .execute(&table.admin)
                .await
                .expect("the table");
        }
        table
    }

    fn sql(&self, sql: &str) -> sqlx::AssertSqlSafe<String> {
        sqlx::AssertSqlSafe(sql.replace("NAME", self.name))
    }

    async fn numbers(&self) -> Vec<i32> {
        sqlx::query_scalar(self.sql("SELECT number FROM NAME ORDER BY number"))
            .fetch_all(&self.admin)
            .await
            .expect("read the table")
    }

    async fn begin(&self, limit: Duration) -> BoundedTransaction {
        BoundedTransaction::begin(&self.pool, Instant::now() + limit)
            .await
            .expect("begin")
    }

    async fn drop(self) {
        sqlx::query(self.sql("DROP TABLE NAME"))
            .execute(&self.admin)
            .await
            .expect("drop the table");
    }
}

#[tokio::test]
#[ignore = "requires a live PostgreSQL (set BITMAGNET_POSTGRES_DSN)"]
async fn a_commit_gives_out_what_it_has_written() {
    let table = Table::new("bounded_commit").await;
    let transaction = table
        .begin(SOON)
        .await
        .fetch_all(sqlx::query(table.sql("INSERT INTO NAME VALUES (1), (2)")))
        .await
        .expect("insert")
        .fetch_all(sqlx::query(
            table.sql("DELETE FROM NAME WHERE number = 1 RETURNING number"),
        ))
        .await
        .expect("delete");
    assert!(
        table.numbers().await.is_empty(),
        "written before the commit"
    );

    let rows = transaction.commit().await.expect("commit");
    assert_eq!(rows.len(), 1, "the rows of the last query");
    assert_eq!(rows[0].get::<i32, _>(0), 1);
    assert_eq!(table.numbers().await, [2]);
    table.drop().await;
}

/// `Reader` would return the two rows here.
#[tokio::test]
#[ignore = "requires a live PostgreSQL (set BITMAGNET_POSTGRES_DSN)"]
async fn a_commit_that_fails_gives_out_the_error() {
    let table = Table::new("bounded_failed_commit").await;
    let twice = "INSERT INTO NAME VALUES (1), (1) RETURNING number";
    let committed = table
        .begin(SOON)
        .await
        .fetch_all(sqlx::query(table.sql(twice)))
        .await
        .expect("the insert itself works")
        .commit()
        .await;
    let Err(BoundedError::Database(sqlx::Error::Database(error))) = committed else {
        panic!("{committed:?}")
    };
    assert_eq!(error.code().as_deref(), Some("23505"));
    assert!(table.numbers().await.is_empty());

    // The pool has room for the next one.
    table.begin(SOON).await.commit().await.expect("commit");
    table.drop().await;
}

#[tokio::test]
#[ignore = "requires a live PostgreSQL (set BITMAGNET_POSTGRES_DSN)"]
async fn without_a_commit_nothing_is_written() {
    let table = Table::new("bounded_dropped").await;
    let insert = || sqlx::query(table.sql("INSERT INTO NAME VALUES (1)"));

    // The caller leaves between two steps.
    drop(table.begin(SOON).await.fetch_all(insert()).await);
    // The statement takes longer than it may.
    let late = "INSERT INTO NAME SELECT 2 FROM pg_sleep(60)";
    let late = table
        .begin(Duration::from_millis(300))
        .await
        .fetch_all(sqlx::query(table.sql(late)))
        .await;
    assert!(matches!(late, Err(BoundedError::TimedOut)), "{late:?}");
    // The commit comes too late.
    let limit = Duration::from_millis(300);
    let written = table.begin(limit).await.fetch_all(insert()).await;
    tokio::time::sleep(limit).await;
    let committed = written.expect("insert").commit().await;
    assert!(matches!(committed, Err(BoundedError::TimedOut)));

    // Each of these would still hold a lock on the table.
    let lock = "SET lock_timeout = '10s'; LOCK TABLE NAME IN ACCESS EXCLUSIVE MODE";
    sqlx::raw_sql(table.sql(&format!("BEGIN; {lock}; COMMIT")))
        .execute(&table.admin)
        .await
        .expect("no transaction is left");
    assert!(table.numbers().await.is_empty());
    table.drop().await;
}
