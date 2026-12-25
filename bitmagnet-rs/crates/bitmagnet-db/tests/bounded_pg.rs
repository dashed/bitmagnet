//! What a transaction with a time limit has written, and what its caller hears of it. Needs a real
//! server:
//!
//! ```sh
//! BITMAGNET_POSTGRES_DSN=postgres://... cargo test -p bitmagnet-db --test bounded_pg -- --ignored
//! ```

mod support;

use std::sync::Arc;
use std::time::Duration;

use bitmagnet_db::{BoundedError, BoundedTransaction, CommitError};
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use sqlx::{PgPool, Row};
use support::Proxy;
use tokio::time::Instant;

/// How long PostgreSQL may take to notice, on a busy machine.
const SOON: Duration = Duration::from_secs(10);

/// A table of this test's own, which refuses a number that is there twice, but only at the commit.
struct Table {
    name: &'static str,
    /// One connection, so that a transaction that keeps it stops the next one.
    pool: PgPool,
    /// Between that connection and PostgreSQL.
    proxy: Arc<Proxy>,
    admin: PgPool,
}

impl Table {
    async fn new(name: &'static str) -> Self {
        let dsn = std::env::var("BITMAGNET_POSTGRES_DSN").expect("set BITMAGNET_POSTGRES_DSN");
        let options: PgConnectOptions = dsn.parse().expect("a DSN");
        let (proxy, proxied) = Proxy::start(options.clone().application_name(name)).await;
        let connect = |options| {
            PgPoolOptions::new()
                .max_connections(1)
                .connect_with(options)
        };
        let table = Self {
            name,
            pool: connect(proxied).await.expect("connect through the proxy"),
            proxy,
            admin: connect(options).await.expect("connect"),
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

/// Another crate's statements are part of the transaction, and an error of theirs ends it.
#[tokio::test]
#[ignore = "requires a live PostgreSQL (set BITMAGNET_POSTGRES_DSN)"]
async fn work_is_there_as_a_whole_or_not_at_all() {
    let table = Table::new("bounded_work").await;
    for fails in [true, false] {
        let insert = table.sql("INSERT INTO NAME VALUES (1)");
        let worked = table
            .begin(SOON)
            .await
            .work::<&str, BoundedError>(move |mut transaction| {
                Box::pin(async move {
                    sqlx::query(insert).execute(&mut *transaction).await?;
                    if fails {
                        return Err(BoundedError::TimedOut);
                    }
                    Ok("done")
                })
            })
            .await;
        assert!(table.numbers().await.is_empty(), "there is no commit yet");
        match worked {
            Ok(transaction) => assert_eq!(transaction.commit().await.expect("commit"), "done"),
            // The pool has room for the next one, or this test would end here.
            Err(error) => assert!(fails, "{error}"),
        }
    }
    assert_eq!(table.numbers().await, [1]);
    table.drop().await;
}

/// The constraint is deferred, so the rows are there before it fails.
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
    let Err(CommitError::RolledBack(BoundedError::Database(error))) = committed else {
        panic!("{committed:?}")
    };
    let error = error
        .into_database_error()
        .expect("PostgreSQL's own answer");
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
    // The commit comes too late, and is not sent.
    let limit = Duration::from_millis(300);
    let written = table.begin(limit).await.fetch_all(insert()).await;
    tokio::time::sleep(limit).await;
    let committed = written.expect("insert").commit().await;
    assert!(
        matches!(
            committed,
            Err(CommitError::RolledBack(BoundedError::TimedOut))
        ),
        "{committed:?}"
    );

    // Each of these would still hold a lock on the table.
    let lock = "SET lock_timeout = '10s'; LOCK TABLE NAME IN ACCESS EXCLUSIVE MODE";
    sqlx::raw_sql(table.sql(&format!("BEGIN; {lock}; COMMIT")))
        .execute(&table.admin)
        .await
        .expect("no transaction is left");
    assert!(table.numbers().await.is_empty());
    table.drop().await;
}

/// The caller cannot tell these two apart, and must hear that.
#[tokio::test]
#[ignore = "requires a live PostgreSQL (set BITMAGNET_POSTGRES_DSN)"]
async fn a_commit_without_an_answer_is_unknown() {
    let table = Table::new("bounded_unknown").await;

    // PostgreSQL commits, and its answer does not arrive.
    let written = table
        .begin(Duration::from_secs(2))
        .await
        .fetch_all(sqlx::query(table.sql("INSERT INTO NAME VALUES (1)")))
        .await
        .expect("insert");
    table.proxy.hold_after(0);
    let committed = written.commit().await;
    table.proxy.open();
    assert!(
        matches!(committed, Err(CommitError::Unknown(BoundedError::TimedOut))),
        "{committed:?}"
    );
    assert_eq!(table.numbers().await, [1]);

    // The session ends before the commit.
    let written = table
        .begin(SOON)
        .await
        .fetch_all(sqlx::query(table.sql("INSERT INTO NAME VALUES (2)")))
        .await
        .expect("insert");
    let ended: Vec<bool> = sqlx::query_scalar(
        "SELECT pg_terminate_backend(pid, 10000) FROM pg_stat_activity WHERE application_name = $1",
    )
    .bind(table.name)
    .fetch_all(&table.admin)
    .await
    .expect("end the session");
    assert_eq!(ended, [true]);
    let committed = written.commit().await;
    assert!(
        matches!(
            committed,
            Err(CommitError::Unknown(BoundedError::Database(_)))
        ),
        "{committed:?}"
    );
    assert_eq!(table.numbers().await, [1]);
    table.drop().await;
}
