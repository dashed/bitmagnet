//! What a transaction with a time limit has written, and what its caller hears of it. Needs a real
//! server:
//!
//! ```sh
//! BITMAGNET_POSTGRES_DSN=postgres://... cargo test -p bitmagnet-db --test bounded_pg -- --ignored
//! ```

mod support;

use std::sync::Arc;
use std::time::Duration;

use bitmagnet_db::{save_nothing, BoundedError, BoundedTransaction, CommitError};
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
        // Whoever needs the disk has to ask for it, whatever the server of the tests is told.
        let without_disk = options.clone().options([("synchronous_commit", "off")]);
        let (proxy, proxied) = Proxy::start(without_disk.application_name(name)).await;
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

/// `statement_completion_unknown`. PostgreSQL itself never says so, but something between us and it can.
#[tokio::test]
#[ignore = "requires a live PostgreSQL (set BITMAGNET_POSTGRES_DSN)"]
async fn a_commit_that_is_answered_with_unknown_is_unknown() {
    let table = Table::new("bounded_unknown_commit").await;
    sqlx::raw_sql(table.sql(
        "CREATE OR REPLACE FUNCTION NAME_says() RETURNS trigger LANGUAGE plpgsql AS $$ \
         BEGIN RAISE EXCEPTION 'who knows' USING ERRCODE = '40003'; END $$; \
         CREATE CONSTRAINT TRIGGER says AFTER INSERT ON NAME DEFERRABLE INITIALLY DEFERRED \
           FOR EACH ROW EXECUTE FUNCTION NAME_says()",
    ))
    .execute(&table.pool)
    .await
    .expect("answer a commit");

    let committed = table
        .begin(SOON)
        .await
        .execute(sqlx::query(table.sql("INSERT INTO NAME VALUES (1)")))
        .await
        .expect("the insert itself works")
        .commit()
        .await;
    assert!(
        matches!(
            committed,
            Err(CommitError::Unknown(BoundedError::Database(_)))
        ),
        "{committed:?}"
    );
    sqlx::raw_sql(table.sql("DROP FUNCTION NAME_says() CASCADE"))
        .execute(&table.admin)
        .await
        .expect("drop the function");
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

/// As if the way to the client were gone, and nobody had told PostgreSQL.
#[tokio::test]
#[ignore = "requires a live PostgreSQL (set BITMAGNET_POSTGRES_DSN)"]
async fn a_client_that_falls_silent_does_not_keep_its_locks() {
    let table = Table::new("bounded_silent_client").await;
    let lock = "BEGIN; SET LOCAL lock_timeout = 'LIMIT'; LOCK TABLE NAME; COMMIT";
    let lock = async |limit: &str| {
        let sql = table.sql(&lock.replace("LIMIT", limit));
        let locked = sqlx::raw_sql(sql).execute(&table.admin).await;
        if locked.is_err() {
            let rollback = sqlx::raw_sql("ROLLBACK").execute(&table.admin).await;
            rollback.expect("roll back");
        }
        locked.is_ok()
    };
    let insert = || sqlx::query(table.sql("INSERT INTO NAME VALUES (1)"));
    let silent = (table.begin(Duration::from_secs(3)).await)
        .fetch_all(insert())
        .await
        .expect("insert");
    assert!(!lock("10ms").await, "it has the table until its time is up");
    assert!(lock("10s").await, "PostgreSQL has not ended it");

    // Also without a word, it hears later that nothing is saved for certain.
    assert!(silent.commit().await.is_err());
    assert!(table.numbers().await.is_empty());
    table.drop().await;
}

/// Each of these asks the caller for something else, so it must hear which one it was.
#[tokio::test]
#[ignore = "requires a live PostgreSQL (set BITMAGNET_POSTGRES_DSN)"]
async fn too_much_work_is_told_from_a_lock_and_from_silence() {
    let table = Table::new("bounded_limits").await;
    let short = Duration::from_millis(300);
    let insert = || sqlx::query(table.sql("INSERT INTO NAME VALUES (1)"));

    let slow = "INSERT INTO NAME SELECT 2 FROM pg_sleep(60)";
    let transaction = table.begin(SOON).await.with_limits(short, SOON).await;
    let slow = (transaction.expect("limits"))
        .fetch_all(sqlx::query(table.sql(slow)))
        .await;
    assert!(matches!(slow, Err(BoundedError::TooLong)), "{slow:?}");

    let mut lock = table.admin.begin().await.expect("begin");
    sqlx::query(table.sql("LOCK TABLE NAME IN ACCESS EXCLUSIVE MODE"))
        .execute(&mut *lock)
        .await
        .expect("lock the table");
    let transaction = table.begin(SOON).await.with_limits(SOON, short).await;
    let locked = transaction.expect("limits").fetch_all(insert()).await;
    lock.rollback().await.expect("let go of the table");
    let Err(BoundedError::Database(error)) = locked else {
        panic!("{locked:?}")
    };
    let error = error.into_database_error().expect("PostgreSQL's answer");
    assert_eq!(error.code().as_deref(), Some("55P03"));

    let transaction = table
        .begin(Duration::from_secs(2))
        .await
        .with_limits(SOON, SOON)
        .await
        .expect("limits");
    table.proxy.hold_after(0);
    let silent = transaction.fetch_all(insert()).await;
    table.proxy.open();
    assert!(matches!(silent, Err(BoundedError::TimedOut)), "{silent:?}");

    assert!(table.numbers().await.is_empty());
    table.drop().await;
}

#[tokio::test]
#[ignore = "requires a live PostgreSQL (set BITMAGNET_POSTGRES_DSN)"]
async fn nothing_is_saved_only_if_something_could_be() {
    let table = Table::new("bounded_nothing").await;
    let lsn =
        |position: &'static str| sqlx::query_scalar::<_, i64>(position).fetch_one(&table.admin);
    // It has to get to the disk, and not only to PostgreSQL. Nobody else waits for the disk here, and
    // the WAL writer comes by too seldom to be the reason each time.
    for number in 0..20 {
        let insert = format!("INSERT INTO NAME VALUES ({number})");
        let insert = format!("BEGIN; SET LOCAL synchronous_commit = off; {insert}; COMMIT");
        sqlx::raw_sql(table.sql(&insert))
            .execute(&table.admin)
            .await
            .expect("insert");
        let written = lsn("SELECT (pg_current_wal_insert_lsn() - '0/0'::pg_lsn)::bigint").await;
        save_nothing(&table.pool, Instant::now() + SOON)
            .await
            .expect("PostgreSQL works");
        let on_disk = lsn("SELECT (pg_current_wal_flush_lsn() - '0/0'::pg_lsn)::bigint").await;
        let (on_disk, written) = (on_disk.expect("a position"), written.expect("a position"));
        assert!(
            on_disk >= written,
            "{number}: {on_disk} is on the disk, and {written} was written"
        );
    }

    // PostgreSQL doesn't answer, and later it does.
    table.proxy.hold_after(0);
    let silent = save_nothing(&table.pool, Instant::now() + Duration::from_secs(1)).await;
    table.proxy.open();
    assert!(matches!(silent, Err(BoundedError::TimedOut)), "{silent:?}");
    save_nothing(&table.pool, Instant::now() + SOON)
        .await
        .expect("PostgreSQL works again");
    table.drop().await;
}
