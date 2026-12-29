//! What a transaction with a time limit has written, and what its caller hears of it. Needs a real
//! server:
//!
//! ```sh
//! BITMAGNET_POSTGRES_DSN=postgres://... cargo test -p bitmagnet-db --test bounded_pg -- --ignored
//! ```

mod support;

use std::sync::Arc;
use std::time::Duration;

use bitmagnet_db::place::{Films, Torrents};
use bitmagnet_db::{
    save_nothing, BoundedError, BoundedTransaction, Commit, CommitError, OpenTransaction, Write,
};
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

    async fn insert(&self, part: &mut OpenTransaction<'_>, number: i32) -> sqlx::Result<()> {
        sqlx::query(self.sql("INSERT INTO NAME VALUES ($1)"))
            .bind(number)
            .execute(&mut **part)
            .await
            .map(drop)
    }

    async fn numbers(&self) -> Vec<i32> {
        sqlx::query_scalar(self.sql("SELECT number FROM NAME ORDER BY number"))
            .fetch_all(&self.admin)
            .await
            .expect("read the table")
    }

    async fn try_begin(&self, limit: Duration) -> Result<BoundedTransaction, BoundedError> {
        BoundedTransaction::begin(&self.pool, Instant::now() + limit).await
    }

    async fn begin(&self, limit: Duration) -> BoundedTransaction {
        self.try_begin(limit).await.expect("begin")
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
    let abandoned = table
        .begin(SOON)
        .await
        .fetch_all(insert())
        .await
        .expect("insert");
    let before = table.proxy.connections();
    drop(abandoned);

    // Check the very next transaction. A later timeout can hide a forgotten rollback.
    let read = sqlx::query(table.sql("SELECT number FROM NAME"));
    let next = table
        .begin(SOON)
        .await
        .fetch_all(read)
        .await
        .expect("read after drop");
    let rows = next.commit().await.expect("commit the read");
    let committed = table.numbers().await;
    assert!(
        rows.is_empty() && committed.is_empty(),
        "the next transaction saw the abandoned insert: {} read, {} committed",
        rows.len(),
        committed.len()
    );
    assert_eq!(
        table.proxy.connections(),
        before + 1,
        "replace the abandoned connection"
    );
    table
        .begin(SOON)
        .await
        .commit()
        .await
        .expect("reuse after commit");
    assert_eq!(
        table.proxy.connections(),
        before + 1,
        "reuse the clean connection"
    );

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

/// While its caller works, PostgreSQL would otherwise end it at the limit of its last step.
#[tokio::test]
#[ignore = "requires a live PostgreSQL (set BITMAGNET_POSTGRES_DSN)"]
async fn a_transaction_rests_for_longer_than_a_step_may_take() {
    let table = Table::new("bounded_rest").await;
    let limit = Duration::from_secs(2);
    let insert = table.sql("INSERT INTO NAME VALUES (1) RETURNING number");
    let written = table.begin(limit).await.fetch_all(sqlx::query(insert));
    let (rows, resting) = written.await.expect("insert").rest().await.expect("rest");
    assert_eq!(rows.len(), 1);
    tokio::time::sleep(limit + Duration::from_millis(500)).await;

    // It has a limit again.
    let goes_on = resting.go_on(Instant::now() + limit).await;
    let (setting, transaction) = goes_on
        .expect("it is still open")
        .fetch_all(sqlx::query(
            "SELECT setting::int FROM pg_settings \
             WHERE name IN ('statement_timeout', 'idle_in_transaction_session_timeout')",
        ))
        .await
        .expect("read its limits")
        .rest()
        .await
        .expect("rest");
    let limits: Vec<i32> = setting.iter().map(|row| row.get(0)).collect();
    assert!(
        limits.len() == 2 && limits.iter().all(|limit| (1..=2_000).contains(limit)),
        "{limits:?}"
    );
    let goes_on = transaction.go_on(Instant::now() + SOON).await;
    goes_on.expect("go on").commit().await.expect("commit");
    assert_eq!(table.numbers().await, [1]);

    // Too late for a step, and not for the connection.
    let (_, resting) = table.begin(SOON).await.rest().await.expect("rest");
    let late = resting.go_on(Instant::now()).await;
    assert!(matches!(late, Err(BoundedError::TimedOut)), "{late:?}");
    table.begin(SOON).await.commit().await.expect("commit");
    table.drop().await;
}

/// Its caller leaves, or rolls it back. PostgreSQL answers, or it doesn't.
#[tokio::test]
#[ignore = "requires a live PostgreSQL (set BITMAGNET_POSTGRES_DSN)"]
async fn a_rest_leaves_no_lock_and_no_silent_connection() {
    let table = Table::new("bounded_rest_ends").await;
    for (is_dropped, answers) in [(true, true), (false, true), (true, false), (false, false)] {
        let case = format!("dropped: {is_dropped}, PostgreSQL answers: {answers}");
        let insert = sqlx::query(table.sql("INSERT INTO NAME VALUES (1)"));
        let written = table.begin(SOON).await.fetch_all(insert).await;
        let (_, resting) = written.expect("insert").rest().await.expect("rest");
        let before = table.proxy.connections();
        if !answers {
            table.proxy.silence();
        }
        if is_dropped {
            drop(resting);
        } else {
            let rolled_back = resting.roll_back().await;
            assert_eq!(rolled_back.is_ok(), answers, "{case}: {rolled_back:?}");
        }

        let lock = "SET lock_timeout = '10s'; LOCK TABLE NAME IN ACCESS EXCLUSIVE MODE";
        sqlx::raw_sql(table.sql(&format!("BEGIN; {lock}; COMMIT")))
            .execute(&table.admin)
            .await
            .unwrap_or_else(|error| panic!("{case}: its lock is still there: {error}"));
        // A ROLLBACK whose reply went missing frees the lock. The one pool slot must be free too.
        let next = table
            .try_begin(SOON)
            .await
            .unwrap_or_else(|error| panic!("{case}: cannot begin after rollback: {error:?}"));
        next.commit().await.expect("commit");
        let opened = table.proxy.connections() - before;
        assert_eq!(opened, usize::from(!answers), "{case}");
    }
    assert!(table.numbers().await.is_empty());
    table.drop().await;
}

/// The caller cannot tell these two apart, and must hear that.
#[tokio::test]
#[ignore = "requires a live PostgreSQL (set BITMAGNET_POSTGRES_DSN)"]
async fn a_commit_without_an_answer_is_unknown() {
    let table = Table::new("bounded_unknown").await;

    // PostgreSQL commits, and its answer does not arrive. The commit has the limit of the transaction, or
    // one of its own.
    let (soon, late) = (Duration::from_secs(2), Duration::from_secs(120));
    for (number, limit, of_commit) in [(1, soon, late), (3, late, soon)] {
        let insert = table.sql(&format!("INSERT INTO NAME VALUES ({number})"));
        let written = table
            .begin(limit)
            .await
            .fetch_all(sqlx::query(insert))
            .await
            .expect("insert");
        table.proxy.hold_after(0);
        let committed = tokio::time::timeout(late / 2, written.within(of_commit).commit()).await;
        table.proxy.open();
        assert!(
            matches!(
                committed,
                Ok(Err(CommitError::Unknown(BoundedError::TimedOut)))
            ),
            "{committed:?}"
        );
    }
    assert_eq!(table.numbers().await, [1, 3]);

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
    assert_eq!(table.numbers().await, [1, 3]);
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

/// A cancellation has the same meaning on the transaction, in a callback
/// and in the innermost of two savepoints. Only the last one can keep the
/// rest of the writes after rolling back that part.
#[tokio::test]
#[ignore = "requires a live PostgreSQL (set BITMAGNET_POSTGRES_DSN)"]
async fn a_savepoint_inherits_the_statement_limit() {
    const CANCEL: &str = "DO $$ BEGIN RAISE query_canceled; END $$";
    const SLOW: &str = "SELECT pg_sleep(60)";
    let table = Table::new("bounded_parts").await;
    let insert = |n: i32| sqlx::query(table.sql("INSERT INTO NAME VALUES ($1)")).bind(n);
    let mut expected = Vec::new();
    for (number, limited, statement) in [
        (10, false, CANCEL),
        (20, true, CANCEL),
        (30, false, SLOW),
        (40, true, SLOW),
    ] {
        let start = async || {
            let tx = table.begin(SOON).await;
            if limited {
                tx.with_limits(Duration::from_millis(300), SOON)
                    .await
                    .expect("limits")
            } else {
                tx.execute(sqlx::query("SET LOCAL statement_timeout = 300"))
                    .await
                    .expect("server limit")
            }
        };
        let check = |error: BoundedError| {
            assert!(
                matches!(
                    (&error, limited),
                    (BoundedError::TimedOut, false) | (BoundedError::TooLong, true)
                ),
                "limited = {limited}, {statement}: {error:?}"
            );
        };

        let direct = start().await.execute(insert(-1)).await.expect("insert");
        check(
            direct
                .execute(sqlx::query(statement))
                .await
                .expect_err("cancel"),
        );
        let callback = start().await.execute(insert(-2)).await.expect("insert");
        let canceled = callback
            .work(move |mut open| {
                Box::pin(async move { open.execute(sqlx::query(statement)).await })
            })
            .await;
        check(canceled.expect_err("cancel"));
        assert_eq!(table.numbers().await, expected);

        let transaction = start().await.execute(insert(number)).await.expect("insert");
        let (lost, kept) = (insert(number + 1), insert(number + 2));
        let done = transaction
            .work(move |mut open| {
                Box::pin(async move {
                    let mut outer = open.begin().await?;
                    let mut inner = outer.begin().await?;
                    inner.execute(lost).await?;
                    let error = inner
                        .execute(sqlx::query(statement))
                        .await
                        .expect_err("cancel");
                    inner.rollback().await?;
                    outer.execute(kept).await?;
                    outer.commit().await?;
                    Ok::<_, BoundedError>(error)
                })
            })
            .await
            .expect("only the inner part was lost");
        assert_eq!(table.numbers().await, expected);
        check(done.commit().await.expect("commit"));
        expected.extend([number, number + 2]);
        assert_eq!(table.numbers().await, expected);
    }

    // A caller without a policy still gets the original SQLSTATE.
    let mut tx = table.pool.begin().await.expect("begin");
    let raw = OpenTransaction::from(&mut tx)
        .execute(sqlx::query(CANCEL))
        .await;
    let Err(BoundedError::Database(error)) = raw else {
        panic!("{raw:?}");
    };
    let answer = error.into_database_error().expect("PostgreSQL's answer");
    assert_eq!(answer.code().as_deref(), Some("57014"));
    tx.rollback().await.expect("roll back");
    assert_eq!(table.numbers().await, expected);
    table.drop().await;
}

/// Each of these asks the caller for something else, so it must hear which one it was.
#[tokio::test]
#[ignore = "requires a live PostgreSQL (set BITMAGNET_POSTGRES_DSN)"]
async fn too_much_work_is_told_from_a_lock_and_from_silence() {
    let table = Table::new("bounded_limits").await;
    let short = Duration::from_millis(300);
    let insert = || sqlx::query(table.sql("INSERT INTO NAME VALUES (1)"));

    // Without the short limit the statement and the caller can time out together.
    // Read the setting in the transaction that will wait, before racing those clocks.
    let check = async |tx: BoundedTransaction, name: &'static str| {
        tx.fetch_all(
            sqlx::query("SELECT setting::int FROM pg_settings WHERE name = $1 AND unit = 'ms'")
                .bind(name),
        )
        .await
        .expect("read the limit")
        .check(|rows| {
            let [row] = rows.as_slice() else {
                panic!("expected one setting for {name}");
            };
            let millis: i32 = row.get(0);
            assert_eq!(
                millis,
                i32::try_from(short.as_millis()).unwrap(),
                "wrong {name} before the wait"
            );
            Ok::<_, ()>(())
        })
        .await
        .expect("checked limit")
    };

    let slow = "INSERT INTO NAME SELECT 2 FROM pg_sleep(60)";
    let transaction = table.begin(SOON).await.with_limits(short, SOON).await;
    let slow = check(transaction.expect("limits"), "statement_timeout")
        .await
        .fetch_all(sqlx::query(table.sql(slow)))
        .await;
    assert!(matches!(slow, Err(BoundedError::TooLong)), "{slow:?}");

    let mut lock = table.admin.begin().await.expect("begin");
    sqlx::query(table.sql("LOCK TABLE NAME IN ACCESS EXCLUSIVE MODE"))
        .execute(&mut *lock)
        .await
        .expect("lock the table");
    let transaction = table.begin(SOON).await.with_limits(SOON, short).await;
    let locked = check(transaction.expect("limits"), "lock_timeout")
        .await
        .fetch_all(insert())
        .await;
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
    assert!(
        matches!(silent, Err(BoundedError::NoConnection)),
        "{silent:?}"
    );
    save_nothing(&table.pool, Instant::now() + SOON)
        .await
        .expect("PostgreSQL works again");
    table.drop().await;
}

/// Its steps are one transaction, and each gets what the one before it returned. The commit has three
/// answers, and only one of them has the value of the last step.
#[tokio::test]
#[ignore = "requires a live PostgreSQL (set BITMAGNET_POSTGRES_DSN)"]
async fn a_write_says_what_became_of_it() {
    let table = Table::new("bounded_write").await;
    // The second step fails at 3.
    let write = async |first: i32, second: i32| {
        let insert = async |mut transaction: OpenTransaction<'_>, number: i32| {
            sqlx::query(table.sql("INSERT INTO NAME VALUES ($1)"))
                .bind(number)
                .execute(&mut *transaction)
                .await?;
            Ok::<_, BoundedError>(number)
        };
        Write::begin(&table.pool, Instant::now() + Duration::from_secs(2))
            .await?
            .without_a_job(Torrents, async |transaction, ()| {
                insert(transaction, first).await
            })
            .await?
            .step(Films, async |transaction, first| {
                let second = insert(transaction, second).await?;
                if second == 3 {
                    return Err(BoundedError::TimedOut);
                }
                Ok((first, second))
            })
            .await
    };

    let written = write(1, 2).await.expect("two steps");
    assert!(table.numbers().await.is_empty(), "there is no commit yet");
    let committed = written.commit().await;
    assert!(matches!(committed, Commit::Done((1, 2))), "{committed:?}");

    let failed = write(4, 3).await;
    assert!(matches!(failed, Err(BoundedError::TimedOut)), "{failed:?}");
    assert_eq!(table.numbers().await, [1, 2]);

    // The number is there already, which PostgreSQL only says at the commit.
    let refused = write(5, 1).await.expect("two steps").commit().await;
    let Commit::RolledBack(BoundedError::Database(sqlx::Error::Database(error))) = refused else {
        panic!("{refused:?}")
    };
    assert_eq!(error.code().as_deref(), Some("23505"));
    assert_eq!(table.numbers().await, [1, 2]);

    // PostgreSQL commits, and its answer does not arrive.
    let written = write(6, 7).await.expect("two steps");
    table.proxy.hold_after(0);
    let lost = written.commit().await;
    table.proxy.open();
    assert!(
        matches!(lost, Commit::Unknown(BoundedError::TimedOut)),
        "{lost:?}"
    );
    assert_eq!(table.numbers().await, [1, 2, 6, 7]);
    table.drop().await;
}

/// What was done since then is taken back, and nothing else. The transaction goes on.
#[tokio::test]
#[ignore = "requires a live PostgreSQL (set BITMAGNET_POSTGRES_DSN)"]
async fn a_part_of_a_step_can_be_taken_back() {
    let table = Table::new("bounded_part").await;
    let committed = Write::begin(&table.pool, Instant::now() + SOON)
        .await
        .expect("begin")
        .without_a_job(Torrents, async |mut transaction, ()| {
            for (number, stays) in [(1, true), (2, false), (3, true)] {
                let mut part = transaction.begin().await?;
                sqlx::query(table.sql("INSERT INTO NAME VALUES ($1)"))
                    .bind(number)
                    .execute(&mut **part)
                    .await?;
                if stays {
                    part.commit().await?;
                } else {
                    part.rollback().await?;
                }
                assert!(table.numbers().await.is_empty(), "there is no commit yet");
            }
            Ok::<_, BoundedError>(())
        })
        .await
        .expect("the step")
        .commit()
        .await;
    assert!(matches!(committed, Commit::Done(())), "{committed:?}");
    assert_eq!(table.numbers().await, [1, 3]);
    table.drop().await;
}

#[tokio::test]
#[ignore = "requires a live PostgreSQL (set BITMAGNET_POSTGRES_DSN)"]
async fn a_part_can_have_parts_of_its_own() {
    let table = Table::new("bounded_part_of_part").await;
    let committed = Write::begin(&table.pool, Instant::now() + SOON)
        .await
        .expect("begin")
        .without_a_job(Torrents, async |mut transaction, ()| {
            for (number, outer_stays, inner_stays) in [
                (10, true, true),
                (20, true, false),
                (30, false, true),
                (40, false, false),
            ] {
                let mut outer = transaction.begin().await?;
                table.insert(&mut outer, number).await?;
                let mut inner = outer.begin().await?;
                table.insert(&mut inner, number + 1).await?;
                if inner_stays {
                    inner.commit().await?;
                } else {
                    inner.rollback().await?;
                }
                table.insert(&mut outer, number + 2).await?;
                if outer_stays {
                    outer.commit().await?;
                } else {
                    outer.rollback().await?;
                }
                assert!(table.numbers().await.is_empty(), "there is no commit yet");
            }
            Ok::<_, BoundedError>(())
        })
        .await
        .expect("the step")
        .commit()
        .await;
    assert!(matches!(committed, Commit::Done(())), "{committed:?}");
    assert_eq!(table.numbers().await, [10, 11, 12, 20, 22]);
    table.drop().await;
}

/// A deletion may already have short limits, or have been given longer to wait.
/// Both last beyond this transaction. Only the defaults go away at commit.
#[tokio::test]
#[ignore = "requires a live PostgreSQL (set BITMAGNET_POSTGRES_DSN)"]
async fn a_write_keeps_the_limits_of_its_session() {
    const LIMITS: &str = "SELECT pg_backend_pid(), \
        (SELECT setting::int FROM pg_settings WHERE name='statement_timeout'), \
        (SELECT setting::int FROM pg_settings WHERE name='idle_in_transaction_session_timeout'), \
        (SELECT setting::int FROM pg_settings WHERE name='lock_timeout'), \
        current_setting('transaction_isolation')";
    let table = Table::new("write_session_limits").await;
    let mut present = Vec::new();
    for (number, statement, idle) in [
        (1, 0, 0),
        (2, 0, 1_500),
        (3, 1_600, 0),
        (4, 1_600, 1_500),
        (5, 15_000, 20_000),
        (6, 15_000, 1_500),
    ] {
        sqlx::query(
            "SELECT set_config('statement_timeout', $1::int::text, false), \
             set_config('idle_in_transaction_session_timeout', $2::int::text, false), \
             set_config('lock_timeout', '500ms', false), \
             set_config('default_transaction_isolation', 'serializable', false)",
        )
        .bind(statement)
        .bind(idle)
        .execute(&table.pool)
        .await
        .expect("set the session limits");
        let before: (i32, i32, i32, i32, String) = sqlx::query_as(LIMITS)
            .fetch_one(&table.pool)
            .await
            .expect("session");
        assert_eq!(
            before,
            (before.0, statement, idle, 500, "serializable".into())
        );

        let limit = Duration::from_secs(3);
        let write = Write::with_session_limits(&table.pool, Instant::now() + SOON, limit)
            .await
            .expect("begin");
        let commit = write
            .step(Films, async |mut transaction, ()| {
                let active: (i32, i32, i32, i32, String) =
                    sqlx::query_as(LIMITS).fetch_one(&mut *transaction).await?;
                table.insert(&mut transaction, number).await?;
                Ok::<_, BoundedError>(active)
            })
            .await
            .expect("write")
            .commit()
            .await;
        let Commit::Done(inside) = commit else {
            panic!("commit {commit:?}")
        };
        let expected = |v| if v == 0 { 3_000 } else { v };
        assert_eq!(
            inside,
            (
                before.0,
                expected(statement),
                expected(idle),
                500,
                "read committed".into()
            ),
            "settings inside write {number}"
        );
        let after: (i32, i32, i32, i32, String) = sqlx::query_as(LIMITS)
            .fetch_one(&table.pool)
            .await
            .expect("session after commit");
        assert_eq!(after, before);
        present.push(number);
        assert_eq!(table.numbers().await, present);
    }
    table.drop().await;
}
