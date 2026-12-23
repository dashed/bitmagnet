//! The observer itself, on tables of its own in the disposable worker database.
//!
//! Needs `BITMAGNET_PROCESSOR_TEST_DATABASE_URL`, and `--ignored --test-threads=1`.

use std::time::Duration;

use bitmagnet_commit_trace::observer::{Commit, HistoryError, Observer, ObserverError};
use sqlx::{AssertSqlSafe, Connection, PgConnection};

const DATABASE: &str = "bitmagnet_processor_writer_load_test";
const PARENTS: &str = "commit_trace_test.parents";
const CHILDREN: &str = "commit_trace_test.children";

fn url() -> String {
    std::env::var("BITMAGNET_PROCESSOR_TEST_DATABASE_URL")
        .expect("BITMAGNET_PROCESSOR_TEST_DATABASE_URL must be set for this ignored test")
}

async fn execute(connection: &mut PgConnection, sql: &str) {
    sqlx::raw_sql(AssertSqlSafe(sql.to_owned()))
        .execute(connection)
        .await
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
}

/// Two tables with a row each, and an observer that has not waited long for anybody.
async fn observe() -> Observer {
    let mut setup = PgConnection::connect(&url()).await.expect("connect");
    let database: String = sqlx::query_scalar("SELECT current_database()")
        .fetch_one(&mut setup)
        .await
        .expect("the database's name");
    assert_eq!(database, DATABASE, "not the disposable database");
    execute(
        &mut setup,
        "DROP SCHEMA IF EXISTS commit_trace_test CASCADE; CREATE SCHEMA commit_trace_test; \
         CREATE TABLE commit_trace_test.parents (id int PRIMARY KEY, at timestamptz); \
         CREATE TABLE commit_trace_test.children (id int PRIMARY KEY, \
           parent int REFERENCES commit_trace_test.parents ON DELETE CASCADE); \
         INSERT INTO commit_trace_test.parents VALUES (0, '2024-01-02 03:04:05.123456+00'); \
         INSERT INTO commit_trace_test.children VALUES (0, 0);",
    )
    .await;
    Observer::start(&url(), DATABASE, &[PARENTS, CHILDREN])
        .await
        .expect("start observing")
        .with_patience(Duration::from_millis(200))
}

async fn connect(observer: &Observer, author: &str) -> PgConnection {
    PgConnection::connect_with(&observer.connect_as(author))
        .await
        .expect("connect")
}

/// `author: table old -> new, ..`, with each row as its id.
fn summary(commit: &Commit) -> String {
    let id = |row: &Option<String>| match row {
        Some(row) => {
            let row: serde_json::Value = serde_json::from_str(row).expect("a row");
            row["id"].to_string()
        }
        None => "-".to_owned(),
    };
    let writes = commit.writes.iter().map(|write| {
        let table = write.relation.rsplit('.').next().expect("a table");
        format!("{table} {}>{}", id(&write.old), id(&write.new))
    });
    format!(
        "{}: {}",
        commit.author,
        writes.collect::<Vec<_>>().join(", ")
    )
}

/// The one that writes first commits last. The order is the one of the commits, although the
/// writes were numbered the other way round.
#[tokio::test]
#[ignore = "requires BITMAGNET_PROCESSOR_TEST_DATABASE_URL pointing at disposable PostgreSQL"]
async fn overlapping_transactions_are_in_commit_order() {
    let mut observer = observe().await;
    let mut early = connect(&observer, "writes first").await;
    let mut late = connect(&observer, "commits first").await;
    execute(
        &mut early,
        "BEGIN; INSERT INTO commit_trace_test.parents VALUES (1)",
    )
    .await;
    execute(
        &mut late,
        "BEGIN; INSERT INTO commit_trace_test.parents VALUES (2)",
    )
    .await;
    execute(
        &mut late,
        "INSERT INTO commit_trace_test.children VALUES (2, 2); COMMIT",
    )
    .await;
    execute(
        &mut early,
        "INSERT INTO commit_trace_test.children VALUES (1, 2); COMMIT",
    )
    .await;

    let look = observer.look().await.expect("look");
    assert_eq!(
        look.commits.iter().map(summary).collect::<Vec<_>>(),
        [
            "commits first: parents ->2, children ->2",
            "writes first: parents ->1, children ->1",
        ]
    );
    assert_eq!(look.undone, Some(0));
    assert_eq!(
        look.commits
            .iter()
            .map(|commit| commit.position)
            .collect::<Vec<_>>(),
        [1, 2]
    );
    observer.finish().await.expect("a whole history");
}

/// A rollback leaves no commit, only the number of its writes, and takes no place in the order.
/// So does the part of a transaction that a savepoint undid. Rows that go with their parent
/// are written too.
#[tokio::test]
#[ignore = "requires BITMAGNET_PROCESSOR_TEST_DATABASE_URL pointing at disposable PostgreSQL"]
async fn what_was_rolled_back_is_counted_and_not_committed() {
    let mut observer = observe().await;
    let mut program = connect(&observer, "program").await;
    execute(
        &mut program,
        "BEGIN; INSERT INTO commit_trace_test.parents VALUES (1), (2); \
         DELETE FROM commit_trace_test.parents WHERE id = 0; ROLLBACK",
    )
    .await;
    let look = observer.look().await.expect("look");
    assert_eq!((look.commits.len(), look.undone), (0, Some(4)));

    execute(
        &mut program,
        "BEGIN; INSERT INTO commit_trace_test.parents VALUES (3); SAVEPOINT s; \
         INSERT INTO commit_trace_test.parents VALUES (4); ROLLBACK TO s; \
         DELETE FROM commit_trace_test.parents WHERE id = 0; COMMIT",
    )
    .await;
    let look = observer.look().await.expect("look");
    assert_eq!(
        look.commits.iter().map(summary).collect::<Vec<_>>(),
        ["program: parents ->3, parents 0>-, children 0>-"]
    );
    assert_eq!((look.commits[0].position, look.undone), (1, Some(1)));

    // Nothing at all is not the same as something undone.
    execute(
        &mut program,
        "UPDATE commit_trace_test.parents SET at = now() WHERE id = 99",
    )
    .await;
    let look = observer.look().await.expect("look");
    assert_eq!((look.commits.len(), look.undone), (0, Some(0)));
    observer.finish().await.expect("a whole history");
}

/// While a transaction is open, nobody can say how it ends. It is not taken for a rollback.
#[tokio::test]
#[ignore = "requires BITMAGNET_PROCESSOR_TEST_DATABASE_URL pointing at disposable PostgreSQL"]
async fn an_open_transaction_is_unknown_until_it_ends() {
    let mut observer = observe().await;
    let mut program = connect(&observer, "program").await;
    for (end, commits, undone) in [("COMMIT", 1, 0), ("ROLLBACK", 0, 1)] {
        execute(
            &mut program,
            "BEGIN; UPDATE commit_trace_test.parents SET at = clock_timestamp() WHERE id = 0",
        )
        .await;
        let look = observer.look().await.expect("look");
        assert_eq!((look.commits.len(), look.undone), (0, None), "before {end}");
        execute(&mut program, end).await;
        let look = observer.look().await.expect("look");
        assert_eq!(
            (look.commits.len(), look.undone),
            (commits, Some(undone)),
            "after {end}"
        );
    }
    observer.finish().await.expect("a whole history");
}

/// The rows are the same text whoever writes them, or the replay would not find them again.
#[tokio::test]
#[ignore = "requires BITMAGNET_PROCESSOR_TEST_DATABASE_URL pointing at disposable PostgreSQL"]
async fn a_writer_with_other_settings_leaves_the_same_rows() {
    let observer = observe().await;
    let mut program = connect(&observer, "program").await;
    execute(
        &mut program,
        "SET TimeZone = 'Asia/Kathmandu'; SET IntervalStyle = 'iso_8601'; \
         UPDATE commit_trace_test.parents SET at = at + interval '1 day' WHERE id = 0",
    )
    .await;
    let history = observer.finish().await.expect("a whole history");
    let rows: Vec<&str> = history.end.rows(PARENTS).collect();
    assert_eq!(
        rows,
        [r#"{"at": "2024-01-03T03:04:05.123456+00:00", "id": 0}"#]
    );
}

/// A write that no trigger saw is found out by the read at the end.
#[tokio::test]
#[ignore = "requires BITMAGNET_PROCESSOR_TEST_DATABASE_URL pointing at disposable PostgreSQL"]
async fn a_write_that_was_not_recorded_is_found_out() {
    for unseen in [
        "SET session_replication_role = replica; INSERT INTO commit_trace_test.parents VALUES (7)",
        "TRUNCATE commit_trace_test.children",
    ] {
        let observer = observe().await;
        let mut program = connect(&observer, "program").await;
        execute(&mut program, unseen).await;
        let error = observer.finish().await.expect_err(unseen);
        assert!(
            matches!(
                error,
                ObserverError::History(HistoryError::EndsElsewhere { .. })
            ),
            "{unseen}: {error}"
        );
    }
}

/// The second run has nothing of the first, nor of what was written between the two.
#[tokio::test]
#[ignore = "requires BITMAGNET_PROCESSOR_TEST_DATABASE_URL pointing at disposable PostgreSQL"]
async fn a_restart_forgets_what_came_before() {
    let mut observer = observe().await;
    let mut writer = connect(&observer, "writer").await;
    let insert = |id: u8| format!("INSERT INTO commit_trace_test.parents VALUES ({id})");
    execute(&mut writer, &insert(1)).await;
    execute(&mut writer, &format!("BEGIN; {}; ROLLBACK", insert(2))).await;
    assert_eq!(observer.history().await.expect("a run").commits.len(), 1);
    execute(&mut writer, &insert(3)).await;

    observer.restart().await.expect("restart");
    assert_eq!(observer.start_image().rows(PARENTS).count(), 3);
    execute(&mut writer, &format!("BEGIN; {}; ROLLBACK", insert(4))).await;
    execute(&mut writer, &insert(5)).await;
    let look = observer.look().await.expect("look");
    assert_eq!(look.undone, Some(1));
    let history = observer.finish().await.expect("the second run");
    let commits: Vec<_> = history.commits.iter().map(summary).collect();
    assert_eq!(commits, ["writer: parents ->5"]);
}

/// A writer that is not done holds the restart up, so no commit falls between two runs.
#[tokio::test]
#[ignore = "requires BITMAGNET_PROCESSOR_TEST_DATABASE_URL pointing at disposable PostgreSQL"]
async fn a_restart_waits_for_an_open_transaction() {
    let mut observer = observe().await;
    let mut writer = connect(&observer, "writer").await;
    execute(
        &mut writer,
        "BEGIN; INSERT INTO commit_trace_test.parents VALUES (1)",
    )
    .await;
    let commit = async {
        tokio::time::sleep(Duration::from_millis(300)).await;
        execute(&mut writer, "COMMIT").await;
    };
    let ((), restarted) = tokio::join!(commit, observer.restart());
    restarted.expect("restart");
    // The new run begins with the row that the first one ended with.
    assert_eq!(observer.start_image().rows(PARENTS).count(), 2);
    assert!(observer.finish().await.expect("a run").commits.is_empty());
}

/// The observer adds triggers, so it refuses a database that is not the one it was promised,
/// and leaves nothing behind.
#[tokio::test]
#[ignore = "requires BITMAGNET_PROCESSOR_TEST_DATABASE_URL pointing at disposable PostgreSQL"]
async fn it_runs_only_where_it_may_and_cleans_up() {
    let elsewhere = Observer::start(&url(), "bitmagnet", &[]).await;
    assert!(matches!(
        elsewhere,
        Err(ObserverError::WrongDatabase { .. })
    ));

    observe().await.finish().await.expect("a whole history");
    let mut connection = PgConnection::connect(&url()).await.expect("connect");
    let left: i64 = sqlx::query_scalar(
        "SELECT (SELECT count(*) FROM pg_namespace WHERE nspname = 'committed_effects') \
              + (SELECT count(*) FROM pg_trigger WHERE tgname = 'committed_effects')",
    )
    .fetch_one(&mut connection)
    .await
    .expect("look for remains");
    assert_eq!(left, 0);
    execute(&mut connection, "DROP SCHEMA commit_trace_test CASCADE").await;
}
