//! What the program says about its rights before it takes a job.

use std::process::Stdio;

use sqlx::Connection as _;
use tokio::process::{Child, Command};

use super::roles::Roles;
use super::*;

pub(super) const PATIENCE: Duration = Duration::from_secs(60);

pub(super) fn start(postgres_dsn: &str) -> Child {
    let digest = bitmagnet_classifier::core_config_digest().expect("the classifier's digest");
    Command::new(env!("CARGO_BIN_EXE_bitmagnet-process-torrent-worker"))
        .args(["--postgres-dsn", postgres_dsn])
        .args(["--check-interval-seconds", "1"])
        .args(["--expected-classifier-config-digest", &digest])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .expect("start the worker")
}

/// If another role made the filter of deleted torrents, the worker needs both rights on
/// its large object. Of the table it needs two columns and no more, as it only writes a
/// row to make a filter.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires BITMAGNET_PROCESSOR_TEST_DATABASE_URL pointing at disposable migrated PostgreSQL"]
async fn the_program_takes_no_job_without_its_rights_on_the_filter() {
    let pool = connect().await;
    reset(&pool).await;
    delete_and_block(&pool, Doomed::AskedFor(&[HASH_MISSING.parse().unwrap()]))
        .await
        .expect("another role makes the filter");
    let filter = async || {
        sqlx::query_as::<_, (i64, String)>(
            "SELECT oid::bigint, updated_at::text FROM bloom_filters",
        )
        .fetch_one(&pool)
        .await
        .expect("read the filter's row")
    };
    let made = filter().await;
    let object = made.0;

    let url = std::env::var(TEST_DATABASE_URL).expect("a migrated database");
    let mut admin = sqlx::PgConnection::connect(&url).await.expect("connect");
    let (roles, worker) = Roles::make(&url, "process_torrent.sql")
        .await
        .expect("make the worker's role");
    let role = format!("{TEST_DATABASE_NAME}_runtime");
    let run = async |sql: String| {
        sqlx::raw_sql(sqlx::AssertSqlSafe(sql))
            .execute(&pool)
            .await
            .expect("change the worker's rights");
    };
    run(format!(
        "REVOKE ALL ON bloom_filters FROM {role}; GRANT SELECT (key, oid) ON bloom_filters TO {role}"
    ))
    .await;

    let deletes = enqueue_blocking_job(&pool, HASH_A, HASH_B).await;
    for too_little in [None, Some("SELECT"), Some("UPDATE")] {
        if let Some(right) = too_little {
            run(format!("GRANT {right} ON LARGE OBJECT {object} TO {role}")).await;
        }
        let ended = tokio::time::timeout(PATIENCE, start(&worker).wait_with_output())
            .await
            .unwrap_or_else(|_| panic!("the worker runs with {too_little:?}"))
            .expect("wait for the worker");
        let said = String::from_utf8_lossy(&ended.stderr);
        assert_eq!(ended.status.code(), Some(1), "{too_little:?}: {said}");
        let why = format!("permission denied for large object {object}");
        assert!(said.contains(&why), "{too_little:?}: {said}");
        assert_eq!(job_status(&pool, &deletes).await, "pending");
        run(format!("REVOKE ALL ON LARGE OBJECT {object} FROM {role}")).await;
    }

    run(format!(
        "GRANT SELECT, UPDATE ON LARGE OBJECT {object} TO {role}"
    ))
    .await;
    let mut running = start(&worker);
    let is_processed = async |id: &str| {
        let processed = async {
            while job_status(&pool, id).await != "processed" {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        };
        if tokio::time::timeout(PATIENCE, processed).await.is_err() {
            panic!("not processed: {:?}", job_row(&pool, id).await.error);
        }
    };
    is_processed(&deletes).await;
    assert!(!torrent_exists(&pool, HASH_A).await);
    // The torrent is gone, so the worker asks the filter about it.
    let store = QueueStore::new(pool.clone());
    is_processed(&enqueue(&store, &supported_params(&[HASH_A])).await).await;
    assert_eq!(filter().await, made, "the row is as it was");

    let pid = running.id().expect("a running worker").to_string();
    let sent = Command::new("kill").args(["-TERM", &pid]).status().await;
    assert!(sent.expect("send SIGTERM").success());
    let ended = tokio::time::timeout(PATIENCE, running.wait()).await;
    let ended = ended.expect("the worker stops").expect("wait for it");
    assert!(ended.success(), "{ended}");
    roles.drop(&mut admin).await.expect("drop the role");
}
