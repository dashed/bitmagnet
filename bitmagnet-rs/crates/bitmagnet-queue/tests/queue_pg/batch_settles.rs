//! A batch job and the jobs that it adds are committed together, or not at all.
//! `docs/dev/rust-rewrite/spec/batch_queue.spock` is the model of this.

use super::*;

const PAYLOAD: &str = r#"{"InfoHashGreaterThan":"0000000000000000000000000000000000000000",
    "UpdatedBefore":"2100-01-01T00:00:00Z","ChunkSize":3,"BatchSize":2}"#;

/// A batch job over five torrents. Its first chunk has two pages, and a next one.
async fn with_five_torrents() -> (PgPool, QueueStore) {
    let pool = connect().await;
    reset(&pool).await;
    drop_fault(&pool).await;
    for torrent in 1_u8..=5 {
        seed_torrent(&pool, &format!("{torrent:040x}")).await;
    }
    seed_batch(&pool, "batch", PAYLOAD).await;
    let store = QueueStore::new(pool.clone());
    (pool, store)
}

/// `body` runs in PostgreSQL right before each write of this kind for which `when` holds.
async fn at(pool: &PgPool, event: &str, when: &str, body: &str) {
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "CREATE FUNCTION batch_fault() RETURNS trigger LANGUAGE plpgsql AS $$ \
         BEGIN {body}; RETURN NEW; END $$; \
         CREATE TRIGGER batch_fault BEFORE {event} ON queue_jobs FOR EACH ROW \
         WHEN ({when}) EXECUTE FUNCTION batch_fault()"
    )))
    .execute(pool)
    .await
    .expect("install the fault");
}

async fn drop_fault(pool: &PgPool) {
    sqlx::raw_sql("DROP FUNCTION IF EXISTS batch_fault() CASCADE")
        .execute(pool)
        .await
        .expect("remove the fault");
}

/// How many jobs there are beside the batch job.
async fn added(pool: &PgPool) -> i64 {
    sqlx::query_scalar("SELECT count(*) FROM queue_jobs WHERE id <> 'batch'")
        .fetch_one(pool)
        .await
        .expect("count the jobs")
}

/// If the settle fails, none of the jobs is there, also not those that PostgreSQL
/// had taken already.
#[tokio::test]
#[ignore = "requires the disposable migrated PostgreSQL database"]
async fn a_batch_that_is_not_settled_has_added_nothing() {
    let (pool, store) = with_five_torrents().await;
    for (fault, canceled) in [
        ("RAISE EXCEPTION 'the settle fails'", false),
        ("RAISE query_canceled", true),
    ] {
        at(
            &pool,
            "UPDATE",
            "NEW.status = 'processed'",
            &format!(
                "ASSERT (SELECT count(*) FROM public.queue_jobs) = 4, 'the jobs come first'; {fault}"
            ),
        )
        .await;
        let error = run_batch(&store, Utc::now)
            .await
            .expect_err("the settle fails");
        assert_eq!(added(&pool).await, 0);
        assert_eq!(
            job_row(&pool, "batch").await,
            ("pending".to_owned(), 0, true)
        );
        drop_fault(&pool).await;
        if canceled {
            // Cancellation is a timeout. It says nothing about this job.
            assert!(
                matches!(&error, QueuePgError::Database(sqlx::Error::Io(why))
                    if why.kind() == std::io::ErrorKind::TimedOut),
                "{error:?}"
            );
        } else {
            assert!(error.to_string().contains("the settle fails"), "{error}");
        }
    }

    let outcome = run_batch(&store, Utc::now).await.expect("run it again");
    assert!(
        matches!(
            outcome,
            AdmittedConsumeOutcome::Enqueued {
                already_active: 0,
                ..
            }
        ),
        "{outcome:?}"
    );
    assert_eq!(added(&pool).await, 3);
}

/// If PostgreSQL refuses one of the jobs, none is there, and the batch job has had a
/// try. So one that is refused every time ends, and does not come first for ever.
#[tokio::test]
#[ignore = "requires the disposable migrated PostgreSQL database"]
async fn a_batch_whose_jobs_are_refused_has_had_a_try() {
    let (pool, store) = with_five_torrents().await;
    // The pages are there by then.
    at(
        &pool,
        "INSERT",
        "NEW.queue = 'process_torrent_batch'",
        "RAISE EXCEPTION 'no next chunk'",
    )
    .await;
    for (retries, status) in [(0, "retry"), (1, "retry"), (2, "failed")] {
        sqlx::query("UPDATE queue_jobs SET run_after = now() WHERE id = 'batch'")
            .execute(&pool)
            .await
            .expect("make it due");
        let outcome = run_batch(&store, Utc::now).await.expect("it is settled");
        assert!(
            matches!(
                outcome,
                AdmittedConsumeOutcome::Settled(
                    ConsumeOutcome::RetryScheduled { .. } | ConsumeOutcome::Failed { .. }
                )
            ),
            "{outcome:?}"
        );
        assert_eq!(
            job_row(&pool, "batch").await,
            (status.to_owned(), retries, true)
        );
        let error: String = sqlx::query_scalar("SELECT error FROM queue_jobs WHERE id = 'batch'")
            .fetch_one(&pool)
            .await
            .expect("read the error");
        assert!(error.contains("no next chunk"), "{error}");
        assert_eq!(added(&pool).await, 0, "try {retries}");
    }
    drop_fault(&pool).await;
}

#[path = "../reprocess/mod.rs"]
mod reprocess;

enum Expected {
    Queued,
    InvalidMode,
    MissingConfig,
}

// The program reads both local and user settings. Give it an empty home and working directory.
async fn command(args: &[String], expected: Expected) {
    const MISSING: &str = "missing.yml";
    let program = std::env::var("BITMAGNET_GO_PROGRAM").expect("the built Go executable");
    let home = std::path::Path::new(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("reprocess-{}", std::process::id()));
    std::fs::create_dir(&home).expect("a new directory");
    let mut go = tokio::process::Command::new(program);
    go.env_clear()
        .current_dir(&home)
        .env("HOME", &home)
        .env("POSTGRES_DSN", database_url())
        .env("TMDB_ENABLED", "false")
        .env("LOG_LEVEL", "error")
        .arg("reprocess")
        .args(args)
        .stdin(std::process::Stdio::null())
        .kill_on_drop(true);
    let code = match expected {
        Expected::Queued => 0,
        Expected::InvalidMode => 1,
        Expected::MissingConfig => {
            go.env("EXTRA_CONFIG_FILES", MISSING);
            1
        }
    };
    let result = tokio::time::timeout(Duration::from_secs(30), go.output()).await;
    std::fs::remove_dir_all(&home).expect("remove the command's own directory");
    let output = result.expect("the command ended").expect("run reprocess");
    assert_eq!(output.status.code(), Some(code), "reprocess exit");
    let said = String::from_utf8_lossy(&output.stdout);
    if code == 0 {
        assert!(said == "Reprocess queued!\n", "expected acknowledgment");
    } else {
        let errors = String::from_utf8_lossy(&output.stderr);
        assert!(!said.contains("Reprocess queued!") && !errors.contains("Reprocess queued!"));
        if matches!(expected, Expected::MissingConfig) {
            // Settings can fail before the application logger is available.
            assert!(
                said.contains(MISSING) || errors.contains(MISSING),
                "missing settings file"
            );
        } else {
            assert!(said.contains("invalid classifyMode"));
        }
    }
}

#[tokio::test]
#[ignore = "needs BITMAGNET_GO_PROGRAM and the disposable migrated PostgreSQL database"]
async fn the_worker_settles_the_go_commands() {
    let pool = connect().await;
    let store = QueueStore::new(pool.clone());
    reset(&pool).await;
    command(
        &["--classifyMode".into(), "invalid".into()],
        Expected::InvalidMode,
    )
    .await;
    let count = || sqlx::query_scalar::<_, i64>("SELECT count(*) FROM queue_jobs").fetch_one(&pool);
    assert_eq!(count().await.unwrap(), 0, "a refused command added a job");

    let hashes = [1, 2, 3, 4].map(|i| format!("{i:040x}"));
    for child in reprocess::children() {
        reset(&pool).await;
        for hash in &hashes {
            seed_torrent(&pool, hash).await;
        }
        sqlx::query(
            "INSERT INTO torrent_contents (info_hash, content_type, created_at, updated_at) \
             VALUES (decode($1, 'hex'), 'movie', now(), now()), (decode($2, 'hex'), NULL, now(), now())",
        )
        .bind(&hashes[0])
        .bind(&hashes[1])
        .execute(&pool)
        .await
        .unwrap();
        // Retry the identical request with the missing file setting removed.
        command(&child.args, Expected::MissingConfig).await;
        assert_eq!(count().await.unwrap(), 0, "missing settings queued a job");
        command(&child.args, Expected::Queued).await;
        assert_eq!(count().await.unwrap(), 1, "one batch");
        let parent: String = sqlx::query_scalar(
            "SELECT id FROM queue_jobs WHERE queue = 'process_torrent_batch' AND status = 'pending' \
             AND priority = 0 AND max_retries = 2 AND run_after <= clock_timestamp()",
        )
        .fetch_one(&pool)
        .await
        .expect("one pending Go batch");

        // A later update must keep the fourth torrent out, even in the all and orphan cases.
        let changed = sqlx::query(
            "UPDATE torrents SET updated_at = (SELECT (payload->>'UpdatedBefore')::timestamptz \
             FROM queue_jobs WHERE id = $1) + interval '1 second' WHERE info_hash = decode($2, 'hex')",
        )
        .bind(&parent)
        .bind(&hashes[3])
        .execute(&pool)
        .await
        .expect("a later update");
        assert_eq!(changed.rows_affected(), 1);

        let outcome = run_batch(&store, Utc::now).await.expect("run the Go batch");
        let AdmittedConsumeOutcome::Enqueued {
            job,
            report,
            already_active: 0,
        } = outcome
        else {
            panic!("expected a new page for {}", child.name);
        };
        assert_eq!(job.id, parent);
        assert!(report.done && !report.continued && report.child_jobs == 1);
        assert_eq!(
            job_row(&pool, &parent).await,
            ("processed".to_owned(), 0, true)
        );
        assert_eq!(count().await.unwrap(), 2, "one batch and one page");
        let (priority, payload): (i32, String) = sqlx::query_as(
            "SELECT priority, payload::text FROM queue_jobs WHERE queue = 'process_torrent' \
             AND status = 'pending' AND max_retries = 2",
        )
        .fetch_one(&pool)
        .await
        .expect("the committed page");
        let payload: serde_json::Value = serde_json::from_str(&payload).unwrap();
        assert_eq!(priority, child.priority, "priority for {}", child.name);
        assert_eq!(
            payload, child.payload,
            "hashes and options for {}",
            child.name
        );
    }
    reset(&pool).await;
    pool.close().await;
}
