//! A job that PostgreSQL never lets the worker settle, in front of another one.
//!
//! The model is `docs/dev/rust-rewrite/spec/refused_settles.spock`.

use super::*;

/// Two jobs that are due, in the order in which they are claimed.
struct Queue {
    pool: PgPool,
    refused: String,
    other: String,
    metrics: prometheus::IntCounterVec,
}

impl Queue {
    /// `body` runs in PostgreSQL when the first job is settled.
    async fn with_fault(body: &str) -> Self {
        let pool = connect().await;
        reset(&pool).await;
        repair(&pool).await;
        let mut ids = Vec::new();
        for (priority, hash) in [(0, HASH_A), (1, HASH_B)] {
            seed_torrent(&pool, hash, "Synthetic Story.m4b", 60_000_000).await;
            let payload = serde_json::to_string(&supported_params(&[hash])).expect("a payload");
            ids.push(enqueue_raw_at(&pool, &payload, priority).await);
        }
        let [refused, other] = ids.try_into().expect("two jobs");
        sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            "CREATE FUNCTION refuse_settle() RETURNS trigger LANGUAGE plpgsql AS $$ \
             BEGIN {body}; RETURN NEW; END $$; \
             CREATE TRIGGER refuse_settle BEFORE UPDATE ON queue_jobs FOR EACH ROW \
             WHEN (NEW.id = '{refused}') EXECUTE FUNCTION refuse_settle()"
        )))
        .execute(&pool)
        .await
        .expect("refuse to settle the first job");
        let registry = prometheus::Registry::new();
        Self {
            pool,
            refused,
            other,
            metrics: bitmagnet_processor::register_worker_metrics(&registry).unwrap(),
        }
    }

    fn worker(&self, config: ProcessTorrentWorkerConfig) -> ProcessTorrentWorker {
        worker(&self.pool, config).with_metrics(self.metrics.clone())
    }

    /// The errors about a job, and all others.
    fn errors(&self) -> [u64; 2] {
        ["settle_refused", ""].map(|reason| {
            let counted = self.metrics.with_label_values(&["error", reason]);
            counted.get()
        })
    }
}

async fn repair(pool: &PgPool) {
    sqlx::raw_sql("DROP FUNCTION IF EXISTS refuse_settle CASCADE")
        .execute(pool)
        .await
        .expect("remove the fault");
}

/// The worker would pause for an hour after the first job if it paused at all, and would
/// take the same one after it if it did not remember it.
#[tokio::test]
#[ignore = "requires BITMAGNET_PROCESSOR_TEST_DATABASE_URL pointing at disposable migrated PostgreSQL"]
async fn a_job_that_cannot_be_settled_lets_the_others_pass() {
    // A right is missing, the job runs as often as it may, and any other refusal.
    for sqlstate in ["42501", "53400", "P0001"] {
        let queue = Queue::with_fault(&format!(
            "RAISE EXCEPTION 'refused' USING ERRCODE = '{sqlstate}'"
        ))
        .await;
        let before = job_row(&queue.pool, &queue.refused).await;
        let worker = queue.worker(ProcessTorrentWorkerConfig {
            check_interval: Duration::from_secs(3_600),
            ..ProcessTorrentWorkerConfig::default()
        });

        let capture = Capture::default();
        let sink = capture.clone();
        let logs = tracing::subscriber::set_default(
            tracing_subscriber::fmt()
                .with_ansi(false)
                .without_time()
                .with_writer(move || sink.clone())
                .finish(),
        );
        tracing::callsite::rebuild_interest_cache();
        let done = eventually("the other job", || {
            let processed = queue.metrics.with_label_values(&["processed", ""]);
            processed.get() == 1
        });
        tokio::time::timeout(Duration::from_secs(20), worker.run_until(done))
            .await
            .expect("the worker stops");
        drop(logs);

        assert_eq!(job_status(&queue.pool, &queue.other).await, "processed");
        // No try was counted.
        assert_eq!(job_row(&queue.pool, &queue.refused).await, before);
        assert_eq!(queue.errors(), [1, 0], "{sqlstate}");
        let text = String::from_utf8(capture.0.lock().expect("capture lock").clone()).unwrap();
        let line = (text.lines())
            .find(|line| line.contains("error handling process_torrent job"))
            .unwrap_or_else(|| panic!("no line about the error: {text}"));
        for field in [
            format!("job_id=\"{}\"", queue.refused),
            format!("sqlstate=\"{sqlstate}\""),
        ] {
            assert!(line.contains(&field), "{field} is not in {line}");
        }
        repair(&queue.pool).await;
    }
}

/// The first job is replaced by two others, and PostgreSQL refuses to add them. The settle is
/// in the same transaction, so it is refused as well.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_PROCESSOR_TEST_DATABASE_URL pointing at disposable migrated PostgreSQL"]
async fn a_job_that_cannot_be_split_lets_the_others_pass() {
    let pool = connect().await;
    repair(&pool).await;
    seed_tmdb_fixture(&pool).await;
    // The two torrents can't be saved together, as in `a_split_commits_with_its_settle_or_not_at_all`.
    seed_hint(
        &pool,
        HASH_FOUND,
        "movie",
        &[("content_source", "'imdb'"), ("content_id", "'tt0000042'")],
    )
    .await;
    seed_torrent(&pool, HASH_A, "Synthetic Story.m4b", 60_000_000).await;
    let both = format!(r#"{{"InfoHashes":["{HASH_LOCAL}","{HASH_FOUND}"]}}"#);
    let refused = enqueue_raw_at(&pool, &both, 0).await;
    let one = serde_json::to_string(&supported_params(&[HASH_A])).expect("a payload");
    let other = enqueue_raw_at(&pool, &one, 1).await;
    let before = job_row(&pool, &refused).await;
    sqlx::raw_sql(
        "CREATE FUNCTION refuse_settle() RETURNS trigger LANGUAGE plpgsql AS $$ \
         BEGIN RAISE EXCEPTION 'no right' USING ERRCODE = '42501'; END $$; \
         CREATE TRIGGER refuse_settle BEFORE INSERT ON queue_jobs \
         FOR EACH ROW EXECUTE FUNCTION refuse_settle()",
    )
    .execute(&pool)
    .await
    .expect("refuse new jobs");
    let tmdb = FakeTmdb::new(vec![
        ("/find/tt0000042", answer(200, None, FIND_42)),
        ("/movie/42", answer(200, None, DETAILS_42)),
    ]);
    let worker = sole_worker(&pool, &tmdb);

    let error = worker.run_once().await.expect_err("the split is refused");
    assert!(error.to_string().contains("no right"), "{error}");
    assert_eq!(job_row(&pool, &refused).await, before);
    worker.run_once().await.expect("the other job");
    assert_eq!(job_status(&pool, &other).await, "processed");
    // Nobody but the two that were there, and the first one is as it was.
    assert_eq!(queue_job_count(&pool).await, 2);
    assert_eq!(job_row(&pool, &refused).await, before);
    repair(&pool).await;
}

/// It is left alone for a while only, so it is done once the cause is repaired.
#[tokio::test]
#[ignore = "requires BITMAGNET_PROCESSOR_TEST_DATABASE_URL pointing at disposable migrated PostgreSQL"]
async fn a_job_that_could_not_be_settled_is_done_after_the_repair() {
    let queue = Queue::with_fault("RAISE EXCEPTION 'refused'").await;
    let cooloff = Duration::from_secs(2);
    let worker = queue.worker(ProcessTorrentWorkerConfig {
        abstain_cooloff: cooloff,
        ..fast_config()
    });
    worker.run_once().await.expect_err("the settle is refused");
    worker.run_once().await.expect("the other job");
    assert_eq!(job_status(&queue.pool, &queue.other).await, "processed");
    repair(&queue.pool).await;
    assert!(matches!(
        worker.run_once().await.expect("a poll"),
        AdmittedConsumeOutcome::Settled(ConsumeOutcome::Empty)
    ));
    tokio::time::sleep(cooloff).await;
    worker.run_once().await.expect("the job once more");
    let row = job_row(&queue.pool, &queue.refused).await;
    assert_eq!((row.status.as_str(), row.retries), ("processed", 0));
}

/// If the server lacks something, or ends the session, that says nothing about the job.
/// So the next poll takes the same one, after the pause.
#[tokio::test]
#[ignore = "requires BITMAGNET_PROCESSOR_TEST_DATABASE_URL pointing at disposable migrated PostgreSQL"]
async fn a_server_in_trouble_puts_no_job_aside() {
    for fault in [
        "RAISE EXCEPTION 'the disk is full' USING ERRCODE = '53100'",
        "PERFORM pg_terminate_backend(pg_backend_pid())",
    ] {
        let queue = Queue::with_fault(fault).await;
        let worker = queue.worker(fast_config());
        for polls in 1..=2 {
            worker.run_once().await.expect_err("the settle fails");
            assert_eq!(queue.errors(), [0, polls], "{fault}");
        }
        assert_eq!(job_status(&queue.pool, &queue.other).await, "pending");
        repair(&queue.pool).await;
        worker.run_once().await.expect("the first job");
        assert_eq!(job_status(&queue.pool, &queue.refused).await, "processed");
    }
}
