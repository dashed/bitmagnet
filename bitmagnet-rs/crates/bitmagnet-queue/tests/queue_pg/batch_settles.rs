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
