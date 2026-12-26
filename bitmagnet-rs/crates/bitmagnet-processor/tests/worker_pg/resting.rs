//! How long PostgreSQL keeps a claim whose job runs.
//!
//! The model of a worker whose connections fall silent is
//! `docs/dev/rust-rewrite/spec/silent_claims.spock`. There a closed connection ends a claim. Here nobody
//! tells PostgreSQL that, and the limit of the worker's role does.

use sqlx::Connection as _;

use super::roles::Roles;
use super::*;

/// Long enough for a claim, and much shorter than a job may take.
const LIMIT: &str = "2s";

#[tokio::test]
#[ignore = "requires BITMAGNET_PROCESSOR_TEST_DATABASE_URL pointing at disposable migrated PostgreSQL"]
async fn a_claim_ends_by_the_limit_of_its_role_and_another_worker_gets_the_job() {
    let pool = connect().await;
    reset(&pool).await;
    seed_fixture_torrents(&pool).await;
    let id = enqueue(&QueueStore::new(pool.clone()), &supported_params(&[HASH_A])).await;
    let before = job_row(&pool, &id).await;

    let url = std::env::var(TEST_DATABASE_URL).expect("a migrated database");
    let (roles, program) = Roles::make(&url, "process_torrent.sql")
        .await
        .expect("make the worker's role");
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "ALTER ROLE {TEST_DATABASE_NAME}_runtime \
         SET idle_in_transaction_session_timeout = '{LIMIT}'"
    )))
    .execute(&pool)
    .await
    .expect("give the role a limit");
    let program = PgPoolOptions::new()
        .max_connections(2)
        .connect(&program)
        .await
        .expect("connect as the worker");

    let is_free = async || {
        sqlx::query("SELECT FROM queue_jobs WHERE id = $1 FOR UPDATE SKIP LOCKED")
            .bind(&id)
            .fetch_optional(&pool)
            .await
            .expect("try to claim it")
            .is_some()
    };
    let lock = stall_handlers(&pool).await;
    let first = worker(&program, fast_config());
    let ends_during_the_job = async {
        wait_until_a_handler_is_stalled(&pool).await;
        assert!(!is_free().await, "the claim rests");
        let since = std::time::Instant::now();
        while !is_free().await {
            assert!(since.elapsed() < Duration::from_secs(20), "it never ends");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        // The job itself goes on, and hears of it when it settles.
        lock.rollback().await.expect("let the job go on");
    };
    let (polled, ()) = tokio::join!(first.run_once(), ends_during_the_job);
    assert!(polled.is_err(), "it has lost its claim: {polled:?}");
    assert_eq!(job_row(&pool, &id).await, before);

    let second = worker(&pool, fast_config()).run_once().await;
    assert!(
        matches!(
            second,
            Ok(AdmittedConsumeOutcome::Settled(ConsumeOutcome::Processed { ref job })) if job.id == id
        ),
        "{second:?}"
    );

    program.close().await;
    let mut admin = sqlx::PgConnection::connect(&url).await.expect("connect");
    roles.drop(&mut admin).await.expect("drop the role");
}
