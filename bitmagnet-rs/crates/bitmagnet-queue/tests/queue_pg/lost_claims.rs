//! A job whose claim was lost, on PostgreSQL.
//!
//! Most of these write the note of the lost claim themselves, as a process does that
//! dies during its job. What a worker does that is alive is real: it is stopped, or its
//! session ends. `docs/dev/rust-rewrite/spec/lost_claims.spock` is the model.

use super::*;
use bitmagnet_queue::worker::poll_once;

/// A process has started this job, and has died.
async fn lose(pool: &PgPool, id: &str) {
    sqlx::query("SELECT public.queue_job_start_for($1, gen_random_uuid(), $2)")
        .bind(id)
        .bind(LOOP_QUEUE)
        .execute(pool)
        .await
        .expect("note a start");
}

/// Whether a claim is noted for the job, and how often it has paused. `None` without a
/// row.
async fn noted(pool: &PgPool, id: &str) -> Option<(bool, i32)> {
    sqlx::query_as("SELECT claim IS NOT NULL, pauses FROM queue_job_starts WHERE job_id = $1")
        .bind(id)
        .fetch_optional(pool)
        .await
        .expect("read the note")
}

/// How many seconds from now the job is due, to the next ten.
async fn due_in(pool: &PgPool, id: &str) -> i32 {
    sqlx::query_scalar(
        "SELECT (ceil(extract(epoch FROM run_after - clock_timestamp()) / 10) * 10)::int \
         FROM queue_jobs WHERE id = $1",
    )
    .bind(id)
    .fetch_one(pool)
    .await
    .expect("read when the job is due")
}

/// One poll of a queue that does its jobs with `handle`: what it did, and the answer.
async fn poll<H, Fut>(
    pool: &PgPool,
    handle: H,
) -> (Vec<Did>, Result<AdmittedConsumeOutcome, QueuePgError>)
where
    H: Fn(DequeuedJob) -> Fut + Sync,
    Fut: std::future::Future<Output = JobVerdict> + Send,
{
    let queue = Recorded::new(handle);
    let counts = WorkerCounts::new(LOOP_QUEUE);
    let outcome = poll_once(pool, &queue, &LOOP_PACE, &counts).await;
    (queue.did(), outcome)
}

async fn end_the_claims_session(pool: &PgPool) {
    let ended: Vec<bool> = sqlx::query_scalar(
        "SELECT pg_terminate_backend(pid) FROM pg_stat_activity \
         WHERE datname = current_database() AND state = 'idle in transaction'",
    )
    .fetch_all(pool)
    .await
    .expect("end the session of the claim");
    assert_eq!(ended, [true]);
}

fn completes(_: DequeuedJob) -> std::future::Ready<JobVerdict> {
    std::future::ready(JobVerdict::Complete)
}

/// It is as it was, but for its pause. The loop takes the next job in the same turn. A new
/// process shows how often this has happened, and not how often it has seen it.
#[tokio::test]
#[ignore = "requires the disposable migrated PostgreSQL database"]
async fn a_job_whose_claim_was_lost_pauses_and_the_next_one_runs() {
    let pool = connect().await;
    seed_loop_jobs(&pool, &["first", "second"]).await;
    lose(&pool, "first").await;
    let runs = tokio::sync::Notify::new();
    let queue = Recorded::new(|_| {
        runs.notify_one();
        std::future::ready(JobVerdict::Complete)
    });

    let (dropped, metrics) = run_loop(&pool, &queue, &LOOP_PACE, runs.notified()).await;

    assert_eq!(dropped, None);
    assert_eq!(queue.did(), [claimed("second"), ended("second")]);
    assert_eq!(
        job_row(&pool, "first").await,
        ("pending".to_owned(), 0, true)
    );
    assert_eq!(due_in(&pool, "first").await, 600);
    assert_eq!(noted(&pool, "first").await, Some((false, 1)));
    let shown = |times: u32| {
        format!("bitmagnet_queue_worker_job_lost_claims{{job_id=\"first\",queue=\"{LOOP_QUEUE}\"}} {times}\n")
    };
    assert!(metrics.contains(&shown(1)), "{metrics}");

    make_ready(&pool, "first").await;
    lose(&pool, "first").await;
    seed(&pool, "third", LOOP_QUEUE, "pending", 1, -1, 0, 2, "{}").await;
    let (_, metrics) = run_loop(&pool, &queue, &LOOP_PACE, runs.notified()).await;

    assert_eq!(queue.did()[2..], [claimed("third"), ended("third")]);
    assert!(metrics.contains(&shown(2)), "{metrics}");
}

/// After a pause the job runs. If its process dies again, the next pause is longer, also
/// if somebody has ended the last one by asking for the job. A settle starts afresh.
#[tokio::test]
#[ignore = "requires the disposable migrated PostgreSQL database"]
async fn each_pause_is_longer_until_the_job_is_settled() {
    let pool = connect().await;
    seed_loop_jobs(&pool, &["first"]).await;
    for (pauses, seconds) in [(1, 600), (2, 1_200), (3, 2_400)] {
        lose(&pool, "first").await;
        let (did, outcome) = poll(&pool, completes).await;
        assert_eq!(did, [], "after {pauses} deaths");
        let empty = AdmittedConsumeOutcome::Settled(ConsumeOutcome::Empty);
        assert_eq!(outcome.expect("a poll"), empty);
        assert_eq!(due_in(&pool, "first").await, seconds);
        assert_eq!(noted(&pool, "first").await, Some((false, pauses)));
        make_ready(&pool, "first").await;
    }

    // It fails as usual, and that is a settle.
    let fails = |_| std::future::ready(JobVerdict::Fail("no luck".to_owned()));
    let (did, _) = poll(&pool, fails).await;

    assert_eq!(did, [claimed("first"), ended("first")]);
    assert_eq!(job_row(&pool, "first").await, ("retry".to_owned(), 0, true));
    assert_eq!(noted(&pool, "first").await, None);
    make_ready(&pool, "first").await;
    lose(&pool, "first").await;
    let _ = poll(&pool, completes).await;
    assert_eq!(due_in(&pool, "first").await, 600);
}

/// The handler has its note while it runs, and nobody finds one after a stop.
#[tokio::test]
#[ignore = "requires the disposable migrated PostgreSQL database"]
async fn a_job_that_a_stop_drops_does_not_pause() {
    let pool = connect().await;
    seed_loop_jobs(&pool, &["first"]).await;
    let started = tokio::sync::Notify::new();
    let during = Mutex::new(None);
    let queue = Recorded::new(|_| async {
        *during.lock().await = noted(&pool, "first").await;
        started.notify_one();
        std::future::pending().await
    });
    let pace = Pace {
        stop_grace: Duration::from_millis(200),
        ..LOOP_PACE
    };

    let (dropped, _) = run_loop(&pool, &queue, &pace, started.notified()).await;

    assert_eq!(dropped.as_deref(), Some("first"));
    assert_eq!(*during.lock().await, Some((true, 0)));
    is_given_back(&pool, "first").await;
    assert_eq!(noted(&pool, "first").await, None);
    assert_eq!(poll(&pool, completes).await.0.len(), 2, "it runs at once");
}

/// The session that holds the claim ends under the handler, so the settle fails. The
/// worker is alive, so its claim is not a lost one.
#[tokio::test]
#[ignore = "requires the disposable migrated PostgreSQL database"]
async fn a_job_whose_settle_failed_does_not_pause() {
    let pool = connect().await;
    seed_loop_jobs(&pool, &["first"]).await;
    let ends_the_session = |_| async {
        end_the_claims_session(&pool).await;
        JobVerdict::Complete
    };

    let (did, outcome) = poll(&pool, ends_the_session).await;

    assert_eq!(did, [claimed("first")]);
    outcome.expect_err("nothing is settled");
    assert_eq!(noted(&pool, "first").await, None);
    is_given_back(&pool, "first").await;
    assert_eq!(poll(&pool, completes).await.0.len(), 2, "it runs at once");
}

/// By then another worker can have found the job and started it again. Its note stays.
#[tokio::test]
#[ignore = "requires the disposable migrated PostgreSQL database"]
async fn a_worker_takes_back_no_note_of_another() {
    let pool = connect().await;
    seed_loop_jobs(&pool, &["first"]).await;
    let loses_the_job = |_| async {
        end_the_claims_session(&pool).await;
        lose(&pool, "first").await;
        JobVerdict::Complete
    };

    let (_, outcome) = poll(&pool, loses_the_job).await;

    outcome.expect_err("nothing is settled");
    assert_eq!(noted(&pool, "first").await, Some((true, 0)));
}

/// A handler that leaves its job has not died either.
#[tokio::test]
#[ignore = "requires the disposable migrated PostgreSQL database"]
async fn a_job_that_its_handler_leaves_does_not_pause() {
    let pool = connect().await;
    seed_loop_jobs(&pool, &["first"]).await;
    for _ in 0..2 {
        let leaves = |_| std::future::ready(JobVerdict::Abstain("not mine".to_owned()));
        assert_eq!(
            poll(&pool, leaves).await.0,
            [claimed("first"), ended("first")]
        );
        assert_eq!(noted(&pool, "first").await, None);
    }
}

/// Nobody could tell later that the job has run. So it doesn't, and is as it was.
#[tokio::test]
#[ignore = "requires the disposable migrated PostgreSQL database"]
async fn a_handler_does_not_run_without_its_note() {
    let pool = connect().await;
    seed_loop_jobs(&pool, &["first"]).await;
    sqlx::raw_sql(
        "CREATE FUNCTION refuse_the_note() RETURNS trigger LANGUAGE plpgsql AS \
         $$ BEGIN RAISE insufficient_privilege; END $$; \
         CREATE TRIGGER refuse_the_note BEFORE INSERT ON queue_job_starts \
         FOR EACH ROW EXECUTE FUNCTION refuse_the_note();",
    )
    .execute(&pool)
    .await
    .expect("refuse notes");
    let (did, outcome) = poll(&pool, completes).await;
    // Before anything can fail here.
    sqlx::query("DROP FUNCTION refuse_the_note() CASCADE")
        .execute(&pool)
        .await
        .expect("allow notes");

    assert_eq!(did, []);
    let Err(QueuePgError::NotNoted(error)) = outcome else {
        panic!("{outcome:?}");
    };
    assert_insufficient_privilege(error);
    is_given_back(&pool, "first").await;
}

/// A deadline doesn't move, so a pause would help nobody.
#[tokio::test]
#[ignore = "requires the disposable migrated PostgreSQL database"]
async fn a_late_job_fails_also_if_its_claim_was_lost() {
    let pool = connect().await;
    seed_loop_jobs(&pool, &["first"]).await;
    sqlx::query("UPDATE queue_jobs SET deadline = clock_timestamp() - interval '1 minute'")
        .execute(&pool)
        .await
        .expect("make the job late");
    lose(&pool, "first").await;

    let (did, _) = poll(&pool, completes).await;

    assert_eq!(did, [ended("first")]);
    assert_eq!(job_row(&pool, "first").await.0, "failed");
    assert_eq!(noted(&pool, "first").await, None);
}

/// The worker in Go settles a job and leaves the note of a claim that was lost before.
#[tokio::test]
#[ignore = "requires the disposable migrated PostgreSQL database"]
async fn a_note_from_before_the_last_settle_says_nothing() {
    let pool = connect().await;
    seed_loop_jobs(&pool, &["first"]).await;
    lose(&pool, "first").await;
    sqlx::query("UPDATE queue_jobs SET status = 'retry', ran_at = clock_timestamp()")
        .execute(&pool)
        .await
        .expect("settle the job as Go does");

    let (did, _) = poll(&pool, completes).await;

    assert_eq!(did, [claimed("first"), ended("first")]);
    assert_eq!(noted(&pool, "first").await, None);
}

/// The notes have no foreign key to the jobs, so the cleanup looks after them.
#[tokio::test]
#[ignore = "requires the disposable migrated PostgreSQL database"]
async fn the_cleanup_removes_the_notes_of_jobs_that_are_gone() {
    let pool = connect().await;
    let jobs = ["old", "waits", "reused", "held by another cleanup"];
    seed_loop_jobs(&pool, &jobs).await;
    sqlx::query(
        "UPDATE queue_jobs SET status = 'processed', ran_at = clock_timestamp() - interval '8 days' \
         WHERE id = 'old'",
    )
    .execute(&pool)
    .await
    .expect("finish a job long ago");
    for id in jobs {
        lose(&pool, id).await;
    }
    sqlx::query("DELETE FROM queue_jobs WHERE id IN ('reused', 'held by another cleanup')")
        .execute(&pool)
        .await
        .expect("delete two jobs without their notes");
    // A replacement in a different queue has its own note. The cleanup can
    // remove the old one even though the same job ID exists again.
    seed(
        &pool,
        "reused",
        PROCESS_TORRENT,
        "pending",
        0,
        -1,
        0,
        2,
        "{}",
    )
    .await;
    let lost: Option<i32> = sqlx::query_scalar("SELECT public.queue_job_lost_claim('reused')")
        .fetch_one(&pool)
        .await
        .expect("look for the new job's note");
    assert_eq!(lost, None);
    sqlx::raw_sql(
        "SELECT public.queue_job_start('reused', gen_random_uuid()); \
         SELECT public.queue_job_start_settled('reused')",
    )
    .execute(&pool)
    .await
    .expect("note and settle the new job");
    let remaining: Vec<String> =
        sqlx::query_scalar("SELECT queue FROM public.queue_job_starts WHERE job_id = 'reused'")
            .fetch_all(&pool)
            .await
            .expect("look for the old job's note");
    assert_eq!(remaining, [LOOP_QUEUE]);

    let mut another = pool.begin().await.expect("begin");
    sqlx::query("SELECT FROM queue_job_starts WHERE job_id LIKE 'held%' FOR UPDATE")
        .execute(&mut *another)
        .await
        .expect("hold a note");
    let clean_up = async || -> (i64, Vec<String>) {
        let deleted = sqlx::query_scalar("SELECT deleted FROM queue_delete_overdue_jobs()");
        let deleted = tokio::time::timeout(Duration::from_secs(20), deleted.fetch_one(&pool));
        let deleted = deleted.await.expect("it waits for nobody");
        let left = sqlx::query_scalar("SELECT job_id FROM queue_job_starts ORDER BY job_id");
        let left = left.fetch_all(&pool).await.expect("read the notes");
        (deleted.expect("clean up"), left)
    };

    let left = ["held by another cleanup", "waits"].map(str::to_owned);
    assert_eq!(clean_up().await, (1, left.to_vec()));
    another.rollback().await.expect("let go");
    assert_eq!(clean_up().await, (0, vec!["waits".to_owned()]));
}

/// A custom queue has no worker role of its own. Exercise both connections of a
/// claim as a caller that owns neither the tables nor the functions.
#[tokio::test]
#[ignore = "requires the disposable migrated PostgreSQL database"]
async fn a_custom_queue_uses_the_rights_of_its_caller() {
    let pool = connect().await;
    seed_loop_jobs(&pool, &["custom"]).await;
    lose(&pool, "custom").await;
    let role = format!("rights_test_custom_{}", std::process::id());
    let run = async |statement: String| {
        sqlx::raw_sql(sqlx::AssertSqlSafe(statement))
            .execute(&pool)
            .await
            .unwrap();
    };
    run(format!(
        "CREATE ROLE {role}; \
         GRANT USAGE ON SCHEMA public TO {role}; \
         GRANT SELECT, UPDATE ON public.queue_jobs TO {role}; \
         GRANT SELECT, INSERT, UPDATE, DELETE ON public.queue_job_starts TO {role}"
    ))
    .await;
    let options = PgConnectOptions::from_str(&database_url())
        .unwrap()
        .options([("role", role.as_str())]);
    let caller = PgPoolOptions::new().connect_with(options).await.unwrap();
    let (_, refused) = poll(&caller, completes).await;
    let before = noted(&pool, "custom").await;
    run(format!(
        "GRANT EXECUTE ON FUNCTION \
           public.queue_job_note_queue(text, text), \
           public.queue_job_start_for(text, uuid, text), \
           public.queue_job_start_undone_for(text, uuid, text), \
           public.queue_job_start_settled_for(text, text), \
           public.queue_job_lost_claim_for(text, text), \
           public.queue_job_pause_for(text, bigint, text) TO {role}"
    ))
    .await;
    let (_, paused) = poll(&caller, completes).await;
    let after_pause = noted(&pool, "custom").await;
    make_ready(&pool, "custom").await;
    let leaves = |_| std::future::ready(JobVerdict::Abstain("not mine".into()));
    let (_, left) = poll(&caller, leaves).await;
    let after_undo = noted(&pool, "custom").await;
    let (_, settled) = poll(&caller, completes).await;
    caller.close().await;
    run(format!("DROP OWNED BY {role}; DROP ROLE {role}")).await;

    assert_queue_database_code(refused.unwrap_err(), "42501");
    assert_eq!(before, Some((true, 0)));
    assert_eq!(
        paused.unwrap(),
        AdmittedConsumeOutcome::Settled(ConsumeOutcome::Empty)
    );
    assert_eq!(after_pause, Some((false, 1)));
    assert!(matches!(
        left.unwrap(),
        AdmittedConsumeOutcome::Abstained { .. }
    ));
    assert_eq!(after_undo, after_pause);
    assert!(matches!(
        settled.unwrap(),
        AdmittedConsumeOutcome::Settled(ConsumeOutcome::Processed { .. })
    ));
    assert_eq!(
        job_row(&pool, "custom").await,
        ("processed".into(), 0, true)
    );
    assert_eq!(noted(&pool, "custom").await, None);
}
