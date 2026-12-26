//! One case for each thing that [`ensure_jobs_due_now`] promises, and for what the
//! function does not do to those who leave its last argument out.
//!
//! [`ensure_jobs_due_now`]: bitmagnet_queue::ensure_jobs_due_now

use std::slice;
use std::time::Duration;

use bitmagnet_queue::{
    ensure_jobs_after_commit, AdmittedConsumeOutcome, JobVerdict, ProcessTorrentAdmission,
    QueueJob, QueuePgError, QueueStore,
};
use sqlx::AssertSqlSafe;

use super::caller::{ensure_due_now, job, Asks, Caller, Insert, Stop};
use super::cases::{active_numbers, id_of, inserted, list, look_while, numbered, sqlstate, A, B};
use super::consume::consume_process_torrent;
use super::database::Database;
use super::worker::{End, Worker};

/// A row, as far as it matters when a worker takes it.
#[derive(Debug, PartialEq, Eq, sqlx::FromRow)]
struct Row {
    status: String,
    retries: i32,
    priority: i32,
    /// In hours from now, and 0 for one that is due.
    due_in: i32,
}

/// What [`add_failed`] adds.
fn failed() -> Row {
    Row {
        status: "retry".to_owned(),
        retries: 2,
        priority: 10,
        due_in: 6,
    }
}

/// What a new job for a user looks like.
fn new() -> Row {
    Row {
        status: "pending".to_owned(),
        retries: 0,
        priority: 0,
        due_in: 0,
    }
}

/// The job has used up its tries but the last, which is in six hours.
pub(super) async fn add_failed(database: &Database, job: &QueueJob, number: usize) {
    sqlx::query(
        "INSERT INTO queue_jobs (fingerprint, queue, status, payload, retries, max_retries, \
         run_after, archival_duration, created_at, priority) \
         VALUES ($1, 'process_torrent', 'retry', $2::jsonb, 2, 2, now() + interval '6 hours', \
                 '7 days', now(), 10)",
    )
    .bind(numbered(job, number))
    .bind(&job.payload)
    .execute(&database.pool)
    .await
    .expect("add a job that has failed");
}

/// The active job with this number.
async fn row(database: &Database, job: &QueueJob, number: usize) -> Row {
    sqlx::query_as(
        "SELECT status::text, retries::integer, priority, \
         greatest(0, ceil(extract(epoch FROM run_after - now()) / 3600))::integer AS due_in \
         FROM queue_jobs WHERE fingerprint = $1 AND status IN ('pending', 'retry')",
    )
    .bind(numbered(job, number))
    .fetch_one(&database.pool)
    .await
    .expect("read the job")
}

async fn start(database: &Database, name: &str, asks: Asks, torrents: &[&str]) -> Caller {
    Caller::start(database, name, asks, vec![list(torrents)])
        .await
        .expect("start a caller")
}

/// The crawler holds the job that waits, a user asks for it, and both commit.
/// Returns the active jobs.
async fn beside_the_crawler(purpose: &str, asks: Asks) -> Vec<(usize, Row)> {
    let database = Database::copy(purpose).await;
    let job = job(&list(&[A]));
    add_failed(&database, &job, 1).await;
    let mut crawler = start(&database, "crawler", Asks::EnsuresJobs, &[A]).await;
    let stops = crawler.finish_asking(&database).await.unwrap();
    assert_eq!(stops, [inserted(&job, 1, Insert::Refused), Stop::Commits]);

    let mut user = start(&database, "user", asks, &[A]).await;
    user.finish_asking(&database).await.unwrap();
    user.commit().await.unwrap();
    crawler.commit().await.unwrap();
    let mut rows = Vec::new();
    for number in active_numbers(&database, &job).await {
        rows.push((number, row(&database, &job, number).await));
    }
    database.drop().await;
    rows
}

/// Why this is one function: a statement of its own passes over the job, because
/// the crawler holds it, and the function takes it as it is. So the user hears that
/// it is done, and nothing happens for six hours.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_QUEUE_TEST_DATABASE_URL"]
async fn in_two_statements_no_job_may_be_due() {
    for asks in [Asks::PullsThenEnsures, Asks::EnsuresThenPulls] {
        let rows = beside_the_crawler("two_statements", asks).await;
        assert_eq!(rows, [(1, failed())], "{asks:?}");
    }
}

/// The job stays as it is, since the crawler holds it, and there is one that is due.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_QUEUE_TEST_DATABASE_URL"]
async fn a_job_is_due_though_the_crawler_holds_one_that_waits() {
    let rows = beside_the_crawler("due_beside", Asks::EnsuresDueJobs).await;
    assert_eq!(rows, [(1, failed()), (2, new())]);
}

/// Without anybody else, the job itself becomes due, and there is no copy.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_QUEUE_TEST_DATABASE_URL"]
async fn a_job_that_has_failed_becomes_like_a_new_one() {
    let database = Database::copy("due_alone").await;
    let jobs = [job(&list(&[A])), job(&list(&[B]))];
    for job in &jobs {
        add_failed(&database, job, 1).await;
    }
    let mut user = start(&database, "user", Asks::EnsuresDueJobs, &[A]).await;
    user.finish_asking(&database).await.unwrap();
    // Nothing of it before the commit.
    assert_eq!(row(&database, &jobs[0], 1).await, failed());
    user.commit().await.unwrap();
    assert_eq!(row(&database, &jobs[0], 1).await, new());
    assert_eq!(row(&database, &jobs[1], 1).await, failed(), "another job");
    assert_eq!(database.active_jobs().await.len(), 2);
    database.drop().await;
}

/// The job runs when the look reads the queue, and fails before the look comes to its
/// row. The look takes what the worker has left, so there is no copy.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_QUEUE_TEST_DATABASE_URL"]
async fn a_job_that_fails_during_the_look_becomes_due() {
    let database = Database::copy("due_since").await;
    database.pause_looks().await;
    let (job, mut worker) = (job(&list(&[A])), Worker::rust());
    let mut crawler = start(&database, "crawler", Asks::EnsuresJobs, &[A]).await;
    crawler.finish_asking(&database).await.unwrap();
    crawler.commit().await.unwrap();
    let id = id_of(&database, &job, 1).await;
    assert!(worker.claim(&database, &id).await.unwrap());

    let mut user = start(&database, "user", Asks::EnsuresDueJobs, &[A]).await;
    let refused = inserted(&job, 1, Insert::Refused);
    assert_eq!(user.stop(&database).await.unwrap(), refused);
    let stop = look_while(&database, &mut user, async {
        worker.end(&database, &id, End::Failed).await.unwrap();
        let left = row(&database, &job, 1).await;
        assert!(left.status == "retry" && left.due_in > 0, "{left:?}");
    })
    .await;
    assert_eq!(stop, Stop::Commits);
    user.commit().await.unwrap();
    assert_eq!(row(&database, &job, 1).await, new());
    assert_eq!(active_numbers(&database, &job).await, [1]);
    worker.abandon().await.unwrap();
    database.drop().await;
}

/// Somebody who leaves the argument out changes nothing in a job that waits.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_QUEUE_TEST_DATABASE_URL"]
async fn the_crawler_leaves_a_job_as_it_is() {
    let database = Database::copy("due_off").await;
    let job = job(&list(&[A]));
    add_failed(&database, &job, 1).await;
    // `xmin` changes with every update, also with one to the same values.
    let whole = "SELECT to_jsonb(queue_jobs)::text || xmin::text FROM queue_jobs";
    let read = async || -> Vec<String> {
        sqlx::query_scalar(whole)
            .fetch_all(&database.pool)
            .await
            .unwrap()
    };
    let before = read().await;
    let store = QueueStore::new(database.pool.clone());
    store.ensure_jobs(slice::from_ref(&job)).await.unwrap();
    assert_eq!(read().await, before);
    database.drop().await;
}

/// A tie can go either way. Only the chosen copy gets its tries back.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_QUEUE_TEST_DATABASE_URL"]
async fn a_user_makes_one_of_two_tied_copies_due() {
    let database = Database::copy("due_tie").await;
    let job = job(&list(&[A]));
    for number in [1, 2] {
        add_failed(&database, &job, number).await;
    }
    sqlx::query("UPDATE queue_jobs SET run_after = now() + interval '6 hours'")
        .execute(&database.pool)
        .await
        .unwrap();

    let mut transaction = database.pool.begin().await.unwrap();
    ensure_due_now(&mut transaction, slice::from_ref(&job))
        .await
        .unwrap();
    for number in [1, 2] {
        assert_eq!(row(&database, &job, number).await, failed());
    }
    transaction.commit().await.unwrap();
    let rows = [row(&database, &job, 1).await, row(&database, &job, 2).await];
    assert!(
        rows == [new(), failed()] || rows == [failed(), new()],
        "a tie must make exactly one job due, got {rows:?}"
    );
    assert_eq!(database.active_jobs().await.len(), 2);
    database.drop().await;
}

/// A job that is due already, and comes first, does not get behind others.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_QUEUE_TEST_DATABASE_URL"]
async fn a_job_that_waits_never_gets_later() {
    let database = Database::copy("due_before").await;
    let job = job(&list(&[A]));
    add_failed(&database, &job, 1).await;
    sqlx::query("UPDATE queue_jobs SET priority = -5, run_after = '2001-01-01Z'")
        .execute(&database.pool)
        .await
        .unwrap();
    let mut transaction = database.pool.begin().await.unwrap();
    ensure_due_now(&mut transaction, slice::from_ref(&job))
        .await
        .unwrap();
    transaction.commit().await.unwrap();
    let kept: (i32, bool) =
        sqlx::query_as("SELECT priority, run_after = '2001-01-01Z' FROM queue_jobs")
            .fetch_one(&database.pool)
            .await
            .unwrap();
    assert_eq!(kept, (-5, true));
    database.drop().await;
}

/// Due is not enough: a worker takes every new job before one that has failed. In a
/// queue that never gets empty, a retry would not run at all.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_QUEUE_TEST_DATABASE_URL"]
async fn a_worker_takes_the_job_of_a_user_with_a_better_priority_first() {
    let database = Database::copy("due_first").await;
    let crawled = job(&list(&[B]));
    let asked = QueueJob {
        priority: -1,
        ..job(&list(&[A]))
    };
    let store = QueueStore::new(database.pool.clone());
    store.ensure_jobs(slice::from_ref(&crawled)).await.unwrap();
    add_failed(&database, &asked, 1).await;
    let mut transaction = database.pool.begin().await.unwrap();
    ensure_due_now(&mut transaction, slice::from_ref(&asked))
        .await
        .unwrap();
    transaction.commit().await.unwrap();

    let mut taken = Vec::new();
    for _ in 0..2 {
        let took = consume_process_torrent(&store, ProcessTorrentAdmission::Sole, &[], |job| {
            taken.push(job.fingerprint);
            async { JobVerdict::Complete }
        })
        .await
        .unwrap();
        assert!(
            matches!(took, AdmittedConsumeOutcome::Settled(_)),
            "{took:?}"
        );
    }
    assert_eq!(taken, [asked.fingerprint, crawled.fingerprint]);
    database.drop().await;
}

/// A job that runs is not touched, or it would run twice, and neither is one that
/// has ended. Each time there is a copy.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_QUEUE_TEST_DATABASE_URL"]
async fn a_job_that_runs_or_has_ended_is_left_alone() {
    let database = Database::copy("due_runs").await;
    let (job, mut worker) = (job(&list(&[A])), Worker::rust());
    // `xmin` changes with every update, also with one to the same values.
    let whole = async |id: &str| -> String {
        sqlx::query_scalar(
            "SELECT to_jsonb(queue_jobs)::text || xmin::text FROM queue_jobs WHERE id = $1",
        )
        .bind(id)
        .fetch_one(&database.pool)
        .await
        .unwrap()
    };
    let copied = [
        inserted(&job, 1, Insert::Refused),
        inserted(&job, 2, Insert::Added),
        Stop::Commits,
    ];
    add_failed(&database, &job, 1).await;
    let first = id_of(&database, &job, 1).await;
    assert!(worker.claim(&database, &first).await.unwrap());
    let runs = whole(&first).await;

    let mut user = start(&database, "user", Asks::EnsuresDueJobs, &[A]).await;
    let stops = user.finish_asking(&database).await.unwrap();
    assert_eq!(stops, copied, "beside one that runs");
    user.commit().await.unwrap();
    assert_eq!(whole(&first).await, runs);
    assert_eq!(row(&database, &job, 2).await, new());

    // The copy ends, and the first one still runs.
    let second = id_of(&database, &job, 2).await;
    assert!(worker.claim(&database, &second).await.unwrap());
    let end = End::Done { left: Vec::new() };
    worker.end(&database, &second, end).await.unwrap();
    let ended = whole(&second).await;
    let mut user = start(&database, "user", Asks::EnsuresDueJobs, &[A]).await;
    let stops = user.finish_asking(&database).await.unwrap();
    assert_eq!(stops, copied, "beside one that has ended");
    user.commit().await.unwrap();
    assert_eq!((whole(&first).await, whole(&second).await), (runs, ended));
    assert_eq!(active_numbers(&database, &job).await, [1, 2]);

    let end = End::Done { left: Vec::new() };
    worker.end(&database, &first, end).await.unwrap();
    assert_eq!(active_numbers(&database, &job).await, [2]);
    database.drop().await;
}

/// The other way round, the crawler waits for the user's transaction, and then
/// needs no job of its own.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_QUEUE_TEST_DATABASE_URL"]
async fn the_crawler_waits_for_a_user_who_has_the_job() {
    let database = Database::copy("due_waits").await;
    let job = job(&list(&[A]));
    add_failed(&database, &job, 1).await;
    let mut user = start(&database, "user", Asks::EnsuresDueJobs, &[A]).await;
    user.finish_asking(&database).await.unwrap();

    let mut crawler = start(&database, "crawler", Asks::EnsuresJobs, &[A]).await;
    let blocked = inserted(&job, 1, Insert::Blocked);
    assert_eq!(crawler.stop(&database).await.unwrap(), blocked);
    let mut worker = Worker::rust();
    let id = id_of(&database, &job, 1).await;
    let claimed = worker.claim_as_it_is(&database, &id, Vec::new()).await;
    assert!(!claimed.unwrap(), "it was claimed before the commit");
    user.commit().await.unwrap();

    let stops = crawler.finish_asking(&database).await.unwrap();
    assert_eq!(stops, [inserted(&job, 1, Insert::Refused), Stop::Commits]);
    crawler.commit().await.unwrap();
    assert_eq!(active_numbers(&database, &job).await, [1]);
    let claimed = worker.claim_as_it_is(&database, &id, Vec::new()).await;
    assert!(claimed.unwrap(), "it is not due");
    worker.abandon().await.unwrap();
    database.drop().await;
}

/// A lock on a job that waits counts here, and does not for the crawler. So with 100
/// of them there is no copy left for a user.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_QUEUE_TEST_DATABASE_URL"]
async fn a_hundred_jobs_that_others_hold_are_the_limit() {
    let database = Database::copy("due_limit").await;
    let job = job(&list(&[A]));
    for number in 1..=99 {
        add_failed(&database, &job, number).await;
    }
    let lock = "SELECT FROM queue_jobs FOR SHARE";
    let mut others = database.pool.begin().await.unwrap();
    sqlx::query(lock).execute(&mut *others).await.unwrap();
    let ask = async || {
        let mut transaction = database.pool.begin().await?;
        ensure_due_now(&mut transaction, slice::from_ref(&job)).await?;
        transaction.commit().await?;
        Ok::<_, QueuePgError>(())
    };
    ask().await.unwrap();
    assert_eq!(row(&database, &job, 100).await, new());

    sqlx::query(lock).execute(&mut *others).await.unwrap();
    assert_eq!(sqlstate(ask().await), "53400");
    let store = QueueStore::new(database.pool.clone());
    store.ensure_jobs(slice::from_ref(&job)).await.unwrap();
    assert_eq!(active_numbers(&database, &job).await.len(), 100);
    others.rollback().await.unwrap();
    ask().await.unwrap();
    database.drop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_QUEUE_TEST_DATABASE_URL"]
async fn a_delay_is_refused_before_the_first_statement() {
    let database = Database::copy("due_delay").await;
    let good = job(&list(&[A]));
    let late = QueueJob {
        delay: Duration::from_secs(1),
        ..job(&list(&[B]))
    };
    let mut transaction = database.pool.begin().await.unwrap();
    let refused = ensure_due_now(&mut transaction, &[good, late]).await;
    assert!(
        matches!(refused, Err(QueuePgError::InvalidProducerJob(_))),
        "{refused:?}"
    );
    transaction.commit().await.unwrap();
    assert_eq!(database.active_jobs().await, []);
    database.drop().await;
}

/// There is one function of that name, so a call without the last argument is not
/// ambiguous. The crawler's role and the worker's call it as before, and may not
/// ask for more.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_QUEUE_TEST_DATABASE_URL"]
async fn each_role_needs_the_rights_of_what_it_asks_for() {
    // Roles belong to the server, so their names have to be free.
    let crawler = format!("due_now_crawler_{}", std::process::id());
    let worker = format!("due_now_worker_{}", std::process::id());
    let api = format!("due_now_api_{}", std::process::id());
    let database = Database::copy("due_role").await;
    let of_that_name: Vec<String> = sqlx::query_scalar(
        "SELECT pg_get_function_arguments(oid) FROM pg_proc \
         WHERE proname = 'ensure_process_torrent_jobs'",
    )
    .fetch_all(&database.pool)
    .await
    .unwrap();
    assert_eq!(of_that_name.len(), 1, "{of_that_name:?}");

    let run = async |sql: String| {
        let done = sqlx::raw_sql(AssertSqlSafe(sql)).execute(&database.pool);
        done.await.unwrap();
    };
    run(
        include_str!("../../../../../testdata/roles/process_torrent.sql")
            .replace("{runtime}", &worker),
    )
    .await;
    run(format!(
        "CREATE ROLE {crawler}; CREATE ROLE {api}; \
         GRANT SELECT, INSERT, UPDATE (run_after) ON queue_jobs TO {crawler}; \
         GRANT SELECT, INSERT, UPDATE (status, retries, run_after, priority) \
         ON queue_jobs TO {api}"
    ))
    .await;
    let job = job(&list(&[A]));
    let ask_as = async |role: &str, due_now: bool| {
        let mut transaction = database.pool.begin().await?;
        sqlx::raw_sql(AssertSqlSafe(format!("SET LOCAL ROLE {role}")))
            .execute(&mut *transaction)
            .await?;
        let jobs = slice::from_ref(&job);
        if due_now {
            ensure_due_now(&mut transaction, jobs).await?;
        } else {
            ensure_jobs_after_commit(&mut transaction, jobs).await?;
        }
        transaction.commit().await?;
        Ok::<_, QueuePgError>(())
    };
    add_failed(&database, &job, 1).await;
    for program in [&crawler, &worker] {
        ask_as(program, false).await.unwrap();
        let Err(refused) = ask_as(program, true).await else {
            panic!("{program} may ask for a job that is due now");
        };
        let said = format!("{refused:?}");
        assert!(
            said.contains("permission denied for table queue_jobs"),
            "{said}"
        );
        assert_eq!(sqlstate(Err(refused)), "42501");
    }
    ask_as(&api, false).await.unwrap();
    assert_eq!(row(&database, &job, 1).await, failed());
    ask_as(&api, true).await.unwrap();
    assert_eq!(row(&database, &job, 1).await, new());
    assert_eq!(active_numbers(&database, &job).await, [1]);

    run(format!(
        "DROP OWNED BY {crawler}, {worker}, {api}; DROP ROLE {crawler}, {worker}, {api}"
    ))
    .await;
    database.drop().await;
}
