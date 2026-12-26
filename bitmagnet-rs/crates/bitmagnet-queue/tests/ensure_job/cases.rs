//! One case for each thing that [`ensure_jobs_after_commit`] promises.

use std::future::Future;
use std::slice;
use std::time::Duration;

use bitmagnet_queue::{
    ensure_jobs_after_commit, fingerprint, new_queue_job, process_torrent_job,
    ProcessTorrentParams, ProtocolId, QueueJob, QueueJobOptions, QueuePgError, QueueStore,
    PROCESS_TORRENT,
};
use sqlx::{AssertSqlSafe, Connection as _, PgPool};

use super::caller::{job, Asks, Caller, Insert, Stop};
use super::database::Database;
use super::worker::{End, Worker};

pub(super) const A: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
pub(super) const B: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";

pub(super) fn list(torrents: &[&str]) -> Vec<String> {
    torrents
        .iter()
        .map(|torrent| (*torrent).to_owned())
        .collect()
}

/// The fingerprint of a copy, as the documentation defines it.
pub(super) fn numbered(job: &QueueJob, number: usize) -> String {
    match number {
        1 => job.fingerprint.clone(),
        _ => fingerprint(&job.queue, &format!("{}#{number}", job.payload)),
    }
}

pub(super) fn inserted(job: &QueueJob, number: usize, result: Insert) -> Stop {
    Stop::Inserted {
        fingerprint: numbered(job, number)[..16].to_owned(),
        result,
    }
}

async fn call(database: &Database, name: &str, jobs: &[&[&str]]) -> Caller {
    let jobs = jobs.iter().map(|torrents| list(torrents)).collect();
    Caller::start(database, name, Asks::EnsuresJobs, jobs)
        .await
        .expect("start a caller")
}

/// Someone has asked for a job for these torrents, and committed.
async fn ask(database: &Database, name: &str, torrents: &[&str]) -> Vec<Stop> {
    let mut caller = call(database, name, &[torrents]).await;
    let stops = caller.finish_asking(database).await.expect("ask");
    caller.commit().await.expect("commit");
    stops
}

/// The ID of the active job with this number.
pub(super) async fn id_of(database: &Database, job: &QueueJob, number: usize) -> String {
    let wanted = numbered(job, number);
    let active = database.active_jobs().await;
    let found = active.iter().find(|job| job.fingerprint == wanted);
    found
        .unwrap_or_else(|| panic!("no number {number} in {active:?}"))
        .id
        .clone()
}

pub(super) async fn active_numbers(database: &Database, job: &QueueJob) -> Vec<usize> {
    let mut numbers: Vec<_> = (database.active_jobs().await.iter())
        .map(|active| {
            (1..=100)
                .find(|number| numbered(job, *number) == active.fingerprint)
                .expect("a job for the same torrents")
        })
        .collect();
    numbers.sort_unstable();
    numbers
}

/// No worker gets a job that waits before the commit, so it reads the change.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_QUEUE_TEST_DATABASE_URL"]
async fn a_job_that_waits_is_held_until_the_commit() {
    let database = Database::copy("held").await;
    let (job, mut worker) = (job(&list(&[A])), Worker::rust());
    ask(&database, "one", &[A]).await;
    let id = id_of(&database, &job, 1).await;

    let mut two = call(&database, "two", &[&[A]]).await;
    let stops = two.finish_asking(&database).await.unwrap();
    assert_eq!(stops, [inserted(&job, 1, Insert::Refused), Stop::Commits]);
    assert!(
        !worker.claim(&database, &id).await.unwrap(),
        "it was claimed"
    );
    two.commit().await.unwrap();

    assert!(
        worker.claim(&database, &id).await.unwrap(),
        "it still waits"
    );
    assert_eq!(database.changes().await[A], 2);
    let end = End::Done { left: Vec::new() };
    worker.end(&database, &id, end).await.unwrap();
    assert_eq!(database.active_jobs().await, []);
    database.drop().await;
}

/// A job that runs may have read the torrents before. It is not waited for.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_QUEUE_TEST_DATABASE_URL"]
async fn a_job_that_runs_gets_a_copy_and_the_next_caller_finds_it() {
    let database = Database::copy("copy").await;
    let (job, mut worker) = (job(&list(&[A, B])), Worker::rust());
    ask(&database, "one", &[A, B]).await;
    let first = id_of(&database, &job, 1).await;
    assert!(worker.claim(&database, &first).await.unwrap());

    let stops = ask(&database, "two", &[A, B]).await;
    let copied = [
        inserted(&job, 1, Insert::Refused),
        inserted(&job, 2, Insert::Added),
        Stop::Commits,
    ];
    assert_eq!(stops, copied);
    let same: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM (SELECT DISTINCT queue, payload::text, max_retries, priority, \
         archival_duration, status::text FROM queue_jobs) AS jobs",
    )
    .fetch_one(&database.pool)
    .await
    .unwrap();
    assert_eq!(same, 1, "the copy differs in more than its fingerprint");
    // Go's worker can't read an interval that has days. For `=`, 7 days are 168 hours.
    let kept: Vec<String> = sqlx::query_scalar("SELECT archival_duration::text FROM queue_jobs")
        .fetch_all(&database.pool)
        .await
        .unwrap();
    assert_eq!(kept, ["168:00:00", "168:00:00"]);

    let stops = ask(&database, "three", &[A, B]).await;
    assert_eq!(stops, [inserted(&job, 1, Insert::Refused), Stop::Commits]);
    assert_eq!(active_numbers(&database, &job).await, [1, 2]);

    // Both run at once, and a third is needed.
    let second = id_of(&database, &job, 2).await;
    assert!(worker.claim(&database, &second).await.unwrap());
    let stops = ask(&database, "one", &[A, B]).await;
    assert_eq!(stops[1], inserted(&job, 3, Insert::Added));

    // Number 2 has ended, and is free again.
    let end = End::Done { left: Vec::new() };
    worker.end(&database, &second, end).await.unwrap();
    let third = id_of(&database, &job, 3).await;
    assert!(worker.claim(&database, &third).await.unwrap());
    let stops = ask(&database, "two", &[A, B]).await;
    assert_eq!(stops, copied);
    worker.abandon().await.unwrap();
    database.drop().await;
}

/// Someone else adds the copy that the caller wants to add, and commits it. That
/// is a job that waits, so it is held like any other.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_QUEUE_TEST_DATABASE_URL"]
async fn a_copy_that_another_adds_first_is_held_until_the_commit() {
    let database = Database::copy("others").await;
    let (job, mut worker) = (job(&list(&[A])), Worker::rust());
    ask(&database, "one", &[A]).await;
    let first = id_of(&database, &job, 1).await;
    assert!(worker.claim(&database, &first).await.unwrap());

    let mut one = call(&database, "one", &[&[A]]).await;
    one.finish_asking(&database).await.unwrap();
    let mut two = call(&database, "two", &[&[A]]).await;
    let refused = |number| inserted(&job, number, Insert::Refused);
    assert_eq!(two.stop(&database).await.unwrap(), refused(1));
    let blocked = inserted(&job, 2, Insert::Blocked);
    assert_eq!(two.go_on(&database).await.unwrap(), blocked);
    one.commit().await.unwrap();
    assert_eq!(two.stop(&database).await.unwrap(), refused(2));
    assert_eq!(two.go_on(&database).await.unwrap(), Stop::Commits);

    let copy = id_of(&database, &job, 2).await;
    assert!(
        !worker.claim(&database, &copy).await.unwrap(),
        "it was claimed"
    );
    two.commit().await.unwrap();
    assert!(
        worker.claim(&database, &copy).await.unwrap(),
        "it still waits"
    );
    assert_eq!(database.changes().await[A], 3);
    assert_eq!(active_numbers(&database, &job).await, [1, 2]);
    worker.abandon().await.unwrap();
    database.drop().await;
}

/// Lets a caller look, and does this after the look has read the queue and before
/// it locks a row. The database must [`pause_looks`](Database::pause_looks).
pub(super) async fn look_while(
    database: &Database,
    caller: &mut Caller,
    meanwhile: impl Future<Output = ()>,
) -> Stop {
    let holder = database.hold_looks().await;
    let (stop, ()) = tokio::join!(caller.go_on(database), async {
        let begins = tokio::time::timeout(Duration::from_secs(30), database.is_looked_at());
        begins.await.expect("the look begins");
        meanwhile.await;
        holder.close().await.expect("let the look go on");
    });
    stop.expect("look")
}

/// A look is one statement, but not one moment. One worker ends the first job and
/// claims the second. So the look finds none that waits, and adds a third.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_QUEUE_TEST_DATABASE_URL"]
async fn a_look_can_pass_over_two_jobs_of_the_same_worker() {
    let database = Database::copy("two_of_one").await;
    database.pause_looks().await;
    let (job, mut worker) = (job(&list(&[A])), Worker::rust());
    ask(&database, "one", &[A]).await;
    let first = id_of(&database, &job, 1).await;
    assert!(worker.claim(&database, &first).await.unwrap());
    ask(&database, "two", &[A]).await;
    let second = id_of(&database, &job, 2).await;

    let mut one = call(&database, "one", &[&[A]]).await;
    let refused = inserted(&job, 1, Insert::Refused);
    assert_eq!(one.stop(&database).await.unwrap(), refused);
    let stop = look_while(&database, &mut one, async {
        let end = End::Done { left: Vec::new() };
        worker.end(&database, &first, end).await.unwrap();
        assert!(worker.claim(&database, &second).await.unwrap());
    })
    .await;
    assert_eq!(stop, inserted(&job, 3, Insert::Added));
    assert_eq!(one.go_on(&database).await.unwrap(), Stop::Commits);
    one.commit().await.unwrap();
    assert_eq!(active_numbers(&database, &job).await, [2, 3]);

    // The second job had begun before the last change. The third reads it.
    let third = id_of(&database, &job, 3).await;
    assert!(worker.claim(&database, &third).await.unwrap());
    assert_eq!(database.changes().await[A], 3);
    worker.abandon().await.unwrap();
    database.drop().await;
}

/// A job that runs when the look begins fails before the look comes to its row.
/// Then it waits, and is held like any other.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_QUEUE_TEST_DATABASE_URL"]
async fn a_look_holds_a_job_that_has_begun_to_wait_since() {
    let database = Database::copy("since").await;
    database.pause_looks().await;
    let (job, mut worker) = (job(&list(&[A])), Worker::rust());
    ask(&database, "one", &[A]).await;
    let id = id_of(&database, &job, 1).await;
    assert!(worker.claim(&database, &id).await.unwrap());

    let mut two = call(&database, "two", &[&[A]]).await;
    let refused = inserted(&job, 1, Insert::Refused);
    assert_eq!(two.stop(&database).await.unwrap(), refused);
    let stop = look_while(&database, &mut two, async {
        worker.end(&database, &id, End::Failed).await.unwrap();
    })
    .await;
    assert_eq!(stop, Stop::Commits);
    assert!(
        !worker.claim(&database, &id).await.unwrap(),
        "it was claimed"
    );
    two.commit().await.unwrap();
    assert!(
        worker.claim(&database, &id).await.unwrap(),
        "it still waits"
    );
    assert_eq!(database.changes().await[A], 2);
    assert_eq!(active_numbers(&database, &job).await, [1]);
    worker.abandon().await.unwrap();
    database.drop().await;
}

/// The job that is in the way ends before the caller looks at it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_QUEUE_TEST_DATABASE_URL"]
async fn a_job_that_ends_before_the_look_is_added_again() {
    let database = Database::copy("ended").await;
    let (job, mut worker) = (job(&list(&[A])), Worker::rust());
    ask(&database, "one", &[A]).await;
    let id = id_of(&database, &job, 1).await;
    assert!(worker.claim(&database, &id).await.unwrap());

    let mut two = call(&database, "two", &[&[A]]).await;
    let refused = inserted(&job, 1, Insert::Refused);
    assert_eq!(two.stop(&database).await.unwrap(), refused);
    let end = End::Done { left: Vec::new() };
    worker.end(&database, &id, end).await.unwrap();
    let added = inserted(&job, 1, Insert::Added);
    assert_eq!(two.go_on(&database).await.unwrap(), added);
    assert_eq!(two.go_on(&database).await.unwrap(), Stop::Commits);
    two.commit().await.unwrap();
    assert_eq!(active_numbers(&database, &job).await, [1]);
    database.drop().await;
}

/// Two transactions add the same jobs in opposite order. One waits for the
/// other, and never the other way round.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_QUEUE_TEST_DATABASE_URL"]
async fn callers_with_the_same_jobs_do_not_deadlock() {
    let database = Database::copy("order").await;
    let mut jobs = [job(&list(&[A])), job(&list(&[B]))];
    jobs.sort_by(|one, other| one.fingerprint.cmp(&other.fingerprint));

    let mut one = call(&database, "one", &[&[A], &[B]]).await;
    let added = |index: usize| inserted(&jobs[index], 1, Insert::Added);
    assert_eq!(one.stop(&database).await.unwrap(), added(0));
    let mut two = call(&database, "two", &[&[B], &[A]]).await;
    let blocked = inserted(&jobs[0], 1, Insert::Blocked);
    assert_eq!(two.stop(&database).await.unwrap(), blocked);
    assert_eq!(one.go_on(&database).await.unwrap(), added(1));
    assert_eq!(one.go_on(&database).await.unwrap(), Stop::Commits);
    one.commit().await.unwrap();

    let stops = two.finish_asking(&database).await.unwrap();
    let refused = |index: usize| inserted(&jobs[index], 1, Insert::Refused);
    assert_eq!(stops, [refused(0), refused(1), Stop::Commits]);
    two.commit().await.unwrap();
    assert_eq!(database.active_jobs().await.len(), 2);
    database.drop().await;
}

/// A caller that is killed leaves nothing, and one that waited for it goes on.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_QUEUE_TEST_DATABASE_URL"]
async fn a_transaction_that_is_rolled_back_leaves_no_job() {
    let database = Database::copy("rollback").await;
    let job = job(&list(&[A]));
    let mut one = call(&database, "one", &[&[A]]).await;
    one.finish_asking(&database).await.unwrap();
    let mut two = call(&database, "two", &[&[A]]).await;
    let blocked = inserted(&job, 1, Insert::Blocked);
    assert_eq!(two.stop(&database).await.unwrap(), blocked);
    one.kill(&database).await.unwrap();
    let added = inserted(&job, 1, Insert::Added);
    assert_eq!(two.stop(&database).await.unwrap(), added);
    two.kill(&database).await.unwrap();
    assert_eq!(database.active_jobs().await, []);
    assert!(database.changes().await.is_empty());
    database.drop().await;
}

/// The transaction of a claim has locked the job itself, which looks to it like
/// one that waits. So it says which job that is. The new one is a copy, since the
/// old one keeps its fingerprint until it is settled.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_QUEUE_TEST_DATABASE_URL"]
async fn a_job_that_puts_itself_back_waits_again() {
    let database = Database::copy("itself").await;
    let (job, mut worker) = (job(&list(&[A])), Worker::rust());
    ask(&database, "one", &[A]).await;
    let id = id_of(&database, &job, 1).await;
    assert!(worker.claim(&database, &id).await.unwrap());
    let end = End::Done { left: list(&[A]) };
    worker.end(&database, &id, end).await.unwrap();
    assert_eq!(active_numbers(&database, &job).await, [2]);
    database.drop().await;
}

/// What a job puts back may be running elsewhere, and have been read before.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_QUEUE_TEST_DATABASE_URL"]
async fn a_job_that_puts_back_what_another_runs_adds_a_copy() {
    let database = Database::copy("elsewhere").await;
    let (both, one) = (job(&list(&[A, B])), job(&list(&[A])));
    let mut worker = Worker::rust();
    ask(&database, "one", &[A]).await;
    let single = id_of(&database, &one, 1).await;
    assert!(worker.claim(&database, &single).await.unwrap());
    ask(&database, "one", &[A, B]).await;
    let id = id_of(&database, &both, 1).await;
    assert!(worker.claim(&database, &id).await.unwrap());
    let end = End::Done { left: list(&[A]) };
    worker.end(&database, &id, end).await.unwrap();
    assert_eq!(active_numbers(&database, &one).await, [1, 2]);
    worker.abandon().await.unwrap();
    database.drop().await;
}

async fn add_waiting(pool: &PgPool, fingerprint: &str, due_in: &str) {
    sqlx::query(
        "INSERT INTO queue_jobs (fingerprint, queue, status, payload, run_after, \
         archival_duration, created_at) \
         VALUES ($1, 'process_torrent', 'retry', '{}', now() + $2::interval, '7 days', now())",
    )
    .bind(fingerprint)
    .bind(due_in)
    .execute(pool)
    .await
    .expect("add a job");
}

/// One that has failed may wait for hours.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_QUEUE_TEST_DATABASE_URL"]
async fn of_several_that_wait_the_first_that_is_due_is_held() {
    let database = Database::copy("due").await;
    let job = job(&list(&[A]));
    for (number, due_in) in [
        (1, "2 hours"),
        (2, "3 hours"),
        (3, "1 minute"),
        (4, "1 hour"),
    ] {
        add_waiting(&database.pool, &numbered(&job, number), due_in).await;
    }
    let mut one = call(&database, "one", &[&[A]]).await;
    one.finish_asking(&database).await.unwrap();
    let held: Vec<_> = (database.active_jobs().await.into_iter())
        .filter(|job| !job.held_by.is_empty())
        .map(|job| job.fingerprint)
        .collect();
    assert_eq!(held, [numbered(&job, 3)]);
    one.commit().await.unwrap();
    assert_eq!(active_numbers(&database, &job).await, [1, 2, 3, 4]);
    database.drop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_QUEUE_TEST_DATABASE_URL"]
async fn there_is_a_limit_to_the_copies() {
    let database = Database::copy("limit").await;
    let job = job(&list(&[A]));
    for number in 1..=99 {
        add_waiting(&database.pool, &numbered(&job, number), "0").await;
    }
    let lock = "SELECT FROM queue_jobs FOR UPDATE";
    let mut runs = database.pool.begin().await.unwrap();
    sqlx::query(lock).execute(&mut *runs).await.unwrap();
    let store = QueueStore::new(database.pool.clone());
    store.ensure_jobs(slice::from_ref(&job)).await.unwrap();
    assert_eq!(active_numbers(&database, &job).await.len(), 100);

    let mut last_runs = database.pool.begin().await.unwrap();
    sqlx::query("SELECT FROM queue_jobs WHERE fingerprint = $1 FOR UPDATE")
        .bind(numbered(&job, 100))
        .execute(&mut *last_runs)
        .await
        .unwrap();
    let refused = store.ensure_jobs(slice::from_ref(&job)).await;
    assert_eq!(sqlstate(refused), "53400");
    assert_eq!(active_numbers(&database, &job).await.len(), 100);
    drop((runs, last_runs));
    database.drop().await;
}

/// A trigger drops the insert of one job without an error. The call must end all the
/// same, as its transaction may hold locks, and it must not pass for a success.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_QUEUE_TEST_DATABASE_URL"]
async fn an_insert_that_is_dropped_is_an_error() {
    let database = Database::copy("dropped").await;
    let jobs = [job(&list(&[A])), job(&list(&[B]))];
    let last = jobs.iter().map(|job| &job.fingerprint).max().unwrap();
    sqlx::raw_sql(AssertSqlSafe(format!(
        "CREATE FUNCTION drop_insert() RETURNS trigger LANGUAGE plpgsql \
         AS 'BEGIN RETURN NULL; END'; \
         CREATE TRIGGER drop_insert BEFORE INSERT ON queue_jobs FOR EACH ROW \
         WHEN (NEW.fingerprint = '{last}') EXECUTE FUNCTION drop_insert();"
    )))
    .execute(&database.pool)
    .await
    .unwrap();

    let mut transaction = database.pool.begin().await.unwrap();
    sqlx::query("SET LOCAL statement_timeout = '60s'")
        .execute(&mut *transaction)
        .await
        .unwrap();
    let refused = ensure_jobs_after_commit(&mut transaction, &jobs).await;
    assert_eq!(sqlstate(refused), "QJ001");
    // The other job was added before. A caller that ignores the error does not keep it.
    transaction.commit().await.unwrap();
    assert_eq!(database.active_jobs().await, []);
    database.drop().await;
}

/// The limit to the rounds is one for each job, however many are in one call.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_QUEUE_TEST_DATABASE_URL"]
async fn more_jobs_that_run_than_rounds_get_a_copy_each() {
    let database = Database::copy("many").await;
    let jobs: Vec<_> = (0..1001)
        .map(|torrent| job(&[format!("{torrent:040x}")]))
        .collect();
    let store = QueueStore::new(database.pool.clone());
    store.ensure_jobs(&jobs).await.unwrap();
    let mut run = database.pool.begin().await.unwrap();
    sqlx::query("SELECT FROM queue_jobs FOR UPDATE")
        .execute(&mut *run)
        .await
        .unwrap();
    store.ensure_jobs(&jobs).await.unwrap();
    assert_eq!(database.active_jobs().await.len(), 2 * jobs.len());
    drop(run);
    database.drop().await;
}

/// Nothing is sent if one of the jobs is invalid. A caller hands in jobs, and
/// cannot make a copy itself.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_QUEUE_TEST_DATABASE_URL"]
async fn an_invalid_job_is_refused_before_the_first_statement() {
    let database = Database::copy("invalid").await;
    let good = job(&list(&[A]));
    let copy = QueueJob {
        fingerprint: numbered(&good, 2),
        ..good.clone()
    };
    let params = ProcessTorrentParams::default();
    let elsewhere = new_queue_job("another_queue", &params, QueueJobOptions::default()).unwrap();
    let mut transaction = database.pool.begin().await.unwrap();
    for bad in [copy, elsewhere] {
        let error = ensure_jobs_after_commit(&mut transaction, &[good.clone(), bad]).await;
        assert!(
            matches!(error, Err(QueuePgError::InvalidProducerJob(_))),
            "{error:?}"
        );
    }
    transaction.commit().await.unwrap();
    assert_eq!(database.active_jobs().await, []);
    database.drop().await;
}

/// The same job twice is one, in one call and in two of the same transaction. It
/// keeps the delay, the priority and the retries that it was given.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_QUEUE_TEST_DATABASE_URL"]
async fn a_transaction_that_asks_twice_adds_one_job() {
    let database = Database::copy("twice").await;
    let params = ProcessTorrentParams {
        info_hashes: ProtocolId::from_hex(A).unwrap().into(),
        ..ProcessTorrentParams::default()
    };
    let options = QueueJobOptions {
        priority: 5,
        delay: Duration::from_secs(3600),
        ..QueueJobOptions::default()
    };
    let job = QueueJob {
        max_retries: 7,
        ..process_torrent_job(&params, options).unwrap()
    };
    let mut transaction = database.pool.begin().await.unwrap();
    for _ in 0..2 {
        let jobs = [job.clone(), job.clone()];
        ensure_jobs_after_commit(&mut transaction, &jobs)
            .await
            .unwrap();
    }
    transaction.commit().await.unwrap();
    let rows: Vec<(String, i32, i32, bool)> = sqlx::query_as(
        "SELECT queue, max_retries, priority, \
         run_after - created_at BETWEEN interval '59 minutes' AND interval '61 minutes' \
         FROM queue_jobs",
    )
    .fetch_all(&database.pool)
    .await
    .unwrap();
    assert_eq!(rows, [(PROCESS_TORRENT.to_owned(), 7, 5, true)]);
    database.drop().await;
}

/// New jobs are due in the order in which the caller names them, though they are
/// added in another one. The order here is that of a worker's claim.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_QUEUE_TEST_DATABASE_URL"]
async fn new_jobs_are_due_in_the_order_of_the_call() {
    let database = Database::copy("order").await;
    let jobs: Vec<QueueJob> = (0..50).map(|n| job(&[format!("{n:040x}")])).collect();
    let named: Vec<String> = jobs.iter().map(|job| job.fingerprint.clone()).collect();
    assert!(!named.is_sorted(), "both orders are the same");
    QueueStore::new(database.pool.clone())
        .ensure_jobs(&jobs)
        .await
        .unwrap();
    let due: Vec<String> = sqlx::query_scalar(
        "SELECT fingerprint FROM queue_jobs ORDER BY (status = 'retry'), priority, run_after",
    )
    .fetch_all(&database.pool)
    .await
    .unwrap();
    assert_eq!(due, named);
    let times: i64 = sqlx::query_scalar("SELECT count(DISTINCT run_after) FROM queue_jobs")
        .fetch_one(&database.pool)
        .await
        .unwrap();
    assert_eq!(times, 50, "two are due at the same time");
    database.drop().await;
}

/// What the documentation says about a stricter isolation level: the transaction
/// fails, and does not go by what it saw before.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_QUEUE_TEST_DATABASE_URL"]
async fn a_transaction_with_an_old_snapshot_fails() {
    let database = Database::copy("snapshot").await;
    let job = job(&list(&[A]));
    let store = QueueStore::new(database.pool.clone());
    let begin = "BEGIN ISOLATION LEVEL REPEATABLE READ";
    let old = async || {
        let mut old = database.pool.begin_with(begin).await.unwrap();
        sqlx::query("SELECT count(*) FROM queue_jobs")
            .execute(&mut *old)
            .await
            .unwrap();
        old
    };
    let assert_fails = |result: Result<(), QueuePgError>| {
        let Err(QueuePgError::Database(sqlx::Error::Database(error))) = &result else {
            panic!("{result:?}");
        };
        assert_eq!(error.code().as_deref(), Some("40001"), "{error}");
    };

    // It does not see the job that is in the way.
    let mut transaction = old().await;
    store.ensure_jobs(slice::from_ref(&job)).await.unwrap();
    assert_fails(ensure_jobs_after_commit(&mut transaction, slice::from_ref(&job)).await);
    drop(transaction);

    // It sees the job as it was before it failed.
    let mut transaction = old().await;
    let mut worker = Worker::rust();
    let id = id_of(&database, &job, 1).await;
    assert!(worker.claim(&database, &id).await.unwrap());
    worker.end(&database, &id, End::Failed).await.unwrap();
    assert_fails(ensure_jobs_after_commit(&mut transaction, slice::from_ref(&job)).await);
    drop(transaction);
    database.drop().await;
}

/// Who calls it needs `INSERT`, `SELECT` on three columns of the queue and `UPDATE` on
/// one, and no right on the function. That holds for a caller, and for the owner of a
/// `SECURITY DEFINER` function that calls it for somebody without any right.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_QUEUE_TEST_DATABASE_URL"]
async fn a_role_needs_three_rights_on_the_queue() {
    // Roles belong to the server, so their names have to be free.
    let caller = format!("ensure_job_caller_{}", std::process::id());
    let nobody = format!("ensure_job_nobody_{}", std::process::id());
    let database = Database::copy("role").await;
    let run = async |sql: String| {
        let done = sqlx::raw_sql(AssertSqlSafe(sql)).execute(&database.pool);
        done.await.unwrap();
    };
    run(format!(
        "CREATE ROLE {caller}; CREATE ROLE {nobody}; \
         GRANT SELECT (fingerprint, run_after, status), INSERT ON queue_jobs TO {caller}; \
         CREATE FUNCTION for_nobody(payload text) RETURNS bigint LANGUAGE sql \
         SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$ \
           SELECT public.ensure_process_torrent_jobs(\
             ARRAY[payload], ARRAY[now()], ARRAY[0], ARRAY[2], now()) $$; \
         GRANT CREATE ON SCHEMA public TO {caller}; \
         ALTER FUNCTION for_nobody OWNER TO {caller}; \
         REVOKE CREATE ON SCHEMA public FROM {caller}"
    ))
    .await;
    let job = job(&list(&[A]));
    let ask_as = async |role: &str| {
        let mut transaction = database.pool.begin().await?;
        sqlx::raw_sql(AssertSqlSafe(format!("SET LOCAL ROLE {role}")))
            .execute(&mut *transaction)
            .await?;
        ensure_jobs_after_commit(&mut transaction, slice::from_ref(&job)).await?;
        transaction.commit().await?;
        Ok::<_, QueuePgError>(())
    };

    // The first insert needs no lock. The next finds the job, and locks it.
    ask_as(&caller).await.unwrap();
    assert_eq!(sqlstate(ask_as(&caller).await), "42501", "no UPDATE");
    run(format!(
        "GRANT UPDATE (run_after) ON queue_jobs TO {caller}"
    ))
    .await;
    ask_as(&caller).await.unwrap();
    let id = id_of(&database, &job, 1).await;
    let mut runs = database.pool.begin().await.unwrap();
    sqlx::query("SELECT FROM queue_jobs WHERE id = $1 FOR UPDATE")
        .bind(&id)
        .execute(&mut *runs)
        .await
        .unwrap();
    ask_as(&caller).await.unwrap();
    drop(runs);
    assert_eq!(active_numbers(&database, &job).await, [1, 2]);

    assert_eq!(sqlstate(ask_as(&nobody).await), "42501");
    let mut transaction = database.pool.begin().await.unwrap();
    sqlx::raw_sql(AssertSqlSafe(format!("SET LOCAL ROLE {nobody}")))
        .execute(&mut *transaction)
        .await
        .unwrap();
    for (payload, expected) in [(job.payload.as_str(), 0), ("{}", 1)] {
        let added: i64 = sqlx::query_scalar("SELECT for_nobody($1)")
            .bind(payload)
            .fetch_one(&mut *transaction)
            .await
            .unwrap();
        assert_eq!(added, expected, "{payload}");
    }
    drop(transaction);

    run(format!(
        "DROP OWNED BY {caller}; DROP ROLE {caller}, {nobody}"
    ))
    .await;
    database.drop().await;
}

/// The fingerprint comes from the exact text, and not from what PostgreSQL makes
/// of it as `jsonb`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_QUEUE_TEST_DATABASE_URL"]
async fn the_fingerprint_is_that_of_the_text() {
    let database = Database::copy("text").await;
    let payload = r#"{ "InfoHashes" : [], "b":1.0,"a":"\u00e9 \u00df \\ é ß" }"#;
    let job = QueueJob {
        fingerprint: fingerprint(PROCESS_TORRENT, payload),
        payload: payload.to_owned(),
        ..job(&list(&[A]))
    };
    let store = QueueStore::new(database.pool.clone());
    store.ensure_jobs(slice::from_ref(&job)).await.unwrap();
    let (stored, is_the_text): (String, bool) =
        sqlx::query_as("SELECT fingerprint, payload::text = $1 FROM queue_jobs")
            .bind(payload)
            .fetch_one(&database.pool)
            .await
            .unwrap();
    assert_eq!((stored, is_the_text), (job.fingerprint, false));
    database.drop().await;
}

pub(super) fn sqlstate(result: Result<(), QueuePgError>) -> String {
    match result {
        Err(QueuePgError::Database(sqlx::Error::Database(error))) => {
            error.code().expect("an SQLSTATE").into_owned()
        }
        other => panic!("{other:?} is no error of PostgreSQL"),
    }
}
