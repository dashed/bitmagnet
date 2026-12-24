//! The last look at a job, and what PostgreSQL makes of an identical job that
//! someone inserts meanwhile. `stale_results.spock` takes this for granted.

use std::sync::atomic::AtomicUsize;

use bitmagnet_queue::{DequeuedJob, LastLook, QueueJob};
use futures::future::BoxFuture;
use sqlx::PgConnection;

use super::*;

const PAYLOAD: &str = r#"{"InfoHashes":["a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1"]}"#;

fn job(payload: &str) -> QueueJob {
    new_queue_job(
        PROCESS_TORRENT,
        &serde_json::from_str::<serde_json::Value>(payload).expect("a payload"),
        QueueJobOptions::default().with_max_retries(2),
    )
    .expect("build a job")
}

/// Puts `job` alone into the queue, due now, after `retries` failed runs.
async fn only_job(pool: &PgPool, store: &QueueStore, retries: Option<i32>) -> String {
    reset(pool).await;
    let ActiveJobInsertReceipt::Inserted { id } = store
        .insert_job_idempotent(&job(PAYLOAD))
        .await
        .expect("insert the job")
    else {
        panic!("the queue is empty");
    };
    if let Some(retries) = retries {
        sqlx::query("UPDATE queue_jobs SET status = 'retry', retries = $2 WHERE id = $1")
            .bind(&id)
            .bind(retries)
            .execute(pool)
            .await
            .expect("let it have failed");
    }
    make_ready(pool, &id).await;
    id
}

/// The jobs in the table that are active, and how many there are in all.
async fn active_and_all(pool: &PgPool) -> (Vec<String>, i64) {
    let active = sqlx::query_scalar(
        "SELECT id FROM queue_jobs WHERE status IN ('pending', 'retry') ORDER BY created_at",
    )
    .fetch_all(pool)
    .await
    .expect("read the active jobs");
    let all = sqlx::query_scalar("SELECT count(*) FROM queue_jobs")
        .fetch_one(pool)
        .await
        .expect("count the jobs");
    (active, all)
}

/// What a look leaves for another job.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Leaves {
    Nothing,
    TheSameAgain,
    AnError,
}

/// Waits in the look, when the job is marked and nothing is committed.
#[derive(Debug)]
struct Paused {
    leaves: Leaves,
    reached: Mutex<Option<oneshot::Sender<()>>>,
    release: Mutex<Option<oneshot::Receiver<()>>>,
}

impl LastLook for Paused {
    fn left_over<'a>(
        &'a self,
        _connection: &'a mut PgConnection,
        _job: &'a DequeuedJob,
    ) -> BoxFuture<'a, Result<Option<QueueJob>, QueuePgError>> {
        Box::pin(async {
            let reached = self.reached.lock().await.take().expect("one look");
            reached.send(()).expect("the test waits for the look");
            let release = self.release.lock().await.take().expect("one look");
            release.await.expect("the test ends the look");
            match self.leaves {
                Leaves::Nothing => Ok(None),
                Leaves::TheSameAgain => Ok(Some(job(PAYLOAD))),
                Leaves::AnError => Err(QueuePgError::Database(sqlx::Error::PoolClosed)),
            }
        })
    }
}

/// Whether some insert waits for a transaction to end.
async fn an_insert_waits(pool: &PgPool) -> bool {
    sqlx::query_scalar(
        "SELECT EXISTS (SELECT FROM pg_stat_activity WHERE datname = current_database() \
         AND wait_event_type = 'Lock' AND wait_event = 'transactionid' \
         AND query LIKE 'INSERT INTO queue_jobs%')",
    )
    .fetch_one(pool)
    .await
    .expect("read who waits")
}

/// While a worker only has the job, an identical one is refused at once. Once
/// the job is marked, the insert waits for the commit, and then it goes in,
/// unless the worker has put the same job back itself.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_QUEUE_TEST_DATABASE_URL pointing at disposable migrated PostgreSQL"]
async fn an_identical_job_waits_for_the_one_that_is_being_settled() {
    let pool = connect().await;
    let store = QueueStore::new(pool.clone());
    for leaves in [Leaves::Nothing, Leaves::TheSameAgain, Leaves::AnError] {
        let id = only_job(&pool, &store, None).await;
        let (reached, is_reached) = oneshot::channel();
        let (release, released) = oneshot::channel();
        let look = Paused {
            leaves,
            reached: Mutex::new(Some(reached)),
            release: Mutex::new(Some(released)),
        };
        let handler = |_| async {
            // The worker has the job, and has not marked it.
            let refused = store.insert_job_idempotent(&job(PAYLOAD)).await;
            assert_eq!(
                refused.expect("no wait"),
                ActiveJobInsertReceipt::ExistingActiveFingerprint,
                "{leaves:?}"
            );
            JobVerdict::Complete
        };
        let run = store.consume_admitted_process_torrent_with(
            ProcessTorrentAdmission::Sole,
            &[],
            Some(&look),
            handler,
        );
        let insert = async {
            is_reached.await.expect("the worker looks");
            let other = store.clone();
            let insert =
                tokio::spawn(async move { other.insert_job_idempotent(&job(PAYLOAD)).await });
            let mut polls = 0;
            while !an_insert_waits(&pool).await {
                assert!(!insert.is_finished(), "{leaves:?}: the insert did not wait");
                assert!(
                    polls < 1_000,
                    "{leaves:?}: the insert neither waits nor ends"
                );
                polls += 1;
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            release.send(()).expect("the worker still looks");
            insert.await.expect("the insert").expect("insert a job")
        };
        let (ran, inserted) = tokio::join!(run, insert);

        assert_eq!(
            ran.is_err(),
            leaves == Leaves::AnError,
            "{leaves:?}: {ran:?}"
        );
        let (active, all) = active_and_all(&pool).await;
        assert_eq!(active.len(), 1, "{leaves:?}");
        match (leaves, inserted) {
            (Leaves::Nothing, ActiveJobInsertReceipt::Inserted { id: new }) => {
                assert_eq!((active, all), (vec![new], 2));
            }
            (Leaves::TheSameAgain, ActiveJobInsertReceipt::ExistingActiveFingerprint) => {
                assert_ne!(active, [id]);
                assert_eq!(all, 2);
            }
            (Leaves::AnError, ActiveJobInsertReceipt::ExistingActiveFingerprint) => {
                assert_eq!((active, all), (vec![id], 1));
            }
            other => panic!("{other:?}"),
        }
    }
}

/// Notes what it sees of the job and of a torrent.
#[derive(Debug, Default)]
struct Watching {
    looks: AtomicUsize,
    seen: Mutex<Option<(String, bool)>>,
}

impl LastLook for Watching {
    fn left_over<'a>(
        &'a self,
        connection: &'a mut PgConnection,
        job: &'a DequeuedJob,
    ) -> BoxFuture<'a, Result<Option<QueueJob>, QueuePgError>> {
        Box::pin(async move {
            self.looks.fetch_add(1, Ordering::SeqCst);
            let row = sqlx::query(
                "SELECT status::text AS status, EXISTS (SELECT FROM torrents) AS came \
                 FROM queue_jobs WHERE id = $1",
            )
            .bind(&job.id)
            .fetch_one(connection)
            .await?;
            *self.seen.lock().await = Some((row.get("status"), row.get("came")));
            Ok(Some(self::job(PAYLOAD)))
        })
    }
}

/// A job that leaves the queue is looked at once, when it is marked, and what
/// was committed while it ran is seen. What is left goes in, although it is the
/// same job. One that stays is not looked at.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_QUEUE_TEST_DATABASE_URL pointing at disposable migrated PostgreSQL"]
async fn every_way_out_of_the_queue_has_a_last_look() {
    let pool = connect().await;
    // The claim must not depend on how the server or the role is set up.
    let options = PgConnectOptions::from_str(&database_url())
        .expect("the URL")
        .options([("default_transaction_isolation", "repeatable read")]);
    let strict = PgPoolOptions::new()
        .max_connections(2)
        .connect_with(options)
        .await
        .expect("connect with another isolation level");
    let error = || "synthetic".to_owned();
    let other = r#"{"InfoHashes":["b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2"]}"#;
    // The verdict, the failed runs so far, and the status that the look sees.
    let cases = [
        (JobVerdict::Complete, None, Some("processed")),
        (JobVerdict::Split(vec![job(other)]), None, Some("processed")),
        (
            JobVerdict::Split(vec![job(PAYLOAD)]),
            None,
            Some("processed"),
        ),
        (JobVerdict::FailNow(error()), None, Some("failed")),
        (JobVerdict::Fail(error()), Some(1), Some("failed")),
        (JobVerdict::Fail(error()), None, None),
        (JobVerdict::Fail(error()), Some(0), None),
        (JobVerdict::Abstain(error()), None, None),
    ];
    for (verdict, retries, expected) in cases {
        let name = format!("{verdict:?} after {retries:?}");
        let children = match &verdict {
            JobVerdict::Split(children) => children.clone(),
            _ => Vec::new(),
        };
        let store = QueueStore::new(strict.clone());
        let id = only_job(&pool, &store, retries).await;
        let look = Watching::default();
        store
            .consume_admitted_process_torrent_with(
                ProcessTorrentAdmission::Sole,
                &[],
                Some(&look),
                |_| async {
                    seed_torrent(&pool, "c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3").await;
                    verdict
                },
            )
            .await
            .expect("run the job");

        let seen = look.seen.lock().await.clone();
        assert_eq!(
            seen,
            expected.map(|status| (status.to_owned(), true)),
            "{name}"
        );
        let looks = usize::from(expected.is_some());
        assert_eq!(look.looks.load(Ordering::SeqCst), looks, "{name}");
        let (active, _) = active_and_all(&pool).await;
        if expected.is_none() {
            assert_eq!(active, [id], "{name}");
            continue;
        }
        assert!(!active.contains(&id), "{name}");
        let mut waiting: Vec<_> = (children.iter().map(|job| job.fingerprint.clone()))
            .chain([job(PAYLOAD).fingerprint])
            .collect();
        waiting.sort();
        waiting.dedup();
        let fingerprints: Vec<String> = sqlx::query_scalar(
            "SELECT fingerprint FROM queue_jobs WHERE status = 'pending' ORDER BY 1",
        )
        .fetch_all(&pool)
        .await
        .expect("read what waits");
        assert_eq!(fingerprints, waiting, "{name}");
    }
}

/// Refuses each insert into the queue with this SQLSTATE.
async fn refuse_inserts(pool: &PgPool, code: &str) {
    let sql = format!(
        "CREATE FUNCTION refuse_insert() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
           RAISE EXCEPTION 'a limit of %', current_setting('statement_timeout') \
             USING ERRCODE = '{code}'; END $$; \
         CREATE TRIGGER refuse_insert BEFORE INSERT ON queue_jobs \
         FOR EACH ROW EXECUTE FUNCTION refuse_insert()"
    );
    sqlx::raw_sql(sqlx::AssertSqlSafe(sql))
        .execute(pool)
        .await
        .expect("refuse the inserts");
}

async fn allow_inserts(pool: &PgPool) {
    sqlx::raw_sql("DROP FUNCTION IF EXISTS refuse_insert CASCADE")
        .execute(pool)
        .await
        .expect("allow the inserts");
}

/// Leaves a job that no table takes.
#[derive(Debug)]
struct Invalid;

impl LastLook for Invalid {
    fn left_over<'a>(
        &'a self,
        _connection: &'a mut PgConnection,
        _job: &'a DequeuedJob,
    ) -> BoxFuture<'a, Result<Option<QueueJob>, QueuePgError>> {
        Box::pin(async {
            Ok(Some(QueueJob {
                max_retries: u32::MAX,
                ..job(PAYLOAD)
            }))
        })
    }
}

/// If nothing can take a job's place, the job is `failed` and says why. It is not
/// the first job of each claim from then on. After an error that can pass, it
/// stays as it was. Each statement after the mark has a limit of its own.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_QUEUE_TEST_DATABASE_URL pointing at disposable migrated PostgreSQL"]
async fn a_job_whose_successor_is_refused_does_not_block_the_queue() {
    const REASON: &str = "the jobs that take its place could not be queued: ";
    let pool = connect().await;
    let store = QueueStore::new(pool.clone());
    allow_inserts(&pool).await;
    let other = r#"{"InfoHashes":["b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2"]}"#;
    let verdicts = [
        (JobVerdict::Complete, ""),
        (JobVerdict::Split(vec![job(other)]), ""),
        (JobVerdict::FailNow("synthetic".to_owned()), "synthetic; "),
    ];
    // A lost connection, a deadlock, a lock timeout and a statement timeout can pass.
    let codes = [
        (Some("P0001"), false),
        (Some("23514"), false),
        (Some("42501"), false),
        (Some("08006"), true),
        (Some("40P01"), true),
        (Some("55P03"), true),
        (Some("57014"), true),
        (None, false),
    ];
    for (code, may_pass) in codes {
        for (verdict, before) in &verdicts {
            let name = format!("{verdict:?} with {code:?}");
            let id = only_job(&pool, &store, None).await;
            let (watching, invalid) = (Watching::default(), Invalid);
            let look: &dyn LastLook = if code.is_some() { &watching } else { &invalid };
            if let Some(code) = code {
                refuse_inserts(&pool, code).await;
            }
            let ran = store
                .consume_admitted_process_torrent_with(
                    ProcessTorrentAdmission::Sole,
                    &[],
                    Some(look),
                    |_| async { verdict.clone() },
                )
                .await;
            allow_inserts(&pool).await;

            let row = sqlx::query(
                "SELECT status::text AS status, retries, error, \
                 (SELECT count(*) FROM queue_jobs) AS jobs FROM queue_jobs WHERE id = $1",
            )
            .bind(&id)
            .fetch_one(&pool)
            .await
            .expect("read the job");
            let error: Option<String> = row.get("error");
            assert_eq!(row.get::<i64, _>("jobs"), 1, "{name}");
            assert_eq!(row.get::<i32, _>("retries"), 0, "{name}");
            if may_pass {
                let ran = ran.expect_err("the claim rolls back").to_string();
                assert!(ran.contains("a limit of 30s"), "{name}: {ran}");
                assert_eq!(row.get::<&str, _>("status"), "pending", "{name}");
                assert_eq!(error, None, "{name}");
                continue;
            }
            let Ok(AdmittedConsumeOutcome::Settled(ConsumeOutcome::Failed { error: told, .. })) =
                ran
            else {
                panic!("{name}: {ran:?}");
            };
            assert_eq!(row.get::<&str, _>("status"), "failed", "{name}");
            assert_eq!(error.as_ref(), Some(&told), "{name}");
            let why = told.strip_prefix(&format!("{before}{REASON}"));
            let why = why.unwrap_or_else(|| panic!("{name}: {told}"));
            let expected = if code.is_some() {
                "a limit of 30s"
            } else {
                "max_retries"
            };
            assert!(why.contains(expected), "{name}: {told}");
        }
    }
}
