//! Torrents that someone else writes while a job is classifying them.
//!
//! The job leaves such a torrent as it is, and a new job classifies it again.
//! The rest of the job does not wait for that. `drive-two-rust-workers.sh` has
//! two workers and many steps; here is one worker, and every kind of change.

use std::time::Instant;

use bitmagnet_blocking::{input_versions, UnchangedTorrents};
use sqlx::PgConnection;
use tokio::sync::oneshot;

use super::deletes::{changes, half_broken_tmdb, left, seed_before, Change, HASH_DOOMED};
use super::*;

/// A torrent like [`HASH_DOOMED`], but with a name that is not banned.
const PLAIN_NAME: &str = "Synthetic Tale.m4b";

/// A job that a worker has put into the queue.
#[derive(Clone, Debug, PartialEq)]
pub(super) struct Queued {
    pub(super) id: String,
    pub(super) payload: Value,
    pub(super) status: String,
    pub(super) retries: i32,
    pub(super) max_retries: i32,
    pub(super) priority: i32,
    /// How long it waits before it may run, in seconds.
    pub(super) pause: f64,
}

impl Queued {
    pub(super) fn torrents(&self) -> Vec<&str> {
        let hashes = self.payload["InfoHashes"].as_array().expect("InfoHashes");
        hashes
            .iter()
            .map(|hash| hash.as_str().expect("a hash"))
            .collect()
    }
}

/// The jobs other than `ids`, oldest first.
pub(super) async fn queued_besides(pool: &PgPool, ids: &[&str]) -> Vec<Queued> {
    sqlx::query(
        "SELECT id, payload::text AS payload, status::text AS status, retries, max_retries, \
                priority, EXTRACT(EPOCH FROM run_after - created_at)::float8 AS pause \
         FROM queue_jobs WHERE id <> ALL($1) ORDER BY created_at, id",
    )
    .bind(ids.iter().map(|id| (*id).to_owned()).collect::<Vec<_>>())
    .fetch_all(pool)
    .await
    .expect("read the other jobs")
    .iter()
    .map(|row| Queued {
        id: row.get("id"),
        payload: serde_json::from_str(row.get("payload")).expect("a payload"),
        status: row.get("status"),
        retries: row.get("retries"),
        max_retries: row.get("max_retries"),
        priority: row.get("priority"),
        pause: row.get("pause"),
    })
    .collect()
}

/// Runs one job, and `write` after the worker has read the torrents and before
/// it writes. What `write` does is committed with the lock's release.
pub(super) async fn run_and_change(
    worker: &ProcessTorrentWorker,
    outside: &PgPool,
    write: impl AsyncFnOnce(&mut PgConnection),
) -> AdmittedConsumeOutcome {
    // The worker's snapshot is older than its wait for this lock.
    let mut hold = outside.begin().await.expect("begin the lock holder");
    sqlx::query("LOCK TABLE torrent_hints IN ACCESS EXCLUSIVE MODE")
        .execute(&mut *hold)
        .await
        .expect("lock torrent_hints");
    let write = async {
        wait_until_a_handler_is_stalled(outside).await;
        write(&mut hold).await;
        hold.commit().await.expect("commit the change");
    };
    let (ran, ()) = tokio::join!(worker.run_once(), write);
    ran.expect("run the job")
}

/// [`seed_before`], and [`HASH_DOOMED`] is to be classified.
async fn seed_plain_before(pool: &PgPool, change: &Change) {
    seed_before(pool, change).await;
    sqlx::query(
        "UPDATE torrents SET name = $2, size = 60000000 WHERE info_hash = decode($1, 'hex')",
    )
    .bind(HASH_DOOMED)
    .bind(PLAIN_NAME)
    .execute(pool)
    .await
    .expect("rename the torrent");
}

/// [`live_image`] without `published_at`, which is the time of the run for a
/// torrent whose sources have none.
async fn undated_image(pool: &PgPool) -> Vec<(String, Value)> {
    let image = live_image(pool).await;
    let rows = image.iter().map(|row| {
        let (table, row) = row.split_once(' ').expect("a table and a row");
        let mut row = serde_json::from_str(row).unwrap_or_else(|_| Value::from(row));
        if let Some(columns) = row.as_object_mut() {
            columns.remove("published_at");
        }
        (table.to_owned(), row)
    });
    rows.collect()
}

/// Whatever is written, the rows end as if it had come before the job.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_PROCESSOR_TEST_DATABASE_URL pointing at disposable migrated PostgreSQL"]
async fn a_torrent_that_changed_since_it_was_read_is_classified_again() {
    let pool = connect().await;
    let outside = connect().await;
    for change in changes() {
        let name = change.name;
        let job = payload_of(&[HASH_DOOMED, HASH_LOCAL]);

        seed_plain_before(&pool, &change).await;
        change
            .make(&mut outside.acquire().await.expect("connect"))
            .await;
        enqueue_raw_at(&pool, &job, 10).await;
        let worker = sole_worker(&pool, &half_broken_tmdb());
        worker.run_once().await.expect("run a job after the change");
        let expected = (undated_image(&pool).await, left(HASH_DOOMED).await);

        seed_plain_before(&pool, &change).await;
        let id = enqueue_raw_at(&pool, &job, 10).await;
        let worker = sole_worker(&pool, &half_broken_tmdb());
        run_and_change(&worker, &outside, async |hold| change.make(hold).await).await;

        // The job is done, and so is the other torrent.
        assert_eq!(job_status(&pool, &id).await, "processed", "{name}");
        assert_eq!(left(HASH_LOCAL).await.associations, 1, "{name}");
        let again = queued_besides(&pool, &[&id]).await;
        if name == "a source's seeders" {
            // The answer still holds. The row has the seeders that the job read.
            assert_eq!(again, [], "{name}");
            assert_eq!(left(HASH_DOOMED).await, expected.1, "{name}");
            continue;
        }
        if name == "deleted by someone else" {
            assert_eq!(again, [], "{name}");
        } else {
            let [again] = &again[..] else {
                panic!("{name}: {again:?}");
            };
            assert_eq!(again.torrents(), [HASH_DOOMED], "{name}");
            make_ready(&pool, &again.id).await;
            worker.run_once().await.expect("run the new job");
            assert_eq!(job_status(&pool, &again.id).await, "processed", "{name}");
        }
        assert_eq!(undated_image(&pool).await, expected.0, "{name}");
        assert_eq!(left(HASH_DOOMED).await, expected.1, "{name}");
        let settled = queued_besides(&pool, &[]).await;
        assert!(
            settled.iter().all(|job| job.status == "processed"),
            "{name}: {settled:?}"
        );
    }
}

fn payload_of(info_hashes: &[&str]) -> String {
    serde_json::json!({ "InfoHashes": info_hashes }).to_string()
}

async fn touch(connection: &mut PgConnection, info_hashes: &[&str]) {
    for info_hash in info_hashes {
        sqlx::query("UPDATE torrents SET updated_at = now() WHERE info_hash = decode($1, 'hex')")
            .bind(info_hash)
            .execute(&mut *connection)
            .await
            .expect("write the torrent");
    }
}

/// Keeps what this thread logs until the guard is dropped.
fn captured() -> (Capture, tracing::subscriber::DefaultGuard) {
    let capture = Capture::default();
    let sink = capture.clone();
    let guard = tracing::subscriber::set_default(
        tracing_subscriber::fmt()
            .with_ansi(false)
            .without_time()
            .with_writer(move || sink.clone())
            .finish(),
    );
    tracing::callsite::rebuild_interest_cache();
    (capture, guard)
}

impl Capture {
    fn lines_with(&self, part: &str) -> Vec<String> {
        let text = self.0.lock().expect("capture lock").clone();
        let text = String::from_utf8(text).expect("text");
        (text.lines().map(str::trim_start))
            .filter(|line| line.contains(part))
            .map(str::to_owned)
            .collect()
    }
}

/// The new job asks for what the old one asked for, and says so to whoever
/// watches the worker.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_PROCESSOR_TEST_DATABASE_URL pointing at disposable migrated PostgreSQL"]
async fn the_new_job_keeps_the_request() {
    let pool = connect().await;
    let outside = connect().await;
    seed_tmdb_fixture(&pool).await;
    // Not in the order of the hashes.
    let params = ProcessTorrentParams {
        classify_mode: 1,
        ..flags_on_params(&[HASH_UNKNOWN, HASH_LOCAL, HASH_FOUND])
    };
    let options = QueueJobOptions::default().with_priority(7);
    let job = process_torrent_job(&params, options).expect("build the job");
    let id = enqueue_raw_at(&pool, &job.payload, 7).await;
    let registry = prometheus::Registry::new();
    let put_back = bitmagnet_processor::register_put_back_metric(&registry).expect("the counter");
    let worker =
        sole_worker(&pool, &FakeTmdb::new(found_answers())).with_put_back_metric(put_back.clone());
    let (capture, _logs) = captured();

    run_and_change(&worker, &outside, async |hold| {
        touch(hold, &[HASH_FOUND, HASH_UNKNOWN]).await;
    })
    .await;

    assert_eq!(job_status(&pool, &id).await, "processed");
    let mut payload: Value = serde_json::from_str(&job.payload).expect("a payload");
    payload["InfoHashes"] = serde_json::json!([HASH_UNKNOWN, HASH_FOUND]);
    let mut again = queued_besides(&pool, &[&id]).await;
    let pause = std::mem::take(&mut again[0].pause);
    assert!((pause - 5.0).abs() < 1.0, "{pause}");
    let expected = Queued {
        id: again[0].id.clone(),
        payload,
        status: "pending".to_owned(),
        retries: 0,
        max_retries: 2,
        priority: 7,
        pause: 0.0,
    };
    assert_eq!(again, [expected]);

    assert_eq!(put_back.get(), 2);
    assert_eq!(
        capture.lines_with("they have to be classified again"),
        [format!(
            "INFO bitmagnet_processor::worker: torrents changed while their process_torrent job \
             was running; they have to be classified again job_id={id} torrents=2"
        )]
    );

    // Left alone, they are done after that.
    make_ready(&pool, &again[0].id).await;
    worker.run_once().await.expect("run the new job");
    assert_eq!(job_status(&pool, &again[0].id).await, "processed");
    assert_eq!(queue_job_count(&pool).await, 2);
    assert_eq!(put_back.get(), 2);
}

/// TMDB that takes longer to answer than the job may.
struct SlowTmdb;

const TOO_LONG: Duration = Duration::from_millis(1_500);

#[async_trait]
impl Transport for SlowTmdb {
    async fn execute(&self, _: &Url) -> Result<HttpResponse, String> {
        tokio::time::sleep(TOO_LONG * 2).await;
        answer(200, None, "{}")
    }
}

/// A run that failed is repeated with all its torrents. Only when the job gives
/// up, a torrent that changed meanwhile needs a job of its own, however the run
/// has ended.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_PROCESSOR_TEST_DATABASE_URL pointing at disposable migrated PostgreSQL"]
async fn a_job_that_fails_for_good_leaves_what_changed_to_a_new_job() {
    let pool = connect().await;
    let outside = connect().await;
    let down = FakeTmdb::new(vec![("query=", answer(500, None, "{}"))]);
    let slow = ProcessTorrentWorkerConfig {
        job_timeout: TOO_LONG,
        ..sole_config()
    };
    let ways = [
        ("TMDB request failed", sole_worker(&pool, &down)),
        (
            "panicked",
            tmdb_worker_retrying(&pool, &Arc::new(PanickingTmdb), 1, sole_config(), None),
        ),
        (
            "1.5s timeout",
            tmdb_worker_retrying(&pool, &Arc::new(SlowTmdb), 1, slow, None),
        ),
    ];
    for (way, worker) in ways {
        seed_tmdb_fixture(&pool).await;
        let id = enqueue_raw_at(&pool, &payload_of(&[HASH_FOUND, HASH_UNKNOWN]), 10).await;
        for status in ["retry", "retry", "failed"] {
            make_ready(&pool, &id).await;
            run_and_change(&worker, &outside, async |hold| {
                touch(hold, &[HASH_UNKNOWN]).await;
            })
            .await;
            let row = job_row(&pool, &id).await;
            assert_eq!(row.status, status, "{way}");
            let error = row.error.expect("an error");
            assert!(error.contains(way), "{way}: {error}");
            let again = queued_besides(&pool, &[&id]).await;
            if status == "retry" {
                assert_eq!(again, [], "{way}");
            } else {
                assert_eq!(again.len(), 1, "{way}: {again:?}");
                assert_eq!(again[0].torrents(), [HASH_UNKNOWN], "{way}");
                assert_eq!((again[0].status.as_str(), again[0].retries), ("pending", 0));
            }
        }
    }
}

/// A job that ends before it has read its torrents can't tell whether one has
/// changed. It leaves no new job, which would end the same way, and says so.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_PROCESSOR_TEST_DATABASE_URL pointing at disposable migrated PostgreSQL"]
async fn a_job_that_has_read_nothing_leaves_nothing() {
    let pool = connect().await;
    seed_tmdb_fixture(&pool).await;
    let worker = sole_worker(&pool, &FakeTmdb::new(found_answers()));
    let id = enqueue_raw_at(&pool, &payload_of(&[HASH_FOUND]), 10).await;
    sqlx::query(
        "UPDATE queue_jobs SET max_retries = 0, \
         deadline = clock_timestamp() - interval '1 second' WHERE id = $1",
    )
    .bind(&id)
    .execute(&pool)
    .await
    .expect("let its deadline pass");
    let (capture, _logs) = captured();

    worker.run_once().await.expect("run the job");

    let row = job_row(&pool, &id).await;
    assert_eq!(row.status, "failed");
    let error = row.error.expect("an error");
    assert_eq!(error, "the job did not complete before its deadline");
    assert_eq!(queue_job_count(&pool).await, 1);
    let told = capture.lines_with("before it read its torrents");
    assert_eq!(told.len(), 1, "{told:?}");
    assert!(told[0].ends_with(&format!("job_id={id}")), "{told:?}");
}

/// Someone writes a torrent and takes a while to commit. The worker does not ask
/// TMDB about it again and again meanwhile.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_PROCESSOR_TEST_DATABASE_URL pointing at disposable migrated PostgreSQL"]
async fn a_busy_torrent_is_left_alone_for_a_while() {
    let pool = connect().await;
    let outside = connect().await;
    let active = async || -> i64 {
        sqlx::query_scalar("SELECT count(*) FROM queue_jobs WHERE status IN ('pending', 'retry')")
            .fetch_one(&outside)
            .await
            .expect("count the active jobs")
    };
    let mut asked = Vec::new();
    for is_busy in [false, true] {
        seed_tmdb_fixture(&pool).await;
        let tmdb = FakeTmdb::new(found_answers());
        let worker = sole_worker(&pool, &tmdb);
        enqueue_raw_at(&pool, &payload_of(&[HASH_FOUND]), 10).await;
        let mut hold = outside.begin().await.expect("begin a write");
        if is_busy {
            touch(&mut hold, &[HASH_FOUND]).await;
        }
        let (stop, stopped) = oneshot::channel::<()>();
        let run = worker.run_until(async {
            let _ = stopped.await;
        });
        let write = async {
            if is_busy {
                tokio::time::sleep(Duration::from_secs(4)).await;
            }
            hold.commit().await.expect("commit the write");
            let deadline = Instant::now() + Duration::from_secs(30);
            while active().await > 0 {
                assert!(Instant::now() < deadline, "the torrent does not settle");
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            stop.send(()).expect("the worker still runs");
        };
        tokio::join!(run, write);
        assert_eq!(left(HASH_FOUND).await.associations, 1);
        assert_eq!(queue_job_count(&pool).await, 1 + i64::from(is_busy));
        asked.push(tmdb.count("query="));
    }
    // One run while the torrent is written, and one after the pause.
    assert!(asked[0] > 0);
    assert_eq!(asked[1], 2 * asked[0]);
}

/// A torrent that comes after the job has looked for it needs a job too: its
/// importer's was refused if it named the same torrents.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_PROCESSOR_TEST_DATABASE_URL pointing at disposable migrated PostgreSQL"]
async fn a_torrent_that_came_after_the_job_has_looked_gets_a_new_job() {
    let pool = connect().await;
    let outside = connect().await;
    seed_tmdb_fixture(&pool).await;
    let worker = sole_worker(&pool, &FakeTmdb::new(found_answers()));
    let id = enqueue_raw_at(&pool, &payload_of(&[HASH_FOUND, HASH_A]), 10).await;

    run_and_change(&worker, &outside, async |_| {
        seed_torrent(&outside, HASH_A, PLAIN_NAME, 60_000_000).await;
    })
    .await;

    assert_eq!(job_status(&pool, &id).await, "processed");
    // The job for what is missing, as Go makes it, and the one for what came. The
    // old job left its workflow out, so they are not the same.
    let again = queued_besides(&pool, &[&id]).await;
    assert_eq!(again.len(), 2, "{again:?}");
    for job in again {
        assert_eq!(job.torrents(), [HASH_A]);
        make_ready(&pool, &job.id).await;
        worker.run_once().await.expect("run a new job");
        assert_eq!(job_status(&pool, &job.id).await, "processed");
    }
    assert_eq!(left(HASH_A).await.associations, 1);
}

/// Things that others do to a torrent.
const WRITERS: [(&str, &str); 5] = [
    (
        "its first hint",
        "INSERT INTO torrent_hints (info_hash, content_type, created_at, updated_at) \
         VALUES (decode($1, 'hex'), 'ebook', now(), now())",
    ),
    (
        "a new source",
        "WITH source AS (INSERT INTO torrent_sources (key, name, created_at, updated_at) \
                         VALUES ('synthetic', 'synthetic', now(), now()) RETURNING key) \
         INSERT INTO torrents_torrent_sources (source, info_hash, created_at, updated_at) \
         SELECT key, decode($1, 'hex'), now(), now() FROM source",
    ),
    (
        "another name",
        "UPDATE torrents SET name = 'other' WHERE info_hash = decode($1, 'hex')",
    ),
    (
        "another classification",
        "UPDATE torrent_contents SET updated_at = now() WHERE info_hash = decode($1, 'hex')",
    ),
    (
        "its deletion",
        "DELETE FROM torrents WHERE info_hash = decode($1, 'hex')",
    ),
];

/// Whoever saves a torrent lets in a hint and a source, and whoever deletes it
/// lets in nobody. A torrent that is left alone is not locked.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_PROCESSOR_TEST_DATABASE_URL pointing at disposable migrated PostgreSQL"]
async fn only_what_is_written_is_locked_and_no_more_than_it_takes() {
    let pool = connect().await;
    let (kept, changed): (InfoHash, InfoHash) = (
        HASH_A.parse().expect("a hash"),
        HASH_B.parse().expect("a hash"),
    );
    for (saves, lets_in) in [
        (true, &["its first hint", "a new source"][..]),
        (false, &[]),
    ] {
        reset(&pool).await;
        for info_hash in [HASH_A, HASH_B] {
            seed_torrent(&pool, info_hash, PLAIN_NAME, 60_000_000).await;
            seed_association(&pool, info_hash, "ebook", None, None).await;
        }
        let mut connection = pool.acquire().await.expect("connect");
        let read = input_versions(&mut connection, &[kept, changed])
            .await
            .expect("read the versions");
        touch(&mut connection, &[HASH_B]).await;
        let (save, delete) = if saves {
            (read, BTreeMap::new())
        } else {
            (BTreeMap::new(), read)
        };
        let held = UnchangedTorrents::begin(&pool, &save, &delete)
            .await
            .expect("lock");
        let to_save: &[_] = if saves { &[kept] } else { &[] };
        assert_eq!(held.to_save(), to_save);

        for (name, sql) in WRITERS {
            for (info_hash, gets_in) in [(HASH_A, lets_in.contains(&name)), (HASH_B, true)] {
                let mut other = pool.begin().await.expect("begin");
                sqlx::query("SET LOCAL lock_timeout = '100ms'")
                    .execute(&mut *other)
                    .await
                    .expect("do not wait long");
                let written = sqlx::query(sql).bind(info_hash).execute(&mut *other).await;
                other.rollback().await.expect("roll back");
                match written {
                    Ok(_) => assert!(gets_in, "saves={saves}: {name} of {info_hash} gets in"),
                    Err(error) => {
                        let code = error.as_database_error().and_then(|error| error.code());
                        assert_eq!(
                            code.as_deref(),
                            Some("55P03"),
                            "saves={saves}: {name}: {error}"
                        );
                        assert!(!gets_in, "saves={saves}: {name} of {info_hash} has to wait");
                    }
                }
            }
        }
        assert_eq!(held.commit().await.expect("commit"), [changed]);
        let left: Vec<_> = (input_versions(&mut connection, &[kept, changed]).await)
            .expect("read the versions")
            .into_keys()
            .collect();
        assert!(left.contains(&changed) && left.contains(&kept) == saves);
    }
}
