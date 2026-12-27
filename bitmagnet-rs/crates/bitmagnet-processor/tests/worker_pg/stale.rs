//! Torrents that someone else writes while a job is classifying them.
//!
//! The job leaves such a torrent as it is, and a new job classifies it again.
//! The rest of the job does not wait for that. `drive-two-rust-workers.sh` has
//! two workers and many steps; here is one worker, and every kind of change.

use std::time::Instant;

use bitmagnet_blocking::{input_versions, UnchangedTorrents, Written};
use bitmagnet_commit_trace::observer::{Commit, Observer};
use bitmagnet_commit_trace::process_torrent::{TABLES, WORKER};
use sqlx::PgConnection;
use tokio::sync::oneshot;

use super::deletes::{
    changes, half_broken_tmdb, left, seed_before, seed_with_doomed, Change, HASH_DOOMED,
};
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
    pub(super) pause: i64,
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
                priority, EXTRACT(EPOCH FROM run_after - created_at)::bigint AS pause \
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
    after_snapshot(worker.run_once(), outside, write)
        .await
        .expect("run the job")
}

/// The same barrier when the poll stops at its first commit.
pub(super) async fn after_snapshot<T>(
    poll: impl std::future::Future<Output = T>,
    outside: &PgPool,
    write: impl AsyncFnOnce(&mut PgConnection),
) -> T {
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
    let (ran, ()) = tokio::join!(poll, write);
    ran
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

/// Someone is still writing a torrent when the job comes to it. The job does not wait for that, and
/// so its other torrents don't either. It leaves the torrent to a new job.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_PROCESSOR_TEST_DATABASE_URL pointing at disposable migrated PostgreSQL"]
async fn a_job_does_not_wait_for_whoever_writes_one_of_its_torrents() {
    let pool = connect().await;
    let outside = connect().await;
    let rows = async || {
        let mut image = live_image(&outside).await;
        image.retain(|row| row.contains(HASH_DOOMED));
        image
    };
    for deletes in [false, true] {
        for change in changes() {
            // The job can be done beside these. Whoever saves a torrent lets them in.
            let is_done = match change.name {
                // These two do hold up the job. A deletion takes the source along, and whoever
                // updates that one holds nothing else of the torrent.
                "a source's seeders" if deletes => continue,
                // And this row is the one that the job saves. A worker holds the torrent as well.
                "another worker's classification as something else" if !deletes => continue,
                "a source's seeders" | "an importer's first hint" | "an importer's next hint" => {
                    !deletes
                }
                _ => false,
            };
            let name = format!("{}, deletes={deletes}", change.name);
            if deletes {
                seed_before(&pool, &change).await;
            } else {
                seed_plain_before(&pool, &change).await;
            }
            let before = rows().await;
            let id = enqueue_raw_at(&pool, &payload_of(&[HASH_DOOMED, HASH_LOCAL]), 10).await;
            let tmdb = half_broken_tmdb();
            let worker = tmdb_worker_with(&pool, &tmdb, 1, sole_config());
            let mut hold = outside.begin().await.expect("begin a write");
            change.make(&mut hold).await;

            let ran = tokio::time::timeout(Duration::from_secs(20), worker.run_once()).await;

            let ran = ran.unwrap_or_else(|_| panic!("{name}: the job waits for the writer"));
            ran.expect("run the job");
            assert_eq!(job_status(&pool, &id).await, "processed", "{name}");
            assert_eq!(left(HASH_LOCAL).await.associations, 1, "{name}");
            assert_eq!(rows().await != before, is_done, "{name}");
            let again = queued_besides(&pool, &[&id]).await;
            let torrents: Vec<_> = again.iter().flat_map(Queued::torrents).collect();
            let expected: &[_] = if is_done { &[] } else { &[HASH_DOOMED] };
            assert_eq!(torrents, expected, "{name}");
            hold.rollback().await.expect("give up the change");
        }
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
/// watches the worker. What is not there gets another one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_PROCESSOR_TEST_DATABASE_URL pointing at disposable migrated PostgreSQL"]
async fn the_new_job_keeps_the_request() {
    let pool = connect().await;
    let outside = connect().await;
    seed_tmdb_fixture(&pool).await;
    // Not in the order of the hashes.
    let params = ProcessTorrentParams {
        classify_mode: 1,
        ..flags_on_params(&[HASH_UNKNOWN, HASH_MISSING, HASH_LOCAL, HASH_FOUND])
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
    let queued = |id: &str, torrents: &[&str], priority, pause| {
        let mut payload: Value = serde_json::from_str(&job.payload).expect("a payload");
        payload["InfoHashes"] = serde_json::json!(torrents);
        Queued {
            id: id.to_owned(),
            payload,
            status: "pending".to_owned(),
            retries: 0,
            max_retries: 2,
            priority,
            pause,
        }
    };
    let mut new = queued_besides(&pool, &[&id]).await;
    new.sort_by_key(|job| job.torrents().len());
    let [missing, again] = &new[..] else {
        panic!("not two new jobs, but {new:?}");
    };
    assert_eq!(missing, &queued(&missing.id, &[HASH_MISSING], 0, 0));
    let changed = [HASH_UNKNOWN, HASH_FOUND];
    assert_eq!(again, &queued(&again.id, &changed, 7, 5));

    let counted = || ["changed", "scraped"].map(|why| put_back.with_label_values(&[why]).get());
    assert_eq!(counted(), [2, 0]);
    assert_eq!(
        capture.lines_with("classifies them again"),
        [format!(
            "INFO bitmagnet_processor::worker: torrents changed while their process_torrent job \
             was running; a new job classifies them again job_id={id} torrents=2 scraped=0"
        )]
    );

    // Left alone, they are done after that.
    make_ready(&pool, &again.id).await;
    for (job, status) in [(missing, "retry"), (again, "processed")] {
        worker.run_once().await.expect("run a new job");
        assert_eq!(job_status(&pool, &job.id).await, status);
    }
    assert_eq!(queue_job_count(&pool).await, 3);
    assert_eq!(counted(), [2, 0]);
}

/// The torrents that `commit` removes, and the others that it writes anything of.
fn torrents_of(commit: &Commit) -> [BTreeSet<String>; 2] {
    let of = |row: &String| {
        let row: Value = serde_json::from_str(row).expect("a row");
        let info_hash = row["info_hash"].as_str()?;
        Some(info_hash.trim_start_matches("\\x").to_owned())
    };
    let removed: BTreeSet<_> = (commit.writes.iter())
        .filter(|write| write.relation == "torrents" && write.new.is_none())
        .filter_map(|write| of(write.old.as_ref()?))
        .collect();
    let written = (commit.writes.iter())
        .filter_map(|write| of(write.new.as_ref().or(write.old.as_ref())?))
        .filter(|info_hash| !removed.contains(info_hash))
        .collect();
    [removed, written]
}

/// The jobs that `commit` writes: whether each is new, its status, priority and payload.
fn jobs_of(commit: &Commit) -> Vec<(bool, String, i64, Value)> {
    let jobs = (commit.writes.iter()).filter(|write| write.relation == "queue_jobs");
    let mut jobs: Vec<_> = jobs
        .map(|write| {
            let row = write.new.as_ref().expect("no job is removed");
            let row: Value = serde_json::from_str(row).expect("a row");
            (
                write.old.is_none(),
                row["status"].as_str().expect("a status").to_owned(),
                row["priority"].as_i64().expect("a priority"),
                row["payload"].clone(),
            )
        })
        .collect();
    jobs.sort_by_key(|(is_new, _, priority, _)| (*is_new, *priority));
    jobs
}

/// One torrent of a job is saved, one is deleted, one fails and one changes meanwhile. The worker
/// makes two commits. The first is about the first two and nobody else, and the second about the jobs:
/// this one is done, and each of the other two torrents is in one that follows. If nothing fails or
/// changes, no job follows.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_PROCESSOR_TEST_DATABASE_URL pointing at disposable migrated PostgreSQL"]
async fn each_torrent_of_a_job_ends_in_one_place() {
    let outside = connect().await;
    let url = std::env::var(TEST_DATABASE_URL).expect("checked by connect()");
    for is_mixed in [true, false] {
        seed_with_doomed(&outside).await;
        let mut observer = Observer::start(&url, TEST_DATABASE_NAME, TABLES)
            .await
            .expect("start recording");
        let pool = PgPoolOptions::new()
            .max_connections(4)
            .connect_with(observer.connect_as(WORKER))
            .await
            .expect("connect the worker");
        // Two of them are named twice.
        let named: &[&str] = if is_mixed {
            &[
                HASH_FOUND,
                HASH_LOCAL,
                HASH_A,
                HASH_UNKNOWN,
                HASH_LOCAL,
                HASH_FOUND,
            ]
        } else {
            &[HASH_FOUND, HASH_LOCAL, HASH_LOCAL]
        };
        let job = process_torrent_job(&flags_on_params(named), QueueJobOptions::default())
            .expect("build the job");
        enqueue_raw_at(&outside, &job.payload, 7).await;
        let worker = sole_worker(&pool, &half_broken_tmdb());

        run_and_change(&worker, &outside, async |hold| {
            if is_mixed {
                touch(hold, &[HASH_FOUND]).await;
            }
        })
        .await;

        let commits = observer.look().await.expect("look").commits;
        let ours: Vec<_> = (commits.iter())
            .filter(|commit| commit.author == WORKER)
            .collect();
        let [written, settled] = ours[..] else {
            panic!("not two commits of the worker, but {commits:?}");
        };
        let asked: Value = serde_json::from_str(&job.payload).expect("a payload");
        let new = |priority, torrent| {
            let mut payload = asked.clone();
            payload["InfoHashes"] = serde_json::json!([torrent]);
            (true, "pending".to_owned(), priority, payload)
        };
        let set = |torrents: &[&str]| -> BTreeSet<String> {
            torrents.iter().map(|&one| one.to_owned()).collect()
        };
        let (removed, saved, follow) = if is_mixed {
            let follow = vec![new(0, HASH_UNKNOWN), new(7, HASH_FOUND)];
            (set(&[HASH_A]), set(&[HASH_LOCAL]), follow)
        } else {
            (set(&[]), set(&[HASH_FOUND, HASH_LOCAL]), vec![])
        };
        assert_eq!(torrents_of(written), [removed, saved]);
        assert_eq!(jobs_of(written), []);
        assert_eq!(torrents_of(settled), [set(&[]), set(&[])]);
        let done = (false, "processed".to_owned(), 7, asked.clone());
        assert_eq!(jobs_of(settled), [vec![done], follow].concat());
        drop(worker);
        pool.close().await;
        observer.finish().await.expect("a whole history");
    }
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
        let (saved, deleted) = if saves {
            (vec![kept], Vec::new())
        } else {
            (Vec::new(), vec![kept])
        };
        let written = Written {
            saved,
            deleted,
            changed: vec![changed],
            gone: Vec::new(),
            scraped: 0,
        };
        assert_eq!(held.commit().await.expect("commit"), written);
        let left: Vec<_> = (input_versions(&mut connection, &[kept, changed]).await)
            .expect("read the versions")
            .into_keys()
            .collect();
        assert!(left.contains(&changed) && left.contains(&kept) == saves);
    }
}
