//! Jobs with torrents that the classifier deletes.
//!
//! Go drops the deletion when no other torrent of the job is classified, and
//! reports success. The worker deletes the torrent whatever its neighbours do.
//! What a job did is read back over a connection of the test's own.

use bitmagnet_blocking::input_versions;
use bitmagnet_bloom::{StableBloomFilter, StableBloomGeometry};
use bitmagnet_campaign::{assert_seen, Refusal, Seen};
use bitmagnet_processor::{BlockingFailure, BlockingManager, BoxError, DeleteTarget};
use ephyra::gens;
use ephyra::prelude::*;
use futures::future::BoxFuture;
use sqlx::PgConnection;

use super::stale::{queued_besides, run_and_change};
use super::*;

/// A second torrent to delete. Unlike [`HASH_A`], it has a row in
/// `torrent_contents` from an earlier job.
pub(super) const HASH_DOOMED: &str = HASH_BANNED_LATER;

/// What is left of a torrent.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Left {
    torrent: bool,
    pub(super) associations: i64,
    /// Its row in `deleted_torrents`, which the search index follows.
    audited: bool,
    /// Its hash in the persisted filter, which the crawler reads.
    blocked: bool,
}

pub(super) const DELETED: Left = Left {
    torrent: false,
    associations: 0,
    audited: true,
    blocked: true,
};

/// A torrent that is there, with this many associations.
const fn kept(associations: i64) -> Left {
    Left {
        torrent: true,
        associations,
        audited: false,
        blocked: false,
    }
}

/// The persisted filter, read without the blocking manager, which writes it.
async fn persisted_filter(pool: &PgPool) -> Option<StableBloomFilter> {
    let bytes: Vec<u8> =
        sqlx::query_scalar("SELECT lo_get(oid) FROM bloom_filters WHERE key = 'blocked_torrents'")
            .fetch_optional(pool)
            .await
            .expect("read the persisted filter")?;
    let geometry = StableBloomGeometry::new(100_000_000, 2, 5, 49).expect("Go's geometry");
    Some(StableBloomFilter::from_bytes(&bytes, geometry).expect("decode the persisted filter"))
}

async fn left_of(info_hashes: &[&str]) -> Vec<Left> {
    let pool = connect().await;
    let filter = persisted_filter(&pool).await;
    let mut left = Vec::new();
    for info_hash in info_hashes {
        let row = sqlx::query(
            "SELECT EXISTS (SELECT FROM torrents WHERE info_hash = h) AS torrent, \
                    (SELECT count(*) FROM torrent_contents WHERE info_hash = h) AS associations, \
                    EXISTS (SELECT FROM deleted_torrents WHERE info_hash = h) AS audited \
             FROM decode($1, 'hex') AS h",
        )
        .bind(info_hash)
        .fetch_one(&pool)
        .await
        .expect("read what is left of a torrent");
        let hash: InfoHash = info_hash.parse().expect("info hash");
        left.push(Left {
            torrent: row.get("torrent"),
            associations: row.get("associations"),
            audited: row.get("audited"),
            blocked: (filter.as_ref()).is_some_and(|filter| filter.test(hash.as_slice())),
        });
    }
    pool.close().await;
    left
}

pub(super) async fn left(info_hash: &str) -> Left {
    left_of(&[info_hash]).await[0]
}

/// [`seed_tmdb_fixture`]'s torrents, and two to delete.
async fn seed_with_doomed(pool: &PgPool) {
    allow(pool).await; // A failed test may have left its refusal.
    seed_tmdb_fixture(pool).await;
    seed_torrent(pool, HASH_A, BANNED_NAME, 1_000).await;
    seed_torrent(pool, HASH_DOOMED, BANNED_NAME, 1_000).await;
    seed_association(pool, HASH_DOOMED, "ebook", None, None).await;
    sqlx::query("TRUNCATE deleted_torrents")
        .execute(pool)
        .await
        .expect("empty the deletion audit");
}

/// The same, and what the change needs to be there.
pub(super) async fn seed_before(pool: &PgPool, change: &Change) {
    seed_with_doomed(pool).await;
    let mut connection = pool.acquire().await.expect("a connection");
    change.run(change.before, &mut connection).await;
}

/// TMDB finds [`HASH_FOUND`] and fails on [`HASH_UNKNOWN`].
pub(super) fn half_broken_tmdb() -> Arc<FakeTmdb> {
    let mut answers = found_answers();
    answers.push(("query=Unknown", answer(500, None, "{}")));
    FakeTmdb::new(answers)
}

fn payload(info_hashes: &[&str]) -> String {
    serde_json::json!({ "InfoHashes": info_hashes }).to_string()
}

/// The torrents that the jobs other than `id` name, with each job's status.
async fn others_named(pool: &PgPool, id: &str) -> Vec<(String, Vec<String>)> {
    sqlx::query(
        "SELECT status::text AS status, payload::text AS payload FROM queue_jobs WHERE id <> $1 \
         ORDER BY status::text",
    )
    .bind(id)
    .fetch_all(pool)
    .await
    .expect("read the other jobs")
    .iter()
    .map(|row| {
        let payload: Value = serde_json::from_str(row.get("payload")).expect("a payload");
        let hashes = payload["InfoHashes"].as_array().expect("InfoHashes").iter();
        (
            row.get("status"),
            hashes
                .map(|hash| hash.as_str().expect("a hash").to_owned())
                .collect(),
        )
    })
    .collect()
}

/// Every job of a torrent to delete and its neighbours, in both orders.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_PROCESSOR_TEST_DATABASE_URL pointing at disposable migrated PostgreSQL"]
async fn a_deletion_does_not_depend_on_the_other_torrents_of_its_job() {
    // Refused is HASH_UNKNOWN with a hint that the worker does not take.
    #[derive(Clone, Copy, PartialEq)]
    enum Unknown {
        FailsOnTmdb,
        Refused,
    }
    use Unknown::{FailsOnTmdb, Refused};
    let cases: &[(&[&str], Unknown)] = &[
        (&[HASH_A], FailsOnTmdb),
        (&[HASH_DOOMED], FailsOnTmdb),
        (&[HASH_A, HASH_DOOMED], FailsOnTmdb),
        (&[HASH_A, HASH_A], FailsOnTmdb),
        (&[HASH_A, HASH_LOCAL], FailsOnTmdb),
        (&[HASH_A, HASH_UNKNOWN], FailsOnTmdb),
        (&[HASH_A, HASH_MISSING], FailsOnTmdb),
        (&[HASH_A, HASH_UNKNOWN], Refused),
        (
            &[HASH_A, HASH_UNKNOWN, HASH_MISSING, HASH_FOUND],
            FailsOnTmdb,
        ),
        // Nothing to delete: no other torrent may go.
        (&[HASH_LOCAL], FailsOnTmdb),
        (&[HASH_UNKNOWN], FailsOnTmdb),
        (&[HASH_UNKNOWN], Refused),
        (&[HASH_MISSING], FailsOnTmdb),
        (&[HASH_UNKNOWN, HASH_MISSING], FailsOnTmdb),
    ];
    let fails = |hash: &&&str| [HASH_UNKNOWN, HASH_MISSING].contains(*hash);
    let pool = connect().await;
    let mut wrong = Vec::new();
    for (job, unknown) in cases {
        let mut reversed = job.to_vec();
        reversed.reverse();
        let mut orders = vec![job.to_vec(), reversed];
        orders.dedup();
        for job in orders {
            seed_with_doomed(&pool).await;
            if *unknown == Refused {
                seed_hint(
                    &pool,
                    HASH_UNKNOWN,
                    "movie",
                    &[("video_source", "'blu-ray'")],
                )
                .await;
            }
            let id = enqueue_raw_at(&pool, &payload(&job), 10).await;
            let worker = sole_worker(&pool, &half_broken_tmdb());
            worker.run_once().await.expect("run the job");
            let works = job.iter().any(|hash| !fails(&hash));
            if works && *unknown == Refused {
                // It is split before anything is done, and the two new jobs do the work.
                for _ in 0..2 {
                    worker.run_once().await.expect("run a new job");
                }
            }

            let seeded = [HASH_A, HASH_DOOMED, HASH_LOCAL, HASH_FOUND, HASH_UNKNOWN];
            let expected = seeded.map(|hash| match hash {
                HASH_A | HASH_DOOMED if job.contains(&hash) => DELETED,
                HASH_LOCAL | HASH_FOUND if job.contains(&hash) => kept(1),
                _ => kept(i64::from(hash == HASH_DOOMED)),
            });
            let actual = left_of(&seeded).await;
            // With work done, the torrents that failed wait in a job of their
            // own. With none, the job itself says what failed.
            let mut failing: Vec<String> = job
                .iter()
                .filter(fails)
                .map(|hash| (*hash).to_owned())
                .collect();
            // Missing torrents lead Go's retry job.
            failing.sort_by_key(|hash| hash != HASH_MISSING);
            let (status, others) = match (works, failing.is_empty()) {
                (true, true) => ("processed", vec![]),
                (true, false) if *unknown == Refused => {
                    let others = job.iter().filter(|hash| !fails(hash));
                    let others = others.map(|hash| (*hash).to_owned()).collect();
                    let new = [("failed", failing), ("processed", others)];
                    let new = new.map(|(status, hashes)| (status.to_owned(), hashes));
                    ("processed", new.to_vec())
                }
                (true, false) => ("processed", vec![("pending".to_owned(), failing)]),
                (false, _) if *unknown == Refused => ("failed", vec![]),
                (false, _) => ("retry", vec![]),
            };
            let row = job_row(&pool, &id).await;
            let seen = (row.status.as_str(), others_named(&pool, &id).await);
            if actual != expected || seen != (status, others.clone()) {
                wrong.push(format!(
                    "{job:?}\n  expected {expected:?} {status} {others:?}\n  actual   {actual:?} {seen:?} {:?}",
                    row.error
                ));
            }
        }
    }
    assert!(
        wrong.is_empty(),
        "{} wrong:\n{}",
        wrong.len(),
        wrong.join("\n")
    );
}

/// Makes PostgreSQL refuse one kind of write, until [`allow`].
async fn refuse(pool: &PgPool, event: &str, when: &str) {
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "CREATE FUNCTION refuse_for_a_test() RETURNS trigger LANGUAGE plpgsql AS $$ \
         BEGIN RAISE EXCEPTION 'refused for a test'; END $$; \
         CREATE TRIGGER refuse_for_a_test BEFORE {event} FOR EACH ROW WHEN ({when}) \
         EXECUTE FUNCTION refuse_for_a_test();"
    )))
    .execute(pool)
    .await
    .expect("install the refusal");
}

async fn allow(pool: &PgPool) {
    sqlx::raw_sql("DROP FUNCTION IF EXISTS refuse_for_a_test CASCADE")
        .execute(pool)
        .await
        .expect("remove the refusal");
}

async fn status_and_error(pool: &PgPool, id: &str) -> (String, i32, String) {
    let row = job_row(pool, id).await;
    (row.status, row.retries, row.error.unwrap_or_default())
}

/// A deletion that PostgreSQL refuses is not reported as done. Its job is
/// tried again, and says why when it has no retry left.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_PROCESSOR_TEST_DATABASE_URL pointing at disposable migrated PostgreSQL"]
async fn a_failed_deletion_is_tried_again_and_then_reported() {
    const ERROR: &str = "job failed to process: blocking whole-torrent deletes failed";
    let pool = connect().await;
    for recovers in [true, false] {
        seed_with_doomed(&pool).await;
        let id = enqueue_raw_at(&pool, &payload(&[HASH_DOOMED]), 10).await;
        let worker = sole_worker(&pool, &half_broken_tmdb());
        refuse(&pool, "DELETE ON torrents", "true").await;
        for (retries, status) in [(0, "retry"), (1, "retry"), (2, "failed")] {
            worker.run_once().await.expect("run the job");
            assert_eq!(
                status_and_error(&pool, &id).await,
                (status.to_owned(), retries, ERROR.to_owned())
            );
            assert_eq!(left(HASH_DOOMED).await, kept(1));
            if recovers {
                break;
            }
            make_ready(&pool, &id).await;
        }
        allow(&pool).await;
        if recovers {
            make_ready(&pool, &id).await;
            worker.run_once().await.expect("run the job again");
            assert_eq!(job_status(&pool, &id).await, "processed");
            assert_eq!(left(HASH_DOOMED).await, DELETED);
        }
    }
}

const RENAME: &str = "UPDATE torrents SET name = 'Synthetic Story.m4b', size = 60000000 \
                      WHERE info_hash = decode($1, 'hex')";

/// Something that someone else does to [`HASH_DOOMED`].
pub(super) struct Change {
    pub(super) name: &'static str,
    /// What is there before the torrent is read.
    before: &'static [&'static str],
    sql: &'static [&'static str],
    /// What is left of it when it was to be deleted for what it was before,
    /// and when the worker has looked at it again.
    left: [Left; 2],
}

impl Change {
    pub(super) async fn make(&self, connection: &mut PgConnection) {
        self.run(self.sql, connection).await;
    }

    async fn run(&self, statements: &[&'static str], connection: &mut PgConnection) {
        for sql in statements {
            sqlx::query(*sql)
                .bind(HASH_DOOMED)
                .execute(&mut *connection)
                .await
                .unwrap_or_else(|error| panic!("{}: {error}", self.name));
        }
    }
}

/// As the importer writes it.
const HINT: &str = "INSERT INTO torrent_hints (info_hash, content_type, created_at, updated_at) \
                    VALUES (decode($1, 'hex'), 'ebook', now(), now()) \
                    ON CONFLICT (info_hash) DO UPDATE SET updated_at = EXCLUDED.updated_at";
/// As the workers write it. [`seed_with_doomed`] has the first one.
const CLASSIFY_AGAIN: &str =
    "INSERT INTO torrent_contents (info_hash, content_type, languages, created_at, updated_at, \
     tsv, published_at, size) VALUES (decode($1, 'hex'), 'ebook', '[]', now(), now(), '', now(), 1) \
     ON CONFLICT (id) DO UPDATE SET updated_at = EXCLUDED.updated_at";

pub(super) fn changes() -> [Change; 11] {
    let untouched = kept(1);
    let came_back = Left {
        audited: true,
        ..kept(0)
    };
    [
        Change {
            name: "another name, which is not banned",
            before: &[],
            sql: &[RENAME],
            left: [untouched, untouched],
        },
        Change {
            name: "written again as it was",
            before: &[],
            sql: &["UPDATE torrents SET name = name WHERE info_hash = decode($1, 'hex')"],
            left: [untouched, DELETED],
        },
        Change {
            name: "deleted, and back with another name",
            before: &[],
            sql: &[
                "DELETE FROM torrents WHERE info_hash = decode($1, 'hex')",
                "INSERT INTO torrents (info_hash, name, size, private, files_status, created_at, \
                 updated_at) VALUES (decode($1, 'hex'), 'Synthetic Story.m4b', 60000000, false, \
                 'single', '2024-01-02 03:04:05.123456+00', '2024-01-02 03:04:05.123456+00')",
            ],
            left: [
                came_back,
                Left {
                    associations: 1,
                    ..came_back
                },
            ],
        },
        // Every column is as [`seed_torrent`] wrote it, its timestamps too.
        Change {
            name: "deleted, and back exactly as it was",
            before: &[],
            sql: &[
                "DELETE FROM torrents WHERE info_hash = decode($1, 'hex')",
                "INSERT INTO torrents (info_hash, name, size, private, files_status, created_at, \
                 updated_at) VALUES (decode($1, 'hex'), 'Synthetic paedo marker.txt', 1000, false, \
                 'single', '2024-01-02 03:04:05.123456+00', '2024-01-02 03:04:05.123456+00')",
            ],
            left: [came_back, DELETED],
        },
        Change {
            name: "an importer's first hint",
            before: &[],
            sql: &[HINT],
            left: [untouched, DELETED],
        },
        Change {
            name: "an importer's next hint",
            before: &[HINT],
            sql: &[HINT],
            left: [untouched, DELETED],
        },
        Change {
            name: "another worker's classification",
            before: &[],
            sql: &[CLASSIFY_AGAIN],
            left: [untouched, DELETED],
        },
        Change {
            name: "another worker's classification as something else",
            before: &[],
            sql: &[
                "INSERT INTO torrent_contents (info_hash, content_type, languages, created_at, \
                 updated_at, tsv, published_at, size) VALUES (decode($1, 'hex'), 'audiobook', \
                 '[]', now(), now(), '', now(), 1)",
            ],
            left: [kept(2), DELETED],
        },
        Change {
            name: "a classification that another worker removed",
            before: &[],
            sql: &["DELETE FROM torrent_contents WHERE info_hash = decode($1, 'hex')"],
            left: [kept(0), DELETED],
        },
        // The classifier does not read these, and the torrent goes at once.
        Change {
            name: "a source's seeders",
            before: &[],
            sql: &["UPDATE torrents_torrent_sources SET seeders = 8 \
                    WHERE info_hash = decode($1, 'hex')"],
            left: [DELETED, DELETED],
        },
        Change {
            name: "deleted by someone else",
            before: &[],
            sql: &["DELETE FROM torrents WHERE info_hash = decode($1, 'hex')"],
            left: [DELETED, DELETED],
        },
    ]
}

/// The torrent changes after the worker has read it, and before it writes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_PROCESSOR_TEST_DATABASE_URL pointing at disposable migrated PostgreSQL"]
async fn a_torrent_that_changed_since_it_was_read_is_not_deleted() {
    let pool = connect().await;
    let outside = connect().await;
    for change in changes() {
        for neighbours in [&[HASH_LOCAL][..], &[][..]] {
            let name = format!("{} beside {neighbours:?}", change.name);
            seed_before(&pool, &change).await;
            let job = [&[HASH_DOOMED], neighbours].concat();
            let id = enqueue_raw_at(&pool, &payload(&job), 10).await;
            let worker = sole_worker(&pool, &half_broken_tmdb());

            run_and_change(&worker, &outside, async |hold| change.make(hold).await).await;

            // The job is done, and so is its neighbour.
            assert_eq!(job_status(&pool, &id).await, "processed", "{name}");
            let classified = i64::try_from(neighbours.len()).expect("a count");
            assert_eq!(left(HASH_LOCAL).await, kept(classified), "{name}");
            assert_eq!(left(HASH_DOOMED).await, change.left[0], "{name}");
            run_again(&pool, &worker, &id, &change.left, &name).await;
        }
    }
}

/// Runs the job that takes the place of `id` for [`HASH_DOOMED`], if something
/// of it was left.
async fn run_again(
    pool: &PgPool,
    worker: &ProcessTorrentWorker,
    id: &str,
    expected: &[Left; 2],
    name: &str,
) {
    let again = queued_besides(pool, &[id]).await;
    if expected[0] == DELETED {
        assert_eq!(again, [], "{name}");
        return;
    }
    assert_eq!(again.len(), 1, "{name}: {again:?}");
    assert_eq!(again[0].torrents(), [HASH_DOOMED], "{name}");
    make_ready(pool, &again[0].id).await;
    worker.run_once().await.expect("run the new job");
    assert_eq!(job_status(pool, &again[0].id).await, "processed", "{name}");
    assert_eq!(left(HASH_DOOMED).await, expected[1], "{name}, second run");
}

/// The torrent as it is now, to be deleted for that.
async fn target(pool: &PgPool, info_hash: &str) -> DeleteTarget {
    let info_hash: InfoHash = info_hash.parse().expect("info hash");
    let mut connection = pool.acquire().await.expect("a connection");
    let mut versions = input_versions(&mut connection, &[info_hash])
        .await
        .expect("read the version");
    DeleteTarget {
        info_hash,
        version: versions.remove(&info_hash).expect("a torrent"),
    }
}

/// Not even with every column as it was, and without any other row to tell by.
/// Nobody else changes it: vacuuming freezes and moves a row, but keeps its `xmin`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_PROCESSOR_TEST_DATABASE_URL pointing at disposable migrated PostgreSQL"]
async fn a_torrent_that_comes_back_never_has_a_version_from_before() {
    let pool = connect().await;
    reset(&pool).await;
    seed_torrent(&pool, HASH_A, BANNED_NAME, 1_000).await;
    let row = "SELECT to_jsonb(t)::text FROM torrents t";
    let columns: String = sqlx::query_scalar(row)
        .fetch_one(&pool)
        .await
        .expect("read");
    let mut seen = vec![target(&pool, HASH_A).await.version];
    let mut connection = pool.acquire().await.expect("connect");
    // Not the generated columns.
    let back = "INSERT INTO torrents (info_hash, name, size, private, files_status, created_at, \
                updated_at) SELECT info_hash, name, size, private, files_status, created_at, \
                updated_at FROM kept";
    let gone = "DELETE FROM torrents";
    let transactions = [
        vec![gone.to_owned(), back.to_owned()],
        vec![format!("{gone}; {back}")],
    ];
    sqlx::raw_sql("CREATE TEMP TABLE kept AS SELECT * FROM torrents")
        .execute(&mut *connection)
        .await
        .expect("keep the row");
    for transaction in transactions {
        for sql in transaction {
            sqlx::raw_sql(sqlx::AssertSqlSafe(sql))
                .execute(&mut *connection)
                .await
                .expect("delete it or bring it back");
        }
        let now: String = sqlx::query_scalar(row)
            .fetch_one(&pool)
            .await
            .expect("read");
        assert_eq!(now, columns);
        let version = target(&pool, HASH_A).await.version;
        assert!(!seen.contains(&version), "{version:?} in {seen:?}");
        for vacuum in ["VACUUM (FREEZE) torrents", "VACUUM (FULL, FREEZE) torrents"] {
            sqlx::raw_sql(vacuum).execute(&pool).await.expect("vacuum");
            assert_eq!(target(&pool, HASH_A).await.version, version, "{vacuum}");
        }
        seen.push(version);
    }
}

/// Another writer's transaction, while a flush is under way.
#[derive(Clone, Copy, Debug)]
enum Beside {
    /// It has written before the flush starts, and commits while that waits for it.
    Commits,
    /// The same, but it is rolled back.
    RollsBack,
    /// It starts and commits once the flush is under way, but has not come to this torrent.
    Overtakes,
}

/// A manager whose next hashes wait: its first call has flushed.
pub(super) async fn waiting_manager(pool: &PgPool) -> PersistentBlockingManager {
    let manager = PersistentBlockingManager::new(pool.clone());
    manager.filter(&[]).await.expect("the first flush");
    manager
}

/// Makes the flush fail once, as when PostgreSQL refuses to write the filter.
async fn fail_a_flush(pool: &PgPool, manager: &PersistentBlockingManager) {
    sqlx::query("ALTER TABLE bloom_filters RENAME TO bloom_filters_away")
        .execute(pool)
        .await
        .expect("take the filter away");
    let flushed = manager.finalize().await;
    sqlx::query("ALTER TABLE bloom_filters_away RENAME TO bloom_filters")
        .execute(pool)
        .await
        .expect("bring the filter back");
    flushed.expect_err("a flush without a filter");
}

/// A hash can wait for its flush long after its torrent was classified. What is
/// there by then is only deleted if it is still what was classified, and only
/// what is gone is blocked. Here it has to wait because a flush failed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_PROCESSOR_TEST_DATABASE_URL pointing at disposable migrated PostgreSQL"]
async fn a_waiting_deletion_spares_a_torrent_that_was_written_since() {
    let pool = connect().await;
    for change in changes() {
        let name = change.name;
        seed_before(&pool, &change).await;
        let manager = waiting_manager(&pool).await;
        let both = [
            target(&pool, HASH_DOOMED).await,
            target(&pool, HASH_A).await,
        ];
        manager.delete(&both).await.expect("let them wait");
        fail_a_flush(&pool, &manager).await;
        assert_eq!(left(HASH_DOOMED).await, kept(1), "{name}");
        change
            .make(&mut pool.acquire().await.expect("connect"))
            .await;

        manager.finalize().await.expect("flush");

        assert_eq!(left(HASH_DOOMED).await, change.left[0], "{name}");
        assert_eq!(left(HASH_A).await, DELETED, "{name}, unchanged");
        let hash = both[0].info_hash;
        let eligible = manager.filter(&[hash]).await.expect("ask the manager");
        assert_eq!(eligible.is_empty(), change.left[0].blocked, "{name}");
        let later = manager.finalize().await.expect("flush again");
        assert_eq!(later, BlockingFinalizeOutcome::NothingPending, "{name}");
    }
}

/// PostgreSQL gives a statement one view of the database. A flush must also see what was
/// committed after it started, whether or not it had to wait for that.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_PROCESSOR_TEST_DATABASE_URL pointing at disposable migrated PostgreSQL"]
async fn a_flush_looks_at_what_was_committed_while_it_ran() {
    let pool = connect().await;
    let outside = connect().await;
    let mut wrong = Vec::new();
    for change in changes() {
        for beside in [Beside::Commits, Beside::RollsBack, Beside::Overtakes] {
            seed_before(&pool, &change).await;
            // The flush comes to this one first.
            seed_association(&pool, HASH_A, "ebook", None, None).await;
            let manager = waiting_manager(&pool).await;
            let both = [
                target(&pool, HASH_A).await,
                target(&pool, HASH_DOOMED).await,
            ];
            manager.delete(&both).await.expect("let them wait");
            let mut hold = outside.begin().await.expect("begin the writer");
            if let Beside::Overtakes = beside {
                // Whichever row of it the flush wants, it stops there.
                for sql in [
                    "SELECT FROM torrents WHERE info_hash = decode($1, 'hex') FOR UPDATE",
                    "SELECT FROM torrent_contents WHERE info_hash = decode($1, 'hex') FOR UPDATE",
                ] {
                    sqlx::query(sql)
                        .bind(HASH_A)
                        .execute(&mut *hold)
                        .await
                        .expect("hold the first torrent");
                }
            } else {
                change.make(&mut hold).await;
            }
            let write = async {
                wait_until_a_handler_is_stalled(&outside).await;
                if let Beside::Overtakes = beside {
                    let mut writer = outside.begin().await.expect("begin the writer");
                    change.make(&mut writer).await;
                    writer.commit().await.expect("commit the change");
                }
                if let Beside::RollsBack = beside {
                    hold.rollback().await.expect("take the change back");
                } else {
                    hold.commit().await.expect("commit");
                }
            };

            let (flushed, ()) = tokio::join!(manager.finalize(), write);

            flushed.expect("flush");
            let expected = match beside {
                Beside::RollsBack => DELETED,
                Beside::Commits | Beside::Overtakes => change.left[0],
            };
            assert_eq!(left(HASH_A).await, DELETED, "{}, {beside:?}", change.name);
            let left = left(HASH_DOOMED).await;
            if left != expected {
                wrong.push(format!("{}, {beside:?}: {left:?}", change.name));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// A worker's role can have few rights. PostgreSQL asks for `UPDATE` on a column of a
/// table to lock its rows, though the flush updates neither of these two.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_PROCESSOR_TEST_DATABASE_URL pointing at disposable migrated PostgreSQL"]
async fn a_flush_needs_update_on_one_column_of_torrents_and_of_their_hints() {
    let pool = connect().await;
    seed_with_doomed(&pool).await;
    // The filter is there, and the role doesn't own it.
    waiting_manager(&pool).await;
    let probe = probe_role_pool(
        &pool,
        &[
            "GRANT SELECT, DELETE, UPDATE (updated_at) ON torrents TO bitmagnet_blocking_probe",
            "GRANT SELECT, UPDATE (updated_at) ON torrent_hints TO bitmagnet_blocking_probe",
            // The worker writes these two for other reasons.
            "GRANT SELECT, UPDATE ON torrent_contents TO bitmagnet_blocking_probe",
            "GRANT SELECT, INSERT, UPDATE ON deleted_torrents TO bitmagnet_blocking_probe",
            "GRANT SELECT ON bloom_filters TO bitmagnet_blocking_probe",
        ],
    )
    .await;
    grant_the_filter(&pool).await;
    let manager = waiting_manager(&probe).await;
    let doomed = target(&pool, HASH_DOOMED).await;
    manager.delete(&[doomed]).await.expect("let it wait");

    for (table, revoke, grant) in [
        (
            "torrents",
            "REVOKE UPDATE (updated_at) ON torrents FROM bitmagnet_blocking_probe",
            "GRANT UPDATE (updated_at) ON torrents TO bitmagnet_blocking_probe",
        ),
        (
            "torrent_hints",
            "REVOKE UPDATE (updated_at) ON torrent_hints FROM bitmagnet_blocking_probe",
            "GRANT UPDATE (updated_at) ON torrent_hints TO bitmagnet_blocking_probe",
        ),
    ] {
        sqlx::query(revoke).execute(&pool).await.expect("revoke it");
        let error = manager.finalize().await.expect_err("a flush without it");
        sqlx::query(grant).execute(&pool).await.expect("grant it");
        let failure = BlockingFailure::of_flush(&error);
        assert_eq!(failure.sqlstate.as_deref(), Some("42501"), "{failure:?}");
        let denied = format!("permission denied for table {table}");
        assert!(failure.error.ends_with(&denied), "{failure:?}");
        assert_eq!(left(HASH_DOOMED).await, kept(1), "{table}");
    }

    // The hash was kept, and with both rights the flush does the rest.
    manager.finalize().await.expect("flush");
    assert_eq!(left(HASH_DOOMED).await, DELETED);
    probe.close().await;
    drop_probe_role(&pool).await;
}

/// Each of these holds a row of the torrent's when the flush starts, and then needs the
/// torrent itself, as a foreign key does.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_PROCESSOR_TEST_DATABASE_URL pointing at disposable migrated PostgreSQL"]
async fn a_flush_does_not_deadlock_with_another_writer_of_the_torrent() {
    let pool = connect().await;
    let outside = connect().await;
    for (writer, first, then) in [
        (
            "a worker that adds a tag",
            CLASSIFY_AGAIN,
            "INSERT INTO torrent_tags (info_hash, name, created_at, updated_at) \
             VALUES (decode($1, 'hex'), 'a-tag', now(), now())",
        ),
        (
            "an importer that adds a source",
            HINT,
            "INSERT INTO torrents_torrent_sources (source, info_hash, created_at, updated_at) \
             VALUES ('another', decode($1, 'hex'), now(), now())",
        ),
    ] {
        seed_with_doomed(&pool).await;
        for sql in [
            HINT,
            "INSERT INTO torrent_sources (key, name, created_at, updated_at) \
             SELECT 'another', $1, now(), now() ON CONFLICT DO NOTHING",
        ] {
            sqlx::query(sql)
                .bind(HASH_DOOMED)
                .execute(&pool)
                .await
                .expect("seed what the writers need");
        }
        let manager = waiting_manager(&pool).await;
        let doomed = target(&pool, HASH_DOOMED).await;
        manager.delete(&[doomed]).await.expect("let it wait");
        let mut transaction = outside.begin().await.expect("begin the writer");
        let write = |sql| sqlx::query(sql).bind(HASH_DOOMED);
        write(first)
            .execute(&mut *transaction)
            .await
            .expect("write the first row");
        let rest = async {
            wait_until_a_handler_is_stalled(&outside).await;
            write(then).execute(&mut *transaction).await?;
            transaction.commit().await
        };

        let (flushed, written) = tokio::join!(manager.finalize(), rest);

        written.unwrap_or_else(|error: sqlx::Error| panic!("{writer}: {error}"));
        flushed.unwrap_or_else(|error| panic!("the flush beside {writer}: {error:?}"));
        assert_eq!(left(HASH_DOOMED).await, kept(1), "{writer}");
    }
}

/// Who blocks a hash for itself, such as `torrent.delete`, has no version to
/// name, and gets rid of whatever torrent has the hash at the flush.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_PROCESSOR_TEST_DATABASE_URL pointing at disposable migrated PostgreSQL"]
async fn a_hash_that_was_blocked_for_itself_goes_whatever_it_is() {
    let pool = connect().await;
    for change in changes() {
        seed_with_doomed(&pool).await;
        let manager = waiting_manager(&pool).await;
        let doomed = target(&pool, HASH_DOOMED).await;
        (manager.block(&[doomed.info_hash], false).await).expect("let it wait");
        // A job that classified it does not make it any safer.
        manager.delete(&[doomed]).await.expect("let it wait");
        change
            .make(&mut pool.acquire().await.expect("connect"))
            .await;

        manager.finalize().await.expect("flush");

        assert_eq!(left(HASH_DOOMED).await, DELETED, "{}", change.name);
    }
}

/// Someone else writes the torrent once the job has handed it over.
struct ThenChanges {
    manager: PersistentBlockingManager,
    pool: PgPool,
    change: Mutex<Option<Change>>,
}

impl BlockingManager for ThenChanges {
    fn block<'a>(&'a self, targets: &'a [DeleteTarget]) -> BoxFuture<'a, Result<(), BoxError>> {
        Box::pin(async move {
            BlockingManager::block(&self.manager, targets).await?;
            let change = self.change.lock().expect("change lock").take();
            if let Some(change) = change {
                change.make(&mut *self.pool.acquire().await?).await;
            }
            Ok(())
        })
    }
}

/// The torrent changes after the last look, but before the job's transaction.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_PROCESSOR_TEST_DATABASE_URL pointing at disposable migrated PostgreSQL"]
async fn a_torrent_that_changed_after_the_last_look_is_not_deleted() {
    let pool = connect().await;
    for change in changes() {
        let (name, expected) = (change.name, change.left);
        seed_before(&pool, &change).await;
        let id = enqueue_raw_at(&pool, &payload(&[HASH_DOOMED, HASH_LOCAL]), 10).await;
        let blocker = Arc::new(ThenChanges {
            manager: waiting_manager(&pool).await,
            pool: pool.clone(),
            change: Mutex::new(Some(change)),
        });
        let worker = tmdb_worker_blocking_with(
            &pool,
            &half_broken_tmdb(),
            1,
            sole_config(),
            None,
            blocker.clone(),
        );

        worker.run_once().await.expect("run the job");

        // The hash waits for a flush whether or not the torrent was deleted.
        let gone = Left {
            blocked: false,
            ..DELETED
        };
        let spared = expected[0] != DELETED;
        let now = if spared { expected[0] } else { gone };
        assert_eq!(left(HASH_DOOMED).await, now, "{name}");
        assert_eq!(left(HASH_LOCAL).await, kept(1), "{name}");
        assert_eq!(job_status(&pool, &id).await, "processed", "{name}");

        blocker.manager.finalize().await.expect("flush");
        assert_eq!(left(HASH_DOOMED).await, expected[0], "{name}, flushed");
        let again = queued_besides(&pool, &[&id]).await;
        assert_eq!(again.len(), usize::from(spared), "{name}: {again:?}");
        if spared {
            assert_eq!(again[0].torrents(), [HASH_DOOMED], "{name}");
            make_ready(&pool, &again[0].id).await;
            worker.run_once().await.expect("run the new job");
            blocker.manager.finalize().await.expect("flush again");
        }
        assert_eq!(left(HASH_DOOMED).await, expected[1], "{name}, second run");
    }
}

/// The runs that `campaigns.py traces` checks against `sole_settlement.spock`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_PROCESSOR_TEST_DATABASE_URL pointing at disposable migrated PostgreSQL"]
async fn deletions_follow_the_model_of_sole_mode() {
    let pool = connect().await;
    let run = |name: &'static str, job: &'static [&'static str]| {
        let pool = pool.clone();
        async move {
            seed_with_doomed(&pool).await;
            let kinds = [
                (HASH_A, "Doomed"),
                (HASH_LOCAL, "Good"),
                (HASH_UNKNOWN, "Flaky"),
            ];
            let kinds: Vec<_> = (kinds.into_iter())
                .filter(|(hash, _)| job.contains(hash))
                .collect();
            let mut trace = SpecTrace::start(&pool, name, &kinds).await;
            enqueue_raw_at(&pool, &payload(job), 10).await;
            trace.enqueued(&pool).await;
            let worker = sole_worker(&pool, &half_broken_tmdb());
            worker.run_once().await.expect("run the job");
            trace.polled(&pool).await;
            assert_eq!(left(HASH_A).await, DELETED, "{name}");
        }
    };
    run("delete-alone", &[HASH_A]).await;
    run("delete-beside-good", &[HASH_A, HASH_LOCAL]).await;
    run("delete-beside-failed", &[HASH_A, HASH_UNKNOWN]).await;

    // The torrent changes while the worker works on it.
    seed_with_doomed(&pool).await;
    let mut trace = SpecTrace::start(&pool, "delete-changed", &[(HASH_A, "Doomed")]).await;
    let id = enqueue_raw_at(&pool, &payload(&[HASH_A]), 10).await;
    trace.enqueued(&pool).await;
    let worker = sole_worker(&pool, &half_broken_tmdb());
    let outside = connect().await;
    run_and_change(&worker, &outside, async |_| {
        sqlx::query(RENAME)
            .bind(HASH_A)
            .execute(&outside)
            .await
            .expect("rename the torrent");
        trace.changed(&outside, HASH_A).await;
    })
    .await;
    trace.polled(&pool).await;
    assert_eq!(left(HASH_A).await, kept(0));
    let again = queued_besides(&pool, &[&id]).await;
    make_ready(&pool, &again[0].id).await;
    worker.run_once().await.expect("run the new job");
    trace.polled(&pool).await;
    assert_eq!(left(HASH_A).await, kept(1));

    // The worker deletes the torrent, and the settle fails. The job runs again
    // and misses it: Go's error for a job of missing torrents, until it fails.
    seed_with_doomed(&pool).await;
    let mut trace = SpecTrace::start(&pool, "delete-redo", &[(HASH_A, "Doomed")]).await;
    let id = enqueue_raw_at(&pool, &payload(&[HASH_A]), 10).await;
    trace.enqueued(&pool).await;
    refuse(&pool, "UPDATE ON queue_jobs", "NEW.status = 'processed'").await;
    let worker = sole_worker(&pool, &half_broken_tmdb());
    let settled = worker.run_once().await;
    allow(&pool).await;
    settled.expect_err("the settle fails");
    trace.polled(&pool).await;
    assert_eq!(left(HASH_A).await, DELETED);
    assert_eq!(job_status(&pool, &id).await, "pending");
    for (retries, status) in [(0, "retry"), (1, "retry"), (2, "failed")] {
        make_ready(&pool, &id).await;
        worker.run_once().await.expect("run the job again");
        trace.polled(&pool).await;
        let error = "job failed to process: missing 1 info hashes".to_owned();
        assert_eq!(
            status_and_error(&pool, &id).await,
            (status.to_owned(), retries, error)
        );
    }
    assert_eq!(left(HASH_A).await, DELETED);
}

/// What a generated torrent is, and so what must become of it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    Doomed,
    Good,
    Missing,
    /// It has a hint that the worker does not take.
    Refused,
}

/// Torrents, and the job that names each. Job 0 is no job.
type Grouping = Vec<(Kind, usize)>;

fn grouping(g: &mut Source) -> Grouping {
    let kinds = gens::vec(gens::pick_from(vec![
        Kind::Good,
        Kind::Doomed,
        Kind::Doomed,
        Kind::Missing,
        Kind::Refused,
    ]))
    .len(1..=6);
    let kinds = g.draw(&kinds);
    let jobs = kinds.into_iter().map(|kind| (kind, g.int(0..=3usize)));
    jobs.collect()
}

/// Remembers the blocked hashes. Unlike the real manager it deletes no torrent,
/// so here the worker's own transaction has to.
#[derive(Default)]
pub(super) struct Blocked(Mutex<BTreeSet<String>>);

impl BlockingManager for Blocked {
    fn block<'a>(&'a self, targets: &'a [DeleteTarget]) -> BoxFuture<'a, Result<(), BoxError>> {
        let hashes = targets.iter().map(|target| target.info_hash.to_string());
        (self.0.lock().expect("blocked lock")).extend(hashes);
        Box::pin(async { Ok(()) })
    }
}

/// Runs the jobs until none is left. Each torrent has to end as its kind must.
async fn end_as_they_must(torrents: &Grouping) -> Result<Seen, Refusal> {
    let pool = connect().await;
    seed_with_doomed(&pool).await;
    let hash = |at: usize| format!("{:02x}{:038x}", 0xe0 + at, at + 1);
    for (at, (kind, _)) in torrents.iter().enumerate() {
        let (hash, name) = (
            hash(at),
            match kind {
                Kind::Doomed => BANNED_NAME,
                _ => "Synthetic Story.m4b",
            },
        );
        if *kind != Kind::Missing {
            seed_torrent(&pool, &hash, name, 60_000_000).await;
        }
        if *kind == Kind::Refused {
            seed_hint(&pool, &hash, "movie", &[("video_source", "'blu-ray'")]).await;
        }
    }
    for job in 1..=3 {
        let named: Vec<String> = (torrents.iter().enumerate())
            .filter(|(_, (_, of))| *of == job)
            .map(|(at, _)| hash(at))
            .collect();
        if !named.is_empty() {
            let named: Vec<&str> = named.iter().map(String::as_str).collect();
            enqueue_raw_at(&pool, &payload(&named), 10).await;
        }
    }
    let blocked = Arc::new(Blocked::default());
    let worker = tmdb_worker_blocking_with(
        &pool,
        &half_broken_tmdb(),
        1,
        sole_config(),
        None,
        blocked.clone(),
    );
    for polls in 0.. {
        assert!(polls < 40, "the jobs never end");
        let outcome = worker.run_once().await.expect("run a job");
        let retries = sqlx::query("UPDATE queue_jobs SET run_after = now() WHERE status = 'retry'")
            .execute(&pool)
            .await
            .expect("make the retries due");
        let empty = matches!(
            outcome,
            AdmittedConsumeOutcome::Settled(ConsumeOutcome::Empty)
        );
        if empty && retries.rows_affected() == 0 {
            break;
        }
    }
    let failed: BTreeSet<String> = (others_named(&pool, "").await.into_iter())
        .filter(|(status, _)| status == "failed")
        .flat_map(|(_, named)| named)
        .collect();
    let hashes: Vec<String> = (0..torrents.len()).map(hash).collect();
    let hashes: Vec<&str> = hashes.iter().map(String::as_str).collect();
    let blocked = blocked.0.lock().expect("blocked lock").clone();
    let mut wrong = Vec::new();
    // What became of the torrents of each job.
    let mut ended: [Vec<(Left, bool)>; 4] = Default::default();
    for (at, ((kind, job), mut left)) in torrents.iter().zip(left_of(&hashes).await).enumerate() {
        left.blocked = blocked.contains(hashes[at]);
        let gone = Left {
            torrent: false,
            ..kept(0)
        };
        let (expected, fails) = match kind {
            Kind::Missing => (gone, *job > 0),
            _ if *job == 0 => (kept(0), false),
            Kind::Doomed => (DELETED, false),
            Kind::Good => (kept(1), false),
            Kind::Refused => (kept(0), true),
        };
        let actual = (left, failed.contains(hashes[at]));
        if actual != (expected, fails) {
            let reason = format!("a torrent that is {kind:?} ends otherwise");
            let shown = format!("{at} in job {job}: {actual:?}\n{torrents:?}");
            wrong.push(Refusal::new(reason, shown));
        }
        ended[*job].push(actual);
    }
    pool.close().await;
    Refusal::of(wrong)?;

    let deletes = |job: &[(Left, bool)]| job.iter().any(|(left, _)| *left == DELETED);
    let fails = |job: &[(Left, bool)]| job.iter().any(|(_, fails)| *fails);
    let classifies = |job: &[(Left, bool)]| job.iter().any(|(left, _)| *left == kept(1));
    let mut seen = Seen::nothing();
    for job in &ended[1..] {
        let only_deletes = deletes(job) && !fails(job) && !classifies(job);
        seen.mark(only_deletes, "a job only deletes");
        seen.mark(
            deletes(job) && fails(job) && !classifies(job),
            "a job deletes, and fails for another torrent",
        );
        seen.mark(
            deletes(job) && classifies(job),
            "a job deletes, and classifies another torrent",
        );
    }
    let without_a_job = torrents.iter().filter(|(_, job)| *job == 0);
    let stays = without_a_job
        .zip(&ended[0])
        .any(|((kind, _), (left, _))| *kind == Kind::Doomed && *left == kept(0));
    seen.mark(
        stays,
        "a torrent without a job stays, which the classifier would delete",
    );
    Ok(seen)
}

/// Whether a torrent is deleted depends on the torrent alone, not on which
/// others share its job, or where it stands among them.
#[test]
#[ignore = "requires BITMAGNET_PROCESSOR_TEST_DATABASE_URL pointing at disposable migrated PostgreSQL"]
fn a_torrent_ends_the_same_in_any_grouping_of_jobs() {
    let config = Config::default()
        .name("deletes")
        .seed(20_261_223)
        .tests(80)
        .timeout(Duration::from_secs(300))
        .no_regressions();
    let report = bitmagnet_campaign::run(&config, grouping, |torrents: Grouping| {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .expect("runtime")
            .block_on(end_as_they_must(&torrents))
    });
    let labels = [
        "a job only deletes",
        "a job deletes, and fails for another torrent",
        "a job deletes, and classifies another torrent",
        "a torrent without a job stays, which the classifier would delete",
    ];
    assert_seen(&report, labels.map(|label| (label, 5)));
}
