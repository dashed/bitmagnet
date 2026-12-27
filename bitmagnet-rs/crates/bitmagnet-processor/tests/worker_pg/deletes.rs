//! Jobs with torrents that the classifier deletes.
//!
//! Go drops the deletion when no other torrent of the job is classified, and
//! reports success. The worker deletes the torrent whatever its neighbours do.
//! What a job did is read back over a connection of the test's own.

use bitmagnet_blocking::{input_versions, BlockError, BlockStep, InputVersion, UnchangedTorrents};
use bitmagnet_campaign::prelude::gens;
use bitmagnet_campaign::prelude::*;
use bitmagnet_campaign::{assert_seen, Refusal, Seen};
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
    pub(super) audited: bool,
    /// Whether its hash is, which the crawler asks.
    pub(super) blocked: bool,
}

pub(super) const DELETED: Left = Left {
    torrent: false,
    associations: 0,
    audited: true,
    blocked: true,
};

/// Someone else deleted it, without a word to the filter.
const GONE: Left = Left {
    blocked: false,
    ..DELETED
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

async fn left_of(info_hashes: &[&str]) -> Vec<Left> {
    let pool = connect().await;
    let hashes: Vec<InfoHash> = (info_hashes.iter())
        .map(|hash| hash.parse().expect("info hash"))
        .collect();
    let blocked = blocked(soon(&pool), &hashes).await.expect("ask the filter");
    let mut left = Vec::new();
    for info_hash in &hashes {
        let row = sqlx::query(
            "SELECT EXISTS (SELECT FROM torrents WHERE info_hash = h) AS torrent, \
                    (SELECT count(*) FROM torrent_contents WHERE info_hash = h) AS associations, \
                    EXISTS (SELECT FROM deleted_torrents WHERE info_hash = h) AS audited \
             FROM (SELECT $1::bytea AS h) AS asked",
        )
        .bind(info_hash.as_slice())
        .fetch_one(&pool)
        .await
        .expect("read what is left of a torrent");
        left.push(Left {
            torrent: row.get("torrent"),
            associations: row.get("associations"),
            audited: row.get("audited"),
            blocked: blocked.contains(info_hash),
        });
    }
    pool.close().await;
    left
}

pub(super) async fn left(info_hash: &str) -> Left {
    left_of(&[info_hash]).await[0]
}

/// [`seed_tmdb_fixture`]'s torrents, and two to delete.
pub(super) async fn seed_with_doomed(pool: &PgPool) {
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
pub(super) async fn refuse(pool: &PgPool, event: &str, when: &str) {
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "DROP FUNCTION IF EXISTS refuse_for_a_test CASCADE; \
         CREATE FUNCTION refuse_for_a_test() RETURNS trigger LANGUAGE plpgsql AS $$ \
         BEGIN RAISE EXCEPTION 'refused for a test'; END $$; \
         CREATE TRIGGER refuse_for_a_test BEFORE {event} FOR EACH ROW WHEN ({when}) \
         EXECUTE FUNCTION refuse_for_a_test();"
    )))
    .execute(pool)
    .await
    .expect("install the refusal");
}

pub(super) async fn allow(pool: &PgPool) {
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
    const ERROR: &str = "job failed to process: blocking whole-torrent deletes failed: \
                         failed to delete blocked torrents: refused for a test";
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
            // The job didn't delete it, so it doesn't block it.
            left: [GONE, GONE],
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
    if !expected[0].torrent {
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

/// These torrents as they are now.
async fn versions(pool: &PgPool, info_hashes: &[&str]) -> BTreeMap<InfoHash, InputVersion> {
    let info_hashes: Vec<InfoHash> = (info_hashes.iter())
        .map(|hash| hash.parse().expect("info hash"))
        .collect();
    let mut connection = pool.acquire().await.expect("a connection");
    let versions = input_versions(&mut connection, &info_hashes)
        .await
        .expect("read the versions");
    assert_eq!(versions.len(), info_hashes.len());
    versions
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
    let mut seen = vec![versions(&pool, &[HASH_A]).await];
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
        let version = versions(&pool, &[HASH_A]).await;
        assert!(!seen.contains(&version), "{version:?} in {seen:?}");
        for vacuum in ["VACUUM (FREEZE) torrents", "VACUUM (FULL, FREEZE) torrents"] {
            sqlx::raw_sql(vacuum).execute(&pool).await.expect("vacuum");
            assert_eq!(versions(&pool, &[HASH_A]).await, version, "{vacuum}");
        }
        seen.push(version);
    }
}

/// A job waits for nobody. Whoever is writing a torrent when the job comes to it can
/// still commit that or take it back, so the job leaves the torrent alone.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_PROCESSOR_TEST_DATABASE_URL pointing at disposable migrated PostgreSQL"]
async fn a_torrent_that_someone_is_writing_is_not_deleted() {
    let pool = connect().await;
    let outside = connect().await;
    for change in changes() {
        for commits in [true, false] {
            let name = format!("{}, commits: {commits}", change.name);
            seed_before(&pool, &change).await;
            let read = versions(&pool, &[HASH_A, HASH_DOOMED]).await;
            let mut writer = outside.begin().await.expect("begin the writer");
            change.make(&mut writer).await;

            let held = UnchangedTorrents::begin(&pool, &BTreeMap::new(), &read)
                .await
                .expect("lock the torrents");
            if commits {
                writer.commit().await.expect("commit the change");
            } else {
                writer.rollback().await.expect("take the change back");
            }
            let changed = held.commit().await.expect("delete the torrents").changed;

            // Only the seeders are no part of what the job read.
            let is_spared = change.name != "a source's seeders";
            let spared = is_spared.then(|| HASH_DOOMED.parse().expect("info hash"));
            assert_eq!(changed, Vec::from_iter(spared), "{name}");
            let expected = match (commits, is_spared) {
                (true, _) => change.left[0],
                (false, true) => kept(1),
                (false, false) => DELETED,
            };
            assert_eq!(left(HASH_DOOMED).await, expected, "{name}");
            assert_eq!(left(HASH_A).await, DELETED, "{name}");
        }
    }
}

/// What Go's crawler sends for a scrape of one torrent, without the values that don't matter
/// here. It has no lock on the torrent.
async fn scrape(crawler: &mut PgConnection, info_hash: &str) -> sqlx::Result<u64> {
    let done = sqlx::query(
        "INSERT INTO torrents_torrent_sources \
         (source, info_hash, seeders, leechers, seen_count, created_at, updated_at) \
         SELECT 'dht', t.info_hash, 8, 4, 1, now(), now() FROM torrents t \
         WHERE t.info_hash = decode($1, 'hex') \
         ON CONFLICT (info_hash, source) DO UPDATE SET seeders = excluded.seeders, \
         seen_count = torrents_torrent_sources.seen_count + 1",
    )
    .bind(info_hash)
    .execute(crawler)
    .await?;
    Ok(done.rows_affected())
}

/// A crawler writes the seeders of many torrents in one transaction, and Go's in the order
/// in which they arrived. Whatever that order is, neither of the two is a deadlock's victim.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_PROCESSOR_TEST_DATABASE_URL pointing at disposable migrated PostgreSQL"]
async fn a_deletion_and_a_scrape_never_wait_for_each_other() {
    let pool = connect().await;
    let outside = connect().await;
    for [first, second] in [[HASH_DOOMED, HASH_A], [HASH_A, HASH_DOOMED]] {
        let name = format!("{first} is scraped first");
        seed_with_doomed(&pool).await;
        let read = versions(&pool, &[HASH_A, HASH_DOOMED]).await;
        let held = UnchangedTorrents::begin(&pool, &BTreeMap::new(), &read)
            .await
            .expect("lock the torrents");
        let mut crawler = outside.begin().await.expect("begin the scrape");
        let rows = scrape(&mut crawler, first).await.expect("the first one");
        assert_eq!(rows, 1, "{name}");

        // The scrape goes on when the deletion is over, or waits for it.
        let over = AtomicBool::new(false);
        let deletion = async {
            let written = held.commit().await;
            over.store(true, Ordering::SeqCst);
            written
        };
        let rest = async {
            while !over.load(Ordering::SeqCst) && !somebody_waits(&outside).await {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            let rows = scrape(&mut crawler, second).await?;
            crawler.commit().await?;
            Ok::<_, sqlx::Error>(rows)
        };
        let (written, scraped) = tokio::join!(deletion, rest);

        let written = written.expect("the deletion is no victim");
        let rows = scraped.expect("the scrape is no victim");
        assert_eq!(rows, 0, "{name}: the torrent is gone");
        let hash = |torrent: &str| torrent.parse::<InfoHash>().expect("info hash");
        assert_eq!(written.deleted, [hash(second)], "{name}");
        assert_eq!(written.changed, [hash(first)], "{name}");
        assert_eq!(written.scraped, 1, "{name}");
        assert_eq!(left(second).await, DELETED, "{name}");
        assert!(left(first).await.torrent, "{name}");
    }
}

/// The next job deletes it, once the crawler is done with it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_PROCESSOR_TEST_DATABASE_URL pointing at disposable migrated PostgreSQL"]
async fn a_torrent_that_is_being_scraped_is_put_back() {
    let pool = connect().await;
    let outside = connect().await;
    seed_with_doomed(&pool).await;
    let id = enqueue_raw_at(&pool, &payload(&[HASH_A, HASH_DOOMED]), 10).await;
    let registry = prometheus::Registry::new();
    let put_back = bitmagnet_processor::register_put_back_metric(&registry).expect("the counter");
    let counted = || ["changed", "scraped"].map(|why| put_back.with_label_values(&[why]).get());
    let worker = sole_worker(&pool, &half_broken_tmdb()).with_put_back_metric(put_back.clone());
    assert_eq!(counted(), [0, 0]);

    let mut crawler = outside.begin().await.expect("begin the scrape");
    let rows = scrape(&mut crawler, HASH_DOOMED).await.expect("scrape it");
    assert_eq!(rows, 1);
    worker.run_once().await.expect("run the job");
    crawler.commit().await.expect("commit the scrape");
    assert_eq!(job_status(&pool, &id).await, "processed");
    assert_eq!(left(HASH_A).await, DELETED);
    assert_eq!(left(HASH_DOOMED).await, kept(1));
    assert_eq!(counted(), [0, 1]);

    let again = queued_besides(&pool, &[&id]).await;
    assert_eq!(again.len(), 1, "{again:?}");
    assert_eq!(again[0].torrents(), [HASH_DOOMED]);
    make_ready(&pool, &again[0].id).await;
    worker.run_once().await.expect("run the new job");
    assert_eq!(left(HASH_DOOMED).await, DELETED);
    assert_eq!(counted(), [0, 1]);
}

/// Whether a transaction in this database waits for another one.
async fn somebody_waits(outside: &PgPool) -> bool {
    sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE datname = current_database() \
         AND cardinality(pg_blocking_pids(pid)) > 0)",
    )
    .fetch_one(outside)
    .await
    .expect("read who waits")
}

/// A worker's role can have few rights. PostgreSQL asks for `UPDATE` on a column of a
/// table to lock its rows, though a deletion updates none of these three.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_PROCESSOR_TEST_DATABASE_URL pointing at disposable migrated PostgreSQL"]
async fn a_deletion_needs_update_on_one_column_of_each_table_that_it_locks() {
    let pool = connect().await;
    seed_with_doomed(&pool).await;
    // The filter is there, and the role doesn't own it.
    delete_and_block(
        &pool,
        Doomed::AskedFor(&[HASH_A.parse().expect("info hash")]),
    )
    .await
    .expect("make the filter");
    let probe = probe_role_pool(
        &pool,
        &[
            "GRANT SELECT, DELETE, UPDATE (updated_at) ON torrents TO bitmagnet_blocking_probe",
            "GRANT SELECT, UPDATE (updated_at) ON torrent_hints TO bitmagnet_blocking_probe",
            "GRANT SELECT, UPDATE (updated_at) ON torrents_torrent_sources \
             TO bitmagnet_blocking_probe",
            // The worker writes these two for other reasons.
            "GRANT SELECT, UPDATE ON torrent_contents TO bitmagnet_blocking_probe",
            "GRANT SELECT, INSERT, UPDATE ON deleted_torrents TO bitmagnet_blocking_probe",
            "GRANT SELECT ON bloom_filters TO bitmagnet_blocking_probe",
        ],
    )
    .await;
    grant_the_filter(&pool).await;
    let doomed = versions(&pool, &[HASH_DOOMED]).await;
    let delete = async || {
        let held = UnchangedTorrents::begin(&probe, &BTreeMap::new(), &doomed).await?;
        held.commit().await
    };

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
        (
            "torrents_torrent_sources",
            "REVOKE UPDATE (updated_at) ON torrents_torrent_sources FROM bitmagnet_blocking_probe",
            "GRANT UPDATE (updated_at) ON torrents_torrent_sources TO bitmagnet_blocking_probe",
        ),
    ] {
        sqlx::query(revoke).execute(&pool).await.expect("revoke it");
        let error = delete().await.expect_err("a deletion without it");
        sqlx::query(grant).execute(&pool).await.expect("grant it");
        assert_eq!(error.step(), BlockStep::DeleteTorrents);
        let BlockError::Hold(error) = error else {
            panic!("{error:?}");
        };
        let error = error.as_database_error().expect("the server's error");
        assert_eq!(error.code().as_deref(), Some("42501"), "{error}");
        assert_eq!(
            error.message(),
            format!("permission denied for table {table}")
        );
        assert_eq!(left(HASH_DOOMED).await, kept(1), "{table}");
    }

    let written = delete().await.expect("delete the torrent");
    assert_eq!(written.deleted, Vec::from_iter(doomed.into_keys()));
    assert_eq!(left(HASH_DOOMED).await, DELETED);
    probe.close().await;
    drop_probe_role(&pool).await;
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

    // The worker deletes the torrent, and the settle fails. So it leaves the job alone
    // for a while. The program starts again, and the job finds nothing left to do.
    seed_with_doomed(&pool).await;
    let mut trace = SpecTrace::start(&pool, "delete-redo", &[(HASH_A, "Doomed")]).await;
    let id = enqueue_raw_at(&pool, &payload(&[HASH_A]), 10).await;
    trace.enqueued(&pool).await;
    refuse(&pool, "UPDATE ON queue_jobs", "NEW.status = 'processed'").await;
    let registry = prometheus::Registry::new();
    let already_blocked =
        bitmagnet_processor::register_already_blocked_metric(&registry).expect("the counter");
    let start = || {
        sole_worker(&pool, &half_broken_tmdb()).with_already_blocked_metric(already_blocked.clone())
    };
    let worker = start();
    let settled = worker.run_once().await;
    allow(&pool).await;
    settled.expect_err("the settle fails");
    trace.polled(&pool).await;
    assert_eq!(left(HASH_A).await, DELETED);
    assert_eq!(job_status(&pool, &id).await, "pending");
    assert_eq!(already_blocked.get(), 0);
    // Not recorded: the model knows no worker that leaves a job alone.
    let polled = worker.run_once().await.expect("poll the queue");
    assert_eq!(
        polled,
        AdmittedConsumeOutcome::Settled(ConsumeOutcome::Empty)
    );
    assert_eq!(job_status(&pool, &id).await, "pending");
    start().run_once().await.expect("run the job again");
    trace.polled(&pool).await;
    assert_eq!(
        status_and_error(&pool, &id).await,
        ("processed".to_owned(), 0, String::new())
    );
    assert_eq!(already_blocked.get(), 1);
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
    let worker = sole_worker(&pool, &half_broken_tmdb());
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
    let mut wrong = Vec::new();
    // What became of the torrents of each job.
    let mut ended: [Vec<(Left, bool)>; 4] = Default::default();
    for (at, ((kind, job), left)) in torrents.iter().zip(left_of(&hashes).await).enumerate() {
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
