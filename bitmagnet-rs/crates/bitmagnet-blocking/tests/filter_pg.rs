//! The filter of blocked torrents on a real PostgreSQL.
//!
//! `BITMAGNET_PROCESSOR_TEST_DATABASE_URL` names a migrated database that nothing
//! uses at the moment. Each test works in a copy of it.

use std::error::Error as _;
use std::future::Future;
use std::str::FromStr as _;
use std::time::{Duration, Instant};

use bitmagnet_blocking::{
    blocked, blocked_until_the_end, delete_and_block, read_filter, BlockError, BlockStep, Doomed,
};
use bitmagnet_bloom::{StableBloomCodecError, StableBloomFilter, StableBloomGeometry};
use bitmagnet_db::{OpenTransaction, Reader};
use bitmagnet_model::InfoHash;
use sqlx::postgres::types::Oid;
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use sqlx::{AssertSqlSafe, ConnectOptions as _, PgPool};

#[path = "filter_pg/histories.rs"]
mod histories;

const DATABASE_URL: &str = "BITMAGNET_PROCESSOR_TEST_DATABASE_URL";
const LENGTH: i64 = 25_000_091;

/// A database of its own. Its pool is closed and it is dropped at the end of `test`.
async fn with_database<F: Future<Output = ()>>(name: &str, test: impl FnOnce(PgPool) -> F) {
    let url = std::env::var(DATABASE_URL).expect("a migrated database");
    let options = PgConnectOptions::from_str(&url).expect("its URL");
    let from = options.get_database().expect("its name").to_owned();
    let name = format!("blocking_{name}_{}", std::process::id());
    let mut admin = options
        .clone()
        .database("postgres")
        .connect()
        .await
        .expect("connect to copy the database");
    // PostgreSQL copies a database only while nobody uses it, and the tests of this
    // file start together.
    for sql in [
        "SELECT pg_advisory_lock(34)".to_owned(),
        format!(r#"CREATE DATABASE "{name}" TEMPLATE "{from}""#),
        "SELECT pg_advisory_unlock(34)".to_owned(),
    ] {
        sqlx::raw_sql(AssertSqlSafe(sql))
            .execute(&mut admin)
            .await
            .expect("copy the database");
    }
    let pool = PgPoolOptions::new()
        .max_connections(12)
        .connect_with(options.database(&name))
        .await
        .expect("connect to the copy");
    sqlx::raw_sql("TRUNCATE torrents CASCADE; DELETE FROM bloom_filters")
        .execute(&pool)
        .await
        .expect("empty the copy");
    test(pool.clone()).await;
    pool.close().await;
    sqlx::raw_sql(AssertSqlSafe(format!(
        r#"DROP DATABASE "{name}" WITH (FORCE)"#
    )))
    .execute(&mut admin)
    .await
    .expect("drop the copy");
}

fn hash(number: u32) -> InfoHash {
    format!("{number:040x}").parse().expect("an info hash")
}

async fn seed(pool: &PgPool, hashes: &[InfoHash]) {
    for hash in hashes {
        sqlx::query(
            "INSERT INTO torrents (info_hash, name, size, private, created_at, updated_at, \
             files_status) VALUES ($1, 'a torrent', 1, false, now(), now(), 'single')",
        )
        .bind(hash.as_slice())
        .execute(pool)
        .await
        .expect("seed a torrent");
    }
}

async fn torrents(pool: &PgPool) -> i64 {
    sqlx::query_scalar("SELECT count(*) FROM torrents")
        .fetch_one(pool)
        .await
        .expect("count the torrents")
}

async fn there(pool: &PgPool) -> Vec<InfoHash> {
    let hashes: Vec<Vec<u8>> =
        sqlx::query_scalar("SELECT info_hash FROM torrents ORDER BY info_hash")
            .fetch_all(pool)
            .await
            .expect("read the torrents");
    let hash = |bytes: &Vec<u8>| InfoHash::from_slice(bytes).expect("an info hash");
    hashes.iter().map(hash).collect()
}

/// All of the filter, decoded as Go does it, without anything of this crate.
async fn whole(pool: &PgPool) -> StableBloomFilter {
    let bytes: Vec<u8> =
        sqlx::query_scalar("SELECT lo_get(oid) FROM bloom_filters WHERE key = 'blocked_torrents'")
            .fetch_one(pool)
            .await
            .expect("read the filter");
    let geometry = StableBloomGeometry::new(100_000_000, 2, 5, 49).expect("Go's geometry");
    StableBloomFilter::from_bytes(&bytes, geometry).expect("a whole filter")
}

async fn object(pool: &PgPool) -> Oid {
    sqlx::query_scalar("SELECT oid FROM bloom_filters WHERE key = 'blocked_torrents'")
        .fetch_one(pool)
        .await
        .expect("the filter's object")
}

async fn are_blocked(pool: &PgPool, hashes: &[InfoHash]) -> Vec<InfoHash> {
    let blocked = blocked(soon(pool), hashes).await.expect("ask");
    blocked.into_iter().collect()
}

/// A reader for one question.
fn soon(pool: &PgPool) -> Reader<'_> {
    Reader::until(pool, tokio::time::Instant::now() + Duration::from_secs(60))
}

async fn sql(pool: &PgPool, sql: &'static str) {
    sqlx::raw_sql(sql).execute(pool).await.expect(sql);
}

/// The error and all that caused it.
fn full(error: &BlockError) -> String {
    let mut text = error.to_string();
    let mut source = error.source();
    while let Some(cause) = source {
        text = format!("{text}: {cause}");
        source = cause.source();
    }
    text
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires BITMAGNET_PROCESSOR_TEST_DATABASE_URL"]
async fn deletes_and_blocks_at_once() {
    with_database("at_once", |pool| async move {
        let all: Vec<InfoHash> = (1..=5).map(hash).collect();
        seed(&pool, &all).await;
        // Without a filter nothing is blocked.
        assert_eq!(are_blocked(&pool, &all).await, []);
        assert!(read_filter(soon(&pool))
            .await
            .expect("read absent")
            .is_none());

        // One of them twice, and one that no torrent has.
        let banned = [hash(4), hash(2), hash(2), hash(77)];
        delete_and_block(&pool, Doomed::AskedFor(&banned))
            .await
            .expect("block");
        let expected = [hash(2), hash(4), hash(77)];
        let mut asked = all.clone();
        asked.push(hash(77));
        assert_eq!(are_blocked(&pool, &asked).await, expected);
        assert_eq!(torrents(&pool).await, 3);
        let filter = whole(&pool).await;
        let read_back = read_filter(soon(&pool))
            .await
            .expect("read populated")
            .expect("filter exists");
        for hash in &asked {
            assert_eq!(filter.test(hash.as_slice()), expected.contains(hash));
            assert_eq!(read_back.test(hash.as_slice()), expected.contains(hash));
        }

        // Nothing to do is no reason to touch the filter.
        delete_and_block(&pool, Doomed::AskedFor(&[]))
            .await
            .expect("nothing");
        assert_eq!(are_blocked(&pool, &[]).await, []);
    })
    .await;
}

/// A new database has no row, and Go writes a row without an object if it finds one.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires BITMAGNET_PROCESSOR_TEST_DATABASE_URL"]
async fn makes_the_first_filter() {
    with_database("first", |pool| async move {
        for row in [
            "",
            "INSERT INTO bloom_filters (key, created_at, updated_at) \
             VALUES ('blocked_torrents', now(), now())",
        ] {
            sql(&pool, "DELETE FROM bloom_filters").await;
            sql(&pool, row).await;
            assert_eq!(are_blocked(&pool, &[hash(1)]).await, []);
            assert!(read_filter(soon(&pool))
                .await
                .expect("read empty")
                .is_none());
            delete_and_block(&pool, Doomed::AskedFor(&[hash(1)]))
                .await
                .expect("block");
            assert_eq!(are_blocked(&pool, &[hash(1), hash(2)]).await, [hash(1)]);
            let read_back = read_filter(soon(&pool))
                .await
                .expect("read created")
                .expect("filter exists");
            assert!(read_back.test(hash(1).as_slice()));
            assert!(whole(&pool).await.test(hash(1).as_slice()));
            let length: i32 = sqlx::query_scalar("SELECT length(lo_get($1))")
                .bind(object(&pool).await)
                .fetch_one(&pool)
                .await
                .expect("its length");
            assert_eq!(i64::from(length), LENGTH);
        }
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires BITMAGNET_PROCESSOR_TEST_DATABASE_URL"]
async fn many_at_once_make_one_filter_and_lose_nothing() {
    with_database("many", |pool| async move {
        let all: Vec<InfoHash> = (1..=80).map(hash).collect();
        seed(&pool, &all).await;
        // Each has some torrents that others delete too, in another order.
        let tasks = (0..10).map(|task: usize| {
            let mut mine: Vec<InfoHash> = all.iter().skip(task * 7).take(17).copied().collect();
            if task.is_multiple_of(2) {
                mine.reverse();
            }
            let pool = pool.clone();
            tokio::spawn(async move { delete_and_block(&pool, Doomed::AskedFor(&mine)).await })
        });
        for done in futures::future::join_all(tasks).await {
            done.expect("a task").expect("block");
        }
        assert_eq!(torrents(&pool).await, 0);
        assert_eq!(are_blocked(&pool, &all).await, all);
        let objects: i64 = sqlx::query_scalar("SELECT count(*) FROM pg_largeobject_metadata")
            .fetch_one(&pool)
            .await
            .expect("count the objects");
        assert_eq!(objects, 1);
    })
    .await;
}

/// Someone deletes a torrent and is told that it failed. Whatever is deleted later, this
/// torrent has to be there, and must not be blocked.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires BITMAGNET_PROCESSOR_TEST_DATABASE_URL"]
async fn a_failed_deletion_is_forgotten() {
    with_database("failed", |pool| async move {
        refuse_a_deletion(&pool).await;
        let error = delete_and_block(&pool, Doomed::AskedFor(&[hash(9), hash(1)]))
            .await
            .unwrap_err();
        assert!(matches!(error, BlockError::Delete(_)), "{error:?}");
        assert!(full(&error).contains("refused"));

        // The database still refuses that one, and only that one.
        delete_and_block(&pool, Doomed::AskedFor(&[hash(2)]))
            .await
            .expect("block");
        sql(&pool, "DROP TRIGGER refuse ON torrents").await;
        delete_and_block(&pool, Doomed::AskedFor(&[hash(3)]))
            .await
            .expect("block");

        assert_eq!(there(&pool).await, [hash(1)]);
        let asked = [hash(1), hash(2), hash(3), hash(9)];
        assert_eq!(are_blocked(&pool, &asked).await, [hash(2), hash(3)]);
    })
    .await;
}

/// Three torrents, and the database does not let the first one go.
async fn refuse_a_deletion(pool: &PgPool) {
    seed(pool, &[hash(1), hash(2), hash(3)]).await;
    sql(
        pool,
        "CREATE FUNCTION refuse() RETURNS trigger LANGUAGE plpgsql AS \
         $$ BEGIN RAISE 'refused'; END $$; \
         CREATE TRIGGER refuse BEFORE DELETE ON torrents FOR EACH ROW \
         WHEN (OLD.info_hash = '\\x0000000000000000000000000000000000000001') \
         EXECUTE FUNCTION refuse()",
    )
    .await;
}

/// It must not be taken for an empty filter, and nothing may be deleted without
/// being blocked.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires BITMAGNET_PROCESSOR_TEST_DATABASE_URL"]
async fn a_damaged_filter_stops_everything() {
    with_database("damaged", |pool| async move {
        seed(&pool, &[hash(1), hash(2)]).await;
        delete_and_block(&pool, Doomed::AskedFor(&[hash(1)]))
            .await
            .expect("block");
        let object = object(&pool).await;
        type Fits = fn(&BlockError) -> bool;
        let damages: [(&str, Fits); 4] = [
            (
                "SELECT lo_put(oid, 25000091, '\\x00') FROM bloom_filters",
                |error| {
                    matches!(
                        error,
                        BlockError::Damaged(StableBloomCodecError::TrailingBytes { .. })
                    )
                },
            ),
            (
                "SELECT lo_truncate64(lo_open(oid, 131072), 25000090) FROM bloom_filters",
                |error| {
                    matches!(
                        error,
                        BlockError::Damaged(StableBloomCodecError::Truncated { .. })
                    )
                },
            ),
            (
                "SELECT lo_put(oid, 0, '\\xff') FROM bloom_filters",
                |error| {
                    matches!(
                        error,
                        BlockError::Damaged(StableBloomCodecError::HeaderMismatch { .. })
                    )
                },
            ),
            ("SELECT lo_unlink(oid) FROM bloom_filters", |error| {
                matches!(error, BlockError::Filter { step: "read", .. })
            }),
        ];
        for (damage, fits) in damages {
            // The object is there until the last one, so each begins with a good one.
            sql(
                &pool,
                "SELECT lo_truncate64(lo_open(oid, 131072), 25000091) FROM bloom_filters; \
                 SELECT lo_put(oid, 0, '\\x00') FROM bloom_filters",
            )
            .await;
            assert_eq!(are_blocked(&pool, &[hash(1)]).await, [hash(1)]);

            sql(&pool, damage).await;
            let error = delete_and_block(&pool, Doomed::AskedFor(&[hash(2)]))
                .await
                .unwrap_err();
            assert!(fits(&error), "{damage}: {error:?}");
            assert!(full(&error).contains("the filter of blocked torrents"));
            assert_eq!(torrents(&pool).await, 1, "{damage}");
            let error = blocked(soon(&pool), &[hash(1)]).await.unwrap_err();
            assert!(fits(&error), "{damage}: {error:?}");
            let read_error = read_filter(soon(&pool)).await.unwrap_err();
            assert!(fits(&read_error), "{damage} (read_filter): {read_error:?}");
            println!("{}", full(&error));
        }
        assert_eq!(object, self::object(&pool).await);
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires BITMAGNET_PROCESSOR_TEST_DATABASE_URL"]
async fn a_lock_that_stays_taken_ends_the_wait() {
    with_database("locked", |pool| async move {
        seed(&pool, &[hash(1)]).await;
        let mut other = pool.begin().await.expect("begin");
        lock(&mut other).await;

        let started = Instant::now();
        let error = delete_and_block(&pool, Doomed::AskedFor(&[hash(1)]))
            .await
            .unwrap_err();
        assert!(
            matches!(
                error,
                BlockError::Locked {
                    step: BlockStep::BloomFilter,
                    ..
                }
            ),
            "{error:?}"
        );
        assert!(started.elapsed() >= Duration::from_secs(5));
        assert_eq!(torrents(&pool).await, 1);
        // Whoever asks does not wait.
        assert_eq!(are_blocked(&pool, &[hash(1)]).await, []);

        other.rollback().await.expect("let go");
        delete_and_block(&pool, Doomed::AskedFor(&[hash(1)]))
            .await
            .expect("block");
        assert_eq!(torrents(&pool).await, 0);
        assert_eq!(are_blocked(&pool, &[hash(1)]).await, [hash(1)]);
    })
    .await;
}

/// Someone writes the same pages while we wait for the lock. To see that, the
/// filter has to be read after the wait, by another statement than the one that
/// waited.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires BITMAGNET_PROCESSOR_TEST_DATABASE_URL"]
async fn keeps_what_was_written_during_the_wait() {
    with_database("wait", |pool| async move {
        delete_and_block(&pool, Doomed::AskedFor(&[hash(1)]))
            .await
            .expect("block");
        // Another cell on each page that hash 2 is on, as Go's whole rewrite leaves it.
        let cells = bitmagnet_bloom::hash_indices(
            hash(2).as_slice(),
            StableBloomGeometry::new(100_000_000, 2, 5, 49).unwrap(),
        );
        let bytes: Vec<i64> = cells
            .iter()
            .map(|cell| i64::try_from(91 + cell / 4).unwrap() ^ 8)
            .collect();
        let object = object(&pool).await;

        let mut other = pool.begin().await.expect("begin");
        lock(&mut other).await;
        let ours = tokio::spawn({
            let pool = pool.clone();
            async move { delete_and_block(&pool, Doomed::AskedFor(&[hash(2)])).await }
        });
        while waiting_for_locks(&pool).await == 0 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        sqlx::query("SELECT lo_put($1, at, '\\xff') FROM unnest($2::bigint[]) AS at")
            .bind(object)
            .bind(&bytes)
            .execute(&mut *other)
            .await
            .expect("write");
        other.commit().await.expect("commit");
        ours.await.expect("a task").expect("block");

        assert_eq!(are_blocked(&pool, &[hash(1), hash(2)]).await.len(), 2);
        let kept: Vec<Vec<u8>> =
            sqlx::query_scalar("SELECT lo_get($1, at, 1) FROM unnest($2::bigint[]) AS at")
                .bind(object)
                .bind(&bytes)
                .fetch_all(&pool)
                .await
                .expect("read");
        assert_eq!(kept, vec![vec![0xff]; bytes.len()]);
    })
    .await;
}

/// Several can save at once. Whoever blocks a hash waits for all of them, and whoever saves later hears of it.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires BITMAGNET_PROCESSOR_TEST_DATABASE_URL"]
async fn a_deletion_waits_for_all_who_save() {
    with_database("saves", |pool| async move {
        let mut saves = Vec::new();
        for _ in 0..2 {
            let mut save = pool.begin().await.expect("begin");
            let open = OpenTransaction::from(&mut save);
            let answer = blocked_until_the_end(open, &[hash(1)]).await;
            assert_eq!(answer.expect("an answer"), [].into());
            saves.push(save);
        }
        let deletion = tokio::spawn({
            let pool = pool.clone();
            async move { delete_and_block(&pool, Doomed::AskedFor(&[hash(1)])).await }
        });
        for save in saves {
            while waiting_for_locks(&pool).await == 0 {
                assert!(!deletion.is_finished(), "it doesn't wait");
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            save.commit().await.expect("commit");
        }
        deletion.await.expect("a task").expect("block");

        let mut save = pool.begin().await.expect("begin");
        let open = OpenTransaction::from(&mut save);
        let answer = blocked_until_the_end(open, &[hash(1), hash(2)]).await;
        assert_eq!(answer.expect("an answer"), [hash(1)].into());
    })
    .await;
}

async fn lock(connection: &mut sqlx::PgConnection) {
    sqlx::raw_sql(
        "SELECT pg_advisory_xact_lock(hashtextextended('bloom_filters:blocked_torrents', 0))",
    )
    .execute(connection)
    .await
    .expect("take the filter's lock");
}

async fn waiting_for_locks(pool: &PgPool) -> i64 {
    sqlx::query_scalar(
        "SELECT count(*) FROM pg_locks l JOIN pg_database d ON d.oid = l.database \
         WHERE d.datname = current_database() AND l.locktype = 'advisory' AND NOT l.granted",
    )
    .fetch_one(pool)
    .await
    .expect("read the locks")
}
