//! The rights of the crawler in the database, taken away one at a time.
//!
//! All tests here run the crawler with the role of `testdata/roles/dht_crawler.sql`, so what they need is
//! in it. This one says that the crawler needs all of it.

use std::error::Error;
use std::future::Future;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;

use bitmagnet_blocking::{delete_and_block, Doomed};
use bitmagnet_db::{check_rights, RightsError};
use bitmagnet_dht::{dht_scrape_channel, ScrapeBloomFilter};
use bitmagnet_dht_crawler::{
    dht_persist_source_channel, dht_persist_torrent_channel, DhtInfoHashBlockFilter as _,
    DhtOtherNameMarker as _, DhtPersistSourceRequest, DhtPersistSourceWorker,
    DhtPersistTorrentRequest, DhtPersistTorrentWorker, DhtPersistTorrentWorkerConfig,
    DhtTorrentPlanConfig, DhtTorrentTriageLookup as _, PgBlockedTorrents, PgDhtSourceBatchWriter,
    PgDhtTorrentBatchWriter, PgDhtTorrentTriageLookup, PgDhtTorrentV2Lookup,
};
use bitmagnet_model::InfoHash;
use sqlx::AssertSqlSafe;

use super::crawler::{torrent, FILES};
use super::database::Database;

/// Runs a worker until its first batch is saved, or a try has failed.
async fn first_try(work: impl Future, saved: impl Fn() -> Option<bool>) -> Result<(), String> {
    let tried = async {
        loop {
            if let Some(saved) = saved() {
                return saved;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    let saved = tokio::select! {
        saved = tried => saved,
        _ = work => saved().unwrap_or(false),
    };
    saved.then_some(()).ok_or_else(|| "nothing is saved".into())
}

async fn save(database: &Database, torrent: &DhtPersistTorrentRequest) -> Result<(), String> {
    let (input, requests) = dht_persist_torrent_channel();
    let (scrape, _scrapes) = dht_scrape_channel();
    let (worker, stats) = DhtPersistTorrentWorker::with_config(
        requests,
        scrape,
        database.other_names(),
        Arc::new(PgDhtTorrentV2Lookup::new(database.crawler_pool.clone())),
        Arc::new(PgDhtTorrentBatchWriter::new(database.crawler_pool.clone())),
        DhtPersistTorrentWorkerConfig {
            batch_limit: NonZeroUsize::MIN,
            plan_config: DhtTorrentPlanConfig {
                save_pieces: true,
                save_files_threshold: FILES,
                ..DhtTorrentPlanConfig::default()
            },
            ..DhtPersistTorrentWorkerConfig::default()
        },
    );
    input.send(torrent.clone()).await.expect("a request");
    first_try(
        worker.run(bitmagnet_dht_crawler::test_stage_stop(
            std::future::pending(),
        )),
        || {
            let stats = stats.snapshot();
            (stats.projected_persisted + stats.writer_busy > 0).then_some(stats.writer_busy == 0)
        },
    )
    .await
}

async fn save_source(
    database: &Database,
    torrent: &DhtPersistTorrentRequest,
) -> Result<(), String> {
    let (input, requests) = dht_persist_source_channel();
    let writer = PgDhtSourceBatchWriter::new(database.crawler_pool.clone());
    let (worker, stats) = DhtPersistSourceWorker::new(requests, Arc::new(writer));
    let source = DhtPersistSourceRequest {
        info_hash: torrent.info_hash,
        source_node_addr: torrent.source_node_addr,
        seeders_bloom: ScrapeBloomFilter::EMPTY,
        peers_bloom: ScrapeBloomFilter::EMPTY,
    };
    input.send(source).await.expect("a request");
    // So that it doesn't wait for more of them.
    drop(input);
    first_try(
        worker.run(bitmagnet_dht_crawler::test_stage_stop(
            std::future::pending(),
        )),
        || {
            let stats = stats.snapshot();
            (stats.sources_persisted + stats.writer_busy > 0).then_some(stats.writer_busy == 0)
        },
    )
    .await
}

const ROLE: &str = include_str!("../../../../../testdata/roles/dht_crawler.sql");

/// What the crawler says is missing when it starts.
async fn missing(database: &Database) -> Vec<String> {
    match check_rights(&database.crawler_pool, ROLE).await {
        Ok(()) => Vec::new(),
        Err(RightsError::Missing { role, missing }) => {
            assert_eq!(role, database.crawler_options.get_username());
            (missing.iter())
                .map(|right| right.replace("public.", ""))
                .collect()
        }
        Err(error) => panic!("no answer: {error:?}"),
    }
}

/// All that the crawler asks of the database, about a torrent that nobody knows yet.
async fn everything(
    database: &Database,
    number: usize,
) -> Result<(), Box<dyn Error + Send + Sync>> {
    let pool = &database.crawler_pool;
    bitmagnet_db::read_goose_applied_head(pool).await?;
    let torrent = torrent(&format!("number {number}"));
    let hash = torrent.info_hash;
    let (filter, lookup) = (
        PgBlockedTorrents::new(pool.clone()),
        PgDhtTorrentTriageLookup::new(pool.clone()),
    );
    // Without a filter, with a row that names none, and with a filter.
    for has_row in [false, true] {
        database.forget_the_filter(has_row).await;
        filter.filter(&[hash]).await?;
        lookup.lookup(&[hash]).await?;
        lookup.saved_under_other_hash(&[hash]).await?;
        save(database, &torrent).await?;
        save(database, &torrent).await?;
        save_source(database, &torrent).await?;
        delete_and_block(
            pool,
            Doomed::CrawlerBlock(&[InfoHash::new(*hash.as_bytes())]),
        )
        .await?;
        filter.filter(&[hash]).await?;
    }
    Ok(())
}

/// The rights without which the crawler can do everything all the same. When it starts, it misses each of
/// `listed`, and nothing else.
async fn needless(database: &Database, listed: usize) -> Vec<String> {
    let rights: Vec<(String, String)> =
        sqlx::query_as(include_str!("../../../../../testdata/roles/rights.sql"))
            .bind(vec![database.crawler_options.get_username()])
            .bind(r"test\_%")
            .fetch_all(&database.pool)
            .await
            .expect("read the rights");
    let mut missed = 0;
    let mut needless = Vec::new();
    for (number, (right, role)) in rights.into_iter().enumerate() {
        let change = async |change: String| {
            sqlx::raw_sql(AssertSqlSafe(change))
                .execute(&database.pool)
                .await
                .expect("change a right");
        };
        change(format!("REVOKE {right} FROM {role}")).await;
        // Without a filter. Once there is one, it needs fewer.
        database.forget_the_filter(false).await;
        let misses = missing(database).await;
        assert!(
            misses.is_empty() || misses == [right.clone()],
            "without {right}: {misses:?}"
        );
        missed += misses.len();
        let done = everything(database, 1 + number).await;
        change(format!("GRANT {right} TO {role}")).await;
        match done {
            Ok(()) => needless.push(right),
            Err(error) => println!("without {right}: {error}"),
        }
    }
    assert_eq!(missed, listed, "it doesn't miss all of its rights");
    needless
}

/// How many rights the file lists, without USAGE on the schema, which everybody has.
const RIGHTS: usize = 42;

/// The rights in `testdata/roles/dht_crawler.sql` are enough for all that the crawler asks, and each of
/// them is needed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL"]
async fn the_crawler_needs_all_its_rights_and_no_more() {
    let database = Database::copy("rights").await;
    everything(&database, 0)
        .await
        .expect("the rights are enough");
    assert_eq!(missing(&database).await, Vec::<String>::new());
    assert_eq!(needless(&database, RIGHTS).await, Vec::<String>::new());

    // One that is too much would be noticed.
    let role = database.crawler_options.get_username();
    sqlx::raw_sql(AssertSqlSafe(format!(
        r#"GRANT DELETE ON public.torrent_files TO "{role}""#
    )))
    .execute(&database.pool)
    .await
    .expect("grant one more");
    assert_eq!(
        needless(&database, RIGHTS).await,
        ["DELETE ON torrent_files"]
    );
    everything(&database, 0).await.expect("all rights are back");
    database.drop().await;
}

/// A separate mark can be made without the right to remove any torrent.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL"]
async fn a_second_mark_needs_no_delete_right() {
    let database = Database::copy("mark_rights").await;
    let item = torrent("secondary");
    let requested = item.info_hash;
    let v2 = item.meta_info.info_hash_v2().expect("a hybrid");
    let other = InfoHash::from_slice(&v2[..20]).expect("20 bytes");
    let pool = &database.crawler_pool;
    let marker = PgBlockedTorrents::new(pool.clone());
    assert!(
        !marker.mark_if_absent(requested, other).await.unwrap(),
        "an unmarked name cannot authorize a mark"
    );
    assert_eq!(
        marker.filter(&[requested, other]).await.unwrap(),
        [requested, other]
    );
    delete_and_block(
        pool,
        Doomed::CrawlerBlock(&[InfoHash::new(*other.as_bytes())]),
    )
    .await
    .expect("mark the other name");
    let role = database.crawler_options.get_username();
    sqlx::raw_sql(AssertSqlSafe(format!(
        r#"REVOKE DELETE ON public.torrents FROM "{role}""#
    )))
    .execute(&database.pool)
    .await
    .expect("remove the right");
    let can_delete: bool =
        sqlx::query_scalar("SELECT has_table_privilege('public.torrents', 'DELETE')")
            .fetch_one(pool)
            .await
            .expect("check the effective right");
    assert!(!can_delete);
    // The full crawler still needs this right for a direct metadata rejection.
    assert_eq!(missing(&database).await, ["DELETE ON torrents"]);
    assert_eq!(
        marker.filter(&[requested, other]).await.unwrap(),
        [requested]
    );
    assert!(!marker.mark_if_absent(other, other).await.unwrap());
    assert!(
        marker.mark_if_absent(requested, other).await.unwrap(),
        "the missing name must be marked"
    );
    assert!(
        !marker.mark_if_absent(requested, other).await.unwrap(),
        "a second call must not rewrite the mark"
    );
    assert!(marker.filter(&[requested, other]).await.unwrap().is_empty());
    database.drop().await;
}

/// The filter of blocked torrents is a large object, and belongs to the role that made it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL"]
async fn a_filter_that_another_role_made_needs_a_grant() {
    let database = Database::copy("other_filter").await;
    let role = database.crawler_options.get_username();
    let change = async |change: String| {
        sqlx::raw_sql(AssertSqlSafe(change))
            .execute(&database.pool)
            .await
            .expect("change a right");
    };
    let (blocked, other) = (torrent("blocked").info_hash, torrent("other").info_hash);
    delete_and_block(
        &database.pool,
        Doomed::CrawlerBlock(&[InfoHash::new(*blocked.as_bytes())]),
    )
    .await
    .expect("another role makes the filter");
    let object: i64 = sqlx::query_scalar("SELECT oid::bigint FROM bloom_filters")
        .fetch_one(&database.pool)
        .await
        .expect("the filter");
    let lacks = [format!("SELECT, UPDATE ON LARGE OBJECT {object}")];
    let filter = PgBlockedTorrents::new(database.crawler_pool.clone());

    for too_little in [None, Some("SELECT"), Some("UPDATE")] {
        if let Some(right) = too_little {
            change(format!(
                r#"GRANT {right} ON LARGE OBJECT {object} TO "{role}""#
            ))
            .await;
        }
        assert_eq!(missing(&database).await, lacks, "{too_little:?}");
        // To ask it takes less than to write it. The crawler does both.
        let asked = filter.filter(&[blocked, other]).await;
        assert_eq!(asked.is_ok(), too_little == Some("SELECT"), "{asked:?}");
        change(format!(
            r#"REVOKE ALL ON LARGE OBJECT {object} FROM "{role}""#
        ))
        .await;
    }

    // Whoever finds a filter never makes one, so it writes no row either.
    change(format!(
        r#"GRANT SELECT, UPDATE ON LARGE OBJECT {object} TO "{role}";
           REVOKE ALL ON bloom_filters FROM "{role}"; GRANT SELECT (key, oid) ON bloom_filters TO "{role}""#
    ))
    .await;
    assert_eq!(missing(&database).await, Vec::<String>::new());
    assert_eq!(filter.filter(&[blocked, other]).await.unwrap(), [other]);
    delete_and_block(
        &database.crawler_pool,
        Doomed::CrawlerBlock(&[InfoHash::new(*other.as_bytes())]),
    )
    .await
    .expect("block one more");
    assert_eq!(filter.filter(&[blocked, other]).await.unwrap(), []);
    database.drop().await;
}
