//! The rights of the crawler in the database, taken away one at a time.
//!
//! All tests here run the crawler with the role of `testdata/roles/dht_crawler.sql`, so what they need is
//! in it. This one says that the crawler needs all of it.

use std::error::Error;
use std::future::Future;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;

use bitmagnet_blocking::delete_and_block;
use bitmagnet_dht::{dht_scrape_channel, ScrapeBloomFilter};
use bitmagnet_dht_crawler::{
    dht_persist_source_channel, dht_persist_torrent_channel, DhtInfoHashBlockFilter as _,
    DhtPersistSourceRequest, DhtPersistSourceWorker, DhtPersistTorrentRequest,
    DhtPersistTorrentWorker, DhtPersistTorrentWorkerConfig, DhtTorrentPlanConfig,
    DhtTorrentTriageLookup as _, PgBlockedTorrents, PgDhtSourceBatchWriter,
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
        database.save_filter.clone(),
        Arc::new(PgDhtTorrentV2Lookup::new(database.crawler_pool.clone())),
        Arc::new(PgDhtTorrentBatchWriter::new(database.crawler_pool.clone())),
        DhtPersistTorrentWorkerConfig {
            batch_limit: NonZeroUsize::MIN,
            plan_config: DhtTorrentPlanConfig {
                save_pieces: true,
                save_files_threshold: FILES,
            },
            ..DhtPersistTorrentWorkerConfig::default()
        },
    );
    input.send(torrent.clone()).await.expect("a request");
    first_try(worker.run(std::future::pending()), || {
        let stats = stats.snapshot();
        (stats.projected_persisted + stats.writer_busy > 0).then_some(stats.writer_busy == 0)
    })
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
    first_try(worker.run(std::future::pending()), || {
        let stats = stats.snapshot();
        (stats.sources_persisted + stats.writer_busy > 0).then_some(stats.writer_busy == 0)
    })
    .await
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
        delete_and_block(pool, &[InfoHash::new(*hash.as_bytes())]).await?;
        filter.filter(&[hash]).await?;
    }
    Ok(())
}

/// The rights without which the crawler can do everything all the same.
async fn needless(database: &Database) -> Vec<String> {
    let rights: Vec<(String, String)> =
        sqlx::query_as(include_str!("../../../../../testdata/roles/rights.sql"))
            .bind(database.crawler_options.get_username())
            .fetch_all(&database.pool)
            .await
            .expect("read the rights");
    assert!(rights.len() > 30, "{rights:?}");
    let mut needless = Vec::new();
    for (number, (right, role)) in rights.into_iter().enumerate() {
        let change = async |change: String| {
            sqlx::raw_sql(AssertSqlSafe(change))
                .execute(&database.pool)
                .await
                .expect("change a right");
        };
        change(format!("REVOKE {right} FROM {role}")).await;
        let done = everything(database, 1 + number).await;
        change(format!("GRANT {right} TO {role}")).await;
        match done {
            Ok(()) => needless.push(right),
            Err(error) => println!("without {right}: {error}"),
        }
    }
    needless
}

/// The rights in `testdata/roles/dht_crawler.sql` are enough for all that the crawler asks, and each of
/// them is needed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL"]
async fn the_crawler_needs_all_its_rights_and_no_more() {
    let database = Database::copy("rights").await;
    everything(&database, 0)
        .await
        .expect("the rights are enough");
    assert_eq!(needless(&database).await, Vec::<String>::new());

    // One that is too much would be noticed.
    let role = database.crawler_options.get_username();
    sqlx::raw_sql(AssertSqlSafe(format!(
        r#"GRANT DELETE ON public.torrent_files TO "{role}""#
    )))
    .execute(&database.pool)
    .await
    .expect("grant one more");
    assert_eq!(needless(&database).await, ["DELETE ON torrent_files"]);
    everything(&database, 0).await.expect("all rights are back");
    database.drop().await;
}
