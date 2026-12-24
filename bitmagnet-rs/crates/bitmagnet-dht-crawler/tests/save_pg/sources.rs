//! The other writer of the crawler: the real [`DhtPersistSourceWorker`], which notes how many peers
//! a torrent has.
//!
//! It never saves a batch again that may be saved, as each time counts as one more time that the torrent
//! was seen.

use std::net::{Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

use bitmagnet_db::PgPool;
use bitmagnet_dht::{Id20, ScrapeBloomFilter};
use bitmagnet_dht_crawler::{
    dht_persist_source_channel, DhtPersistSourceRequest, DhtPersistSourceWorker,
    DhtPersistSourceWorkerStats, PgDhtSourceBatchWriter, PgSaveLimits,
};
use tokio::task::JoinHandle;

use super::commit_proxy::{CommitProxy, Fate};
use super::crawler::{pool_through, save_directly, server, torrent};
use super::database::Database;

const TIMEOUT: Duration = Duration::from_secs(60);
const NAME: &str = "crawler sources";

/// Hands the crawler a batch, and returns what it has counted once the batch has ended.
async fn save(
    pool: PgPool,
    limits: PgSaveLimits,
    hashes: &[Id20],
) -> JoinHandle<DhtPersistSourceWorkerStats> {
    let writer = PgDhtSourceBatchWriter::new(pool).with_limits(limits);
    let (input, requests) = dht_persist_source_channel();
    let (worker, stats) = DhtPersistSourceWorker::new(requests, Arc::new(writer));
    for hash in hashes {
        let request = DhtPersistSourceRequest {
            info_hash: *hash,
            source_node_addr: SocketAddr::from((Ipv4Addr::new(192, 0, 2, 1), 6_881)),
            seeders_bloom: ScrapeBloomFilter::EMPTY,
            peers_bloom: ScrapeBloomFilter::EMPTY,
        };
        input.send(request).await.expect("a request");
    }
    tokio::spawn(async move {
        tokio::time::timeout(TIMEOUT, worker.run(std::future::pending()))
            .await
            .expect("the crawler ends once nobody sends it anything");
        stats.snapshot()
    })
}

/// Two torrents that are saved, and one that is not.
async fn torrents(database: &Database) -> [Id20; 3] {
    let batch = ["one", "two", "nobody has it"].map(torrent);
    let stats = save_directly(database, &batch[..2]).await;
    assert_eq!(stats.projected_persisted, 2, "{stats:?}");
    batch.map(|torrent| torrent.info_hash)
}

/// How often each torrent was seen, and whether its peers were counted.
async fn seen(database: &Database) -> Vec<(i32, bool)> {
    sqlx::query_as(
        "SELECT seen_count, seeders IS NOT NULL FROM torrents_torrent_sources ORDER BY info_hash",
    )
    .fetch_all(&database.pool)
    .await
    .expect("read the sources")
}

/// What has become of a batch of three, by the crawler's own count.
#[derive(Debug, PartialEq, Eq)]
enum Counted {
    Saved,
    Rejected,
    Unknown,
}

fn counted(stats: &DhtPersistSourceWorkerStats) -> Counted {
    match (
        stats.sources_persisted,
        stats.writer_rejected_sources,
        stats.writer_outcome_unknown_sources,
    ) {
        (3, 0, 0) => Counted::Saved,
        (0, 3, 0) => Counted::Rejected,
        (0, 0, 3) => Counted::Unknown,
        _ => panic!("{stats:?}"),
    }
}

/// How a `COMMIT` ends that the proxy holds.
#[derive(Debug, Clone, Copy)]
enum Ending {
    Fate(Fate),
    /// Nobody ever answers it, and PostgreSQL never gets it.
    Silence,
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL"]
async fn a_batch_counts_as_saved_only_if_postgresql_says_so() {
    let database = Database::copy("sources").await;
    let hashes = torrents(&database).await;
    let mut before = seen(&database).await;
    for (ending, expected, is_saved) in [
        (Ending::Fate(Fate::Acknowledged), Counted::Saved, true),
        (Ending::Fate(Fate::ReplyLost), Counted::Unknown, true),
        (Ending::Fate(Fate::RolledBack), Counted::Unknown, false),
        (Ending::Silence, Counted::Unknown, false),
    ] {
        let mut proxy = CommitProxy::before(server(&database).await).await;
        let pool = pool_through(&proxy, &database, NAME);
        let mut limits = PgSaveLimits::default();
        if let Ending::Silence = ending {
            (limits.work, limits.answer) = (Duration::from_secs(1), Duration::from_secs(1));
        }
        let crawler = save(pool, limits, &hashes).await;
        let held = tokio::time::timeout(TIMEOUT, proxy.held())
            .await
            .expect("a COMMIT");
        let stats = match ending {
            Ending::Fate(fate) => {
                held.end(fate).await;
                crawler.await
            }
            Ending::Silence => {
                let stats = crawler.await;
                drop(held);
                stats
            }
        }
        .expect("the crawler");
        database.no_transaction_of(NAME).await;

        assert_eq!(counted(&stats), expected, "{ending:?}");
        let after = seen(&database).await;
        if is_saved {
            let once_more: Vec<_> = before.iter().map(|(count, _)| (count + 1, true)).collect();
            assert_eq!(after, once_more, "{ending:?}");
        } else {
            assert_eq!(after, before, "{ending:?}");
        }
        before = after;
    }
    database.drop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL"]
async fn a_batch_that_was_not_saved_is_saved_later_or_rejected() {
    let database = Database::copy("no_sources").await;
    let hashes = torrents(&database).await;
    let before = seen(&database).await;

    // Several tries wait for a lock.
    let mut lock = database.pool.begin().await.expect("begin");
    sqlx::query("SELECT FROM torrents_torrent_sources FOR UPDATE")
        .execute(&mut *lock)
        .await
        .expect("lock the sources");
    let limits = PgSaveLimits {
        lock: Duration::from_millis(200),
        ..PgSaveLimits::default()
    };
    let crawler = save(database.pool.clone(), limits, &hashes).await;
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert_eq!(seen(&database).await, before);
    lock.rollback().await.expect("let go of the sources");
    let stats = crawler.await.expect("the crawler");
    assert_eq!(counted(&stats), Counted::Saved);
    assert!(stats.writer_busy > 0, "{stats:?}");
    let once_more: Vec<_> = before.iter().map(|(count, _)| (count + 1, true)).collect();
    assert_eq!(seen(&database).await, once_more);

    // PostgreSQL refuses the COMMIT, except for the torrent that it doesn't have.
    database.refuse_commits().await;
    let stats = save(database.pool.clone(), PgSaveLimits::default(), &hashes).await;
    let stats = stats.await.expect("the crawler");
    assert_eq!(
        (stats.writer_rejected_sources, stats.sources_persisted),
        (2, 1),
        "{stats:?}"
    );
    assert_eq!(seen(&database).await, once_more);
    database.drop().await;
}
