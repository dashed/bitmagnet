//! One batch at a time, with one thing in its way.

use bitmagnet_dht_crawler::DhtPersistTorrentRequest;
use bitmagnet_queue::JobVerdict;

use super::commit_proxy::Fate;
use super::crawler::{hashes, torrent, Answer, Crawler, Stop};
use super::database::Database;
use super::worker;

/// Files, summaries, sources and pieces of one [`torrent`].
const PARTS: [i64; 4] = [2, 1, 1, 1];

fn torrents(name: &str, count: usize) -> Vec<DhtPersistTorrentRequest> {
    (0..count)
        .map(|n| torrent(&format!("{name} {n}")))
        .collect()
}

/// How many of these torrents are saved, whole.
async fn saved(database: &Database, batch: &[DhtPersistTorrentRequest]) -> usize {
    let torrents = database.torrents().await;
    let saved: Vec<_> = (hashes(batch).iter())
        .filter_map(|hash| torrents.get(hash).cloned())
        .collect();
    for torrent in &saved {
        assert_eq!(torrent.parts, PARTS, "{torrent:?}");
    }
    saved.len()
}

/// Saves a batch that nothing holds up. It must not be rejected.
async fn save(database: &Database, crawler: &mut Crawler, batch: &[DhtPersistTorrentRequest]) {
    assert_eq!(crawler.save(database, batch).await, Stop::Commits);
    let answer = crawler.end(database, Fate::Acknowledged).await;
    assert_eq!(answer, Answer::Saved);
    assert_eq!(saved(database, batch).await, batch.len());
}

/// 250 torrents get three jobs. One of them waits already.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL"]
async fn one_waiting_job_loses_the_whole_batch() {
    let database = Database::copy("waiting").await;
    let batch = torrents("many", 250);
    assert!(worker::request(&database, &hashes(&batch[200..])).await);
    let mut crawler = Crawler::start(&database, "one", batch.len()).await;

    let stop = crawler.save(&database, &batch).await;
    assert_eq!(stop, Stop::Ended(Answer::Rejected));
    assert_eq!(saved(&database, &batch).await, 0);
    assert_eq!(database.jobs().await.len(), 1, "only the job that waited");

    crawler.kill(&database).await;
    database.drop().await;
}

/// The insert does not wait for the claim either. The crawler saves the batch
/// if it gets it again once the job has ended, but it does not try by itself.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL"]
async fn a_running_job_loses_the_whole_batch() {
    let database = Database::copy("running").await;
    let batch = torrents("few", 3);
    assert!(worker::request(&database, &hashes(&batch)).await);
    let job = database.jobs().await[0].id.clone();
    let running = worker::claim(&database, &job).await.expect("a claim");
    let mut crawler = Crawler::start(&database, "one", batch.len()).await;

    for _ in 0..2 {
        let stop = crawler.save(&database, &batch).await;
        assert_eq!(stop, Stop::Ended(Answer::Rejected));
        assert_eq!(saved(&database, &batch).await, 0);
    }
    running.end(JobVerdict::Complete).await;
    save(&database, &mut crawler, &batch).await;

    crawler.kill(&database).await;
    database.drop().await;
}

/// The crawler cannot tell the two apart, so it counts neither as saved or as
/// rejected, and goes on.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL"]
async fn a_commit_without_a_reply_is_unknown() {
    let database = Database::copy("replies").await;
    let mut crawler = Crawler::start(&database, "one", 3).await;
    for (fate, expected) in [(Fate::ReplyLost, 3), (Fate::RolledBack, 0)] {
        database.empty().await;
        let batch = torrents(&format!("{fate:?}"), 3);
        assert_eq!(crawler.save(&database, &batch).await, Stop::Commits);
        let answer = crawler.end(&database, fate).await;
        assert_eq!(answer, Answer::Unknown);
        assert_eq!(saved(&database, &batch).await, expected, "{fate:?}");
        assert_eq!(database.jobs().await.len(), usize::from(expected > 0));
        save(&database, &mut crawler, &torrents("next", 3)).await;
    }
    crawler.kill(&database).await;
    database.drop().await;
}
