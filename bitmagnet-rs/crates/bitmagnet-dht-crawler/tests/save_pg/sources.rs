//! The other writer of the crawler: the real [`DhtPersistSourceWorker`], which notes how many peers
//! a torrent has.
//!
//! It never saves a batch again that may be saved, as each time counts as one more time that the torrent
//! was seen.

use std::collections::BTreeMap;
use std::net::{Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::time::{Duration, Instant};

use bitmagnet_blocking::{input_versions, UnchangedTorrents};
use bitmagnet_db::PgPool;
use bitmagnet_dht::{ScrapeBloomFilter, SCRAPE_BLOOM_BYTES};
use bitmagnet_dht_crawler::{
    dht_persist_source_channel, DhtPersistSourceRequest, DhtPersistSourceWorker,
    DhtPersistSourceWorkerStats, PgDhtSourceBatchWriter, PgSaveLimits,
};
use bitmagnet_model::InfoHash;
use bitmagnet_queue::JobVerdict;
use sqlx::postgres::PgPoolOptions;
use sqlx::Row as _;
use tokio::task::JoinHandle;

use super::commit_proxy::{CommitProxy, Fate};
use super::crawler::{pool_through, save_directly, server, torrent};
use super::database::{hex, Database};
use super::worker;

const TIMEOUT: Duration = Duration::from_secs(60);
const NAME: &str = "crawler sources";

/// Hands the crawler a batch, and returns what it has counted once the batch has ended.
async fn save(
    pool: PgPool,
    limits: PgSaveLimits,
    hashes: &[InfoHash],
) -> JoinHandle<DhtPersistSourceWorkerStats> {
    save_observations(
        pool,
        limits,
        hashes.iter().copied().map(|hash| (hash, 0, 0)),
    )
    .await
}

/// A hash and the first byte of each of its two filters. All other bytes are zero.
async fn save_observations(
    pool: PgPool,
    limits: PgSaveLimits,
    observations: impl IntoIterator<Item = (InfoHash, u8, u8)>,
) -> JoinHandle<DhtPersistSourceWorkerStats> {
    let bloom = |first| {
        let mut bytes = [0; SCRAPE_BLOOM_BYTES];
        bytes[0] = first;
        ScrapeBloomFilter::from(bytes)
    };
    let writer = PgDhtSourceBatchWriter::new(pool).with_limits(limits);
    let (input, requests) = dht_persist_source_channel();
    let (worker, stats) = DhtPersistSourceWorker::new(requests, Arc::new(writer));
    for (info_hash, seeders, peers) in observations {
        let request = DhtPersistSourceRequest {
            info_hash,
            source_node_addr: SocketAddr::from((Ipv4Addr::new(192, 0, 2, 1), 6_881)),
            seeders_bloom: bloom(seeders),
            peers_bloom: bloom(peers),
        };
        input.send(request).await.expect("a request");
    }
    tokio::spawn(async move {
        tokio::time::timeout(
            TIMEOUT,
            worker.run(bitmagnet_dht_crawler::test_stage_stop(
                std::future::pending(),
            )),
        )
        .await
        .expect("the crawler ends once nobody sends it anything");
        stats.snapshot()
    })
}

/// Two torrents that are saved, and one that is not.
async fn torrents(database: &Database) -> [InfoHash; 3] {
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
    /// Two of them, as the third is not in the database.
    Saved,
    Unknown,
}

fn counted(stats: &DhtPersistSourceWorkerStats) -> Counted {
    match (
        stats.sources_persisted,
        stats.sources_without_torrent,
        stats.writer_outcome_unknown_sources,
    ) {
        (2, 1, 0) => Counted::Saved,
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

mod trace;

/// Both existing sources must agree. The third torrent is absent.
async fn sightings(database: &Database, held: bool) -> serde_json::Value {
    let [one, two]: [_; 2] = seen(database).await.try_into().expect("only two sources");
    assert_eq!(one, two);
    serde_json::json!({ "held": held, "sightings": one.0, "peers": one.1 })
}

async fn source_commits(database: &Database) -> trace::Observations {
    use bitmagnet_commit_trace::reader::Recording;
    use serde_json::json;

    let hashes = torrents(database).await;
    let jobs = database.jobs().await;
    let rows = database.torrents().await;
    let initial = json!({ "state": sightings(database, false).await });
    let mut lines = vec![initial.to_string()];
    let mut commits = vec![initial];
    for (ending, action) in [
        (Ending::Fate(Fate::Acknowledged), "acknowledged"),
        (Ending::Fate(Fate::ReplyLost), "lost"),
        (Ending::Fate(Fate::RolledBack), "disconnected"),
        (Ending::Silence, "expired"),
    ] {
        let mut proxy = CommitProxy::before(server(database).await).await;
        let pool = pool_through(&proxy, database, NAME);
        let mut limits = PgSaveLimits::default();
        if let Ending::Silence = ending {
            (limits.work, limits.answer) = (Duration::from_secs(1), Duration::from_secs(1));
        }
        let crawler = save(pool, limits, &hashes).await;
        let held = tokio::time::timeout(TIMEOUT, proxy.held())
            .await
            .expect("a COMMIT");
        let mut held_rows = sightings(database, true).await;
        lines.push(json!({ "action": "hold", "args": [], "state": held_rows }).to_string());
        held_rows["sameJobs"] = json!(database.jobs().await == jobs);
        commits.push(json!({ "action": "Hold", "state": held_rows }));
        let join = async {
            tokio::select! {
                biased;
                _ = proxy.held() => panic!("the worker repeated a source save"),
                result = crawler => result.expect("the crawler"),
            }
        };
        let at_release = async |still_held| {
            let mut rows = sightings(database, still_held).await;
            rows["outcome"] = json!(action);
            rows["sameJobs"] = json!(database.jobs().await == jobs);
            rows
        };
        let (stats, release) = match ending {
            Ending::Fate(fate) => {
                held.end(fate).await;
                let rows = at_release(false).await;
                (join.await, rows)
            }
            Ending::Silence => {
                // The caller gives up while the proxy still holds the command.
                let stats = join.await;
                let rows = at_release(true).await;
                drop(held);
                (stats, rows)
            }
        };
        commits.push(json!({ "action": "Release", "state": release }));
        database.no_transaction_of(NAME).await;
        let same_jobs = database.jobs().await == jobs;
        assert!(same_jobs);
        assert_eq!(database.torrents().await, rows);
        assert_eq!((stats.dequeued, stats.writer_sources_submitted), (3, 3));
        assert_eq!(stats.writer_rejected_sources, 0);
        assert_eq!(stats.writer_too_slow_sources, 0);
        assert_eq!((stats.writer_calls, stats.writer_halvings), (1, 0));
        assert_eq!(
            stats.writer_successes,
            u64::from(stats.sources_persisted > 0)
        );
        assert_eq!(
            stats.writer_outcomes_unknown,
            u64::from(stats.writer_outcome_unknown_sources > 0)
        );
        let mut state = sightings(database, false).await;
        state["saved"] = json!(stats.sources_persisted);
        state["missing"] = json!(stats.sources_without_torrent);
        state["unknown"] = json!(stats.writer_outcome_unknown_sources);
        lines.push(json!({ "action": action, "args": [], "state": state }).to_string());
        state["sameJobs"] = json!(same_jobs);
        state["rejected"] = json!(stats.writer_rejected_sources);
        state["slow"] = json!(stats.writer_too_slow_sources);
        state["written"] = json!(stats.writer_successes);
        state["uncertain"] = json!(stats.writer_outcomes_unknown);
        commits.push(json!({ "action": "Report", "state": state }));
    }
    trace::Observations {
        scrapes: Recording {
            lines,
            end: Some(sightings(database, false).await),
        },
        commits,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL"]
async fn a_batch_counts_as_saved_only_if_postgresql_says_so() {
    use bitmagnet_commit_trace::reader::{Campaign, Expected, Reader};

    let mut model = Reader {
        spec: "docs/dev/rust-rewrite/spec/source_commits.spock",
        model: "source_commits",
        fields: &["held", "sightings", "peers"],
    }
    .open()
    .expect("source_commits.spock");
    let recording = super::database::in_copy("sources", source_commits).await;
    recording.check_readings();
    let verdict = model.read(&recording.scrapes);
    let mut campaign = Campaign::default();
    campaign.add("source commits", &verdict);
    campaign.finish(&Expected {
        seen: &["hold", "acknowledged", "lost", "disconnected", "expired"],
        inferred: &[],
        not_taken: &[],
        unobserved: &["rounds", "commits", "heard"],
    });
    trace::check(recording.commits);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL"]
async fn a_batch_that_was_not_saved_is_saved_later_or_rejected() {
    let database = Database::copy("no_sources").await;
    let hashes = torrents(&database).await;
    let before = seen(&database).await;

    // Several tries wait for a lock.
    let lock = lock_sources(&database).await;
    let limits = PgSaveLimits {
        lock: Duration::from_millis(200),
        ..PgSaveLimits::default()
    };
    let crawler = save(database.crawler_pool.clone(), limits, &hashes).await;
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
    let stats = save(
        database.crawler_pool.clone(),
        PgSaveLimits::default(),
        &hashes,
    )
    .await;
    let stats = stats.await.expect("the crawler");
    assert_eq!(
        (stats.writer_rejected_sources, stats.sources_without_torrent),
        (2, 1),
        "{stats:?}"
    );
    assert_eq!(seen(&database).await, once_more);
    database.drop().await;
}

async fn lock_sources(database: &Database) -> sqlx::Transaction<'static, sqlx::Postgres> {
    let mut lock = database.pool.begin().await.expect("begin");
    sqlx::query("SELECT FROM torrents_torrent_sources FOR UPDATE")
        .execute(&mut *lock)
        .await
        .expect("lock the sources");
    lock
}

/// Connections of a crawler that only saves sources.
fn pool(database: &Database) -> PgPool {
    let options = (database.crawler_options.clone()).application_name(NAME);
    PgPoolOptions::new()
        .max_connections(2)
        .connect_lazy_with(options)
}

/// Saves torrents with one source each, and returns them in the order of their info hashes.
async fn saved<const N: usize>(database: &Database) -> [InfoHash; N] {
    let batch: [_; N] = std::array::from_fn(|index| torrent(&format!("number {index}")));
    let stats = save_directly(database, &batch).await;
    assert_eq!(stats.projected_persisted, N as u64, "{stats:?}");
    let mut hashes = batch.map(|torrent| torrent.info_hash);
    hashes.sort();
    hashes
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL"]
async fn each_scrape_keeps_the_first_counts_of_each_torrent_without_a_job() {
    let database = Database::copy("source_counts").await;
    let [a, b] = saved(&database).await;
    let missing = torrent("not saved").info_hash;
    let before = database.torrents().await;
    // The first scrape updates a and inserts b. No pending job can hide a new one.
    sqlx::query("DELETE FROM torrents_torrent_sources WHERE info_hash = $1")
        .bind(b.as_bytes().as_slice())
        .execute(&database.pool)
        .await
        .expect("remove the source of b");
    sqlx::query("DELETE FROM queue_jobs")
        .execute(&database.pool)
        .await
        .expect("remove the jobs of the initial save");

    // Three set bits round to two. The second batch clears one count on each source.
    for (batch, first, second, pass) in [
        (
            [(b, 0x3f, 0xff), (a, 3, 15), (b, 0xff, 3), (missing, 0, 0)],
            (1, 2),
            (3, 4),
            1,
        ),
        (
            [(a, 0x3f, 0), (missing, 0, 0), (b, 0, 7), (a, 0, 0)],
            (3, 0),
            (0, 2),
            2,
        ),
    ] {
        let stats = save_observations(pool(&database), PgSaveLimits::default(), batch)
            .await
            .await
            .expect("the scrape");
        assert_eq!(
            (
                stats.dequeued,
                stats.input_duplicates_dropped,
                stats.sources_persisted,
                stats.sources_without_torrent
            ),
            (4, 1, 2, 1),
        );
        let rows = readings(&database).await;
        assert_eq!(
            rows,
            [
                (a.as_bytes().to_vec(), first.0, first.1, pass + 1),
                (b.as_bytes().to_vec(), second.0, second.1, pass),
            ],
            "the counts must stay with their torrent"
        );
        assert_eq!(database.torrents().await, before);
        assert!(database.jobs().await.is_empty(), "a scrape made a job");
    }
    database.drop().await;
}

async fn readings(database: &Database) -> Vec<(Vec<u8>, i32, i32, i32)> {
    sqlx::query_as(
        "SELECT info_hash, seeders, leechers, seen_count FROM torrents_torrent_sources \
         WHERE source = 'dht' ORDER BY info_hash",
    )
    .fetch_all(&database.pool)
    .await
    .expect("read both sources")
}

/// The worker cannot count a scrape twice. The next scrape is a new observation,
/// and can retry a statement that failed before COMMIT.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL"]
async fn an_unanswered_scrape_and_the_next_one_leave_the_running_job_alone() {
    for (fate, committed) in [(Fate::ReplyLost, true), (Fate::RolledBack, false)] {
        let database = Database::copy("running_scrape").await;
        let [a, b] = saved(&database).await;
        let missing = torrent("not saved").info_hash;
        let before = database.torrents().await;
        let [old]: [_; 1] = database.jobs().await.try_into().unwrap();
        assert_eq!(old.queue, "process_torrent");
        let running = worker::claim(&database, &old.id).await.expect("a claim");
        assert_eq!(running.read, BTreeMap::from([(hex(a), 1), (hex(b), 1)]));
        let held = database.jobs().await;
        let still_running = async || {
            assert_eq!(database.torrents().await, before);
            assert_eq!(database.jobs().await, held);
            assert_eq!(
                database.locked_jobs().await.as_slice(),
                std::slice::from_ref(&old.id)
            );
        };

        let mut proxy = CommitProxy::before(server(&database).await).await;
        let mut first = save_observations(
            pool_through(&proxy, &database, NAME),
            PgSaveLimits::default(),
            [(missing, 0, 0), (a, 0x3f, 0xff), (b, 3, 15), (a, 3, 0)],
        )
        .await;
        let commit = tokio::time::timeout(TIMEOUT, proxy.held())
            .await
            .expect("a COMMIT");
        assert_eq!(seen(&database).await, [(1, false); 2]);
        commit.end(fate).await;
        let stats = tokio::select! {
            _ = proxy.held() => panic!("the worker repeated an unanswered source save"),
            result = &mut first => result.expect("the first scrape"),
        };
        database.no_transaction_of(NAME).await;
        assert_eq!(counted(&stats), Counted::Unknown);
        assert_eq!(stats.input_duplicates_dropped, 1);
        assert_eq!(stats.writer_outcomes_unknown, 1);
        let row =
            |hash: InfoHash, seeds, peers, count| (hash.as_bytes().to_vec(), seeds, peers, count);
        if committed {
            assert_eq!(
                readings(&database).await,
                [row(a, 3, 4, 2), row(b, 1, 2, 2)],
                "the first scrape of each hash"
            );
        } else {
            assert_eq!(seen(&database).await, [(1, false); 2]);
        }
        still_running().await;

        let earlier = seen(&database).await;
        let lock = lock_sources(&database).await;
        let later = save_observations(
            pool(&database),
            PgSaveLimits {
                lock: Duration::from_secs(1),
                ..PgSaveLimits::default()
            },
            [(b, 0x3f, 0), (missing, 0, 0), (b, 0, 0), (a, 0, 7)],
        )
        .await;
        // The first wait ends without COMMIT. A new transaction reaches the locked rows.
        database.is_blocked(NAME).await;
        database.no_transaction_of(NAME).await;
        database.is_blocked(NAME).await;
        assert_eq!(seen(&database).await, earlier);
        lock.rollback().await.expect("let the retry finish");
        let stats = later.await.expect("the next scrape");
        assert!(stats.writer_busy > 0, "{stats:?}");
        assert_eq!(stats.input_duplicates_dropped, 1);
        assert_eq!(stats.writer_successes, 1);
        assert_eq!(counted(&stats), Counted::Saved);
        let count = if committed { 3 } else { 2 };
        assert_eq!(
            readings(&database).await,
            [row(a, 0, 2, count), row(b, 3, 0, count)],
            "only the new observation counts again"
        );
        still_running().await;

        running.end(JobVerdict::Complete).await;
        let [done]: [_; 1] = database.jobs().await.try_into().unwrap();
        assert_eq!(done.id, old.id);
        assert_eq!(done.queue, old.queue);
        assert_eq!(done.fingerprint, old.fingerprint);
        assert_eq!(done.row["payload"], old.row["payload"]);
        assert_eq!(done.status, "processed", "the older job must finish");
        assert!(database.locked_jobs().await.is_empty());
        assert_eq!(database.torrents().await, before);
        database.drop().await;
    }
}

/// A job of the worker that deletes these torrents, up to where it holds all of them.
async fn begin_to_delete(pool: &PgPool, hashes: &[InfoHash]) -> UnchangedTorrents {
    let hashes: Vec<_> = hashes
        .iter()
        .map(|id| InfoHash::new(*id.as_bytes()))
        .collect();
    let mut connection = pool.acquire().await.expect("a connection");
    let versions = input_versions(&mut connection, &hashes)
        .await
        .expect("read the versions");
    UnchangedTorrents::begin(pool, &BTreeMap::new(), &versions)
        .await
        .expect("lock the torrents")
}

/// The torrents whose rows in this table nobody has locked, in the order of their info hashes.
async fn free(database: &Database, table: &str) -> Vec<InfoHash> {
    let mut transaction = database.pool.begin().await.expect("begin");
    let sql = format!("SELECT info_hash FROM {table} ORDER BY info_hash FOR UPDATE SKIP LOCKED");
    let rows = sqlx::query(sqlx::AssertSqlSafe(sql))
        .fetch_all(&mut *transaction)
        .await
        .expect("read the free rows");
    transaction.rollback().await.expect("roll back");
    rows.iter()
        .map(|row| InfoHash::from_slice(row.get("info_hash")).expect("an info hash"))
        .collect()
}

/// A deletion takes the sources along. So if a scrape had written one of them before it waits, both would
/// wait for each other.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL"]
async fn a_scrape_that_waits_for_a_deletion_is_not_in_its_way() {
    let database = Database::copy("scrape_and_deletion").await;
    let [first, second, third] = saved(&database).await;
    // The scrape renews the source of the first one, and adds one to the second.
    sqlx::query("DELETE FROM torrents_torrent_sources WHERE info_hash = $1")
        .bind(second.as_bytes().as_slice())
        .execute(&database.pool)
        .await
        .expect("remove a source");

    let deletion = begin_to_delete(&database.pool, &[first, second]).await;
    let limits = PgSaveLimits::default();
    let scrape = save(pool(&database), limits, &[third, second, first]).await;
    database.is_blocked(NAME).await;
    assert_eq!(
        free(&database, "torrents_torrent_sources").await,
        [first, third],
        "the scrape has written a source, and waits"
    );
    // It leaves out none of its torrents, as the last lines say.
    let _ = deletion.commit().await.expect("the deletion");

    let stats = scrape.await.expect("the scrape");
    assert_eq!(
        (stats.sources_persisted, stats.sources_without_torrent),
        (1, 2),
        "{stats:?}"
    );
    // Not even the first try has failed because of them.
    assert_eq!((stats.writer_halvings, stats.writer_busy), (0, 0));
    assert_eq!(seen(&database).await, [(2, true)]);
    database.drop().await;
}

/// Whoever takes several torrents, or several sources, takes them in this order.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL"]
async fn a_scrape_goes_by_the_order_of_the_info_hashes() {
    let database = Database::copy("scrape_order").await;
    let all: [InfoHash; 5] = saved(&database).await;
    let [first, second, _, fourth, fifth] = all;
    for (table, are_free) in [
        // It has locked the torrents before the one that it waits for, and written nothing.
        ("torrents", [vec![fourth, fifth], all.to_vec()]),
        // It has all torrents, and has written the sources before the one that it waits for.
        ("torrents_torrent_sources", [vec![], vec![fourth, fifth]]),
    ] {
        let mut other = database.pool.begin().await.expect("begin");
        let sql = format!("SELECT FROM {table} WHERE info_hash = $1 FOR UPDATE");
        sqlx::query(sqlx::AssertSqlSafe(sql))
            .bind(all[2].as_bytes().as_slice())
            .execute(&mut *other)
            .await
            .expect("lock the third");
        let given = [fourth, first, fifth, all[2], second];
        let scrape = save(pool(&database), PgSaveLimits::default(), &given).await;
        database.is_blocked(NAME).await;
        assert_eq!(
            [
                free(&database, "torrents").await,
                free(&database, "torrents_torrent_sources").await
            ],
            are_free,
            "waits for {table}"
        );
        other.rollback().await.expect("let go");
        let stats = scrape.await.expect("the scrape");
        assert_eq!(stats.sources_persisted, 5, "{stats:?}");
        database.no_transaction_of(NAME).await;
    }
    database.drop().await;
}

/// Some torrents, another choice each time.
fn some(all: &[InfoHash], at_most: usize, state: &mut u64) -> Vec<InfoHash> {
    let mut left = all.to_vec();
    (0..at_most)
        .map(|_| {
            // Marsaglia's xorshift.
            *state ^= *state << 13;
            *state ^= *state >> 7;
            *state ^= *state << 17;
            left.swap_remove((*state % left.len() as u64) as usize)
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL"]
async fn scrapes_and_deletions_at_once_have_no_deadlock() {
    const TORRENTS: usize = 30;
    let database = Database::copy("scrapes_and_deletions").await;
    let all: [InfoHash; TORRENTS] = saved(&database).await;
    let until = Instant::now() + Duration::from_secs(5);

    let scrapes = (1..=3).map(|number| {
        let pool = pool(&database);
        tokio::spawn(async move {
            let mut state = number;
            let (mut persisted, mut left_out) = (0, 0);
            while Instant::now() < until {
                let batch = some(&all, 12, &mut state);
                let stats = save(pool.clone(), PgSaveLimits::default(), &batch).await;
                let stats = stats.await.expect("the scrape");
                assert_eq!(stats.sources_persisted + stats.sources_without_torrent, 12);
                assert_eq!(stats.writer_halvings, 0, "{stats:?}");
                persisted += stats.sources_persisted;
                left_out += stats.sources_without_torrent;
            }
            pool.close().await;
            (persisted, left_out)
        })
    });
    let deletions = (11..=12).map(|number| {
        // The worker has other rights than the crawler.
        let pool = database.pool.clone();
        tokio::spawn(async move {
            let mut state = number;
            while Instant::now() < until {
                let batch = some(&all, 6, &mut state);
                let deletion = begin_to_delete(&pool, &batch).await;
                let _ = deletion.commit().await.expect("the deletion");
                // A crawler finds them again.
                let mut batch: Vec<_> = batch.iter().map(|id| id.as_bytes().to_vec()).collect();
                batch.sort();
                sqlx::query(
                    "INSERT INTO torrents (info_hash, name, size, private, files_status, \
                     created_at, updated_at) SELECT info_hash, 'again', 1, false, 'single', now(), \
                     now() FROM unnest($1::bytea[]) AS info_hash ON CONFLICT DO NOTHING",
                )
                .bind(batch)
                .execute(&pool)
                .await
                .expect("the torrents again");
            }
        })
    });
    let (scrapes, deletions): (Vec<_>, Vec<_>) = (scrapes.collect(), deletions.collect());
    let (mut persisted, mut left_out) = (0, 0);
    for scrape in scrapes {
        let counted = scrape.await.expect("the scrapes");
        persisted += counted.0;
        left_out += counted.1;
    }
    for deletion in deletions {
        deletion.await.expect("the deletions");
    }
    assert!(persisted > 0 && left_out > 0, "{persisted} {left_out}");

    // A session that has ended has told of its deadlocks.
    database.no_session_of(NAME).await;
    let deadlocks: i64 = sqlx::query_scalar(
        "SELECT deadlocks FROM pg_stat_database WHERE datname = current_database()",
    )
    .fetch_one(&database.pool)
    .await
    .expect("ask for deadlocks");
    assert_eq!(deadlocks, 0);
    database.drop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL"]
async fn a_scrape_clears_only_the_old_zero_publication_date() {
    use std::future::pending;

    use bitmagnet_importer::{import, Settings};
    use futures::stream;
    use serde_json::json;

    super::database::in_copy("source_dates", async |db| {
        let hashes = [1, 2, 3].map(|n| InfoHash::from_slice(&[n; 20]).expect("a hash"));
        let dates = [
            "0001-01-01T00:00:00Z",
            "0001-01-01T00:00:00.000001Z",
            "2025-05-04T03:02:01.123456Z",
        ];
        let lines = hashes.into_iter().zip(dates).map(|(hash, date)| {
            let item = json!({
                "infoHash": hex(hash), "name": "from file", "size": 1,
                "source": "dht", "publishedAt": date
            });
            Ok(format!("{item}\n").into_bytes())
        });
        let result = import(
            stream::iter(lines),
            pending(),
            pending(),
            Settings::new("upload".to_owned()),
            &db.pool,
            |line| panic!("the import refused {line}"),
        )
        .await;
        assert_eq!(result.saved, 3);
        // Current imports store Go's zero time as NULL. Recreate a pre-0.8 row.
        let old = sqlx::query(
            "UPDATE torrents_torrent_sources SET published_at = TIMESTAMPTZ '0001-01-01 00:00:00+00' \
             WHERE source = 'dht' AND info_hash = $1 AND published_at IS NULL",
        )
        .bind(hashes[0].as_bytes().as_slice())
        .execute(&db.pool)
        .await
        .expect("seed the old date");
        assert_eq!(old.rows_affected(), 1);
        let jobs = db.jobs().await;
        assert_eq!(jobs.len(), 1);

        let stats = save(pool(db), PgSaveLimits::default(), &hashes)
            .await
            .await
            .expect("the scrape");
        assert_eq!(stats.sources_persisted, 3);
        let dates: Vec<(Vec<u8>, Option<i64>, i32)> = sqlx::query_as(
            "SELECT info_hash, (extract(epoch FROM published_at) * 1000000)::bigint, seen_count \
             FROM torrents_torrent_sources WHERE source = 'dht' ORDER BY info_hash",
        )
        .fetch_all(&db.pool)
        .await
        .expect("committed publication dates");
        assert_eq!(
            dates,
            [
                (vec![1; 20], None, 2),
                (vec![2; 20], Some(-62_135_596_799_999_999), 2),
                (vec![3; 20], Some(1_746_327_721_123_456), 2),
            ],
            "a scrape only clears the old zero time"
        );
        assert_eq!(db.jobs().await, jobs);
    })
    .await;
}
