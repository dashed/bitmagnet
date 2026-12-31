//! One batch at a time, with one thing in its way.

use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use bitmagnet_db::SaveError;
use bitmagnet_dht::InfoHash;
use bitmagnet_dht_crawler::{
    DhtBatchWriter, DhtPersistTorrentRequest, DhtPersistTorrentWorkerExit, DhtTorrentWrite,
    PgDhtTorrentBatchWriter, PgSaveLimits,
};
use bitmagnet_queue::JobVerdict;

use super::commit_proxy::Fate;
use super::crawler::{
    hashes, request, save_directly, save_directly_with, torrent, Counted, Crawler, Stop, FILES,
};
use super::database::{in_copy, Database, Job, STAGES};
use super::worker;

const TIMEOUT: Duration = Duration::from_secs(60);

/// Files, summaries, sources and pieces of one [`torrent`].
pub(super) const PARTS: [i64; 4] = [2, 1, 1, 1];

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

/// Lets the `COMMIT` that is held succeed. The batch must be saved then.
async fn commit(database: &Database, crawler: &mut Crawler, batch: &[DhtPersistTorrentRequest]) {
    let stop = crawler.end(database, Fate::Acknowledged).await;
    assert_eq!(stop, Stop::Ended);
    assert_eq!(crawler.counted().saved, batch.len());
    assert_eq!(saved(database, batch).await, batch.len());
}

fn single_file_batch(size: usize) -> Vec<DhtPersistTorrentRequest> {
    (0..size)
        .map(|n| {
            let name = format!("worker-v1-{n}.bin");
            let mut raw = format!(
                "d6:lengthi4096e4:name{}:{name}12:piece lengthi16384e6:pieces20:",
                name.len()
            )
            .into_bytes();
            raw.extend_from_slice(&[0x22; 20]);
            raw.push(b'e');
            request(&raw)
        })
        .collect()
}

async fn due_before(db: &Database, first: &str, second: &str) -> bool {
    sqlx::query_scalar(
        "SELECT a.run_after < b.run_after FROM queue_jobs a, queue_jobs b \
         WHERE a.id = $1 AND b.id = $2",
    )
    .bind(first)
    .bind(second)
    .fetch_one(&db.pool)
    .await
    .expect("read both jobs")
}

async fn after_a_rollback(db: &Database, batch: &[DhtPersistTorrentRequest]) -> Vec<Job> {
    let prior = db.jobs().await;
    let held: Vec<_> = prior.iter().map(|job| job.id.clone()).collect();
    let mut crawler = Crawler::start(db, "last_job", batch.len()).await;
    let unchanged = async |expected: &[String]| {
        assert!(db.torrents().await.is_empty());
        assert_eq!(db.jobs().await, prior);
        assert_eq!(
            db.locked_jobs().await,
            expected,
            "the save holds the waiting job until the transaction ends"
        );
    };
    assert_eq!(crawler.save(db, batch).await, Stop::Commits);
    unchanged(&held).await;
    assert_eq!(crawler.end(db, Fate::RolledBack).await, Stop::Rests);
    assert_eq!(crawler.counted(), Counted::default());
    unchanged(&[]).await;
    assert_eq!(crawler.again(db).await, Stop::Commits);
    unchanged(&held).await;
    assert_eq!(crawler.end(db, Fate::Acknowledged).await, Stop::Ended);
    let counted = crawler.counted();
    crawler.kill(db).await;

    assert_eq!(
        counted,
        Counted {
            saved: 101,
            ..Counted::default()
        }
    );
    let rows = db.torrents().await;
    assert_eq!(rows.len(), 101, "all the torrents are present");
    for name in hashes(batch) {
        assert_eq!(rows[&name].version, 1);
        // A single file needs no list or summary. It has a source and pieces.
        assert_eq!(rows[&name].parts, [0, 0, 1, 1]);
    }
    db.jobs().await
}

/// The two classifier jobs cover the committed inputs in their original order,
/// even after a try that lost its connection before the commit.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL"]
async fn the_hundred_and_first_torrent_gets_its_own_job() {
    in_copy("last_job", async |db| {
        let batch = single_file_batch(101);
        let names = hashes(&batch);
        assert!(db.jobs().await.is_empty());
        let jobs = after_a_rollback(db, &batch).await;
        assert_eq!(jobs.len(), 2, "one full job and one more");
        let [first, last] = [&names[..100], &names[100..]].map(|group| {
            let key = worker::job(group).fingerprint;
            let job = jobs
                .iter()
                .find(|job| job.fingerprint == key)
                .expect("a job for this group");
            assert_eq!(job.queue, "process_torrent");
            assert_eq!(job.status, "pending");
            assert_eq!(
                job.row["payload"],
                serde_json::json!({"InfoHashes": group}),
                "the original classifier group"
            );
            &job.id
        });
        let ordered = due_before(db, first, last).await;
        assert!(ordered, "the singleton is due after the hundred");
    })
    .await;
}

/// The rollback removes the first input. The first job must then include
/// the torrent that used to start the second job.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL"]
async fn a_blocked_torrent_moves_the_job_boundary_on_retry() {
    use bitmagnet_blocking::{delete_and_block, Doomed};
    use bitmagnet_model::InfoHash;

    in_copy("regroup", async |db| {
        let batch: Vec<_> = (0..102)
            .map(|n| {
                let info = format!(
                    "d6:lengthi4096e4:name10:{n:06}.bin12:piece lengthi16384e6:pieces20:01234567890123456789e"
                );
                request(info.as_bytes())
            })
            .collect();
        let names = hashes(&batch);
        let mut crawler = Crawler::start(db, "regroup", batch.len()).await;
        crawler.take_before_first_write(db, &batch).await;
        let first = InfoHash::new(*batch[0].info_hash.as_bytes());
        delete_and_block(&db.crawler_pool, Doomed::AskedFor(&[first]))
            .await
            .expect("block the first torrent");

        for stop in [Stop::Rests, Stop::Commits] {
            assert_eq!(crawler.again(db).await, stop);
            assert_eq!(crawler.counted(), Counted::default());
            assert!(db.torrents().await.is_empty());
            assert!(db.jobs().await.is_empty());
        }
        assert_eq!(crawler.end(db, Fate::Acknowledged).await, Stop::Ended);
        let counted = crawler.counted();
        crawler.kill(db).await;
        assert_eq!(
            counted,
            Counted {
                saved: 101,
                left_out: 1,
                ..Counted::default()
            }
        );
        let rows = db.torrents().await;
        assert_eq!(rows.len(), 101);
        assert!(!rows.contains_key(&names[0]));
        for name in &names[1..] {
            assert_eq!(rows[name].version, 1);
            assert_eq!(rows[name].parts, [0, 0, 1, 1]);
        }
        let jobs = db.jobs().await;
        assert_eq!(jobs.len(), 2);
        let [hundred, last] = [&names[1..101], &names[101..]].map(|group| {
            let key = worker::job(group).fingerprint;
            let job = jobs
                .iter()
                .find(|job| job.fingerprint == key)
                .expect("a job for this group of survivors");
            assert_eq!(job.queue, "process_torrent");
            assert_eq!(job.status, "pending");
            assert_eq!(job.row["payload"], serde_json::json!({"InfoHashes": group}));
            &job.id
        });
        let ordered = due_before(db, hundred, last).await;
        assert!(ordered, "the last torrent is due after the hundred");
    })
    .await;
}

/// The crawler asks in input order. An import asks once per changed key in
/// each commit, even if two sources have returned that key.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL"]
async fn both_writers_ask_for_the_torrents_of_each_commit() {
    use std::future::pending;

    use bitmagnet_importer::{import, Settings, Verdict};
    use serde_json::{json, Value};

    in_copy("both_groups", async |db| {
        let batch = single_file_batch(101);
        let names = hashes(&batch);
        assert_eq!(after_a_rollback(db, &batch).await.len(), 2);

        let line = |key: &str, source: &str| {
            let item = json!({"infoHash": key, "name": "from file", "size": 1, "source": source});
            format!("{item}\n")
        };
        let mut file = line(&names[0], "other");
        for key in &names {
            file.push_str(&line(key, "file"));
        }
        let verdict = import(
            futures::stream::iter([Ok(file.into_bytes())]),
            pending(),
            pending(),
            Settings::new("upload".to_owned()),
            &db.pool,
            |line| panic!("unexpected import report: {line}"),
        )
        .await;
        assert_eq!(
            verdict,
            Verdict {
                saved: 102,
                refused: 0,
                unknown: 0,
                goes_on_from: None,
            }
        );

        let jobs: Vec<Value> = sqlx::query_scalar(
            "SELECT jsonb_build_array(j.queue, j.status, j.priority, j.payload, \
               (SELECT jsonb_agg(encode(l.info_hash, 'hex') ORDER BY l.info_hash) \
                FROM torrents_torrent_sources l WHERE l.xmin = j.xmin)) FROM queue_jobs j",
        )
        .fetch_all(&db.pool)
        .await
        .expect("jobs with the links written by the same transaction");
        let ordered = |keys: &[String]| {
            let mut keys = keys.to_vec();
            keys.sort_unstable();
            keys
        };
        let all = ordered(&names);
        let first = ordered(&names[..99]);
        let last = ordered(&names[99..]);
        let mut links = first.clone();
        links.push(names[0].clone());
        links.sort_unstable();
        assert_eq!(jobs.len(), 4);
        for (priority, keys, written) in [
            (0, &names[..100], &all),
            (0, &names[100..], &all),
            (20, &first[..], &links),
            (20, &last[..], &last),
        ] {
            let job =
                json!(["process_torrent", "pending", priority, {"InfoHashes": keys}, written]);
            assert!(jobs.contains(&job), "wrong job at priority {priority}");
        }
    })
    .await;
}

/// Block the fourth input, then the second on the next try. Check which
/// torrents went on to be scraped even when the totals would be the same.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL"]
async fn a_save_omitting_torrents_in_two_rounds_scrapes_only_the_survivors() {
    use bitmagnet_blocking::{delete_and_block, Doomed};
    use bitmagnet_dht::DhtInfoHashTriageRequest;
    use bitmagnet_model::InfoHash;

    in_copy("omissions", async |db| {
        let mut batch = single_file_batch(5);
        for (request, port) in batch.iter_mut().zip(6_881..) {
            request.source_node_addr.set_port(port);
        }
        let names = hashes(&batch);
        let distinct: std::collections::BTreeSet<_> = names.iter().collect();
        assert_eq!(distinct.len(), 5);
        let survivors = [0_usize, 2, 4];
        let kept = survivors.map(|i| names[i].clone());
        let expected = survivors.map(|i| DhtInfoHashTriageRequest {
            info_hash: batch[i].info_hash,
            source_node_addr: batch[i].source_node_addr,
        });

        let mut crawler = Crawler::start(db, "omissions", batch.len()).await;
        crawler.take_before_first_write(db, &batch).await;
        for block in [Some(3_usize), Some(1), None] {
            let stop = if let Some(i) = block {
                let key = InfoHash::new(*batch[i].info_hash.as_bytes());
                delete_and_block(&db.crawler_pool, Doomed::AskedFor(&[key]))
                    .await
                    .expect("block one input");
                Stop::Rests
            } else {
                Stop::Commits
            };
            assert_eq!(crawler.again(db).await, stop);
            assert_eq!(crawler.counted(), Counted::default());
            assert!(crawler.scraped().is_empty());
            assert!(db.torrents().await.is_empty());
            assert!(db.jobs().await.is_empty());
        }
        assert_eq!(crawler.end(db, Fate::Acknowledged).await, Stop::Ended);
        let counted = crawler.counted();
        let scraped = crawler.scraped().to_vec();
        crawler.kill(db).await;
        assert_eq!(
            counted,
            Counted {
                saved: 3,
                left_out: 2,
                ..Counted::default()
            }
        );
        let rows = db.torrents().await;
        assert_eq!(rows.len(), 3);
        for name in &kept {
            assert_eq!(rows[name].version, 1);
            assert_eq!(rows[name].parts, [0, 0, 1, 1]);
        }
        let jobs = db.jobs().await;
        assert_eq!(jobs.len(), 1);
        let job = &jobs[0];
        assert_eq!(job.queue, "process_torrent");
        assert_eq!(job.status, "pending");
        assert_eq!(job.fingerprint, worker::job(&kept).fingerprint);
        assert_eq!(job.row["payload"], serde_json::json!({"InfoHashes": kept}));
        assert_eq!(
            scraped, expected,
            "only the three survivors and their suppliers"
        );
    })
    .await;
}

/// 250 torrents get three jobs. One of them waits already, and no worker may
/// take it before the torrents are saved.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL"]
async fn a_job_that_waits_is_enough() {
    let database = Database::copy("waiting").await;
    let batch = torrents("many", 250);
    assert!(worker::request(&database, &hashes(&batch[200..])).await);
    let job = database.jobs().await[0].id.clone();
    let mut crawler = Crawler::start(&database, "one", batch.len()).await;

    assert_eq!(crawler.save(&database, &batch).await, Stop::Commits);
    assert!(worker::claim(&database, &job).await.is_none());
    commit(&database, &mut crawler, &batch).await;
    assert_eq!(database.jobs().await.len(), 3);

    crawler.kill(&database).await;
    database.drop().await;
}

/// Only a user can give an existing retry another try or bring it forward.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL"]
async fn an_ordinary_save_keeps_the_existing_retry() {
    in_copy("keep_retry", async |db| {
        let batch = single_file_batch(101);
        let names = hashes(&batch);
        let (first, last) = names.split_at(100);
        assert!(worker::request(db, last).await);
        let id: String = sqlx::query_scalar(
            "UPDATE queue_jobs SET status = 'retry', retries = max_retries, \
             run_after = now() + interval '6 hours', priority = 10 RETURNING id",
        )
        .fetch_one(&db.pool)
        .await
        .expect("the last torrent already has a retry");
        let retry = async || {
            sqlx::query_scalar::<_, String>(
                "SELECT to_jsonb(queue_jobs)::text || xmin::text FROM queue_jobs WHERE id = $1",
            )
            .bind(&id)
            .fetch_one(&db.pool)
            .await
            .expect("the existing retry")
        };
        let before = retry().await;
        assert_eq!(db.jobs().await.len(), 1);
        assert_eq!(
            db.jobs().await[0].row["payload"],
            serde_json::json!({"InfoHashes": last})
        );
        let jobs = after_a_rollback(db, &batch).await;
        assert_eq!(jobs.len(), 2, "the first hundred need their own job");
        let new = jobs.iter().find(|job| job.id != id).expect("a new job");
        assert_eq!(new.fingerprint, worker::job(first).fingerprint);
        assert_eq!(new.queue, "process_torrent");
        assert_eq!(new.status, "pending");
        assert_eq!(new.row["payload"], serde_json::json!({"InfoHashes": first}));
        assert_eq!(retry().await, before, "an ordinary save keeps the retry");
        assert!(db.locked_jobs().await.is_empty());
    })
    .await;
}

/// It may have read the torrents before they changed, so there is one more.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL"]
async fn a_job_that_runs_gets_a_copy() {
    let database = Database::copy("running").await;
    let batch = torrents("few", 3);
    assert!(worker::request(&database, &hashes(&batch)).await);
    let job = database.jobs().await[0].id.clone();
    let running = worker::claim(&database, &job).await.expect("a claim");
    assert!(running.read.is_empty());
    let mut crawler = Crawler::start(&database, "one", batch.len()).await;

    assert_eq!(crawler.save(&database, &batch).await, Stop::Commits);
    commit(&database, &mut crawler, &batch).await;
    running.end(JobVerdict::Complete).await;

    let jobs = database.jobs().await;
    let active: Vec<_> = jobs.iter().filter(|job| job.is_active()).collect();
    let [copy] = active[..] else {
        panic!("{jobs:?}");
    };
    let running = worker::claim(&database, &copy.id).await.expect("a claim");
    assert!(hashes(&batch).iter().all(|hash| running.read[hash] == 1));
    running.end(JobVerdict::Complete).await;

    crawler.kill(&database).await;
    database.drop().await;
}

/// The crawler can't tell whether the batch is saved, and saves it again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL"]
async fn a_commit_without_a_reply_costs_nothing() {
    let database = Database::copy("replies").await;
    let mut crawler = Crawler::start(&database, "one", 3).await;
    for (fate, before) in [(Fate::ReplyLost, 3), (Fate::RolledBack, 0)] {
        database.empty().await;
        let batch = torrents(&format!("{fate:?}"), 3);
        assert_eq!(crawler.save(&database, &batch).await, Stop::Commits);
        assert_eq!(crawler.end(&database, fate).await, Stop::Rests);
        assert_eq!(saved(&database, &batch).await, before, "{fate:?}");
        // One commit has both, or neither.
        let jobs = usize::from(before > 0);
        assert_eq!(database.jobs().await.len(), jobs, "{fate:?}");
        assert_eq!(crawler.again(&database).await, Stop::Commits);
        commit(&database, &mut crawler, &batch).await;
        assert_eq!(database.jobs().await.len(), 1);
    }
    crawler.kill(&database).await;
    database.drop().await;
}

/// It gives up a torrent after three attempts, and then says that it doesn't know. The next one is saved.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL"]
async fn three_commits_without_a_reply_are_unknown() {
    let database = Database::copy("silence").await;
    let mut crawler = Crawler::start(&database, "one", 1).await;
    let batch = torrents("lost", 1);
    assert_eq!(crawler.save(&database, &batch).await, Stop::Commits);
    for _ in 0..2 {
        let stop = crawler.end(&database, Fate::RolledBack).await;
        assert_eq!(stop, Stop::Rests);
        assert_eq!(crawler.again(&database).await, Stop::Commits);
    }
    let stop = crawler.end(&database, Fate::RolledBack).await;
    assert_eq!(stop, Stop::Ended);
    let unknown = Counted {
        unknown: 1,
        ..Counted::default()
    };
    assert_eq!(crawler.counted(), unknown);
    assert_eq!(saved(&database, &batch).await, 0);

    let next = torrents("next", 1);
    assert_eq!(crawler.save(&database, &next).await, Stop::Commits);
    commit(&database, &mut crawler, &next).await;

    crawler.kill(&database).await;
    database.drop().await;
}

/// A batch of several is halved after three attempts, and nobody hears of the first half either. That costs
/// the others nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL"]
async fn a_batch_in_doubt_is_halved() {
    let database = Database::copy("doubt").await;
    let mut crawler = Crawler::start(&database, "one", 3).await;
    let batch = torrents("doubt", 3);
    assert_eq!(crawler.save(&database, &batch).await, Stop::Commits);
    // Three times all of them, and three times the first one.
    for _ in 0..6 {
        let stop = crawler.end(&database, Fate::RolledBack).await;
        assert_eq!(stop, Stop::Rests);
        assert_eq!(crawler.again(&database).await, Stop::Commits);
    }
    let stop = crawler.end(&database, Fate::Acknowledged).await;
    assert_eq!(stop, Stop::Ended);
    let counted = Counted {
        saved: 2,
        unknown: 1,
        halved: 1,
        ..Counted::default()
    };
    assert_eq!(crawler.counted(), counted);
    assert_eq!(saved(&database, &batch[..1]).await, 0);
    assert_eq!(saved(&database, &batch).await, 2);

    crawler.kill(&database).await;
    database.drop().await;
}

/// Read each committed version and the waiting job for each group on
/// connections apart from the writer, including while its COMMIT waits.
pub(super) async fn committed(
    db: &Database,
    names: &[String],
    versions: [u64; 3],
    groups: &[&[String]],
    earlier: &[Job],
) -> Vec<Job> {
    assert_eq!(names.len(), versions.len());
    let rows = db.torrents().await;
    let expected = names
        .iter()
        .zip(versions)
        .filter(|(_, n)| *n != 0)
        .map(|(key, version)| {
            (
                key.clone(),
                super::database::Torrent {
                    version,
                    parts: PARTS,
                },
            )
        })
        .collect();
    assert_eq!(rows, expected, "only committed parts advance");
    let sources: Vec<String> = sqlx::query_scalar(
        "SELECT encode(info_hash, 'hex') FROM torrents_torrent_sources \
         WHERE source = 'dht' AND seen_count = 1 AND seeders IS NULL AND leechers IS NULL \
         ORDER BY info_hash",
    )
    .fetch_all(&db.pool)
    .await
    .expect("read the original sources");
    assert_eq!(
        sources,
        rows.keys().cloned().collect::<Vec<_>>(),
        "one sighting per torrent"
    );
    let jobs = db.jobs().await;
    assert_eq!(jobs.len(), groups.len(), "one job for each committed group");
    assert!(
        earlier.iter().all(|job| jobs.contains(job)),
        "a waiting job changed"
    );
    for group in groups {
        let key = worker::job(group).fingerprint;
        let job = jobs
            .iter()
            .find(|job| job.fingerprint == key)
            .expect("the exact group");
        assert_eq!(job.queue, "process_torrent");
        assert_eq!(job.status, "pending");
        assert_eq!(job.row["payload"], serde_json::json!({"InfoHashes":group}));
    }
    jobs
}

/// A whole batch committed without a reply, then split. Once the first
/// part is confirmed, stopping during the second leaves its outcome open.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL"]
async fn a_split_keeps_the_jobs_of_each_committed_part() {
    in_copy("split", async |db| {
        let batch = torrents("split", 3);
        let names = hashes(&batch);
        let groups = [&names[..], &names[..1], &names[1..]];
        let observe = async |versions, count: usize, earlier: &[Job]| {
            committed(db, &names, versions, &groups[..count], earlier).await
        };

        for last in [Fate::Acknowledged, Fate::RolledBack, Fate::ReplyLost] {
            db.empty().await;
            let mut writer = Crawler::start(db, "split", batch.len()).await;
            assert_eq!(writer.save(db, &batch).await, Stop::Commits);
            let mut jobs = observe([0; 3], 0, &[]).await;
            for (fate, versions, count) in [
                (Fate::RolledBack, [0; 3], 0),
                (Fate::ReplyLost, [1; 3], 1),
                (Fate::RolledBack, [1; 3], 1),
                (Fate::Acknowledged, [2, 1, 1], 2),
            ] {
                assert_eq!(writer.end(db, fate).await, Stop::Rests);
                jobs = observe(versions, count, &jobs).await;
                assert_eq!(writer.again(db).await, Stop::Commits);
                observe(versions, count, &jobs).await;
            }
            let first = Counted {
                saved: 1,
                halved: 1,
                ..Counted::default()
            };
            assert_eq!(writer.counted(), first);
            if last == Fate::Acknowledged {
                assert_eq!(writer.end(db, last).await, Stop::Ended);
                assert_eq!(writer.counted(), Counted { saved: 3, ..first });
                writer.kill(db).await;
            } else {
                let held = writer.held();
                assert_eq!(
                    writer.stop().await.0,
                    DhtPersistTorrentWorkerExit::Shutdown {
                        queued_dropped: 0,
                        preplan_dropped: 0,
                        write_abandoned: 2,
                        scrape_abandoned: 1,
                    }
                );
                observe([2, 1, 1], 2, &jobs).await;
                held.end(last).await;
                db.no_transaction_of(&writer.name).await;
                assert_eq!(writer.counted(), first);
            }
            if last == Fate::RolledBack {
                observe([2, 1, 1], 2, &jobs).await;
            } else {
                observe([2; 3], 3, &jobs).await;
            }
        }
    })
    .await;
}

/// Without a time limit, each of these would hold up the crawler for as long as it lasts. None of them says
/// anything about the batch, so it stays whole.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL"]
async fn a_lock_and_silence_end_a_try_and_not_the_batch() {
    let database = Database::copy("silent").await;
    let limits = PgSaveLimits {
        work: TIMEOUT,
        lock: Duration::from_millis(300),
        answer: Duration::from_secs(5),
    };
    let set = |writer: PgDhtTorrentBatchWriter| writer.with_limits(limits);
    let mut crawler = Crawler::start_with(&database, "one", 3, set).await;

    // A statement waits for a lock that nobody lets go of.
    let mut lock = database.pool.begin().await.expect("begin");
    sqlx::query("LOCK TABLE torrent_pieces IN ACCESS EXCLUSIVE MODE")
        .execute(&mut *lock)
        .await
        .expect("lock a table");
    let batch = torrents("locked", 3);
    assert_eq!(crawler.save(&database, &batch).await, Stop::Rests);
    // More often than a batch may fail.
    for _ in 0..4 {
        assert_eq!(crawler.again(&database).await, Stop::Rests);
    }
    let busy = Counted {
        busy: 5,
        ..Counted::default()
    };
    assert_eq!(crawler.counted(), busy);
    lock.rollback().await.expect("let go of the table");
    assert_eq!(saved(&database, &batch).await, 0);
    assert_eq!(crawler.again(&database).await, Stop::Commits);
    commit(&database, &mut crawler, &batch).await;
    crawler.kill(&database).await;

    // The connection dies with the COMMIT, and nobody says so. For that the time of the work doesn't count.
    let limits = PgSaveLimits {
        work: 2 * TIMEOUT,
        lock: TIMEOUT,
        answer: Duration::from_secs(2),
    };
    let set = |writer: PgDhtTorrentBatchWriter| writer.with_limits(limits);
    let mut crawler = Crawler::start_with(&database, "two", 3, set).await;
    let batch = torrents("silent", 3);
    assert_eq!(crawler.save(&database, &batch).await, Stop::Commits);
    assert_eq!(crawler.give_up(&database).await, Stop::Rests);
    assert_eq!(crawler.counted(), Counted::default());
    assert_eq!(crawler.again(&database).await, Stop::Commits);
    commit(&database, &mut crawler, &batch).await;

    crawler.kill(&database).await;
    database.drop().await;
}

/// To save this torrent takes a minute.
async fn slow_down(database: &Database, torrent: &DhtPersistTorrentRequest) {
    let slow = &hashes(std::slice::from_ref(torrent))[0];
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "CREATE FUNCTION public.test_slow() RETURNS trigger LANGUAGE plpgsql AS $$ \
         BEGIN PERFORM pg_sleep(60); RETURN NULL; END $$; \
         CREATE TRIGGER test_slow AFTER INSERT ON public.torrents FOR EACH ROW \
           WHEN (NEW.info_hash = '\\x{slow}') EXECUTE FUNCTION public.test_slow()"
    )))
    .execute(&database.pool)
    .await
    .expect("slow down one torrent");
}

/// A try has minutes, but a crawler that has to stop doesn't. It can't say then whether the batch is
/// saved. Only the database can.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL"]
async fn a_stop_does_not_wait_for_a_try() {
    let database = Database::copy("stop").await;
    let unknown = |torrents| DhtPersistTorrentWorkerExit::Shutdown {
        queued_dropped: 0,
        preplan_dropped: 0,
        write_abandoned: torrents,
        scrape_abandoned: 0,
    };
    let soon = Duration::from_secs(5);

    // A statement runs. PostgreSQL ends it soon after, and not when it is done.
    let batch = torrents("slow", 3);
    slow_down(&database, &batch[1]).await;
    let mut crawler = Crawler::start(&database, "one", 3).await;
    crawler.take(&database, &batch).await;
    crawler.again_until_it_sleeps(&database).await;
    let since = Instant::now();
    let (exit, after) = crawler.stop().await;
    assert_eq!(exit, unknown(3));
    assert!(after < soon, "{after:?}");
    database.no_transaction_of("crawler one").await;
    assert!(since.elapsed() < 4 * soon, "{:?}", since.elapsed());
    assert_eq!(saved(&database, &batch).await, 0);
    assert!(database.jobs().await.is_empty());

    // The COMMIT is on its way, and PostgreSQL gets it or not.
    for (name, fate, is_saved) in [("two", Fate::RolledBack, 0), ("three", Fate::ReplyLost, 3)] {
        let batch = torrents(name, 3);
        let mut crawler = Crawler::start(&database, name, 3).await;
        assert_eq!(crawler.save(&database, &batch).await, Stop::Commits);
        let held = crawler.held();
        let (exit, after) = crawler.stop().await;
        assert_eq!(exit, unknown(3), "{name}");
        assert!(after < soon, "{name}: {after:?}");
        held.end(fate).await;
        database.no_transaction_of(&format!("crawler {name}")).await;
        assert_eq!(saved(&database, &batch).await, is_saved, "{name}");
    }
    database.drop().await;
}

/// An availability check cannot write the batch. An earlier attempt may already have done so.
/// Stop at the check, or release it and verify an ordinary retry of the same two torrents.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL"]
async fn a_check_after_a_failed_write_keeps_only_prior_doubt() {
    for unheard in [false, true] {
        for stop in [true, false] {
            in_copy("availability", async |db| {
                check_after_failure(db, unheard, stop).await
            })
            .await;
        }
    }
}

async fn check_after_failure(db: &Database, unheard: bool, stop: bool) {
    db.install_faults().await;
    let batch = ["a", "b"].map(|name| {
        let info = format!(
            "d6:lengthi4096e4:name15:worker-v1-{name}.bin12:piece lengthi16384e6:pieces20:01234567890123456789e"
        );
        request(info.as_bytes())
    });
    let names = hashes(&batch);
    let read = async |version: u64| {
        let rows = db.torrents().await;
        let jobs = db.jobs().await;
        if version == 0 {
            assert!(rows.is_empty() && jobs.is_empty(), "nothing committed");
            return None;
        }
        assert_eq!(rows.len(), 2);
        for name in &names {
            assert_eq!(rows[name].version, version, "each committed attempt");
            assert_eq!(rows[name].parts, [0, 0, 1, 1]);
        }
        let [job]: [Job; 1] = jobs.try_into().expect("one waiting job");
        assert_eq!(job.queue, "process_torrent");
        assert_eq!(job.status, "pending");
        assert_eq!(job.fingerprint, worker::job(&names).fingerprint);
        assert_eq!(job.row["payload"], serde_json::json!({"InfoHashes": names}));
        Some(job)
    };
    let mut crawler = Crawler::start(db, "probe", batch.len()).await;
    crawler.take_before_first_write(db, &batch).await;
    if unheard {
        assert_eq!(crawler.again(db).await, Stop::Commits);
        assert_eq!(crawler.end(db, Fate::ReplyLost).await, Stop::Rests);
    }
    let version = u64::from(unheard);
    let prior = read(version).await;
    let name = crawler.name.clone();
    // Fail the first insert, before its trigger reads test_stuck. The check reads it next.
    db.set_fault(&name, "torrents", "40003").await;
    let mut gate = db.pool.begin().await.expect("hold the check");
    sqlx::query("LOCK TABLE test_stuck IN ACCESS EXCLUSIVE MODE NOWAIT")
        .execute(&mut *gate)
        .await
        .expect("hold test_stuck");
    let owner: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *gate)
        .await
        .expect("lock owner");
    let waiting = async {
        loop {
            let found: bool = sqlx::query_scalar(
                "SELECT EXISTS (SELECT FROM pg_stat_activity \
                 WHERE datname = current_database() AND application_name = $1 \
                 AND position('pg_logical_emit_message(' IN query) > 0 \
                 AND $2 = ANY(pg_blocking_pids(pid)))",
            )
            .bind(&name)
            .bind(owner)
            .fetch_one(&db.pool)
            .await
            .expect("observe the check");
            if found {
                return;
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    };
    let stopped = tokio::time::timeout(Duration::from_secs(10), async {
        tokio::select! {
            () = waiting => (),
            next = crawler.again(db) => panic!("expected an availability check, got {next:?}"),
        }
        assert_eq!(crawler.counted(), Counted::default());
        assert_eq!(read(version).await, prior);
        db.clear_fault(&name).await;
        if stop {
            Some(crawler.stop().await.0)
        } else {
            None
        }
    })
    .await;
    gate.rollback().await.expect("release the check");
    if let Some(exit) = stopped.expect("reach the check before its deadline") {
        db.no_transaction_of(&name).await;
        assert_eq!(crawler.counted(), Counted::default());
        assert_eq!(read(version).await, prior);
        let unsure = if unheard { 2 } else { 0 };
        assert_eq!(
            exit,
            DhtPersistTorrentWorkerExit::Shutdown {
                queued_dropped: 0,
                preplan_dropped: 2 - unsure,
                write_abandoned: unsure,
                scrape_abandoned: 0,
            }
        );
    } else {
        assert_eq!(crawler.go_on(db).await, Stop::Rests);
        assert_eq!(crawler.again(db).await, Stop::Commits);
        assert_eq!(read(version).await, prior);
        assert_eq!(crawler.end(db, Fate::Acknowledged).await, Stop::Ended);
        assert_eq!(
            crawler.counted(),
            Counted {
                saved: 2,
                ..Counted::default()
            }
        );
        crawler.kill(db).await;
        let current = read(version + 1).await;
        if unheard {
            assert_eq!(current, prior, "the waiting job covers both writes");
        }
    }
}

/// One torrent of five takes longer than a try may. PostgreSQL's own limit ends it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL"]
async fn a_torrent_that_takes_too_long_costs_no_other() {
    let database = Database::copy("slow").await;
    let batch = torrents("slow", 5);
    slow_down(&database, &batch[2]).await;
    let limits = PgSaveLimits {
        work: Duration::from_secs(1),
        ..PgSaveLimits::default()
    };
    let set = |writer: PgDhtTorrentBatchWriter| writer.with_limits(limits);
    let mut crawler = Crawler::start_with(&database, "one", 5, set).await;

    let mut stop = crawler.save(&database, &batch).await;
    while stop != Stop::Ended {
        stop = match stop {
            Stop::Rests => crawler.again(&database).await,
            Stop::Commits => crawler.end(&database, Fate::Acknowledged).await,
            other => panic!("{other:?}"),
        };
    }
    let expected = Counted {
        saved: 4,
        given_up: 1,
        halved: 2,
        ..Counted::default()
    };
    assert_eq!(crawler.counted(), expected);
    assert_eq!(saved(&database, &batch).await, 4);
    assert_eq!(saved(&database, &batch[2..3]).await, 0);
    // Each part that is saved has a job of its own: the first two torrents, and the last two.
    assert_eq!(database.jobs().await.len(), 2);

    crawler.kill(&database).await;
    database.drop().await;
}

/// A deadlock says that somebody else was there at the same time, and nothing about the torrent.
/// However often it happens, the torrent is not given up.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL"]
async fn deadlocks_cost_no_torrent() {
    const DEADLOCKS: usize = 4;
    let database = Database::copy("deadlocks").await;
    database.install_faults().await;
    let batch = torrents("deadlocks", 1);
    let mut crawler = Crawler::start(&database, "one", 1).await;
    database.set_fault(&crawler.name, STAGES[0], "40P01").await;
    assert_eq!(crawler.save(&database, &batch).await, Stop::Rests);
    for _ in 1..DEADLOCKS {
        assert_eq!(crawler.again(&database).await, Stop::Rests);
    }

    database.clear_fault(&crawler.name).await;
    assert_eq!(crawler.again(&database).await, Stop::Commits);
    assert_eq!(
        crawler.end(&database, Fate::Acknowledged).await,
        Stop::Ended
    );
    let expected = Counted {
        saved: 1,
        busy: DEADLOCKS,
        ..Counted::default()
    };
    assert_eq!(crawler.counted(), expected);
    assert_eq!(saved(&database, &batch).await, 1);

    crawler.kill(&database).await;
    database.drop().await;
}

/// The real writer gets one torrent with a version that doesn't exist. The crawler never makes such a one.
struct SpoilsOne {
    writer: PgDhtTorrentBatchWriter,
    info_hash: InfoHash,
}

#[async_trait]
impl DhtBatchWriter<DhtTorrentWrite> for SpoilsOne {
    async fn write_batch(&self, torrents: &[DhtTorrentWrite]) -> Result<Vec<InfoHash>, SaveError> {
        let mut torrents = torrents.to_vec();
        for torrent in &mut torrents {
            if torrent.info_hash == self.info_hash {
                torrent.meta_version = 0;
            }
        }
        self.writer.write_batch(&torrents).await
    }

    async fn can_save(&self) -> bool {
        self.writer.can_save().await
    }
}

/// The writer refuses a torrent itself, before it begins. That is as final as a refusal by PostgreSQL: the
/// torrent isn't tried for ever, and the others of its batch are saved.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL"]
async fn a_torrent_that_the_writer_refuses_costs_no_other() {
    let database = Database::copy("unwritable").await;
    let batch = torrents("unwritable", 5);
    let writer = SpoilsOne {
        writer: PgDhtTorrentBatchWriter::new(database.crawler_pool.clone()),
        info_hash: batch[2].info_hash,
    };
    let stats = save_directly_with(&database, &batch, Arc::new(writer)).await;
    let counted = (
        stats.projected_persisted,
        stats.writer_rejected_projected,
        stats.writer_busy,
    );
    assert_eq!(counted, (4, 1, 0), "{stats:?}");
    assert_eq!(saved(&database, &batch).await, 4);
    assert_eq!(saved(&database, &batch[2..3]).await, 0);
    database.drop().await;
}

/// A deferred constraint violation is a definite refusal.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL"]
async fn a_refused_commit_is_a_refusal() {
    let database = Database::copy("refused").await;
    database.refuse_commits().await;
    let batch = torrents("refused", 3);
    let stats = save_directly(&database, &batch).await;
    assert_eq!(stats.writer_rejected_projected, 3, "{stats:?}");
    assert_eq!(stats.writer_outcomes_unknown, 0, "{stats:?}");
    assert_eq!(saved(&database, &batch).await, 0);
    assert!(database.jobs().await.is_empty());
    database.drop().await;
}

/// Keep each writer reply and the SQLSTATE which produced it, before the worker retries.
struct Tries {
    writer: PgDhtTorrentBatchWriter,
    replies: std::sync::Mutex<Vec<(&'static str, Option<String>)>>,
}

#[async_trait]
impl DhtBatchWriter<DhtTorrentWrite> for Tries {
    async fn write_batch(&self, torrents: &[DhtTorrentWrite]) -> Result<Vec<InfoHash>, SaveError> {
        let reply = self.writer.write_batch(torrents).await;
        let answer = match &reply {
            Ok(left) if left.is_empty() => "saved",
            Err(SaveError::Rejected(_)) => "rejected",
            Err(SaveError::Failed(_)) => "failed",
            Err(SaveError::Unknown(_)) => "unknown",
            other => panic!("unexpected reply {other:?}"),
        };
        let code = reply.as_ref().err().and_then(|error| {
            std::iter::successors(std::error::Error::source(error), |e| e.source())
                .find_map(|e| e.downcast_ref::<bitmagnet_db::BoundedError>())
                .and_then(|e| match e {
                    bitmagnet_db::BoundedError::Database(e) => e.as_database_error()?.code(),
                    _ => None,
                })
                .map(|code| code.into_owned())
        });
        self.replies.lock().unwrap().push((answer, code));
        reply
    }

    async fn can_save(&self) -> bool {
        self.writer.can_save().await
    }
}

/// 40003 on an INSERT leaves the transaction uncommitted. On COMMIT the writer
/// cannot tell what was saved, even though this test's trigger always rolls back.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL"]
async fn an_unknown_statement_differs_from_an_unknown_commit() {
    in_copy("sqlstate", async |db| {
        db.install_faults().await;
        sqlx::raw_sql(
            "CREATE CONSTRAINT TRIGGER test_commit_fault \
             AFTER INSERT ON public.torrents_torrent_sources \
             DEFERRABLE INITIALLY DEFERRED \
             FOR EACH ROW EXECUTE FUNCTION public.test_fault('commit')",
        )
        .execute(&db.pool)
        .await
        .expect("defer the same fault until commit");
        let batch = torrents("uncertain", 1);
        for (stage, code, answer, tries, [saved, rejected, unknown]) in [
            (
                "torrents_torrent_sources",
                Some("40003"),
                "failed",
                3,
                [0, 1, 0],
            ),
            ("commit", Some("23514"), "rejected", 1, [0, 1, 0]),
            ("commit", Some("40003"), "unknown", 3, [0, 0, 1]),
            ("recovery", None, "saved", 1, [1, 0, 0]),
        ] {
            if let Some(code) = code {
                db.set_fault("%", stage, code).await;
            }
            let writer = Arc::new(Tries {
                writer: PgDhtTorrentBatchWriter::new(db.crawler_pool.clone()),
                replies: Default::default(),
            });
            let stats = save_directly_with(db, &batch, writer.clone()).await;
            db.clear_fault("%").await;
            let calls = (
                stats.writer_calls,
                stats.writer_successes,
                stats.writer_rejections,
                stats.writer_outcomes_unknown,
            );
            assert_eq!(
                calls,
                (1, saved, rejected, unknown),
                "terminal batches for {stage} {code:?}"
            );
            let items = (
                stats.projected_persisted,
                stats.writer_rejected_projected,
                stats.writer_outcome_unknown_projected,
                stats.scrape_sent,
            );
            assert_eq!(
                items,
                (saved, rejected, unknown, saved),
                "terminal items for {stage} {code:?}"
            );
            assert_eq!(
                *writer.replies.lock().unwrap(),
                vec![(answer, code.map(str::to_owned)); tries],
                "tries for {stage}"
            );
            let rows = db.torrents().await;
            let jobs = db.jobs().await;
            if saved == 0 {
                assert!(rows.is_empty() && jobs.is_empty());
            } else {
                let names = hashes(&batch);
                assert_eq!(rows.len(), 1);
                let row = &rows[&names[0]];
                assert_eq!((row.version, row.parts), (1, PARTS));
                let [job]: [Job; 1] = jobs.try_into().expect("one new job");
                assert_eq!(job.status, "pending");
                assert_eq!(job.fingerprint, worker::job(&names).fingerprint);
            }
        }
    })
    .await;
}

/// Each takes a while for one row, so in the order of the batches each would have
/// one that the other wants.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL"]
async fn crawlers_with_the_same_torrents_do_not_deadlock() {
    let database = Database::copy("deadlock").await;
    sqlx::raw_sql(
        "CREATE FUNCTION public.test_slow() RETURNS trigger LANGUAGE plpgsql AS $$ \
         BEGIN PERFORM pg_sleep(0.3); RETURN NULL; END $$; \
         CREATE TRIGGER test_slow AFTER INSERT ON public.torrents \
           FOR EACH ROW EXECUTE FUNCTION public.test_slow()",
    )
    .execute(&database.pool)
    .await
    .expect("slow down the inserts");
    let batch = torrents("same", 2);
    let opposite: Vec<_> = batch.iter().rev().cloned().collect();
    let mut one = Crawler::start(&database, "one", 2).await;
    let mut two = Crawler::start(&database, "two", 2).await;

    let stops = tokio::join!(one.save(&database, &batch), two.save(&database, &opposite));
    let (first, second) = match stops {
        (Stop::Commits, Stop::Waits) => (&mut one, &mut two),
        (Stop::Waits, Stop::Commits) => (&mut two, &mut one),
        other => panic!("{other:?}"),
    };
    commit(&database, first, &batch).await;
    assert_eq!(second.go_on(&database).await, Stop::Commits);
    commit(&database, second, &batch).await;

    one.kill(&database).await;
    two.kill(&database).await;
    database.drop().await;
}

/// A torrent was saved with its list before there was a count, and maybe before there
/// was `files_data`. Now the crawler finds it with more files than it saves. Whoever
/// has a list keeps it, and gets the count.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL"]
async fn a_list_that_is_saved_stays() {
    let database = Database::copy("lists").await;
    let batch: Vec<_> = (0..3)
        .map(|n| {
            let files = "d6:lengthi1024e4:pathl5:a.txtee".repeat(FILES as usize + 1);
            request(
                format!("d5:filesl{files}e4:name8:a list {n}12:piece lengthi16384e6:pieces0:e")
                    .as_bytes(),
            )
        })
        .collect();
    // The first has everything, the second only its rows, and the third has no list.
    let hashes = hashes(&batch);
    for (hash, (status, data)) in hashes.iter().zip([
        ("multi", Some(b"a list".as_slice())),
        ("multi", None),
        ("no_info", None),
    ]) {
        sqlx::query(
            "INSERT INTO torrents (info_hash, name, size, private, created_at, updated_at, files_status, files_data) \
             VALUES (decode($1, 'hex'), 'an older name', 4, false, now(), now(), $2::\"FilesStatus\", $3)",
        )
        .bind(hash)
        .bind(status)
        .bind(data)
        .execute(&database.pool)
        .await
        .expect("an older torrent");
    }
    let mut crawler = Crawler::start(&database, "one", batch.len()).await;
    assert_eq!(crawler.save(&database, &batch).await, Stop::Commits);
    let stop = crawler.end(&database, Fate::Acknowledged).await;
    assert_eq!(stop, Stop::Ended);
    assert_eq!(crawler.counted().saved, batch.len());

    let mut found = Vec::new();
    for hash in &hashes {
        let row: (String, String, Option<i32>, Option<Vec<u8>>) = sqlx::query_as(
            "SELECT name, files_status::text, files_count, files_data FROM torrents WHERE info_hash = decode($1, 'hex')",
        )
        .bind(hash)
        .fetch_one(&database.pool)
        .await
        .expect("the torrent");
        found.push(row);
    }
    let count = i32::try_from(FILES + 1).expect("few");
    let row = |n: usize, status: &str, data: Option<&[u8]>| {
        let data = data.map(<[u8]>::to_vec);
        (format!("a list {n}"), status.to_owned(), Some(count), data)
    };
    assert_eq!(
        found,
        [
            row(0, "multi", Some(b"a list")),
            row(1, "multi", None),
            row(2, "over_threshold", None),
        ]
    );
    crawler.kill(&database).await;
    database.drop().await;
}

/// The writer reports the same uncertainty for all eight sequences. Inspect
/// both durable effects separately before letting any consumer read the new job.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL"]
async fn three_unheard_attempts_leave_both_effects_or_neither() {
    let database = Database::copy("pair").await;
    for old in [false, true] {
        for mask in 0_u8..8 {
            database.empty().await;
            let batch = torrents("the same input", 1);
            let names = hashes(&batch);
            let running = if old {
                assert!(worker::request(&database, &names).await);
                let id = database.jobs().await[0].id.clone();
                let running = worker::claim(&database, &id).await.expect("the first read");
                assert!(running.read.is_empty());
                Some(running)
            } else {
                None
            };
            let mut first = Crawler::start(&database, "first", 1).await;
            assert_eq!(first.save(&database, &batch).await, Stop::Commits);
            let mut version = 0;
            let mut waiting = None;
            for step in 0..3 {
                let fate = if mask & (1 << step) == 0 {
                    Fate::RolledBack
                } else {
                    version += 1;
                    Fate::ReplyLost
                };
                let stop = first.end(&database, fate).await;
                assert_eq!(stop, if step == 2 { Stop::Ended } else { Stop::Rests });
                let job =
                    waiting_for_version(&database, &names, running.as_ref(), version, mask, step)
                        .await;
                if waiting.is_some() {
                    assert_eq!(waiting, job, "an unanswered retry keeps the waiting job");
                }
                waiting = job;
                if step != 2 {
                    assert_eq!(first.again(&database).await, Stop::Commits);
                }
            }
            assert_eq!(
                first.counted(),
                Counted {
                    unknown: 1,
                    ..Counted::default()
                }
            );
            first.kill(&database).await;
            if let Some(prior) = running {
                prior.end(JobVerdict::Complete).await;
            }
            assert!(database.locked_jobs().await.is_empty());

            // Closed fixture with a retained request. No other writers, no earlier
            // torrent and no outstanding transaction. A general restart cannot use
            // the absence of these rows to attribute a previous write.
            let none = database.torrents().await.is_empty();
            if none {
                assert!(database.jobs().await.iter().all(|job| !job.is_active()));
                let mut next = Crawler::start(&database, "next", 1).await;
                assert_eq!(next.save(&database, &batch).await, Stop::Commits);
                commit(&database, &mut next, &batch).await;
                next.kill(&database).await;
                version += 1;
            }
            assert_eq!(none, mask == 0);
            let rows = database.torrents().await;
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[&names[0]].parts, PARTS);
            assert_eq!(rows[&names[0]].version, version);
            let jobs = database.jobs().await;
            let active: Vec<_> = jobs.iter().filter(|job| job.is_active()).collect();
            let [job] = active[..] else {
                panic!("expected one waiting job")
            };
            assert_eq!(job.queue, "process_torrent");
            assert_eq!(job.row["payload"], serde_json::json!({"InfoHashes": names}));
            if let Some(id) = waiting {
                assert_eq!(id, job.id, "same obligation after the restart");
            } else {
                assert_eq!(job.fingerprint, worker::job(&names).fingerprint);
            }
            let copy = worker::claim(&database, &job.id)
                .await
                .expect("the current job");
            assert_eq!(copy.read.len(), 1);
            let read = copy.read[&names[0]];
            assert_eq!(read, version, "reader saw the final write");
            copy.end(JobVerdict::Complete).await;
            let done = database.jobs().await;
            assert_eq!(done.len(), 1 + usize::from(old));
            assert!(done.iter().map(|j| &j.id).eq(jobs.iter().map(|j| &j.id)));
            assert!(
                done.iter().all(|job| job.status == "processed"),
                "each claimed copy completed"
            );
            let left = done.iter().filter(|job| job.is_active()).count();
            assert!(database.locked_jobs().await.is_empty());
            println!("END {old} {mask} {none} {read} {left}");
        }
    }
    database.drop().await;
}

/// A locked row can still appear pending. Exclude only the old reader's
/// independently observed lock, and require the exact copy and payload.
async fn waiting_for_version(
    database: &Database,
    names: &[String],
    running: Option<&worker::Running>,
    version: u64,
    mask: u8,
    step: u8,
) -> Option<String> {
    let old = running.is_some();
    let rows = database.torrents().await;
    let jobs = database.jobs().await;
    let locked = database.locked_jobs().await;
    let original = worker::job(names);
    if let Some(prior) = running {
        assert_eq!(
            locked.as_slice(),
            std::slice::from_ref(&prior.id),
            "only the old reader holds a job"
        );
        let prior = jobs.iter().find(|job| job.id == prior.id).expect("old job");
        assert!(prior.is_active());
        assert_eq!(prior.fingerprint, original.fingerprint);
        assert_eq!(
            prior.row["payload"],
            serde_json::json!({"InfoHashes": names})
        );
    } else {
        assert!(locked.is_empty());
    }
    let active: Vec<_> = jobs
        .iter()
        .filter(|j| j.is_active() && !locked.contains(&j.id))
        .collect();
    let present = usize::from(version > 0);
    assert_eq!(rows.len(), present, "only the requested torrent");
    assert_eq!(
        jobs.len(),
        present + usize::from(old),
        "one job for the current version"
    );
    assert_eq!(
        active.len(),
        present,
        "a waiting job only for a committed torrent"
    );
    if version != 0 {
        let row = &rows[&names[0]];
        assert_eq!(row.parts, PARTS);
        assert_eq!(row.version, version, "every committed attempt");
        let job = active[0];
        assert_eq!(job.queue, "process_torrent");
        assert_eq!(job.row["payload"], serde_json::json!({"InfoHashes": names}));
        let expected = if old {
            bitmagnet_queue::fingerprint(&original.queue, &format!("{}#2", original.payload))
        } else {
            original.fingerprint
        };
        assert_eq!(job.fingerprint, expected);
    }
    println!(
        "STEP {old} {mask} {step} {} {} {} {}",
        rows.len(),
        rows.get(&names[0]).map_or(0, |row| row.version),
        jobs.len(),
        active.len()
    );
    active.first().map(|job| job.id.clone())
}

/// The first commit leaves a job. Its reader may start before the crawler
/// tries again. If we kill the crawler, the test supplies the same batch anew.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL"]
async fn a_job_that_read_the_first_save_does_not_cover_its_retry() {
    in_copy("between", async |db| {
        for running in [false, true] {
            for second in [Fate::RolledBack, Fate::ReplyLost] {
                for restart in [false, true] {
                    db.empty().await;
                    read_between(db, running, second, restart).await;
                }
            }
        }
    })
    .await;
}

async fn read_between(db: &Database, running: bool, second: Fate, restart: bool) {
    let batch = torrents("retained", 1);
    let names = hashes(&batch);
    let key = &names[0];
    let version = async |n| {
        let rows = db.torrents().await;
        assert_eq!(rows.len(), 1);
        assert_eq!(
            (rows[key].version, rows[key].parts),
            (n, PARTS),
            "the supplied torrent has the witnessed version"
        );
    };
    let mut writer = Crawler::start(db, "first", 1).await;
    assert_eq!(writer.save(db, &batch).await, Stop::Commits);
    assert_eq!(writer.end(db, Fate::ReplyLost).await, Stop::Rests);
    version(1).await;
    let [first]: [Job; 1] = db.jobs().await.try_into().expect("one new job");
    assert_eq!(first.fingerprint, worker::job(&names).fingerprint);
    let old = if running {
        let reader = worker::claim(db, &first.id).await.expect("first reader");
        assert_eq!(reader.read, worker::Read::from([(key.clone(), 1)]));
        Some(reader)
    } else {
        None
    };

    // Either the reader or the second write holds the original job.
    let [before]: [Job; 1] = db.jobs().await.try_into().expect("only the first job");
    assert_eq!(writer.again(db).await, Stop::Commits);
    assert_eq!(
        db.locked_jobs().await.as_slice(),
        std::slice::from_ref(&first.id)
    );
    assert_eq!(writer.end(db, second).await, Stop::Rests);
    assert_eq!(writer.counted().ended(), 0);
    let committed = second == Fate::ReplyLost;
    let now = 1 + u64::from(committed);
    version(now).await;
    let middle = db.jobs().await;
    assert_eq!(middle.len(), 1 + usize::from(running && committed));
    assert!(middle.contains(&before));

    if restart {
        writer.kill(db).await;
        writer = Crawler::start(db, "next", 1).await;
        assert_eq!(writer.save(db, &batch).await, Stop::Commits);
    } else {
        assert_eq!(writer.again(db).await, Stop::Commits);
    }
    let locked = db.locked_jobs().await;
    assert!(
        middle.iter().all(|job| locked.contains(&job.id)),
        "a waiting job can start too soon"
    );
    commit(db, &mut writer, &batch).await;
    writer.kill(db).await;
    version(now + 1).await;

    let jobs = db.jobs().await;
    assert_eq!(jobs.len(), 1 + usize::from(running));
    assert!(
        middle.iter().all(|job| jobs.contains(job)),
        "a waiting job was replaced"
    );
    for job in &jobs {
        assert_eq!(job.queue, "process_torrent");
        assert_eq!(job.status, "pending");
        assert_eq!(job.row["payload"], serde_json::json!({"InfoHashes":names}));
    }
    let waiting = jobs
        .iter()
        .find(|job| !running || job.id != first.id)
        .expect("a waiting job");
    if let Some(reader) = old {
        reader.end(JobVerdict::Complete).await;
    }
    let reader = worker::claim(db, &waiting.id).await.expect("last reader");
    assert_eq!(
        reader.read,
        worker::Read::from([(key.clone(), now + 1)]),
        "the last reader saw the last write"
    );
    reader.end(JobVerdict::Complete).await;
    let done = db.jobs().await;
    assert_eq!(done.len(), jobs.len());
    for job in &jobs {
        assert!(
            done.iter()
                .any(|j| j.id == job.id && j.status == "processed"),
            "every job ended processed"
        );
    }
    assert!(db.locked_jobs().await.is_empty());
}
