//! Two torrents, one earlier job, and both writers saving the same pair.
//! Beside a claim each writer goes first once. Check its commit before the other
//! can supply a missing job. In `waiting` the first claim comes after both saves.

use std::future::pending;
use std::time::Duration;

use bitmagnet_dht_crawler::DhtPersistTorrentRequest;
use bitmagnet_importer::{import, Settings, Verdict};
use bitmagnet_queue::JobVerdict;
use futures::stream;
use serde_json::{json, Value};
use sqlx::postgres::{PgPoolOptions, PgSslMode};
use sqlx::PgPool;
use tokio::time::sleep;

use super::commit_proxy::{CommitProxy, Fate};
use super::crawler::{hashes, server, torrent, Crawler, Stop};
use super::database::{in_copy, Database, Job};
use super::worker;
use trace::{Observation, Trace};

mod trace;
mod waiting;

struct Pair {
    batch: [DhtPersistTorrentRequest; 2],
    hashes: Vec<String>,
    names: [&'static str; 2],
}

impl Pair {
    fn new() -> Self {
        // Job identity includes hash order. The importer asks in ascending order.
        let mut batch = [torrent("left"), torrent("right")];
        let mut names = ["Synthetic Story left", "Synthetic Story right"];
        if batch[0].info_hash.as_bytes() > batch[1].info_hash.as_bytes() {
            batch.swap(0, 1);
            names.swap(0, 1);
        }
        let hashes = hashes(&batch);
        assert!(hashes[0] < hashes[1]);
        Self {
            batch,
            hashes,
            names,
        }
    }

    async fn upload(&self, pool: &PgPool, title: &str) {
        let lines = self.hashes.iter().map(|hash| {
            let item = json!({
                "infoHash": hash, "name": "from file", "size": 1, "source": "file",
                "contentType": "movie", "title": format!("{title} {hash}")
            });
            Ok(format!("{item}\n").into_bytes())
        });
        let settings = Settings::new("upload".to_owned());
        let verdict = import(
            stream::iter(lines),
            pending(),
            pending(),
            settings,
            pool,
            |line| {
                panic!("unexpected import report: {line}");
            },
        )
        .await;
        assert_eq!(
            verdict,
            Verdict {
                saved: 2,
                refused: 0,
                unknown: 0,
                goes_on_from: None
            }
        );
    }

    /// Read hints for the hashes the handler just read, while the claim is still held.
    async fn claim(&self, db: &Database, id: &str, version: u64, title: &str) -> worker::Running {
        let running = worker::claim(db, id).await.expect("claim this job");
        let expected: worker::Read = self
            .hashes
            .iter()
            .map(|hash| (hash.clone(), version))
            .collect();
        assert_eq!(running.read, expected);
        let hints: Vec<String> = sqlx::query_scalar(
            "SELECT title FROM torrent_hints WHERE encode(info_hash, 'hex') = ANY($1) ORDER BY info_hash",
        )
        .bind(running.read.keys().cloned().collect::<Vec<_>>())
        .fetch_all(&db.pool)
        .await
        .unwrap();
        let wanted: Vec<_> = self
            .hashes
            .iter()
            .map(|hash| format!("{title} {hash}"))
            .collect();
        assert_eq!(hints, wanted);
        running
    }

    /// Read committed state on a new connection while both writers are at known stops.
    async fn observe(&self, db: &Database, version: u64, title: &str) -> Observation {
        let db = db.reconnected().await;
        let rows: Vec<Value> = sqlx::query_scalar(
            "SELECT jsonb_build_array(encode(t.info_hash, 'hex'), t.name, t.size, t.files_status, \
               (SELECT count(*) FROM test_writes w WHERE w.info_hash = t.info_hash), \
               (SELECT jsonb_agg(jsonb_build_array(f.path, f.size) ORDER BY f.index) \
                FROM torrent_files f WHERE f.info_hash = t.info_hash), \
               (SELECT jsonb_build_array(s.file_count, s.total_size) FROM torrent_file_summary s \
                WHERE s.info_hash = t.info_hash), \
               (SELECT jsonb_build_array(p.piece_length, octet_length(p.pieces)) \
                FROM torrent_pieces p WHERE p.info_hash = t.info_hash), \
               (SELECT jsonb_agg(jsonb_build_array(l.source, l.import_id) ORDER BY l.source) \
                FROM torrents_torrent_sources l WHERE l.info_hash = t.info_hash), \
               h.content_type, h.title) \
             FROM torrents t FULL JOIN torrent_hints h USING (info_hash) ORDER BY t.info_hash",
        )
        .fetch_all(&db.pool)
        .await
        .unwrap();
        let wanted: Vec<_> = self
            .hashes
            .iter()
            .zip(self.names)
            .map(|(hash, name)| {
                json!([
                    hash,
                    name,
                    4608,
                    "multi",
                    version,
                    [["story.mkv", 4096], ["story.srt", 512]],
                    [2, 4608],
                    [16384, 20],
                    [["dht", null], ["file", "upload"]],
                    "movie",
                    format!("{title} {hash}")
                ])
            })
            .collect();
        assert_eq!(rows, wanted);
        let jobs = db.jobs().await;
        for job in &jobs {
            assert_eq!(job.queue, "process_torrent");
            assert_eq!(job.row["payload"], json!({ "InfoHashes": self.hashes }));
        }
        Observation::read(&db, &rows, jobs).await
    }

    async fn original(&self, db: &Database, old: &Job) -> Value {
        let Observation {
            jobs,
            locked,
            state,
        } = self.observe(db, 1, "old").await;
        assert_eq!(jobs.len(), 1, "only the original job");
        assert_eq!(jobs[0].id, old.id);
        assert_eq!(jobs[0].status, "pending");
        assert_eq!(jobs[0].row["priority"], 0);
        assert_eq!(locked, std::slice::from_ref(&old.id));
        state
    }

    /// The second writer has reached COMMIT. It must have locked the waiting copy.
    async fn beside(
        &self,
        db: &Database,
        old: &Job,
        version: u64,
        title: &str,
        priority: i32,
    ) -> (Job, Value) {
        let Observation {
            mut jobs,
            locked,
            state,
        } = self.observe(db, version, title).await;
        assert_eq!(jobs.len(), 2, "one more job beside the claim");
        let next = jobs.pop().unwrap();
        assert_eq!(jobs[0].id, old.id);
        assert_ne!(next.id, old.id);
        assert_ne!(next.fingerprint, old.fingerprint);
        assert_eq!(next.status, "pending");
        assert_eq!(next.row["priority"], priority);
        assert_eq!(locked, [old.id.clone(), next.id.clone()]);
        (next, state)
    }
}

async fn wait_for(db: &Database, waiter: &str, holder: &str) {
    let blocked = "SELECT EXISTS (SELECT FROM pg_stat_activity w \
        JOIN pg_stat_activity h ON h.pid = ANY(pg_blocking_pids(w.pid)) \
        WHERE w.datname = current_database() AND h.datname = current_database() \
        AND w.application_name = $1 AND h.application_name = $2)";
    while !sqlx::query_scalar::<_, bool>(blocked)
        .bind(waiter)
        .bind(holder)
        .fetch_one(&db.pool)
        .await
        .unwrap()
    {
        sleep(Duration::from_millis(5)).await;
    }
}

async fn commit(db: &Database, crawler: &mut Crawler) {
    assert_eq!(crawler.end(db, Fate::Acknowledged).await, Stop::Ended);
    assert_eq!(crawler.counted().saved, 2);
}

#[derive(Clone, Copy)]
enum First {
    Crawler,
    Import,
}

async fn seed_pair(db: &Database, pair: &Pair) -> Job {
    let mut seed = Crawler::start(db, "seed", 2).await;
    assert_eq!(seed.save(db, &pair.batch).await, Stop::Commits);
    commit(db, &mut seed).await;
    seed.kill(db).await;
    let [waiting]: [Job; 1] = db.jobs().await.try_into().unwrap();
    pair.upload(&db.pool, "old").await;
    let [same]: [Job; 1] = pair.observe(db, 1, "old").await.jobs.try_into().unwrap();
    assert_eq!(waiting, same, "the waiting job covers the first import");
    waiting
}

fn through(db: &Database, proxy: &CommitProxy, name: &str) -> PgPool {
    let options = db
        .options
        .clone()
        .host(&proxy.address.ip().to_string())
        .port(proxy.address.port())
        .ssl_mode(PgSslMode::Disable)
        .application_name(name);
    PgPoolOptions::new().connect_lazy_with(options)
}

async fn save(db: &Database, first: First) -> Trace {
    let pair = Pair::new();
    let waiting = seed_pair(db, &pair).await;
    let running = pair.claim(db, &waiting.id, 1, "old").await;
    // The test worker made its job due before claiming it.
    let [old]: [Job; 1] = db.jobs().await.try_into().unwrap();
    assert_eq!(waiting.id, old.id);
    // The very same input asks for nothing, even with no waiting job.
    pair.upload(&db.pool, "old").await;
    let mut trace = Trace::start(pair.original(db, &old).await);

    let mut crawler = Crawler::start(db, "again", 2).await;
    let mut proxy = CommitProxy::before(server(db).await).await;
    let name = "import";
    let pool = through(db, &proxy, name);
    if matches!(first, First::Crawler) {
        assert_eq!(crawler.save(db, &pair.batch).await, Stop::Commits);
    }
    let schedule = async {
        match first {
            First::Crawler => {
                wait_for(db, name, &crawler.name).await;
                trace.saw("WaitForCrawler", pair.original(db, &old).await);
                commit(db, &mut crawler).await;
                let held = proxy.held().await;
                let (copy, state) = pair.beside(db, &old, 2, "old", 0).await;
                trace.saw("FirstCommit", state);
                held.end(Fate::Acknowledged).await;
                copy
            }
            First::Import => {
                let held = proxy.held().await;
                let other = crawler.name.clone();
                let release = async {
                    wait_for(db, &other, name).await;
                    trace.saw("WaitForImport", pair.original(db, &old).await);
                    held.end(Fate::Acknowledged).await;
                };
                let (stop, ()) = tokio::join!(crawler.save(db, &pair.batch), release);
                assert_eq!(stop, Stop::Commits);
                let (copy, state) = pair.beside(db, &old, 1, "new", 20).await;
                trace.saw("FirstCommit", state);
                commit(db, &mut crawler).await;
                copy
            }
        }
    };
    let ((), copy) = tokio::join!(pair.upload(&pool, "new"), schedule);
    pool.close().await;
    crawler.kill(db).await;

    let Observation {
        jobs,
        locked,
        state,
    } = pair.observe(db, 2, "new").await;
    assert_eq!(jobs, [old.clone(), copy.clone()]);
    assert_eq!(locked, std::slice::from_ref(&old.id));
    trace.saw("SecondCommit", state);
    running.end(JobVerdict::Complete).await;
    let next = pair.claim(db, &copy.id, 2, "new").await;
    let mut claimed = pair.observe(db, 2, "new").await;
    claimed.state["readVersion"] = json!(next
        .read
        .values()
        .next()
        .expect("the worker read both versions"));
    trace.saw("ReadCopy", claimed.state);
    next.end(JobVerdict::Complete).await;
    let Observation { jobs, state, .. } = pair.observe(db, 2, "new").await;
    assert_eq!(jobs.len(), 2);
    assert_eq!(jobs[0].id, old.id);
    assert_eq!(jobs[1].id, copy.id);
    assert!(jobs.iter().all(|job| job.status == "processed"));
    trace.saw("Finish", state);
    trace
}

async fn check(name: &str, first: First) {
    in_copy(name, async |db| save(db, first).await)
        .await
        .check();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL and everystate"]
async fn the_crawler_saves_first_beside_a_claim() {
    check("crawler_first", First::Crawler).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL and everystate"]
async fn the_import_saves_first_beside_a_claim() {
    check("import_first", First::Import).await;
}

/// A worker has read the import's copy before the crawler writes. Only
/// a third job can read the pair as both writers have left it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL"]
async fn a_job_that_read_the_import_cannot_cover_the_crawler() {
    in_copy("read_import", async |db| {
        let pair = Pair::new();
        let seed = seed_pair(db, &pair).await;
        let first = pair.claim(db, &seed.id, 1, "old").await;
        let mut crawler = Crawler::start(db, "after_import", 2).await;
        crawler.take_before_first_write(db, &pair.batch).await;

        pair.upload(&db.pool, "new").await;
        let imported = pair.observe(db, 1, "new").await;
        let [old, copy]: [Job; 2] = imported.jobs.try_into().expect("the import adds a copy");
        assert_eq!(old.id, first.id);
        assert_eq!(imported.locked, std::slice::from_ref(&first.id));
        assert_eq!(copy.status, "pending");
        assert_eq!(copy.row["priority"], 20);
        let second = pair.claim(db, &copy.id, 1, "new").await;

        assert_eq!(crawler.again(db).await, Stop::Commits);
        let before = pair.observe(db, 1, "new").await;
        assert_eq!(before.jobs.len(), 2, "the crawler has not committed");
        assert_eq!(before.jobs[0], old);
        assert_eq!(before.jobs[1].id, copy.id);
        assert_eq!(before.locked, [first.id.clone(), second.id.clone()]);
        commit(db, &mut crawler).await;
        crawler.kill(db).await;

        let after = pair.observe(db, 2, "new").await;
        assert_eq!(after.jobs.len(), 3, "neither reader saw the crawler's save");
        assert_eq!(after.jobs[..2], before.jobs);
        assert_eq!(after.locked, before.locked);
        let next = &after.jobs[2];
        assert_eq!(next.status, "pending");
        assert_eq!(next.row["priority"], 0);

        first.end(JobVerdict::Complete).await;
        second.end(JobVerdict::Complete).await;
        let third = pair.claim(db, &next.id, 2, "new").await;
        third.end(JobVerdict::Complete).await;

        let done = pair.observe(db, 2, "new").await;
        assert_eq!(done.jobs.len(), 3);
        for (job, prior) in done.jobs.iter().zip(after.jobs) {
            assert_eq!(job.id, prior.id);
            assert_eq!(job.status, "processed");
        }
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL"]
async fn a_waiting_job_covers_both_writers_through_a_restart() {
    in_copy("waiting_again", waiting::exercise).await;
}
