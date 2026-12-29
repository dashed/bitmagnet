//! Two sightings, all six real stages and the two PostgreSQL writers.
//! The stage clock still controls when a write may begin. A cut
//! withholds the request before SQL, never in the middle of COMMIT.

use super::*;
use crate::persist_torrent::DhtTorrentPlanner;
use crate::{DhtPersistTorrentRequest, PgDhtTorrentBatchWriter};
use bitmagnet_queue::JobVerdict;

#[path = "../../../bitmagnet-queue/tests/consume/mod.rs"]
mod consume;
#[allow(
    dead_code,
    reason = "use the ordinary save fixture without statement faults"
)]
#[path = "database.rs"]
mod database;
#[allow(dead_code, reason = "only claim and finish existing jobs")]
#[path = "worker.rs"]
mod worker;

#[allow(dead_code, reason = "only hold commits")]
#[path = "../../../bitmagnet-processor/tests/worker_pg/commit_proxy.rs"]
mod commit_proxy;
#[allow(
    dead_code,
    reason = "use the ordinary crawler connection through the proxy"
)]
#[path = "crawler.rs"]
mod crawler;
#[allow(
    dead_code,
    reason = "the other proxy is used only by the standalone writer"
)]
#[path = "../../../bitmagnet-db/tests/support/mod.rs"]
mod proxy;
#[path = "replies.rs"]
mod replies;

use database::{hex, Job};

type SourceRow = (String, String, i64, String, Option<i32>, Option<i32>, i32);

async fn seed(db: &database::Database) {
    let known = DhtPersistTorrentRequest {
        info_hash: hash(5),
        source_node_addr: address(1005),
        meta_info: Arc::new(info(5).into()),
    };
    let plan = DhtTorrentPlanner::default().plan(&[known], &BTreeMap::new());
    let writer = PgDhtTorrentBatchWriter::new(db.crawler_pool.clone());
    assert_eq!(plan.torrents.len(), 1);
    assert!(writer
        .write_batch(&plan.torrents)
        .await
        .expect("seed the older row")
        .is_empty());
}

async fn source_rows(db: &database::Database) -> Vec<SourceRow> {
    sqlx::query_as(
        "SELECT encode(t.info_hash, 'hex'), t.name, t.size, s.source::text, \
                       s.seeders, s.leechers, s.seen_count FROM torrents t \
                       JOIN torrents_torrent_sources s USING (info_hash)",
    )
    .fetch_all(&db.pool)
    .await
    .expect("read the rows")
}

// Read every row over another connection, including the two different
// outcomes of a refresh with zero peers and no refresh at all.
async fn effects(
    db: &database::Database,
    fresh: Option<usize>,
    replies: usize,
    later: bool,
) -> Result<Vec<Job>, Refusal> {
    let data = db.torrents().await;
    let rows = source_rows(db).await;
    let jobs = db.jobs().await;
    let keys: Vec<_> = fresh.into_iter().chain([5]).collect();
    if data.len() != keys.len() || jobs.len() != keys.len() || rows.len() != keys.len() {
        return Err(Refusal::new(
            "one row and job per saved key",
            format!("{data:?}, {rows:?}, {jobs:?}"),
        ));
    }
    for item in keys {
        let key = hex(hash(item));
        let wanted = database::Torrent {
            version: 1,
            parts: [0, 0, 1, 0],
        };
        if data.get(&key) != Some(&wanted) {
            return Err(Refusal::new(
                "a complete single-file torrent saved once",
                format!("{data:?}"),
            ));
        }
        let Some((_, name, size, source, seeders, peers, seen)) =
            rows.iter().find(|row| row.0 == key)
        else {
            return Err(Refusal::new(
                "one source for each saved hash",
                format!("{rows:?}"),
            ));
        };
        if *name != format!("synthetic {item}") || *size != 4096 || source != "dht" {
            return Err(Refusal::new(
                "the source belongs to its torrent",
                format!("{rows:?}"),
            ));
        }
        let writes = if item == 5 {
            i32::from(replies == 2) + i32::from(later)
        } else {
            i32::from(replies > 0)
        };
        if *seen != 1 + writes {
            return Err(Refusal::new(
                "each answered refresh counted exactly once",
                format!("{rows:?}"),
            ));
        }
        let n = i32::try_from(item).expect("a small index");
        let (s, p) = if item == 5 { (0, 0) } else { (n + 1, n + 9) };
        if (*seeders, *peers) != ((writes > 0).then_some(s), (writes > 0).then_some(p)) {
            return Err(Refusal::new(
                "the first supplier's peer counts reached disk",
                format!("{rows:?}"),
            ));
        }
    }
    Ok(jobs)
}

async fn settle(
    owner: &database::Database,
    db: &database::Database,
    pending: &Job,
    item: usize,
    version: u64,
) -> Result<Job, Refusal> {
    let id = hex(hash(item));
    let expected = worker::job(std::slice::from_ref(&id));
    if pending.queue != "process_torrent"
        || pending.status != "pending"
        || pending.fingerprint != expected.fingerprint
        || pending.row["payload"] != json!({"InfoHashes":[id]})
    {
        return Err(Refusal::new(
            "pending job names only the saved key",
            format!("{pending:?}"),
        ));
    }
    let running = worker::claim(owner, &pending.id)
        .await
        .expect("a new job is due");
    let locked = db.locked_jobs().await;
    let check = running.id == pending.id
        && locked == [pending.id.clone()]
        && running.read == BTreeMap::from([(id, version)]);
    running.end(JobVerdict::Complete).await;
    if !check || !db.locked_jobs().await.is_empty() {
        return Err(Refusal::new(
            "the job read the committed version and released its row",
            format!("{locked:?}"),
        ));
    }
    let finished = db
        .jobs()
        .await
        .into_iter()
        .find(|job| job.id == pending.id)
        .expect("the same job");
    if finished.status != "processed"
        || finished.queue != pending.queue
        || finished.fingerprint != pending.fingerprint
        || finished.row["payload"] != pending.row["payload"]
    {
        return Err(Refusal::new(
            "the identified job actually finished",
            format!("{finished:?}"),
        ));
    }
    Ok(finished)
}

fn revisit(pg: Writes) -> Result<Run, Refusal> {
    let mut setup = Run::setup(false, None);
    setup.pg = Some(pg);
    let mut run = Run::from_ready(Crawler::start(setup));
    *run.crawler.database.source_events.lock().unwrap() = Some(Vec::new());
    offer(&mut run, 5, false, Some(&DhtTriedInfoHashes::new(None)))?;
    run.answer(
        Question {
            stage: "Scrape",
            item: 5,
        },
        How::Well,
    )?;
    run.make(Move::Stop(0), &BTreeSet::new())?;
    run.answer(
        Question {
            stage: "SaveSource",
            item: 5,
        },
        How::Well,
    )?;
    run.finish()?;
    let events = run
        .crawler
        .database
        .source_events
        .lock()
        .unwrap()
        .take()
        .unwrap();
    sources(&events, &run.crawler)?;
    Ok(run)
}

fn one(
    rt: &Runtime,
    owner: &database::Database,
    db: &database::Database,
    plan: Plan,
    sample: bool,
) -> Result<(), Refusal> {
    let (fresh, _, _, _, replies) = plan;
    rt.block_on(owner.empty());
    rt.block_on(seed(owner));
    let seeded = rt.block_on(effects(db, None, 0, false))?;
    let known = rt.block_on(settle(owner, db, &seeded[0], 5, 1))?;
    let pg = (rt.handle().clone(), owner.crawler_pool.clone());
    let play = |db| {
        episode(
            plan,
            sample.then(|| DhtTriedInfoHashes::new(None)).as_ref(),
            db,
        )
    };
    let prior = play(None)?;
    let actual = play(Some(pg.clone()))?;
    if prior.lines != actual.lines {
        return Err(Refusal::new(
            "the write changed a settled handoff",
            format!("{plan:?}"),
        ));
    }
    let end = actual.crawler.snapshot();
    if end.persist_torrent.projected_persisted != 1
        || end.persist_source.sources_persisted != replies as u64
    {
        return Err(Refusal::new(
            "the two workers count their answers",
            format!("{plan:?}"),
        ));
    }
    let current = rt.block_on(effects(db, Some(fresh), replies, false))?;
    let Some(pending) = current
        .iter()
        .find(|job| job.id != known.id)
        .filter(|_| current.contains(&known))
    else {
        return Err(Refusal::new(
            "one new job after the earlier completion",
            format!("{current:?}"),
        ));
    };
    let next = rt.block_on(settle(owner, db, pending, fresh, 1))?;
    let both = [known, next];
    let preserved = |rows: &[Job]| both.iter().all(|job| rows.contains(job));
    if !preserved(&rt.block_on(effects(db, Some(fresh), replies, false))?) {
        return Err(Refusal::new(
            "settling the new job preserves both rows",
            format!("{plan:?}"),
        ));
    }
    let later = revisit(pg)?;
    if later.crawler.snapshot().persist_source.sources_persisted != 1
        || !preserved(&rt.block_on(effects(db, Some(fresh), replies, true))?)
    {
        return Err(Refusal::new(
            "a later refresh keeps both completed jobs",
            format!("{plan:?}"),
        ));
    }
    Ok(())
}

impl Crawler {
    pub(in crate::pipeline_supervisor::crawler_stages_drive) fn check_saved_sightings() {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let owner = rt.block_on(database::Database::copy("sightings"));
        let db = rt.block_on(owner.reconnected());
        let plans = (
            gens::int(0..=4usize),
            gens::bool(),
            gens::int(0..=2usize),
            gens::int(0..=2usize),
            gens::int(0..=2usize),
        );
        let report =
            bitmagnet_campaign::run(&campaign("crawler_sighting_writes", 32), plans, |plan| {
                for sample in [true, false] {
                    one(&rt, &owner, &db, plan, sample)?;
                }
                let mut seen = Seen::nothing();
                for (i, label) in ["both held", "one answered", "both answered"]
                    .into_iter()
                    .enumerate()
                {
                    seen.mark(i == plan.4, label);
                }
                Ok(seen)
            });
        rt.block_on(db.pool.close());
        rt.block_on(db.crawler_pool.close());
        rt.block_on(owner.drop());
        assert_agreed(&report, &["both held", "one answered", "both answered"]);
        assert_eq!((report.tests, report.iterations), (32, 32));
        assert!(!report.stopped_by_budget && report.discarded == 0);
    }
}
