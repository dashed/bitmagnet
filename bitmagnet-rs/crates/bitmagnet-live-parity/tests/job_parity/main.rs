//! Whole `process_torrent` jobs: Go and the Rust worker commit the same rows.
//!
//! Ephyra generates the titles that exist, the torrents with their hints and
//! earlier rows, and a job. Go's real handler runs it on one database, and the
//! real worker on another with the same rows. Both ask one TMDB, which
//! [`tmdb`] serves. Then every table that a job can touch, the job's error, and
//! what each side asked TMDB must be the same.
//!
//! Go cannot say what the worker must do with a job that it leaves alone,
//! or splits. [`settlement`] works that out from the request and the
//! worker's contract. It also records what the worker commits, and has Spock
//! check that very run against `docs/dev/rust-rewrite/spec/sole_settlement.spock`.
//! [`staging`] adds what chance rarely makes, and [`controls`] has one job for
//! each ending, and workers that are wrong on purpose.
//!
//! One difference is intended, and [`Sides::undo_go_skips_lone_deletes`] is its
//! only exception: Go ignores the deletions of a job that classifies no torrent.
//!
//! [`handoff`]'s driver instead runs the two workers on one queue. It
//! builds them from this checkout with Go, Cargo and jq. Replay of the
//! recorded handoff also needs Everystate 0.4.6.
//!
//! [`changed_batch`] uses the Go queue server tests to compare committed
//! edits with a generated request after an intervening write or refusal.
//!
//! Needs the Go oracle and a PostgreSQL server, where Go creates the databases:
//!
//! ```sh
//! go test -tags integration -c -o /tmp/joboracle ./internal/processor/processortest
//! go test -tags integration -c -o /tmp/queueoracle ./internal/queue/server
//! BITMAGNET_QUEUE_SERVER_TEST=/tmp/queueoracle \
//! BITMAGNET_JOB_ORACLE=/tmp/joboracle POSTGRES_DSN=postgres://... \
//!   cargo test -p bitmagnet-live-parity --test job_parity -- --ignored
//! ```

mod changed_batch;
mod classified_filter;
mod controls;
mod handoff;
#[path = "../../../bitmagnet-queue/tests/reprocess/mod.rs"]
mod reprocess;
mod scenario;
mod settlement;
mod staging;
mod store;
mod tmdb;

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::str::FromStr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bitmagnet_blocking::blocked;
use bitmagnet_campaign::prelude::*;
use bitmagnet_campaign::{assert_seen, run, Refusal, Seen};
use bitmagnet_classifier::ContentResolver;
use bitmagnet_commit_trace::observer::Observer;
use bitmagnet_commit_trace::process_torrent::{PRODUCER, WORKER};
use bitmagnet_commit_trace::reader::Checker;
use bitmagnet_content_search::PgContentSearch;
use bitmagnet_db::Reader;
use bitmagnet_live_parity::oracle::GoProcess;
use bitmagnet_model::InfoHash;
use bitmagnet_processor::{Materializer, ProcessTorrentWorker, ProcessTorrentWorkerConfig};
use bitmagnet_queue::{
    fingerprint, process_torrent_job, ActiveJobInsertReceipt, ProcessTorrentParams, QueueJob,
    QueueJobOptions, QueueStore, PROCESS_TORRENT,
};
use bitmagnet_resolver::LiveContentResolver;
use bitmagnet_tmdb::{TmdbClient, TmdbConfig};
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use sqlx::PgPool;
use tokio::runtime::Runtime;

use scenario::{Hint, Row, Scenario};
use settlement::{Around, Expected, Fate, Objection, Polled, Settled};
use staging::{shrink_staged, staged, Staged};
use store::Committed;
use tmdb::Tmdb;

struct Sides {
    runtime: Runtime,
    tmdb: Tmdb,
    go: Mutex<GoProcess>,
    go_db: PgPool,
    /// The worker beside Go, and the one that is alone.
    rust: [Mutex<ProcessTorrentWorker>; 2],
    /// Both workers ask it, and those that come after them.
    resolver: Arc<dyn ContentResolver>,
    rust_db: PgPool,
    /// What queues the jobs there. The observer tells it from the worker.
    producer: PgPool,
    rust_url: String,
    rust_name: String,
    /// Records the worker's commits. Kept from one job to the next, since it is
    /// slow to set up.
    observer: Mutex<Option<Observer>>,
    /// What Spock checks each worker's commits with.
    models: [Mutex<Checker>; 2],
}

/// What became of a job on one side.
#[derive(Clone)]
struct Run {
    /// The job's error, its lines sorted, since Go joins them as they come.
    error: Option<Vec<String>>,
    committed: Committed,
    asked: Vec<String>,
}

fn has_torrent(committed: &Committed, hash: &str) -> bool {
    committed["torrents"].iter().any(|row| row.contains(hash))
}

fn lines(error: &str) -> Vec<String> {
    let mut lines: Vec<String> = error.lines().map(str::to_owned).collect();
    lines.sort();
    lines
}

fn new_worker(
    runtime: &Runtime,
    db: &PgPool,
    resolver: &Arc<dyn ContentResolver>,
    sole: bool,
) -> ProcessTorrentWorker {
    ProcessTorrentWorker::new(
        QueueStore::new(db.clone()),
        Materializer::from_core_with_resolver(Arc::clone(resolver), runtime.handle().clone())
            .expect("compile the classifier"),
        ProcessTorrentWorkerConfig {
            organic_max_priority: Some(20),
            max_excluded: 1_000_000,
            sole,
            ..ProcessTorrentWorkerConfig::default()
        },
    )
}

impl Sides {
    fn start() -> Self {
        let runtime = Runtime::new().expect("a runtime");
        let tmdb = Tmdb::default();
        let tmdb_url = runtime.block_on(tmdb.serve());
        let mut go = GoProcess::start(
            "BITMAGNET_JOB_ORACLE",
            "-tags integration ./internal/processor/processortest",
            "TestJobOracle",
            ("BITMAGNET_JOB_ORACLE_TMDB", &format!("{tmdb_url}/go")),
        )
        .expect("start the Go oracle");
        let databases: BTreeMap<String, String> = go.read().expect("the databases");
        let connect = |side: &str, author: &str| {
            let options = PgConnectOptions::from_str(&databases[side]).expect("a database's URL");
            let pool = PgPoolOptions::new()
                .max_connections(8)
                .connect_with(options.application_name(author));
            runtime.block_on(pool).expect("connect to a database")
        };
        let (go_db, rust_db) = (connect("go", PRODUCER), connect("rust", WORKER));
        let producer = connect("rust", PRODUCER);
        let rust_url = databases["rust"].clone();
        let name = rust_url
            .rsplit('/')
            .next()
            .and_then(|name| name.split('?').next());
        let rust_name = name.expect("a database's name").to_owned();
        let config = TmdbConfig {
            base_url: format!("{tmdb_url}/rust"),
            rate_limit: Duration::ZERO,
            ..TmdbConfig::new("test")
        };
        let resolver: Arc<dyn ContentResolver> = Arc::new(LiveContentResolver::new(
            Arc::new(PgContentSearch::with_associations(rust_db.clone())),
            Arc::new(TmdbClient::new(config).expect("a TMDB client")),
        ));
        let rust =
            [false, true].map(|sole| Mutex::new(new_worker(&runtime, &rust_db, &resolver, sole)));
        Self {
            runtime,
            tmdb,
            go: Mutex::new(go),
            go_db,
            rust,
            resolver,
            rust_db,
            producer,
            rust_url,
            rust_name,
            observer: Mutex::default(),
            models: settlement::checkers(),
        }
    }

    /// Puts a new worker in the place of one, as if its program had started again.
    /// It knows nothing of the jobs that the old one leaves alone.
    fn restart(&self, sole: bool) {
        let new = new_worker(&self.runtime, &self.rust_db, &self.resolver, sole);
        *self.rust[usize::from(sole)].lock().expect("the worker") = new;
    }

    /// Queues a job with exactly this payload, as Go would. Returns its id.
    fn enqueue(&self, pool: &PgPool, payload: &str, priority: i32) -> String {
        self.runtime.block_on(async {
            let options = QueueJobOptions {
                priority,
                ..QueueJobOptions::default()
            };
            let any = process_torrent_job(&ProcessTorrentParams::default(), options);
            // `ProcessTorrentParams` would drop repeats before the worker sees them.
            let job = QueueJob {
                fingerprint: fingerprint(PROCESS_TORRENT, payload),
                payload: payload.to_owned(),
                ..any.expect("a job")
            };
            match QueueStore::new(pool.clone())
                .insert_job_idempotent(&job)
                .await
                .expect("queue the job")
            {
                ActiveJobInsertReceipt::Inserted { id } => id,
                other => panic!("the job was not queued: {other:?}"),
            }
        })
    }

    fn run_go(&self, scenario: &Scenario) -> Run {
        self.ask_go(scenario, &[scenario.payload()])
    }

    /// Runs a job for each group of hashes, one after the other, on what the
    /// scenario starts with. No job skips its deletions.
    fn run_go_on(&self, scenario: &Scenario, jobs: &[&[String]]) -> Run {
        let payloads: Vec<String> = jobs.iter().map(|job| scenario.republished(job)).collect();
        let run = self.ask_go(scenario, &payloads);
        let deleting = self.undo_go_skips_lone_deletes(scenario, &payloads, &run);
        deleting.unwrap_or(run)
    }

    fn ask_go(&self, scenario: &Scenario, payloads: &[String]) -> Run {
        self.runtime.block_on(store::seed(&self.go_db, scenario));
        self.tmdb.set(&scenario.titles);
        let job = self.enqueue(&self.go_db, &scenario.payload(), scenario.job.priority);
        let mut go = self.go.lock().expect("the Go oracle failed earlier");
        let mut error: Option<String> = None;
        for payload in payloads {
            error = go.ask(payload).expect("run the job in Go");
        }
        Run {
            error: error.as_deref().map(lines),
            committed: self.runtime.block_on(store::read(&self.go_db, &job)),
            asked: self.tmdb.asked("go"),
        }
    }

    /// Go ignores the deletions of a job in which it classifies no torrent: a job
    /// of deletions alone does nothing and succeeds, and beside failures it fails.
    /// The worker deletes them (`bitmagnet-processor/CONTRACT.md`, Milestone 15).
    ///
    /// If `run`, which is of jobs with these payloads, has such a job, this
    /// returns what Go does when that job also names a torrent that it does
    /// classify, without that torrent. The worker must match this in full.
    fn undo_go_skips_lone_deletes(
        &self,
        scenario: &Scenario,
        payloads: &[String],
        run: &Run,
    ) -> Option<Run> {
        let skipped: Vec<String> = (0..scenario.torrents.len())
            .filter(|&at| scenario.torrents[at].banned)
            .map(|at| scenario.info_hash(at))
            .filter(|hash| has_torrent(&run.committed, hash))
            .collect();
        let skips = |payload: &String| skipped.iter().any(|hash| payload.contains(hash));
        if !payloads.iter().any(skips) {
            return None;
        }
        if payloads.len() == 1 {
            let before = self.ask_go(scenario, &[]).committed;
            assert_eq!(run.committed, before, "Go skipped a deletion, not the job");
        }
        let (beside, neighbour) = scenario.with_neighbour();
        let payloads: Vec<String> = payloads
            .iter()
            .map(|payload| {
                if skips(payload) {
                    scenario::also_naming(payload, &neighbour)
                } else {
                    payload.clone()
                }
            })
            .collect();
        let mut run_beside = self.ask_go(&beside, &payloads);
        assert!(has_torrent(&run_beside.committed, &neighbour));
        for rows in run_beside.committed.values_mut() {
            rows.retain(|row| !row.contains(&neighbour));
        }
        Some(run_beside)
    }

    /// The torrents that the worker deleted and did not block. What Go has
    /// blocked is out of reach here.
    fn unblocked(&self, scenario: &Scenario) -> Vec<String> {
        self.runtime.block_on(async {
            let committed = store::read(&self.rust_db, "").await;
            let gone: Vec<InfoHash> = (scenario.info_hashes())
                .filter(|hash| !has_torrent(&committed, hash))
                .map(|hash| hash.parse().expect("an info hash"))
                .collect();
            let soon = tokio::time::Instant::now() + Duration::from_secs(60);
            let blocked = blocked(Reader::until(&self.rust_db, soon), &gone)
                .await
                .expect("ask the filter");
            (gone.iter())
                .filter(|hash| !blocked.contains(hash))
                .map(ToString::to_string)
                .collect()
        })
    }
}

/// What the two sides disagree about.
fn differences(go: &Run, rust: &Run) -> Vec<Refusal> {
    let mut wrong = Vec::new();
    let mut differ = |part: &str, shown: String| {
        wrong.push(Refusal::new(format!("Go and Rust differ in {part}"), shown));
    };
    if go.error != rust.error {
        let shown = format!("  go:   {:?}\n  rust: {:?}", go.error, rust.error);
        differ("the error", shown);
    }
    if go.asked != rust.asked {
        let shown = format!("  go:   {:?}\n  rust: {:?}", go.asked, rust.asked);
        differ("what they ask TMDB", shown);
    }
    for (table, go_rows) in &go.committed {
        let rust_rows = &rust.committed[table];
        let only = |rows: &[String], others: &[String]| -> Vec<String> {
            let mut only = rows.to_vec();
            for other in others {
                if let Some(at) = only.iter().position(|row| row == other) {
                    only.remove(at);
                }
            }
            only
        };
        let mut shown = String::new();
        for (side, rows) in [
            ("go:  ", only(go_rows, rust_rows)),
            ("rust:", only(rust_rows, go_rows)),
        ] {
            for row in rows {
                let _ = writeln!(shown, "  {side} {row}");
            }
        }
        if !shown.is_empty() {
            differ(table, shown);
        }
    }
    wrong
}

/// What the worker did with the job.
fn describe(scenario: &Scenario, rust: &Settled, seen: &mut Seen) {
    let (job, run) = (&scenario.job, &rust.run);
    let rows = |table: &str| &run.committed[table];
    seen.mark(true, rust.fate.label());
    seen.mark(rust.verdict.is_some(), "replayed by Spock");
    // Its line in campaigns.txt doesn't have this one, so the first job that is left out fails CI.
    seen.mark(rust.verdict.is_none(), settlement::FARES_OTHERWISE);
    seen.mark(
        job.sole && rust.fate == Fate::Processed,
        "the worker alone processes a job",
    );
    let queued = rows("queue_jobs");
    seen.mark(!queued.is_empty(), "another job is queued");
    let inherits = queued.iter().any(|row| row.contains(r#""priority":20"#));
    seen.mark(
        job.priority == 20 && inherits,
        "a job inherits an importer's priority",
    );
    seen.mark(
        rows("torrents").len() < scenario.torrents.len(),
        "a torrent is deleted",
    );
    for route in ["/search", "/find", "/movie", "/tv"] {
        let asks = run.asked.iter().any(|path| path.starts_with(route));
        seen.mark(asks, format!("asks {route}"));
    }
    let local = scenario.titles.iter().filter(|title| title.local).count();
    seen.mark(rows("content").len() > local, "a new title");

    // Only a job that did its work has filed its torrents, or has asked nobody on purpose.
    if ![Fate::Processed, Fate::PutOff].contains(&rust.fate) {
        return;
    }
    let is_off = job.flags[1] == Some(false) || job.flags[2] == Some(false);
    for (hash, torrent) in scenario.info_hashes().zip(&scenario.torrents) {
        let Some(filed) = settlement::filed(&run.committed, &hash) else {
            continue;
        };
        seen.mark(filed.contains("/tmdb/"), "a match");
        // For one that nobody can name, an empty list of questions says little.
        let has_no_title = ["movie/-/-", "tv_show/-/-"].contains(&filed.as_str());
        seen.mark(
            is_off && has_no_title && run.asked.is_empty(),
            "a flag is off, and nobody asks TMDB about a film or a show",
        );
        let had = torrent.rows.iter().filter_map(|row| match row {
            Row::Matched(id) => Some(format!("/tmdb/{id}")),
            Row::Unmatched(_) => None,
        });
        let had: Vec<String> = had.collect();
        let is_another = !had.is_empty() && !had.iter().any(|title| filed.ends_with(title));
        seen.mark(job.rematch && is_another, "a rematch files it elsewhere");
        match &torrent.hint {
            Some(Hint {
                content: Some((source, id)),
                ..
            }) => seen.mark(
                filed.ends_with(&format!("/{source}/{id}")),
                "filed under the title of its hint",
            ),
            Some(hint) => seen.mark(
                filed.starts_with(&format!("{}/", hint.content_type)),
                "filed under the type of its hint",
            ),
            None => {}
        }
    }
}

const REACHED: &[&str] = &[
    "a rematch files it elsewhere",
    "the worker alone processes a job",
    "a job inherits an importer's priority",
    "a flag is off, and nobody asks TMDB about a film or a show",
    "filed under the title of its hint",
    "filed under the type of its hint",
    "another job is queued",
    "a torrent is deleted",
    "Go skips a job of deletions",
    "Go skips deletions beside failures",
    "asks /search",
    "asks /find",
    "asks /movie",
    "asks /tv",
    "a match",
    "a new title",
    // Each way in which a job can end, and what Spock has seen of them.
    "processed",
    "put off",
    "left to Go",
    "failed for good",
    "split",
    "refused in part",
    "replayed by Spock",
];

/// `run` without the queue, which [`settlement`] checks by the contract.
fn without_jobs(run: &Run) -> Run {
    let mut run = run.clone();
    run.committed.remove("queue_jobs");
    run
}

/// The name of a run that only its test judges, in a folder that `campaigns.py
/// traces` does not read. Shrinking runs a scenario again, so each has a number.
fn unlisted(scenario: &Scenario) -> String {
    static RUNS: AtomicU64 = AtomicU64::new(0);
    let run = RUNS.fetch_add(1, Ordering::Relaxed);
    format!("job_parity/{run:05}-{:016x}", scenario.salt)
}

/// Runs the job on both sides. The worker, of which `poll` is one poll, must do
/// with it what the contract says, and where Go does the same, commit the same.
/// Its commits are recorded as `name`.
fn judge(
    sides: &Sides,
    name: &str,
    scenario: &Scenario,
    around: Around,
    poll: &dyn Fn() -> Polled,
) -> Judged {
    let mut seen = Seen::nothing();
    let mut go = sides.run_go(scenario);
    let deleting = sides.undo_go_skips_lone_deletes(scenario, &[scenario.payload()], &go);
    if let Some(deleting) = deleting {
        // Go fails a job whole if it cannot read a hint of one of its torrents.
        if deleting.error.is_none() {
            let only_deletes =
                scenario.job.missing.is_none() && scenario.torrents.iter().all(|t| t.banned);
            assert_eq!(go.error.is_none(), only_deletes, "{:?}", go.error);
            seen.mark(only_deletes, "Go skips a job of deletions");
            seen.mark(!only_deletes, "Go skips deletions beside failures");
        }
        go = deleting;
    }
    let expected = sides.expect(scenario, around, &go);
    sides.tmdb.set(&scenario.titles);
    let rust = sides.settle(name, scenario, around, &expected, poll);
    let mut wrong: Vec<Refusal> = rust.objections.iter().map(Objection::refusal).collect();
    if [Fate::Processed, Fate::PutOff].contains(&rust.fate) && expected.others.is_none() {
        wrong.extend(differences(&go, &rust.run));
    }
    let unblocked = sides.unblocked(scenario);
    if !unblocked.is_empty() {
        wrong.push(Refusal::new(
            "deleted, not blocked",
            format!("{unblocked:?}"),
        ));
    }
    seen.mark(expected.refuses_a_part(), "refused in part");
    describe(scenario, &rust, &mut seen);
    Judged {
        expected,
        rust,
        seen,
        wrong,
    }
}

/// What came of a job.
struct Judged {
    expected: Expected,
    rust: Settled,
    seen: Seen,
    wrong: Vec<Refusal>,
}

#[test]
#[ignore = "needs BITMAGNET_JOB_ORACLE and POSTGRES_DSN"]
fn go_and_the_worker_commit_the_same() {
    let sides = Sides::start();
    let config = Config::default()
        .name("job_parity")
        .seed(20_261_223)
        .tests(1_500)
        .no_regressions();
    let report = run(
        &config,
        staged.with_shrink(shrink_staged),
        |Staged { scenario, around }| {
            let name = unlisted(&scenario);
            let judged = judge(&sides, &name, &scenario, around, &|| sides.poll(&scenario));
            Refusal::of(judged.wrong).map(|()| judged.seen)
        },
    );
    let one_percent = report.tests.div_ceil(100);
    assert_seen(&report, REACHED.iter().map(|label| (label, one_percent)));
    let count = |label: &str| report.labels.get(label).copied().unwrap_or_default();
    let replayed = count("replayed by Spock");
    println!("{} jobs: {replayed} replayed by Spock", report.tests);
    let excluded = count(settlement::FARES_OTHERWISE);
    println!("  {excluded} not: {}", settlement::FARES_OTHERWISE);
    assert_eq!(
        replayed + excluded,
        report.tests,
        "every job is one or the other"
    );
}
