//! Whole `process_torrent` jobs: Go and the Rust worker commit the same rows.
//!
//! Ephyra generates the titles that exist, the torrents with their hints and
//! earlier rows, and a job. Go's real handler runs it on one database, and the
//! real worker on another with the same rows. Both ask one TMDB, which
//! [`tmdb`] serves. Then every table that a job can touch, the job's error, and
//! what each side asked TMDB must be the same.
//!
//! Go cannot say what the worker must do with a job that it leaves alone,
//! splits or carves up. [`settlement`] works that out from the request and the
//! worker's contract. It also records what the worker commits, and has Spock
//! check that very run against `docs/dev/rust-rewrite/spec/sole_settlement.spock`.
//! [`staging`] adds what chance rarely makes, and [`controls`] has one job for
//! each ending, and workers that are wrong on purpose.
//!
//! One difference is intended, and [`Sides::undo_go_skips_lone_deletes`] is its
//! only exception: Go ignores the deletions of a job that classifies no torrent.
//!
//! Needs the Go oracle and a PostgreSQL server, where Go creates the databases:
//!
//! ```sh
//! go test -tags integration -c -o /tmp/joboracle ./internal/processor/processortest
//! BITMAGNET_JOB_ORACLE=/tmp/joboracle POSTGRES_DSN=postgres://... \
//!   cargo test -p bitmagnet-live-parity --test job_parity -- --ignored
//! ```

mod controls;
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

use bitmagnet_blocking::BlockingManager;
use bitmagnet_commit_trace::observer::Observer;
use bitmagnet_commit_trace::process_torrent::{PRODUCER, WORKER};
use bitmagnet_commit_trace::reader::Checker;
use bitmagnet_content_search::PgContentSearch;
use bitmagnet_live_parity::oracle::GoProcess;
use bitmagnet_processor::{Materializer, ProcessTorrentWorker, ProcessTorrentWorkerConfig};
use bitmagnet_queue::{
    process_torrent_job, ActiveJobInsertReceipt, ProcessTorrentParams, QueueJobOptions, QueueStore,
};
use bitmagnet_resolver::LiveContentResolver;
use bitmagnet_tmdb::{TmdbClient, TmdbConfig};
use ephyra::prelude::*;
use ephyra::TestResult;
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use sqlx::PgPool;
use tokio::runtime::Runtime;

use scenario::Scenario;
use settlement::{Around, Expected, Fate, Polled, Settled};
use staging::{shrink_staged, staged, Staged};
use store::Committed;
use tmdb::Tmdb;

struct Sides {
    runtime: Runtime,
    tmdb: Tmdb,
    go: Mutex<GoProcess>,
    go_db: PgPool,
    /// The worker beside Go, and the one that is alone.
    rust: [ProcessTorrentWorker; 2],
    /// Each worker's blocking manager.
    blocking: [BlockingManager; 2],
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
        let resolver = Arc::new(LiveContentResolver::new(
            Arc::new(PgContentSearch::with_associations(rust_db.clone())),
            Arc::new(TmdbClient::new(config).expect("a TMDB client")),
        ));
        let blocking = [(); 2].map(|()| BlockingManager::new(rust_db.clone()));
        let rust = [false, true].map(|sole| {
            ProcessTorrentWorker::new(
                QueueStore::new(rust_db.clone()),
                Materializer::from_core_with_resolver(
                    Arc::clone(&resolver) as _,
                    runtime.handle().clone(),
                )
                .expect("compile the classifier"),
                Arc::new(blocking[usize::from(sole)].clone()),
                ProcessTorrentWorkerConfig {
                    organic_max_priority: Some(20),
                    max_excluded: 1_000_000,
                    sole,
                    ..ProcessTorrentWorkerConfig::default()
                },
            )
        });
        Self {
            runtime,
            tmdb,
            go: Mutex::new(go),
            go_db,
            rust,
            blocking,
            rust_db,
            producer,
            rust_url,
            rust_name,
            observer: Mutex::default(),
            models: settlement::checkers(),
        }
    }

    /// Queues a job. Returns its id.
    fn enqueue(&self, pool: &PgPool, payload: &str, priority: i32) -> String {
        self.runtime.block_on(async {
            let params: ProcessTorrentParams = serde_json::from_str(payload).expect("a payload");
            let options = QueueJobOptions {
                priority,
                ..QueueJobOptions::default()
            };
            let job = process_torrent_job(&params, options).expect("a job");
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
        let blocking = &self.blocking[usize::from(scenario.job.sole)];
        let committed = self.runtime.block_on(store::read(&self.rust_db, ""));
        (scenario.info_hashes())
            .filter(|hash| !has_torrent(&committed, hash))
            .filter(|hash| {
                let hash = [hash.parse().expect("an info hash")];
                let passes = self.runtime.block_on(blocking.filter(&hash));
                !passes.expect("read the blocked hashes").is_empty()
            })
            .collect()
    }
}

/// What the two sides disagree about, or nothing.
fn differences(go: &Run, rust: &Run) -> String {
    let mut out = String::new();
    if go.error != rust.error {
        let _ = writeln!(
            out,
            "error\n  go:   {:?}\n  rust: {:?}",
            go.error, rust.error
        );
    }
    if go.asked != rust.asked {
        let _ = writeln!(
            out,
            "TMDB\n  go:   {:?}\n  rust: {:?}",
            go.asked, rust.asked
        );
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
        for (side, rows) in [
            ("go:  ", only(go_rows, rust_rows)),
            ("rust:", only(rust_rows, go_rows)),
        ] {
            for row in rows {
                let _ = writeln!(out, "{table}\n  {side} {row}");
            }
        }
    }
    out
}

fn describe(scenario: &Scenario, go: &Run) {
    let job = &scenario.job;
    let hints = || scenario.torrents.iter().filter_map(|t| t.hint.as_ref());
    classify(job.rematch, "rematch");
    classify(job.sole, "the worker alone");
    classify(job.priority == 20, "an importer's priority");
    classify(job.flags.contains(&Some(false)), "a flag off");
    classify(hints().any(|hint| hint.content.is_some()), "a sourced hint");
    classify(hints().any(|hint| hint.content.is_none()), "a plain hint");
    classify(go.error.is_some(), "the job fails");
    classify(!go.committed["queue_jobs"].is_empty(), "a retry job");
    classify(
        go.committed["torrents"].len() < scenario.torrents.len(),
        "a torrent is deleted",
    );
    for route in ["/search", "/find", "/movie", "/tv"] {
        classify(
            go.asked.iter().any(|path| path.starts_with(route)),
            format!("asks {route}"),
        );
    }
    let matched = |row: &&String| row.contains(r#""content_source":"tmdb""#);
    classify(
        go.committed["torrent_contents"]
            .iter()
            .any(|row| matched(&row)),
        "a match",
    );
    let local = scenario.titles.iter().filter(|title| title.local).count();
    classify(go.committed["content"].len() > local, "a new title");
}

const REACHED: &[&str] = &[
    "rematch",
    "the worker alone",
    "an importer's priority",
    "a flag off",
    "a sourced hint",
    "a plain hint",
    "the job fails",
    "a retry job",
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

/// Whether a line of a job's error is about a torrent that the worker refuses.
fn is_refusal(line: &str) -> bool {
    line.starts_with("hint: ") || line.starts_with("ambiguous: ")
}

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
/// Its commits are recorded as `name`. Returns what is wrong.
fn judge(
    sides: &Sides,
    name: &str,
    scenario: &Scenario,
    around: Around,
    poll: &dyn Fn() -> Polled,
) -> (Expected, Settled, Vec<String>) {
    let mut go = sides.run_go(scenario);
    let deleting = sides.undo_go_skips_lone_deletes(scenario, &[scenario.payload()], &go);
    if let Some(deleting) = deleting {
        // Go fails a job whole if it cannot read a hint of one of its torrents.
        if deleting.error.is_none() {
            let only_deletes =
                scenario.job.missing.is_none() && scenario.torrents.iter().all(|t| t.banned);
            assert_eq!(go.error.is_none(), only_deletes, "{:?}", go.error);
            classify(only_deletes, "Go skips a job of deletions");
            classify(!only_deletes, "Go skips deletions beside failures");
        }
        go = deleting;
    }
    let expected = sides.expect(scenario, around, &go);
    sides.tmdb.set(&scenario.titles);
    let rust = sides.settle(name, scenario, around, &expected, poll);
    describe(scenario, &go);
    let mut wrong: Vec<String> = rust.objections.iter().map(ToString::to_string).collect();
    match (rust.fate, &expected.others) {
        (Fate::Processed | Fate::PutOff, None) => wrong.push(differences(&go, &rust.run)),
        // The rest of the job is as Go leaves it without the refused torrents. If
        // it fails, its error has a line more for each of these.
        (Fate::Processed | Fate::PutOff, Some(others)) => {
            let mut rust = rust.run.clone();
            if let Some(error) = &mut rust.error {
                error.retain(|line| !is_refusal(line));
            }
            wrong.push(differences(&without_jobs(others), &without_jobs(&rust)));
        }
        _ => {}
    }
    wrong.retain(|wrong| !wrong.is_empty());
    let unblocked = sides.unblocked(scenario);
    if !unblocked.is_empty() {
        wrong.push(format!("deleted, not blocked: {unblocked:?}"));
    }
    (expected, rust, wrong)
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
    let report = check(
        &config,
        staged.with_shrink(shrink_staged),
        |staged: Staged| {
            let Staged { scenario, around } = staged;
            let (expected, rust, wrong) =
                judge(&sides, &unlisted(&scenario), &scenario, around, &|| {
                    sides.poll(&scenario)
                });
            classify(true, rust.fate.label());
            classify(rust.verdict.is_some(), "replayed by Spock");
            if let Some(reason) = rust.left_out {
                classify(true, reason);
            }
            let in_part = rust.fate == Fate::Processed && expected.others.is_some();
            classify(in_part, "refused in part");
            let report = format!("{}\n{}", scenario.payload(), wrong.join("\n"));
            TestResult::check(wrong.is_empty(), report)
        },
    );
    println!("{report}");
    report.assert_passed();
    let count = |label: &str| report.labels.get(label).copied().unwrap_or_default();
    let rarest = REACHED.iter().map(|label| (count(label), label)).min();
    let (seen, label) = rarest.expect("a label");
    println!("the rarest is {label:?}: {seen} jobs");
    assert!(seen * 100 >= report.tests, "{label}: {seen} jobs");
    let replayed = count("replayed by Spock");
    println!("{} jobs: {replayed} replayed by Spock", report.tests);
    for reason in settlement::EXCLUSIONS {
        println!("  {} not: {reason}", count(reason));
    }
    let excluded: u64 = settlement::EXCLUSIONS
        .iter()
        .map(|reason| count(reason))
        .sum();
    assert_eq!(
        replayed + excluded,
        report.tests,
        "every job is one or the other"
    );
}
