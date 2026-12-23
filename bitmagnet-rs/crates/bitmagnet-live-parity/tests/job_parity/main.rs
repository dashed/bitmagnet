//! Whole `process_torrent` jobs: Go and the Rust worker commit the same rows.
//!
//! Ephyra generates the titles that exist, the torrents with their hints and
//! earlier rows, and a job. Go's real handler runs it on one database, and the
//! real worker on another with the same rows. Both ask one TMDB, which
//! [`tmdb`] serves. Then every table that a job can touch, the job's error, and
//! what each side asked TMDB must be the same.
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

mod scenario;
mod store;
mod tmdb;

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bitmagnet_blocking::BlockingManager;
use bitmagnet_content_search::PgContentSearch;
use bitmagnet_live_parity::oracle::GoProcess;
use bitmagnet_processor::{Materializer, ProcessTorrentWorker, ProcessTorrentWorkerConfig};
use bitmagnet_queue::{
    process_torrent_job, ActiveJobInsertReceipt, AdmittedConsumeOutcome, ConsumeOutcome,
    ProcessTorrentParams, QueueJobOptions, QueueStore,
};
use bitmagnet_resolver::LiveContentResolver;
use bitmagnet_tmdb::{TmdbClient, TmdbConfig};
use ephyra::prelude::*;
use ephyra::TestResult;
use sqlx::postgres::PgPoolOptions;
use sqlx::PgPool;
use tokio::runtime::Runtime;

use scenario::{scenario, shrink, Scenario};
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
}

/// What became of a job on one side.
struct Run {
    /// The job's error, its lines sorted, since Go joins them as they come.
    error: Option<Vec<String>>,
    committed: Committed,
    asked: Vec<String>,
}

enum Worker {
    Ran(Run),
    /// It left the job to Go, or without Go it failed it, for this reason.
    Refused(String, Committed),
    /// Without Go, it split the job so that only some torrents are refused.
    Split,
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
        let connect = |side: &str| {
            let pool = PgPoolOptions::new()
                .max_connections(8)
                .connect(&databases[side]);
            runtime.block_on(pool).expect("connect to a database")
        };
        let (go_db, rust_db) = (connect("go"), connect("rust"));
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
        }
    }

    /// Seeds one side and queues the job there. Returns the job's id.
    fn prepare(&self, pool: &PgPool, scenario: &Scenario) -> String {
        self.runtime.block_on(async {
            store::seed(pool, scenario).await;
            let params: ProcessTorrentParams =
                serde_json::from_str(&scenario.payload()).expect("a payload");
            let options = QueueJobOptions {
                priority: scenario.job.priority,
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
        let job = self.prepare(&self.go_db, scenario);
        let mut go = self.go.lock().expect("the Go oracle failed earlier");
        let error: Option<String> = go.ask(&scenario.payload()).expect("run the job in Go");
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
    /// If `run` is such a job, this checks that Go did exactly that. Then it
    /// returns what Go does when the job also names a torrent that it does
    /// classify, without that torrent. The worker must match this in full.
    fn undo_go_skips_lone_deletes(&self, scenario: &Scenario, run: Run) -> Run {
        if !(0..scenario.torrents.len())
            .filter(|&at| scenario.torrents[at].banned)
            .any(|at| has_torrent(&run.committed, &scenario.info_hash(at)))
        {
            return run;
        }
        let job = self.prepare(&self.go_db, scenario);
        let before = self.runtime.block_on(store::read(&self.go_db, &job));
        assert_eq!(run.committed, before, "Go skipped a deletion, not the job");

        let (beside, neighbour) = scenario.with_neighbour();
        self.tmdb.set(&scenario.titles); // It forgets what the first run asked.
        let mut run_beside = self.run_go(&beside);
        assert!(has_torrent(&run_beside.committed, &neighbour));
        for rows in run_beside.committed.values_mut() {
            rows.retain(|row| !row.contains(&neighbour));
        }
        // Go fails a job whole if it cannot read a hint of one of its torrents.
        if run_beside.error.is_none() {
            let job = &scenario.job;
            let only_deletes = job.missing.is_none() && scenario.torrents.iter().all(|t| t.banned);
            assert_eq!(run.error.is_none(), only_deletes, "{:?}", run.error);
            classify(only_deletes, "Go skips a job of deletions");
            classify(!only_deletes, "Go skips deletions beside failures");
        }
        run_beside
    }

    /// The torrents that the worker deleted and did not block. What Go has
    /// blocked is out of reach here.
    fn unblocked(&self, scenario: &Scenario, rust: &Run) -> Vec<String> {
        let blocking = &self.blocking[usize::from(scenario.job.sole)];
        (scenario.info_hashes())
            .filter(|hash| !has_torrent(&rust.committed, hash))
            .filter(|hash| {
                let hash = [hash.parse().expect("an info hash")];
                let passes = self.runtime.block_on(blocking.filter(&hash));
                !passes.expect("read the blocked hashes").is_empty()
            })
            .collect()
    }

    fn run_rust(&self, scenario: &Scenario) -> Worker {
        let job = self.prepare(&self.rust_db, scenario);
        let outcome = self
            .runtime
            .block_on(self.rust[usize::from(scenario.job.sole)].run_once())
            .expect("poll the queue");
        let committed = self.runtime.block_on(store::read(&self.rust_db, &job));
        let error = match outcome {
            AdmittedConsumeOutcome::Settled(ConsumeOutcome::Processed { .. }) => None,
            AdmittedConsumeOutcome::Settled(ConsumeOutcome::RetryScheduled { .. }) => {
                let error: String = self
                    .runtime
                    .block_on(
                        sqlx::query_scalar("SELECT error FROM queue_jobs WHERE id = $1")
                            .bind(&job)
                            .fetch_one(&self.rust_db),
                    )
                    .expect("the job's error");
                // Go's queue server adds this to what the handler returns.
                let error = error
                    .strip_prefix("job failed to process: ")
                    .expect("Go's wording");
                Some(lines(error))
            }
            AdmittedConsumeOutcome::Abstained { reason, .. } => {
                return Worker::Refused(reason, committed)
            }
            AdmittedConsumeOutcome::Settled(ConsumeOutcome::Failed { error, .. }) => {
                return Worker::Refused(error, committed)
            }
            AdmittedConsumeOutcome::Split { .. } => return Worker::Split,
            AdmittedConsumeOutcome::Settled(ConsumeOutcome::Empty) => {
                panic!("the worker did not claim the job")
            }
        };
        Worker::Ran(Run {
            error,
            committed,
            asked: self.tmdb.asked("rust"),
        })
    }
}

/// A refused torrent keeps the others of its job from matching Go as a whole.
/// Still, each torrent is as Go leaves it, or as it was `before` and waiting in
/// a job. Returns the torrents of which neither is true.
///
/// Where Go cannot even read a hint, it fails the whole job, and there is no
/// result of Go's to match: then the worker may save the others.
fn lost(scenario: &Scenario, go: &Run, rust: &Run, before: &Committed) -> Vec<String> {
    let rows = |committed: &Committed, hash: &str| -> Vec<String> {
        ["torrent_contents", "torrent_tags", "torrents"]
            .iter()
            .flat_map(|table| &committed[table])
            .filter(|row| row.contains(hash))
            .cloned()
            .collect()
    };
    let mut errors = go.error.iter().flatten();
    let unreadable = errors.any(|line| line.starts_with("sql: Scan error"));
    (scenario.info_hashes())
        .filter(|hash| {
            let now = rows(&rust.committed, hash);
            let mut jobs = rust.committed["queue_jobs"].iter();
            let waits = rust.error.is_some() || jobs.any(|job| job.contains(hash.as_str()));
            let untouched = now == rows(before, hash);
            let as_go_leaves_it = now == rows(&go.committed, hash);
            !(as_go_leaves_it && !unreadable || untouched && waits || !untouched && unreadable)
        })
        .collect()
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
];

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
        scenario.with_shrink(shrink),
        |scenario: Scenario| {
            sides.tmdb.set(&scenario.titles);
            let go = sides.run_go(&scenario);
            let go = sides.undo_go_skips_lone_deletes(&scenario, go);
            let rust = sides.run_rust(&scenario);
            describe(&scenario, &go);
            match rust {
                Worker::Ran(rust) => {
                    let unblocked = sides.unblocked(&scenario, &rust);
                    if !unblocked.is_empty() {
                        return TestResult::fail(format!("deleted, not blocked: {unblocked:?}"));
                    }
                    let differences = differences(&go, &rust);
                    if differences.is_empty() {
                        return TestResult::Pass;
                    }
                    if !scenario.job.sole || !scenario.has_refusable_torrent() {
                        return TestResult::fail(format!("{}\n{differences}", scenario.payload()));
                    }
                    classify(true, "refused in part");
                    let job = sides.prepare(&sides.rust_db, &scenario);
                    let before = sides.runtime.block_on(store::read(&sides.rust_db, &job));
                    let lost = lost(&scenario, &go, &rust, &before);
                    TestResult::check(lost.is_empty(), format!("lost {lost:?}\n{differences}"))
                }
                Worker::Split => {
                    classify(true, "split");
                    TestResult::check(scenario.may_be_refused(), "split without a reason")
                }
                Worker::Refused(reason, committed) => {
                    classify(true, "refused");
                    if !scenario.may_be_refused() {
                        return TestResult::fail(format!("refused: {reason}"));
                    }
                    // A refused job is as if the worker had never seen it.
                    let job = sides.prepare(&sides.rust_db, &scenario);
                    let before = sides.runtime.block_on(store::read(&sides.rust_db, &job));
                    TestResult::check(
                        committed == before,
                        format!("refused, and yet it wrote: {reason}"),
                    )
                }
            }
        },
    );
    println!("{report}");
    report.assert_passed();
    for label in REACHED {
        let seen = report.labels.get(*label).copied().unwrap_or_default();
        assert!(seen * 100 >= report.tests, "{label}: {seen} jobs");
    }
    let refused = report.labels.get("refused").copied().unwrap_or_default();
    assert!(refused * 4 <= report.tests, "refused {refused} jobs");
}
