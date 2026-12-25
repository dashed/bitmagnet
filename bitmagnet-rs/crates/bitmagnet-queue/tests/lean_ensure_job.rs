//! A call of `ensure_process_torrent_jobs` does what its Lean definition does.
//!
//! The theorem `a_call_alone` in `bitmagnet-lean/Bitmagnet/Queue/EnsureJob.lean`
//! says what a call adds, or which error it raises, if nobody else does anything
//! meanwhile. Here that definition runs as a program beside the real call, on
//! generated queues: jobs that wait, that run, that have failed once, that have
//! ended, and as many copies as a payload may have. The limits are small in most
//! of them, by a change of the two constants in the function.
//!
//! The other theorems are about calls and workers that take their steps at any
//! moment. Nothing here compares those. `ensure_job.spock` and its driver do.
//!
//! ```sh
//! (cd bitmagnet-lean && lake build)
//! BITMAGNET_LEAN_ENSURE_JOB=$PWD/bitmagnet-lean/.lake/build/bin/ensure-job \
//! BITMAGNET_QUEUE_TEST_DATABASE_URL=postgres://... \
//!   cargo test -p bitmagnet-queue --test lean_ensure_job -- --ignored
//! ```

mod lean_program;

use std::cmp::Ordering;
use std::collections::{BTreeSet, HashMap};
use std::ops::ControlFlow;
use std::str::FromStr as _;
use std::sync::{LazyLock, Mutex, PoisonError};

use bitmagnet_campaign::prelude::Source;
use bitmagnet_campaign::prelude::*;
use bitmagnet_campaign::{run, Refusal, Seen};
use bitmagnet_queue::{
    ensure_jobs_after_commit, fingerprint, process_torrent_job, ProcessTorrentParams, ProtocolId,
    QueueJob, QueueJobOptions, QueuePgError,
};
use lean_program::{assert_agreed, config, Definition};
use serde_json::{json, Value};
use sqlx::postgres::PgConnectOptions;
use sqlx::{AssertSqlSafe, Connection as _, PgConnection};
use tokio::runtime::Runtime;

/// A row of the queue, for one of the payloads.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct Row {
    payload: usize,
    /// Which copy it is. The job itself is number 1.
    number: usize,
    status: &'static str,
    /// A worker has claimed it.
    runs: bool,
}

impl Row {
    fn is_active(&self) -> bool {
        matches!(self.status, "pending" | "retry")
    }
}

#[derive(Debug, Clone)]
struct Case {
    copies: usize,
    rounds: usize,
    rows: Vec<Row>,
    asked: Vec<usize>,
}

const PAYLOADS: usize = 4;

/// The payloads share torrents, which must not matter.
fn job(payload: usize) -> QueueJob {
    let torrents: &[u8] = [&[1][..], &[2], &[1, 2], &[3]][payload];
    let params = ProcessTorrentParams {
        info_hashes: (torrents.iter())
            .map(|torrent| ProtocolId::from_bytes([*torrent; 20]))
            .collect(),
        ..ProcessTorrentParams::default()
    };
    process_torrent_job(&params, QueueJobOptions::default()).expect("a job")
}

/// The fingerprint of a copy, as the migration defines it.
fn numbered(payload: usize, number: usize) -> String {
    let job = job(payload);
    match number {
        1 => job.fingerprint,
        _ => fingerprint(&job.queue, &format!("{}#{number}", job.payload)),
    }
}

/// Which copy of which payload a fingerprint belongs to. No case has more copies.
static NAMES: LazyLock<HashMap<String, (usize, usize)>> = LazyLock::new(|| {
    (0..PAYLOADS)
        .flat_map(|payload| (1..=102).map(move |number| (payload, number)))
        .map(|(payload, number)| (numbered(payload, number), (payload, number)))
        .collect()
});

// Generators.

fn case(g: &mut Source) -> Case {
    let many = g.bool_with(0.06);
    let copies = if many {
        100
    } else {
        *g.pick(&[1, 2, 2, 3, 3, 4])
    };
    let rounds = if many {
        1000
    } else {
        *g.pick(&[1, 2, 3, 1000, 1000, 1000])
    };
    // Every payload has only its last number left, so that one call adds several copies.
    let busy = g.bool_with(0.25);
    let mut rows = Vec::new();
    for payload in 0..PAYLOADS {
        // How likely it is that a number is there, and that it runs.
        let any = *g.pick(&[
            (0.0, 0.0),
            (0.0, 0.0),
            (1.0, 1.0),
            (0.8, 0.9),
            (0.6, 0.6),
            (0.6, 0.6),
        ]);
        for number in 1..=copies + 1 {
            let (there, runs) = match number.cmp(&copies) {
                _ if !busy => any,
                Ordering::Less => (1.0, 1.0),
                Ordering::Equal => (0.0, 0.0),
                Ordering::Greater => (0.5, 0.0),
            };
            if g.bool_with(there) {
                rows.push(Row {
                    payload,
                    number,
                    status: g.pick(&["pending", "pending", "retry"]),
                    runs: g.bool_with(runs),
                });
            }
            if !many && g.bool_with(0.15) {
                rows.push(Row {
                    payload,
                    number,
                    status: g.pick(&["processed", "failed"]),
                    runs: false,
                });
            }
        }
    }
    let asked = (0..g.int(1..=5)).map(|_| g.int(0..=PAYLOADS - 1)).collect();
    Case {
        copies,
        rounds,
        rows,
        asked,
    }
}

fn shrink(from: &Case, visit: &mut dyn FnMut(Case) -> ControlFlow<()>) -> ControlFlow<()> {
    for at in 0..from.asked.len() {
        if from.asked.len() > 1 {
            let mut fewer = from.clone();
            fewer.asked.remove(at);
            visit(fewer)?;
        }
    }
    for payload in 0..PAYLOADS {
        let mut fewer = from.clone();
        fewer.rows.retain(|row| row.payload != payload);
        if fewer.rows.len() < from.rows.len() {
            visit(fewer)?;
        }
    }
    for at in 0..from.rows.len() {
        let mut fewer = from.clone();
        fewer.rows.remove(at);
        visit(fewer)?;
    }
    ControlFlow::Continue(())
}

// The real function, on a copy of the migrated database.

struct Database {
    runtime: Runtime,
    server: PgConnectOptions,
    name: String,
    /// `CREATE OR REPLACE FUNCTION ..`, as the migration has left it.
    function: String,
    sessions: Mutex<Sessions>,
}

struct Sessions {
    caller: PgConnection,
    worker: PgConnection,
    /// Sees what is committed.
    other: PgConnection,
}

/// What a call did. The rows are those of the payloads and numbers of the test.
#[derive(Debug)]
struct Did {
    /// In the words of the Lean program.
    outcome: Value,
    /// The payloads without a job that nobody can claim before the commit.
    uncovered: Vec<usize>,
    /// The queue after the end of the transaction.
    left: Vec<(usize, usize, String)>,
}

impl Database {
    fn copy() -> Self {
        let variable = "BITMAGNET_QUEUE_TEST_DATABASE_URL";
        let template = std::env::var(variable)
            .unwrap_or_else(|_| panic!("{variable} must name a migrated database"));
        let options = PgConnectOptions::from_str(&template).expect("its URL");
        let from = options.get_database().expect("a database").to_owned();
        let name = format!("bitmagnet_lean_ensure_{}", std::process::id());
        let server = options.clone().database("postgres");
        let runtime = Runtime::new().expect("a runtime");
        let (function, sessions) = runtime.block_on(async {
            let mut admin = PgConnection::connect_with(&server).await.expect("connect");
            sqlx::raw_sql(AssertSqlSafe(format!(
                r#"CREATE DATABASE "{name}" TEMPLATE "{from}""#
            )))
            .execute(&mut admin)
            .await
            .expect("copy the database");
            let connect = || async {
                PgConnection::connect_with(&options.clone().database(&name))
                    .await
                    .expect("connect to the copy")
            };
            let mut sessions = Sessions {
                caller: connect().await,
                worker: connect().await,
                other: connect().await,
            };
            let function: String = sqlx::query_scalar(
                "SELECT pg_get_functiondef('public.ensure_process_torrent_jobs'::regproc)",
            )
            .fetch_one(&mut sessions.other)
            .await
            .expect("the function of migration 38");
            (function, sessions)
        });
        Self {
            runtime,
            server,
            name,
            function,
            sessions: Mutex::new(sessions),
        }
    }

    fn call(&self, case: &Case) -> Did {
        let mut sessions = self.sessions.lock().unwrap_or_else(PoisonError::into_inner);
        self.runtime
            .block_on(sessions.call(&with_limits(&self.function, case), case))
            .expect("PostgreSQL does what the test itself asks")
    }

    fn drop(self) {
        drop(self.sessions);
        self.runtime.block_on(async {
            let mut admin = PgConnection::connect_with(&self.server)
                .await
                .expect("connect");
            sqlx::raw_sql(AssertSqlSafe(format!(
                r#"DROP DATABASE "{}" WITH (FORCE)"#,
                self.name
            )))
            .execute(&mut admin)
            .await
            .expect("drop the copy");
        });
    }
}

/// The function with other limits, and nothing else.
fn with_limits(function: &str, case: &Case) -> String {
    let mut function = function.to_owned();
    for (name, value, limit) in [
        ("max_copies", 100, case.copies),
        ("max_rounds", 1000, case.rounds),
    ] {
        let constant = |value| format!("{name} CONSTANT integer := {value};");
        let before = constant(value);
        assert_eq!(function.matches(&before).count(), 1, "{before}");
        function = function.replace(&before, &constant(limit));
    }
    function
}

fn name_of(case: &Case, fingerprint: &str) -> (usize, usize) {
    *(NAMES.get(fingerprint))
        .unwrap_or_else(|| panic!("a job that nobody asked for: {fingerprint}, {case:?}"))
}

const ACTIVE: &str = "status IN ('pending', 'retry')";

impl Sessions {
    async fn fill(&mut self, function: &str, case: &Case) -> sqlx::Result<()> {
        sqlx::raw_sql(AssertSqlSafe(format!("DELETE FROM queue_jobs; {function}")))
            .execute(&mut self.other)
            .await?;
        let column = |of: &dyn Fn(&Row) -> String| case.rows.iter().map(of).collect::<Vec<_>>();
        sqlx::query(
            "INSERT INTO queue_jobs (fingerprint, queue, status, payload, max_retries, run_after, \
               ran_at, archival_duration, created_at) \
             SELECT fingerprint, 'process_torrent', status::queue_job_status, payload::jsonb, 2, \
               now(), CASE WHEN status <> 'pending' THEN now() END, '7 days', now() \
             FROM unnest($1::text[], $2::text[], $3::text[]) AS row(fingerprint, status, payload)",
        )
        .bind(column(&|row| numbered(row.payload, row.number)))
        .bind(column(&|row| row.status.to_owned()))
        .bind(column(&|row| job(row.payload).payload))
        .execute(&mut self.other)
        .await?;
        Ok(())
    }

    async fn call(&mut self, function: &str, case: &Case) -> sqlx::Result<Did> {
        self.fill(function, case).await?;
        let running: Vec<_> = (case.rows.iter())
            .filter(|row| row.runs)
            .map(|row| numbered(row.payload, row.number))
            .collect();
        let mut worker = self.worker.begin().await?;
        sqlx::query(AssertSqlSafe(format!(
            "SELECT FROM queue_jobs WHERE fingerprint = ANY ($1) AND {ACTIVE} FOR UPDATE"
        )))
        .bind(&running)
        .execute(&mut *worker)
        .await?;

        let mut caller = self.caller.begin().await?;
        // The worker is this test, so a call that waits for it would wait forever.
        sqlx::raw_sql("SET LOCAL lock_timeout = '500ms'")
            .execute(&mut *caller)
            .await?;
        let jobs: Vec<_> = case.asked.iter().map(|payload| job(*payload)).collect();
        let result = ensure_jobs_after_commit(&mut caller, &jobs).await;
        let mut uncovered = Vec::new();
        let outcome = match result {
            Err(error) => {
                caller.rollback().await?;
                json!({ "raises": error_name(&error) })
            }
            Ok(()) => {
                let active: Vec<String> = sqlx::query_scalar(AssertSqlSafe(format!(
                    "SELECT fingerprint FROM queue_jobs WHERE {ACTIVE}"
                )))
                .fetch_all(&mut *caller)
                .await?;
                let before: BTreeSet<_> = (case.rows.iter())
                    .filter(|row| row.is_active())
                    .map(|row| (row.payload, row.number))
                    .collect();
                let added: BTreeSet<_> = (active.iter())
                    .map(|fingerprint| name_of(case, fingerprint))
                    .filter(|name| !before.contains(name))
                    .collect();
                // What the next worker could claim now, before the commit.
                let mut next = self.other.begin().await?;
                let free: Vec<String> = sqlx::query_scalar(AssertSqlSafe(format!(
                    "SELECT fingerprint FROM queue_jobs WHERE {ACTIVE} FOR UPDATE SKIP LOCKED"
                )))
                .fetch_all(&mut *next)
                .await?;
                next.rollback().await?;
                let free: BTreeSet<_> = (free.iter())
                    .map(|fingerprint| name_of(case, fingerprint))
                    .collect();
                uncovered.extend(case.asked.iter().copied().filter(|payload| {
                    let is_added = added.iter().any(|(of, _)| of == payload);
                    let is_locked = case.rows.iter().any(|row| {
                        row.payload == *payload
                            && row.is_active()
                            && !row.runs
                            && !free.contains(&(row.payload, row.number))
                    });
                    !is_added && !is_locked
                }));
                caller.commit().await?;
                json!({ "adds": added.iter().map(|(p, n)| json!([p.to_string(), n])).collect::<Vec<_>>() })
            }
        };
        worker.rollback().await?;

        let left: Vec<(String, String)> =
            sqlx::query_as("SELECT fingerprint, status::text FROM queue_jobs")
                .fetch_all(&mut self.other)
                .await?;
        let mut left: Vec<_> = (left.into_iter())
            .map(|(fingerprint, status)| {
                let (payload, number) = name_of(case, &fingerprint);
                (payload, number, status)
            })
            .collect();
        left.sort();
        Ok(Did {
            outcome,
            uncovered,
            left,
        })
    }
}

/// An error of the function in the words of the Lean program. Any other is
/// written out, and equals none of them.
fn error_name(error: &QueuePgError) -> String {
    let state = match error {
        QueuePgError::Database(error) => error.as_database_error().and_then(|error| error.code()),
        _ => None,
    };
    match state.as_deref() {
        Some("53400") => "copies".to_owned(),
        Some("QJ001") => "rounds".to_owned(),
        _ => error.to_string(),
    }
}

// The comparison.

fn ask(lean: &Definition, case: &Case) -> Value {
    let jobs: Vec<_> = (case.rows.iter())
        .filter(|row| row.is_active())
        .map(|row| json!([row.payload.to_string(), row.number, row.runs]))
        .collect();
    // The function takes them in the order of their fingerprints. The first that
    // reaches a limit decides which error it is.
    let mut asked = case.asked.clone();
    asked.sort_by_cached_key(|payload| numbered(*payload, 1));
    let asked: Vec<_> = asked.iter().map(ToString::to_string).collect();
    let mut answer = lean.ask(&json!({
        "copies": case.copies,
        "rounds": case.rounds,
        "jobs": jobs,
        "asked": asked,
    }));
    // Not `answer["adds"]`: on a mutable value that puts the key in when it is missing.
    if let Some(added) = answer.get_mut("adds").and_then(Value::as_array_mut) {
        added.sort_by_key(|job| (job[0].as_str().map(str::to_owned), job[1].as_u64()));
    }
    answer
}

/// The queue after a call that did this.
fn expected_left(case: &Case, outcome: &Value) -> Vec<(usize, usize, String)> {
    let before = (case.rows.iter()).map(|row| (row.payload, row.number, row.status.to_owned()));
    let added = (outcome["adds"].as_array().into_iter().flatten()).map(|job| {
        let payload = job[0].as_str().expect("a payload").parse();
        let number = job[1].as_u64().expect("a number");
        (
            payload.expect("one of ours"),
            usize::try_from(number).expect("64 bits"),
            "pending".to_owned(),
        )
    });
    let mut left: Vec<_> = before.chain(added).collect();
    left.sort();
    left
}

const KINDS: [&str; 17] = [
    "number 1 is added",
    "number 1 is added beside a copy that waits",
    "number 1 is added beside a copy that runs",
    "a copy is added after all others",
    "a copy is added in a gap",
    "a job that waits is enough",
    "one waits and has been tried before",
    "one waits, and another runs",
    "several wait",
    "one waits beyond the limit",
    "the limit of copies is reached",
    "the limit of rounds is reached",
    "an error after another job was added",
    "a payload that comes twice gets one job",
    "three copies in one call",
    "number 1 is added after one that has ended",
    "a copy is added, of a hundred that there may be",
];

/// What the call did, which is `outcome`.
fn kinds_of(case: &Case, outcome: &Value) -> BTreeSet<&'static str> {
    let mut kinds = BTreeSet::new();
    let mut when = |is: bool, kind| {
        if is {
            kinds.insert(kind);
        }
    };
    let number_of = |payload: usize| {
        let added = outcome["adds"].as_array()?;
        let name = payload.to_string();
        let job = added.iter().find(|job| job[0] == name)?;
        usize::try_from(job[1].as_u64()?).ok()
    };
    let asked: BTreeSet<_> = case.asked.iter().copied().collect();
    let mut copies = 0;
    for payload in asked.iter().copied() {
        let active: Vec<_> = (case.rows.iter())
            .filter(|row| row.payload == payload && row.is_active())
            .collect();
        let waiting: Vec<_> = active.iter().filter(|row| !row.runs).collect();
        let highest = active.iter().map(|row| row.number).max().unwrap_or(0);
        if let Some(number) = number_of(payload) {
            when(number == 1, "number 1 is added");
            when(
                number == 1 && waiting.iter().any(|row| row.number <= case.copies),
                "number 1 is added beside a copy that waits",
            );
            when(
                number == 1 && active.len() > waiting.len(),
                "number 1 is added beside a copy that runs",
            );
            when(
                number > highest && number > 1,
                "a copy is added after all others",
            );
            when(number < highest && number > 1, "a copy is added in a gap");
            when(
                number > 1 && !waiting.is_empty(),
                "one waits beyond the limit",
            );
            copies += usize::from(number > 1);
        } else if outcome["adds"].is_array() {
            when(true, "a job that waits is enough");
            when(
                waiting.iter().all(|row| row.status == "retry"),
                "one waits and has been tried before",
            );
            when(active.len() > waiting.len(), "one waits, and another runs");
            when(waiting.len() > 1, "several wait");
        }
    }
    when(
        outcome["raises"] == "copies",
        "the limit of copies is reached",
    );
    when(
        outcome["raises"] == "rounds",
        "the limit of rounds is reached",
    );
    when(
        outcome["raises"].is_string() && {
            // The first in the order of the call, if number 1 of it is free.
            let first = asked.iter().min_by_key(|payload| numbered(**payload, 1));
            let first = *first.expect("one is asked for");
            !(case.rows.iter())
                .any(|row| row.is_active() && (row.payload, row.number) == (first, 1))
        },
        "an error after another job was added",
    );
    let jobs_of = |payload: usize| {
        let (added, payload) = (outcome["adds"].as_array(), payload.to_string());
        let added = added.into_iter().flatten();
        added
            .filter(|job| job[0].as_str() == Some(&payload))
            .count()
    };
    when(
        asked.iter().any(|payload| {
            let times = case.asked.iter().filter(|other| *other == payload).count();
            times > 1 && jobs_of(*payload) == 1
        }),
        "a payload that comes twice gets one job",
    );
    when(copies >= 3, "three copies in one call");
    when(
        case.rows
            .iter()
            .any(|row| !row.is_active() && row.number == 1 && number_of(row.payload) == Some(1)),
        "number 1 is added after one that has ended",
    );
    when(
        copies > 0 && case.copies == 100,
        "a copy is added, of a hundred that there may be",
    );
    kinds
}

#[test]
#[ignore = "needs BITMAGNET_LEAN_ENSURE_JOB and BITMAGNET_QUEUE_TEST_DATABASE_URL"]
fn a_call_alone_does_what_the_lean_definition_does() {
    let lean = Definition::start("BITMAGNET_LEAN_ENSURE_JOB");
    let database = Database::copy();
    let report = run(
        &config("ensure_job", 3_000),
        case.with_shrink(shrink),
        |case: Case| {
            let expected = ask(&lean, &case);
            let did = database.call(&case);
            let left = expected_left(&case, &expected);
            let reason = if did.outcome != expected {
                "the call answers something else"
            } else if !did.uncovered.is_empty() {
                "a payload has no job that can be claimed"
            } else if did.left != left {
                "the queue has other jobs"
            } else {
                return Ok(Seen::from_iter(kinds_of(&case, &did.outcome)));
            };
            let shown =
                format!("{case:?}\n  lean: {expected}, and leaves {left:?}\n  real: {did:?}");
            Err(Refusal::new(reason, shown))
        },
    );
    database.drop();
    assert_agreed(&report, &KINDS);
}
