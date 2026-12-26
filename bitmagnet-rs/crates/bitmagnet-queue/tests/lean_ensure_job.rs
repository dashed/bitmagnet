//! A call of `ensure_process_torrent_jobs` does what its Lean definition does.
//!
//! The theorem `a_call_alone` in `bitmagnet-lean/Bitmagnet/Queue/EnsureJob.lean`
//! predicts added jobs or errors for an isolated call under the assumptions
//! in that file. Here the definition runs as a program beside the real call on
//! generated queues: jobs that wait, that run, that another caller holds, that have
//! failed once, that have ended, and as many copies as a payload may have. Half of
//! the calls ask with `due_now`, and some name a job that their own transaction has
//! claimed. The comparison also tries a case outside the theorem, where a
//! different caller holds a row FOR SHARE during a due_now call. The look
//! skips that row. Most cases lower the two limits in the function.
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
    ensure_jobs_after_commit, ensure_jobs_due_now, fingerprint, process_torrent_job,
    ProcessTorrentParams, ProtocolId, QueueJob, QueueJobOptions, QueuePgError,
};
use lean_program::{assert_agreed, config, Definition};
use serde_json::{json, Value};
use sqlx::postgres::PgConnectOptions;
use sqlx::{AssertSqlSafe, Connection as _, PgConnection};
use tokio::runtime::Runtime;

/// Who has a row, from before the call until after it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Holder {
    Nobody,
    /// It runs the job.
    Worker,
    /// It has found the job waiting, and holds it `FOR SHARE`.
    Caller,
    /// The transaction of the call itself has claimed it, and the call names it. No case has two.
    Itself,
}

/// A row of the queue, for one of the payloads.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct Row {
    payload: usize,
    /// Which copy it is. The job itself is number 1.
    number: usize,
    status: String,
    retries: i32,
    /// In hours from now.
    due_in: i32,
    priority: i32,
}

impl Row {
    fn is_active(&self) -> bool {
        matches!(self.status.as_str(), "pending" | "retry")
    }
}

#[derive(Debug, Clone)]
struct Case {
    copies: usize,
    rounds: usize,
    rows: Vec<(Row, Holder)>,
    asked: Vec<usize>,
    due_now: bool,
}

impl Case {
    /// Whether a look passes over what this one has.
    fn is_passed(&self, holder: Holder) -> bool {
        match holder {
            Holder::Nobody => false,
            Holder::Worker | Holder::Itself => true,
            Holder::Caller => self.due_now,
        }
    }

    /// The job that the call names.
    fn named(&self) -> Option<&Row> {
        let named = |(_, holder): &&(Row, Holder)| *holder == Holder::Itself;
        self.rows.iter().find(named).map(|(row, _)| row)
    }
}

const PAYLOADS: usize = 4;

/// The priority with which each payload is asked for.
const PRIORITIES: [i32; PAYLOADS] = [0, 10, 10, -3];

/// The payloads share torrents, which must not matter.
fn job(payload: usize) -> QueueJob {
    let torrents: &[u8] = [&[1][..], &[2], &[1, 2], &[3]][payload];
    let params = ProcessTorrentParams {
        info_hashes: (torrents.iter())
            .map(|torrent| ProtocolId::from_bytes([*torrent; 20]))
            .collect(),
        ..ProcessTorrentParams::default()
    };
    let options = QueueJobOptions::default().with_priority(PRIORITIES[payload]);
    process_torrent_job(&params, options).expect("a job")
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
        // No two are due in the same hour, or PostgreSQL could take either. None is
        // due now, as a new one is.
        let (step, shift) = (g.int(1..=210), g.int(0..=210));
        let due_in = |number: usize| {
            let hours = i32::try_from((number * step + shift) % 211).expect("a few") - 100;
            hours + i32::from(hours >= 0)
        };
        for number in 1..=copies + 1 {
            let (there, runs) = match number.cmp(&copies) {
                _ if !busy => any,
                Ordering::Less => (1.0, 1.0),
                Ordering::Equal => (0.0, 0.0),
                Ordering::Greater => (0.5, 0.0),
            };
            let row = |status: &str, retries, priority| Row {
                payload,
                number,
                status: status.to_owned(),
                retries,
                due_in: due_in(number),
                priority,
            };
            if g.bool_with(there) {
                let (status, retries) = *g.pick(&[("pending", 0), ("retry", 1), ("retry", 2)]);
                let holder = if g.bool_with(runs) {
                    Holder::Worker
                } else {
                    *g.pick(&[Holder::Nobody, Holder::Nobody, Holder::Caller])
                };
                rows.push((row(status, retries, *g.pick(&[-5, 5, 20])), holder));
            }
            if !many && g.bool_with(0.15) {
                let status = *g.pick(&["processed", "failed"]);
                rows.push((row(status, 2, 0), Holder::Nobody));
            }
        }
    }
    // A worker that puts its own job back asks for the same payload again, so one of those.
    let asked: Vec<_> = (0..g.int(1..=5)).map(|_| g.int(0..=PAYLOADS - 1)).collect();
    if g.bool_with(0.3) {
        let own = *g.pick(&asked);
        let mut its = (rows.iter_mut()).filter(|(row, _)| row.payload == own && row.is_active());
        if let Some((_, holder)) = its.next() {
            *holder = Holder::Itself;
        }
        // Another one that waits is enough then, and by chance there seldom is one.
        if g.bool_with(0.4) {
            if let Some((_, holder)) = its.next() {
                *holder = Holder::Nobody;
            }
        }
    }
    Case {
        copies,
        rounds,
        rows,
        asked,
        due_now: g.bool_with(0.5),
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
        fewer.rows.retain(|(row, _)| row.payload != payload);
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
    /// Another caller.
    holder: PgConnection,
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
    left: Vec<Row>,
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
                holder: connect().await,
                other: connect().await,
            };
            let function: String = sqlx::query_scalar(
                "SELECT pg_get_functiondef('public.ensure_process_torrent_jobs'::regproc)",
            )
            .fetch_one(&mut sessions.other)
            .await
            .expect("the function of the migration");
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

/// What the test compares of a row, with its fingerprint first. A test takes less than half an hour, so the hours are whole ones.
const ROW: &str = "fingerprint, status::text, retries::integer, \
    round(extract(epoch FROM run_after - now()) / 3600)::integer, priority";

impl Sessions {
    async fn fill(&mut self, function: &str, case: &Case) -> sqlx::Result<()> {
        sqlx::raw_sql(AssertSqlSafe(format!("DELETE FROM queue_jobs; {function}")))
            .execute(&mut self.other)
            .await?;
        let rows = || case.rows.iter().map(|(row, _)| row);
        sqlx::query(
            "INSERT INTO queue_jobs (fingerprint, queue, status, payload, retries, max_retries, \
               run_after, priority, ran_at, archival_duration, created_at) \
             SELECT fingerprint, 'process_torrent', status::queue_job_status, payload::jsonb, retries, 2, \
               now() + make_interval(hours => due_in), priority, \
               CASE WHEN status <> 'pending' THEN now() END, '7 days', now() \
             FROM unnest($1::text[], $2::text[], $3::text[], $4::integer[], $5::integer[], $6::integer[]) \
               AS row(fingerprint, status, payload, retries, due_in, priority)",
        )
        .bind(rows().map(|row| numbered(row.payload, row.number)).collect::<Vec<_>>())
        .bind(rows().map(|row| row.status.clone()).collect::<Vec<_>>())
        .bind(rows().map(|row| job(row.payload).payload).collect::<Vec<_>>())
        .bind(rows().map(|row| row.retries).collect::<Vec<_>>())
        .bind(rows().map(|row| row.due_in).collect::<Vec<_>>())
        .bind(rows().map(|row| row.priority).collect::<Vec<_>>())
        .execute(&mut self.other)
        .await?;
        Ok(())
    }

    async fn call(&mut self, function: &str, case: &Case) -> sqlx::Result<Did> {
        self.fill(function, case).await?;
        let (mut worker, mut holder) = (self.worker.begin().await?, self.holder.begin().await?);
        for (session, who, lock) in [
            (&mut worker, Holder::Worker, "UPDATE"),
            (&mut holder, Holder::Caller, "SHARE"),
        ] {
            let has: Vec<_> = (case.rows.iter())
                .filter(|(_, holder)| *holder == who)
                .map(|(row, _)| numbered(row.payload, row.number))
                .collect();
            sqlx::query(AssertSqlSafe(format!(
                "SELECT FROM queue_jobs WHERE fingerprint = ANY ($1) AND {ACTIVE} FOR {lock}"
            )))
            .bind(&has)
            .execute(&mut **session)
            .await?;
        }

        let mut caller = self.caller.begin().await?;
        // The worker is this test, so a call that waits for it would wait forever.
        sqlx::raw_sql("SET LOCAL lock_timeout = '500ms'")
            .execute(&mut *caller)
            .await?;
        let jobs: Vec<_> = case.asked.iter().map(|payload| job(*payload)).collect();
        let result = if let Some(row) = case.named() {
            let claimed: String = sqlx::query_scalar(AssertSqlSafe(format!(
                "SELECT fingerprint FROM queue_jobs WHERE fingerprint = $1 AND {ACTIVE} FOR UPDATE"
            )))
            .bind(numbered(row.payload, row.number))
            .fetch_one(&mut *caller)
            .await?;
            // Only a worker's claim may name a job, and that never asks with `due_now`.
            // The function takes both, so this calls it directly.
            sqlx::query(
                "SELECT public.ensure_process_torrent_jobs(\
                   $1, array_fill(now(), ARRAY[cardinality($1)]), $2, \
                   array_fill(2, ARRAY[cardinality($1)]), now(), due_now => $3, claimed_fingerprint => $4)",
            )
            .bind(
                jobs.iter()
                    .map(|job| job.payload.clone())
                    .collect::<Vec<_>>(),
            )
            .bind(jobs.iter().map(|job| job.priority).collect::<Vec<_>>())
            .bind(case.due_now)
            .bind(claimed)
            .execute(&mut *caller)
            .await
            .map(drop)
            .map_err(Into::into)
        } else if case.due_now {
            match ensure_jobs_due_now(&jobs) {
                Ok(asks) => asks
                    .execute(&mut *caller)
                    .await
                    .map(drop)
                    .map_err(Into::into),
                Err(refused) => Err(refused),
            }
        } else {
            ensure_jobs_after_commit(&mut caller, &jobs).await
        };
        // The locks that are left are those of the worker and of this call.
        holder.rollback().await?;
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
                    .filter(|(row, _)| row.is_active())
                    .map(|(row, _)| (row.payload, row.number))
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
                    let is_locked = case.rows.iter().any(|(row, holder)| {
                        row.payload == *payload
                            && row.is_active()
                            && !matches!(holder, Holder::Worker | Holder::Itself)
                            && !free.contains(&(row.payload, row.number))
                    });
                    !is_added && !is_locked
                }));
                caller.commit().await?;
                json!({ "adds": added.iter().map(|(p, n)| json!([p.to_string(), n])).collect::<Vec<_>>() })
            }
        };
        worker.rollback().await?;

        let left: Vec<(String, String, i32, i32, i32)> =
            sqlx::query_as(AssertSqlSafe(format!("SELECT {ROW} FROM queue_jobs")))
                .fetch_all(&mut self.other)
                .await?;
        // The theorems are about jobs without a deadline.
        let with_a_deadline: i64 =
            sqlx::query_scalar("SELECT count(*) FROM queue_jobs WHERE deadline IS NOT NULL")
                .fetch_one(&mut self.other)
                .await?;
        assert_eq!(with_a_deadline, 0, "a job got a deadline");
        let mut left: Vec<_> = (left.into_iter())
            .map(|(fingerprint, status, retries, due_in, priority)| {
                let (payload, number) = name_of(case, &fingerprint);
                Row {
                    payload,
                    number,
                    status,
                    retries,
                    due_in,
                    priority,
                }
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

/// Lean's times are not negative.
const NOW: i32 = 1_000;

fn ask(lean: &Definition, case: &Case) -> Value {
    let jobs: Vec<_> = (case.rows.iter())
        .filter(|(row, _)| row.is_active())
        .map(|(row, holder)| {
            json!([
                row.payload.to_string(),
                row.number,
                case.is_passed(*holder),
                row.status == "pending",
                row.retries,
                NOW + row.due_in,
                row.priority
            ])
        })
        .collect();
    // The function takes them in the order of their fingerprints. The first that
    // reaches a limit decides which error it is.
    let mut asked = case.asked.clone();
    asked.sort_by_cached_key(|payload| numbered(*payload, 1));
    let asked: Vec<_> = (asked.iter())
        .map(|payload| json!([payload.to_string(), NOW, PRIORITIES[*payload]]))
        .collect();
    lean.ask(&json!({
        "copies": case.copies,
        "rounds": case.rounds,
        "dueNow": case.due_now,
        "jobs": jobs,
        "asked": asked,
    }))
}

/// Only the outcome, with what it adds in the order of the test.
fn outcome_of(mut answer: Value) -> Value {
    if let Some(answer) = answer.as_object_mut() {
        answer.remove("jobs");
    }
    // Not `answer["adds"]`: on a mutable value that puts the key in when it is missing.
    if let Some(added) = answer.get_mut("adds").and_then(Value::as_array_mut) {
        added.sort_by_key(|job| (job[0].as_str().map(str::to_owned), job[1].as_u64()));
    }
    answer
}

/// The queue after a call that Lean answers like this. An error leaves it as it was.
fn expected_left(case: &Case, answer: &Value) -> Vec<Row> {
    let before = case.rows.iter().map(|(row, _)| row);
    let mut left: Vec<_> = if let Some(jobs) = answer["jobs"].as_array() {
        let active = jobs.iter().map(|job| {
            let (payload, number, _, is_pending, retries, after, priority): (
                String,
                usize,
                bool,
                bool,
                i32,
                i32,
                i32,
            ) = serde_json::from_value(job.clone()).expect("a job");
            Row {
                payload: payload.parse().expect("one of ours"),
                number,
                status: if is_pending { "pending" } else { "retry" }.to_owned(),
                retries,
                due_in: after - NOW,
                priority,
            }
        });
        (before.filter(|row| !row.is_active()).cloned())
            .chain(active)
            .collect()
    } else {
        before.cloned().collect()
    };
    left.sort();
    left
}

const KINDS: [&str; 29] = [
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
    "a job becomes due",
    "a job that is due keeps its time",
    "a job keeps its better priority",
    "a job gets a better priority",
    "a job gets its tries back",
    "of several, the first that is due",
    "a copy beside one that a caller holds",
    "one waits, and another caller holds it too",
    "a retry stays where it is",
    "a copy beside the job that the call names",
    "a copy that is due now, beside the job that the call names",
    "the call names a job, and another one waits",
];

/// What the call did, which is `outcome`, and what it left in the queue.
fn kinds_of(case: &Case, outcome: &Value, left: &[Row]) -> BTreeSet<&'static str> {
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
            .filter(|(row, _)| row.payload == payload && row.is_active())
            .collect();
        let waiting: Vec<_> = (active.iter())
            .filter(|(_, holder)| !case.is_passed(*holder))
            .map(|(row, _)| row)
            .collect();
        let is_held = active.iter().any(|(_, holder)| *holder == Holder::Caller);
        let highest = active.iter().map(|(row, _)| row.number).max().unwrap_or(0);
        // One beyond the limit is in no look anyway.
        let is_named =
            (case.named()).is_some_and(|row| row.payload == payload && row.number <= case.copies);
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
            when(
                number > 1 && case.due_now && is_held,
                "a copy beside one that a caller holds",
            );
            when(
                number > 1 && is_named && !case.due_now,
                "a copy beside the job that the call names",
            );
            when(
                number > 1 && is_named && case.due_now,
                "a copy that is due now, beside the job that the call names",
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
            when(is_named, "the call names a job, and another one waits");
            let first = (waiting.iter())
                .filter(|row| row.number <= case.copies)
                .min_by_key(|row| row.due_in)
                .expect("the one that is enough");
            let after = (left.iter())
                .find(|row| row.is_active() && (row.payload, row.number) == (payload, first.number))
                .expect("it is still there");
            if case.due_now {
                when(after.due_in < first.due_in, "a job becomes due");
                when(first.due_in < 0, "a job that is due keeps its time");
                when(
                    first.priority < PRIORITIES[payload],
                    "a job keeps its better priority",
                );
                when(
                    after.priority < first.priority,
                    "a job gets a better priority",
                );
                when(after.retries < first.retries, "a job gets its tries back");
                when(waiting.len() > 1, "of several, the first that is due");
            } else {
                when(is_held, "one waits, and another caller holds it too");
                when(first.status == "retry", "a retry stays where it is");
            }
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
                .any(|(row, _)| row.is_active() && (row.payload, row.number) == (first, 1))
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
        case.rows.iter().any(|(row, _)| {
            !row.is_active() && row.number == 1 && number_of(row.payload) == Some(1)
        }),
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
            let answer = ask(&lean, &case);
            let left = expected_left(&case, &answer);
            let expected = outcome_of(answer);
            let did = database.call(&case);
            let reason = if did.outcome != expected {
                "the call answers something else"
            } else if !did.uncovered.is_empty() {
                "a payload has no job that can be claimed"
            } else if did.left != left {
                "the queue has other jobs"
            } else {
                return Ok(Seen::from_iter(kinds_of(&case, &did.outcome, &did.left)));
            };
            let shown =
                format!("{case:?}\n  lean: {expected}, and leaves {left:?}\n  real: {did:?}");
            Err(Refusal::new(reason, shown))
        },
    );
    database.drop();
    assert_agreed(&report, &KINDS);
}
