//! The cleanup of finished jobs: Go's cleaner and the Rust worker's delete the
//! same ones.
//!
//! Ephyra generates jobs: in every status, with every kind of time or none, kept
//! for any duration, and most of them close to the moment at which their time is
//! up. Some are locked by somebody else. Go's real cleaner sweeps them, and then
//! the real worker loop sweeps the same rows again. The clock stands still for
//! both. [`Job::goes`] says what has to go, without asking PostgreSQL.
//!
//! Needs the Go oracle and a PostgreSQL server, where Go creates the database:
//!
//! ```sh
//! go test -tags integration -c -o /tmp/cleanuporacle ./internal/queue/server
//! BITMAGNET_CLEANUP_ORACLE=/tmp/cleanuporacle POSTGRES_DSN=postgres://... \
//!   cargo test -p bitmagnet-live-parity --test cleanup_parity -- --ignored
//! ```

use std::cmp::max;
use std::collections::BTreeMap;
use std::ops::ControlFlow;
use std::sync::Mutex;
use std::time::Duration;

use bitmagnet_campaign::prelude::*;
use bitmagnet_campaign::{assert_seen, run, Refusal, Seen};
use bitmagnet_live_parity::oracle::GoProcess;
use bitmagnet_queue::worker::{work, Pace, QueueWork, WorkerCounts};
use bitmagnet_queue::{Claim, Cleanup, DequeuedJob, JobVerdict, PROCESS_TORRENT_BATCH};
use prometheus::Registry;
use sqlx::postgres::types::PgInterval;
use sqlx::postgres::PgPoolOptions;
use sqlx::{PgConnection, PgPool, Row as _};
use tokio::runtime::Runtime;

const SECOND: i64 = 1_000_000;
const DAY: i64 = 24 * 60 * 60 * SECOND;
const YEAR: i64 = 365 * DAY;

/// When a job ran, or could have, in microseconds from now. In this order.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Time {
    /// PostgreSQL's `-infinity`.
    Never,
    At(i64),
    /// PostgreSQL's `infinity`.
    AtLast,
}

/// PostgreSQL's `interval`. It has 30 days in a month and 24 hours in a day
/// where it compares two of them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Kept {
    months: i32,
    days: i32,
    microseconds: i64,
}

const fn kept(months: i32, days: i32, microseconds: i64) -> Kept {
    Kept {
        months,
        days,
        microseconds,
    }
}

impl Kept {
    fn microseconds(self) -> i128 {
        let days = i128::from(self.months) * 30 + i128::from(self.days);
        days * i128::from(DAY) + i128::from(self.microseconds)
    }
}

#[derive(Clone, Debug, PartialEq)]
struct Job {
    status: &'static str,
    created_at: Time,
    run_after: Time,
    ran_at: Option<Time>,
    kept: Kept,
    /// Somebody has it locked during the first sweep.
    locked: bool,
    /// There are so many jobs like this.
    times: i32,
}

impl Job {
    /// From when it is kept.
    fn finished_at(&self) -> Time {
        self.ran_at.unwrap_or(max(self.run_after, self.created_at))
    }

    /// For how long its time has been up, in microseconds. Below 0 it is not.
    fn overdue(&self) -> Option<i128> {
        let is_finished = matches!(self.status, "processed" | "failed");
        match self.finished_at() {
            Time::At(at) if is_finished => Some(-i128::from(at) - self.kept.microseconds()),
            _ => None,
        }
    }

    fn goes(&self) -> bool {
        self.overdue().is_some_and(|overdue| overdue > 0)
    }
}

const DURATIONS: &[(u32, Kept)] = &[
    // What the producers use.
    (4, kept(0, 0, 7 * DAY)),
    (4, kept(0, 7, 0)),
    (2, kept(0, 0, 0)),
    (2, kept(0, 0, 1)),
    (2, kept(0, 0, 3600 * SECOND)),
    (2, kept(1, 0, 0)),
    (1, kept(1, -1, 5)),
    (1, kept(0, 0, -SECOND)),
    (1, kept(-2, 0, 0)),
    // Up to after PostgreSQL's last date, and before its first one.
    (1, kept(12 * 300_000, 0, 0)),
    (1, kept(i32::MAX - 1, i32::MAX, i64::MAX)),
    (1, kept(i32::MIN + 1, i32::MIN, i64::MIN)),
];

fn time(g: &mut Source) -> Time {
    match g.int(0..12) {
        0 => Time::Never,
        1 => Time::AtLast,
        2 => Time::At(-6_700 * YEAR),
        3 => Time::At(290_000 * YEAR),
        4..8 => Time::At(-g.int(0..=30 * DAY)),
        _ => Time::At(g.int(-DAY..=DAY)),
    }
}

fn job(g: &mut Source) -> Job {
    let kept = *g.weighted(DURATIONS);
    let mut job = Job {
        status: g.pick(&[
            "pending",
            "retry",
            "processed",
            "processed",
            "failed",
            "failed",
        ]),
        created_at: time(g),
        run_after: time(g),
        ran_at: g.bool_with(0.7).then(|| time(g)),
        kept,
        locked: g.bool_with(0.15),
        times: *g.weighted(&[(120, 1), (1, 999), (1, 1_000), (1, 1_001), (1, 2_000)]),
    };
    if g.bool_with(0.6) {
        // Close to when its time is up, if PostgreSQL has a date for that.
        let off = *g.pick(&[-SECOND, -1, 0, 0, 1, SECOND]);
        let at = i128::from(off) - kept.microseconds();
        if let Some(at) = i64::try_from(at)
            .ok()
            .filter(|at| (-6_700 * YEAR..290_000 * YEAR).contains(at))
        {
            if job.ran_at.is_some() {
                job.ran_at = Some(Time::At(at));
            } else if g.bool() {
                job.run_after = Time::At(at);
                job.created_at = Time::At(at - g.int(0..=DAY));
            } else {
                job.created_at = Time::At(at);
                job.run_after = Time::At(at - g.int(0..=DAY));
            }
        }
    }
    job
}

fn jobs(g: &mut Source) -> Vec<Job> {
    (0..g.int(1..=8)).map(|_| job(g)).collect()
}

/// Fewer jobs first, and then plainer ones.
fn shrink_jobs(
    jobs: &[Job],
    visit: &mut dyn FnMut(Vec<Job>) -> ControlFlow<()>,
) -> ControlFlow<()> {
    for at in 0..jobs.len() {
        let mut fewer = jobs.to_vec();
        fewer.remove(at);
        visit(fewer)?;
    }
    for at in 0..jobs.len() {
        let plain = |change: &dyn Fn(&mut Job)| {
            let mut plainer = jobs.to_vec();
            change(&mut plainer[at]);
            plainer
        };
        for plainer in [
            plain(&|job| job.times = 1),
            plain(&|job| job.times = job.times.min(1_001)),
            plain(&|job| job.locked = false),
            plain(&|job| job.status = "processed"),
            plain(&|job| job.kept = kept(0, 0, SECOND)),
            plain(&|job| job.created_at = Time::At(-2 * SECOND)),
            plain(&|job| job.run_after = Time::At(-2 * SECOND)),
            plain(&|job| job.ran_at = Some(Time::At(-2 * SECOND))),
        ] {
            if plainer != *jobs {
                visit(plainer)?;
            }
        }
    }
    ControlFlow::Continue(())
}

/// How many of each job are left.
type Left = BTreeMap<i32, i64>;

/// What a sweep of the Rust worker says about itself.
#[derive(Debug)]
struct Said {
    deleted: f64,
    oldest_overdue: f64,
    failures: f64,
}

struct Sides {
    runtime: Runtime,
    go: Mutex<GoProcess>,
    db: PgPool,
    /// Only the worker uses these connections. What is left is read over `db`.
    worker: PgPool,
    /// The definition of Rust's function, with the clock that stands still.
    sweep: String,
}

/// An idle worker: the generated jobs are in no queue that it knows.
struct Idle;

impl QueueWork for Idle {
    fn claim(&self) -> Claim<'_> {
        Claim::Next(PROCESS_TORRENT_BATCH)
    }

    async fn handle(&self, job: DequeuedJob) -> JobVerdict {
        unreachable!("{job:?} is in the batch queue")
    }
}

const PACE: Pace = Pace {
    check_interval: Duration::from_secs(3600),
    check_jitter: Duration::ZERO,
    job_timeout: Duration::from_secs(1),
    // A batch may take half of it.
    stop_grace: Duration::from_secs(4),
};

fn value(registry: &Registry, name: &str) -> f64 {
    let family = registry.gather().into_iter().find(|f| f.name() == name);
    let metrics = family.unwrap_or_else(|| panic!("no metric {name}"));
    (metrics.get_metric().iter())
        .map(|metric| metric.get_gauge().value() + metric.get_counter().value())
        .sum()
}

fn changed(sweep: &str, from: &str, to: &str) -> String {
    assert!(sweep.contains(from), "{from:?} in {sweep}");
    sweep.replace(from, to)
}

impl Sides {
    fn start() -> Self {
        let runtime = Runtime::new().expect("a runtime");
        let mut go = GoProcess::start(
            "BITMAGNET_CLEANUP_ORACLE",
            "-tags integration ./internal/queue/server",
            "TestCleanupOracle",
            ("BITMAGNET_CLEANUP_ORACLE_SERVE", "1"),
        )
        .expect("start the Go oracle");
        let url: String = go.read().expect("the database");
        let connect = |connections| {
            let connecting = PgPoolOptions::new().max_connections(connections);
            runtime.block_on(connecting.connect(&url)).expect("connect")
        };
        let (db, worker) = (connect(3), connect(2));
        let sweep: String = runtime.block_on(async {
            // The statement has its snapshot when it first looks at the clock. A test can
            // hold it there.
            sqlx::raw_sql(
                "CREATE SCHEMA clock; \
                 CREATE FUNCTION clock.now() RETURNS timestamptz LANGUAGE plpgsql STABLE AS $$ \
                 BEGIN \
                   PERFORM pg_catalog.pg_advisory_xact_lock_shared(33); \
                   RETURN timestamptz '2028-02-29 01:30:00.000005+00'; \
                 END $$",
            )
            .execute(&db)
            .await
            .expect("stop the clock");
            sqlx::query_scalar(
                "SELECT pg_get_functiondef('public.queue_delete_overdue_jobs()'::regprocedure)",
            )
            .fetch_one(&db)
            .await
            .expect("read Rust's function")
        });
        let sides = Self {
            runtime,
            go: Mutex::new(go),
            db,
            worker,
            sweep: changed(&sweep, "pg_catalog.now()", "clock.now()"),
        };
        sides.define(&sides.sweep);
        sides
    }

    /// Rust's function is this from now on.
    fn define(&self, sweep: &str) {
        let sweep = sqlx::raw_sql(sqlx::AssertSqlSafe(sweep.to_owned()));
        self.runtime
            .block_on(sweep.execute(&self.db))
            .expect("change Rust's function");
    }

    /// What PostgreSQL says to the same jobs now, when nobody has locked any.
    fn error_of_a_sweep(&self) -> Option<String> {
        let sweep = sqlx::raw_sql("SELECT FROM public.queue_delete_overdue_jobs()");
        let error = self.runtime.block_on(sweep.execute(&self.db)).err()?;
        Some(match error.as_database_error() {
            Some(error) => error.message().to_owned(),
            None => error.to_string(),
        })
    }

    async fn fill(&self, jobs: &[Job]) {
        sqlx::query("TRUNCATE queue_jobs")
            .execute(&self.db)
            .await
            .expect("empty the queue");
        let interval = |microseconds| PgInterval {
            months: 0,
            days: 0,
            microseconds,
        };
        for (number, job) in (0_i32..).zip(jobs) {
            // An infinite time and an offset from now. One of the two is null.
            let time = |time| match time {
                Time::Never => (Some("-infinity"), None),
                Time::AtLast => (Some("infinity"), None),
                Time::At(at) => (None, Some(interval(at))),
            };
            let (created, run) = (time(job.created_at), time(job.run_after));
            let ran = job.ran_at.map_or((None, None), time);
            sqlx::query(
                "INSERT INTO queue_jobs (id, fingerprint, queue, status, payload, \
                   created_at, run_after, ran_at, archival_duration) \
                 SELECT $1 || '/' || copy, $1 || '/' || copy, 'cleanup_parity', \
                   $2::queue_job_status, '{}', \
                   coalesce($3::timestamptz, clock.now() + $4), \
                   coalesce($5::timestamptz, clock.now() + $6), \
                   coalesce($7::timestamptz, clock.now() + $8), $9 \
                 FROM generate_series(1, $10) AS copy",
            )
            .bind(number.to_string())
            .bind(job.status)
            .bind(created.0)
            .bind(created.1)
            .bind(run.0)
            .bind(run.1)
            .bind(ran.0)
            .bind(ran.1)
            .bind(PgInterval {
                months: job.kept.months,
                days: job.kept.days,
                microseconds: job.kept.microseconds,
            })
            .bind(job.times)
            .execute(&self.db)
            .await
            .unwrap_or_else(|error| panic!("add {job:?}: {error}"));
        }
    }

    async fn left(&self) -> Left {
        sqlx::query(
            "SELECT split_part(id, '/', 1)::integer AS number, count(*) AS count \
             FROM queue_jobs GROUP BY 1",
        )
        .fetch_all(&self.db)
        .await
        .expect("read the queue")
        .into_iter()
        .map(|row| (row.get("number"), row.get("count")))
        .collect()
    }

    /// Two sweeps of one side: the first while somebody has locked some of the
    /// jobs, and the second once these are free. Returns what each left.
    fn sweep_twice(&self, jobs: &[Job], sweep: &dyn Fn()) -> [Left; 2] {
        self.runtime.block_on(self.fill(jobs));
        let locked: Vec<String> = (0..)
            .zip(jobs)
            .filter(|(_, job)| job.locked)
            .map(|(number, _): (i32, _)| number.to_string())
            .collect();
        let lock = self.runtime.block_on(async {
            let mut lock = self.db.begin().await.expect("begin");
            sqlx::query(
                "SELECT FROM queue_jobs WHERE split_part(id, '/', 1) = ANY ($1) FOR UPDATE",
            )
            .bind(&locked)
            .execute(&mut *lock)
            .await
            .expect("lock some jobs");
            lock
        });
        sweep();
        let first = self.runtime.block_on(async {
            let left = self.left().await;
            lock.rollback().await.expect("let go of the locks");
            left
        });
        sweep();
        [first, self.runtime.block_on(self.left())]
    }

    fn go_sweeps(&self) -> Option<String> {
        let mut go = self.go.lock().expect("the Go oracle failed earlier");
        go.ask("sweep").expect("a sweep of Go's cleaner")
    }

    /// The worker loop with the cleanup, until its first sweep is over.
    fn rust_sweeps(&self) -> Said {
        let registry = Registry::new();
        let cleanup = Cleanup::register(&registry).expect("the cleanup's metrics");
        let counts = WorkerCounts::register(&registry, "idle").expect("the loop's metrics");
        let value = |name: &str| value(&registry, &format!("bitmagnet_queue_cleanup_{name}"));
        let ended = async {
            while value("last_success_timestamp_seconds") + value("failures_total") == 0.0 {
                tokio::time::sleep(Duration::from_micros(200)).await;
            }
        };
        self.runtime.block_on(async {
            let dropped = work(&self.worker, &Idle, &PACE, &counts, Some(&cleanup), ended).await;
            assert_eq!(dropped, None);
        });
        Said {
            deleted: value("deleted_jobs_total"),
            oldest_overdue: value("oldest_overdue_seconds"),
            failures: value("failures_total"),
        }
    }
}

/// What must be left if these jobs go.
fn without(jobs: &[Job], goes: impl Fn(&Job) -> bool) -> Left {
    (0..)
        .zip(jobs)
        .filter(|(_, job)| !goes(job))
        .map(|(number, job)| (number, i64::from(job.times)))
        .collect()
}

/// What the worker has to say about a sweep in which these jobs go: how many, and
/// by how many seconds the first was overdue. `None` if one was kept for years.
/// PostgreSQL has 365.25 days in a year if it is asked for seconds.
fn has_to_say(gone: &[&Job]) -> (f64, Option<f64>) {
    let deleted = gone.iter().map(|job| f64::from(job.times)).sum();
    let overdue = gone
        .iter()
        .map(|job| job.overdue().expect("it is") as f64 / 1e6);
    let in_years = gone.iter().any(|job| job.kept.months.abs() >= 12);
    (deleted, (!in_years).then(|| overdue.fold(0.0, f64::max)))
}

const GO_IS_WRONG: &str = "Go leaves other jobs";
const RUST_IS_WRONG: &str = "Rust leaves other jobs";
/// It then deletes nothing. So this is no evidence that Rust chooses the wrong jobs.
const RUST_FAILS: &str = "a sweep of Rust fails";

/// What the worker did, if both sides left the jobs that have to be left.
fn judge(sides: &Sides, jobs: &[Job]) -> Result<Seen, Refusal> {
    let expected = [
        without(jobs, |job| job.goes() && !job.locked),
        without(jobs, Job::goes),
    ];
    let mut wrong = Vec::new();
    let go = sides.sweep_twice(jobs, &|| {
        if let Some(error) = sides.go_sweeps() {
            println!("Go: {error}");
        }
    });
    if go != expected {
        let left = format!("{go:?}, not {expected:?}");
        wrong.push(Refusal::new(GO_IS_WRONG, left));
    }
    let said = Mutex::new(Vec::new());
    let rust = sides.sweep_twice(jobs, &|| said.lock().unwrap().push(sides.rust_sweeps()));
    let said = said.into_inner().unwrap();
    if said.iter().any(|said| said.failures > 0.0) {
        wrong.push(Refusal::new(RUST_FAILS, format!("{said:?}")));
    }
    if rust != expected {
        let left = format!("{rust:?}, not {expected:?}");
        wrong.push(Refusal::new(RUST_IS_WRONG, left));
    }
    for (said, locked) in said.iter().zip([false, true]) {
        let gone: Vec<&Job> = (jobs.iter())
            .filter(|job| job.goes() && job.locked == locked)
            .collect();
        let (deleted, oldest) = has_to_say(&gone);
        let is_oldest = |oldest: f64| (said.oldest_overdue - oldest).abs() <= oldest * 1e-9;
        if said.deleted != deleted || !oldest.is_none_or(is_oldest) {
            let said = format!("{said:?}, not {deleted}, {oldest:?}");
            wrong.push(Refusal::new("Rust says something else of a sweep", said));
        }
    }
    Refusal::of(wrong)?;
    Ok(describe(jobs, &rust))
}

/// What the worker did with the jobs, by what each of its two sweeps left of them.
fn describe(jobs: &[Job], [first, second]: &[Left; 2]) -> Seen {
    let are = |left: &Left, wanted: fn(&Job) -> i64, is: &dyn Fn(&Job) -> bool| {
        let left = |number| left.get(&number).copied().unwrap_or_default();
        (0..)
            .zip(jobs)
            .any(|(number, job)| is(job) && left(number) == wanted(job))
    };
    let all = |job: &Job| i64::from(job.times);
    let goes = |is: &dyn Fn(&Job) -> bool| are(second, |_| 0, is);
    let stays = |is: &dyn Fn(&Job) -> bool| are(second, all, is);

    let undated = |job: &Job| job.ran_at.is_none();
    let finished = |job: &Job| matches!(job.status, "processed" | "failed");
    let endless = |job: &Job| !matches!(job.finished_at(), Time::At(_));
    let as_old_as_one_that_goes = |job: &Job| {
        let finished = Job {
            status: "processed",
            ..job.clone()
        };
        matches!(job.status, "pending" | "retry") && finished.goes()
    };
    let mut seen = Seen::nothing();
    for (happened, what) in [
        (goes(&|_| true), "a job goes"),
        (
            stays(&|job| job.overdue() == Some(0)),
            "due right now, and stays",
        ),
        (
            goes(&|job| job.overdue() == Some(1)),
            "a microsecond overdue, and goes",
        ),
        (
            stays(&|job| job.overdue() == Some(-1)),
            "a microsecond early, and stays",
        ),
        (goes(&undated), "undated, and goes"),
        (
            stays(&|job| undated(job) && finished(job) && !endless(job)),
            "undated, and stays",
        ),
        (
            stays(&as_old_as_one_that_goes),
            "waits, and stays, as old as one that goes",
        ),
        (
            stays(&|job| finished(job) && endless(job)),
            "no real time, and stays",
        ),
        (
            goes(&|job| job.kept.months > 0),
            "kept for months, and goes",
        ),
        (
            stays(&|job| finished(job) && job.kept.months > 3_000_000),
            "kept for longer than time, and stays",
        ),
    ] {
        seen.mark(happened, what);
    }
    let locked = (0..).zip(jobs).any(|(number, job)| {
        job.locked && first.contains_key(&number) && !second.contains_key(&number)
    });
    seen.mark(locked, "goes only once it is free");
    let left = |left: &Left| left.values().sum::<i64>();
    let deleted = jobs.iter().map(all).sum::<i64>() - left(first);
    seen.mark(deleted == 1_000, "deletes exactly a batch");
    seen.mark(deleted > 1_000, "deletes more than a batch");
    seen
}

/// Each with the share of runs in 1,000 that must have it.
const REACHED: &[(&str, u64)] = &[
    ("a job goes", 100),
    ("due right now, and stays", 50),
    ("a microsecond overdue, and goes", 50),
    ("a microsecond early, and stays", 50),
    ("undated, and goes", 50),
    ("undated, and stays", 50),
    ("waits, and stays, as old as one that goes", 50),
    ("no real time, and stays", 50),
    ("goes only once it is free", 50),
    ("kept for months, and goes", 50),
    ("kept for longer than time, and stays", 50),
    ("deletes exactly a batch", 1),
    ("deletes more than a batch", 10),
];

#[test]
#[ignore = "needs BITMAGNET_CLEANUP_ORACLE and POSTGRES_DSN"]
fn go_and_the_worker_delete_the_same_jobs() {
    let sides = Sides::start();
    let config = Config::default()
        .name("cleanup_parity")
        .seed(20_261_224)
        .tests(600)
        .no_regressions();
    let jobs = jobs.with_shrink(|jobs: &Vec<Job>, visit| shrink_jobs(jobs, visit));
    let report = run(&config, jobs, |jobs: Vec<Job>| judge(&sides, &jobs));
    let share = |(label, share): &(&'static str, u64)| {
        let runs = (report.tests * share).div_ceil(1_000);
        (*label, runs)
    };
    assert_seen(&report, REACHED.iter().map(share));
}

/// What was true when a sweep began does not count, but what is true when it
/// deletes a job. The sweep has its snapshot, and has locked nothing yet, when
/// somebody puts a job back in the queue and commits.
#[test]
#[ignore = "needs BITMAGNET_CLEANUP_ORACLE and POSTGRES_DSN"]
fn a_job_that_changes_during_a_sweep_is_looked_at_again() {
    let sides = Sides::start();
    let overdue = Job {
        status: "processed",
        created_at: Time::At(-DAY),
        run_after: Time::At(-DAY),
        ran_at: Some(Time::At(-DAY)),
        kept: kept(0, 0, SECOND),
        locked: false,
        times: 1,
    };
    let waiting = Job {
        status: "pending",
        ..overdue.clone()
    };
    let jobs = [overdue.clone(), overdue.clone(), overdue, waiting];
    let go = || assert_eq!(sides.go_sweeps(), None);
    let rust = || assert_eq!(sides.rust_sweeps().failures, 0.0);
    let block_on = |sql: &'static str, by: &mut PgConnection| {
        let ran = sides.runtime.block_on(sqlx::raw_sql(sql).execute(by));
        ran.unwrap_or_else(|error| panic!("{sql}: {error}"));
    };
    let held = |sweep: &(dyn Fn() + Sync)| {
        sides.runtime.block_on(sides.fill(&jobs));
        let connecting = sides.runtime.block_on(sides.db.acquire());
        let mut other = connecting.expect("a connection").detach();
        block_on("SELECT pg_advisory_lock(33)", &mut other);
        std::thread::scope(|scope| {
            let sweep = scope.spawn(sweep);
            block_on(
                "DO $$ BEGIN \
                   WHILE NOT EXISTS (SELECT FROM pg_locks WHERE locktype = 'advisory' AND NOT granted \
                     AND database = (SELECT oid FROM pg_database WHERE datname = current_database())) LOOP \
                     PERFORM pg_sleep(0.001); \
                   END LOOP; \
                 END $$; \
                 UPDATE queue_jobs SET status = 'retry' WHERE id = '1/1'; \
                 UPDATE queue_jobs SET archival_duration = '7 days' WHERE id = '2/1'; \
                 UPDATE queue_jobs SET status = 'failed' WHERE id = '3/1'; \
                 INSERT INTO queue_jobs (id, fingerprint, queue, status, payload, created_at, run_after, archival_duration) \
                   SELECT '4/1', fingerprint, queue, 'pending', '{}', now(), now(), archival_duration \
                   FROM queue_jobs WHERE id = '0/1'",
                &mut other,
            );
            // By now that is committed.
            block_on("SELECT pg_advisory_unlock(33)", &mut other);
            sweep.join().expect("the sweep ends");
        });
        sides.runtime.block_on(sides.left())
    };
    for (side, sweep) in [("Go", &go as &(dyn Fn() + Sync)), ("Rust", &rust)] {
        // Job 3 was no finished one when the sweep began, so the next one gets it.
        let left = held(sweep);
        assert_eq!(left, Left::from([(1, 1), (2, 1), (3, 1), (4, 1)]), "{side}");
        sweep();
        let left = sides.runtime.block_on(sides.left());
        assert_eq!(left, Left::from([(1, 1), (2, 1), (4, 1)]), "{side}");
    }
    // Without the lock it does not look again, and takes a job that waits.
    sides.define(&changed(&sides.sweep, "FOR UPDATE OF job SKIP LOCKED", ""));
    assert_eq!(held(&rust), Left::from([(3, 1), (4, 1)]));
}

/// How a wrong function shows.
enum Shows {
    /// It gets through, and leaves other jobs.
    OtherJobs,
    /// PostgreSQL ends it with this error, and it would do so again.
    Error(&'static str),
    /// It waits for somebody until its time is up. Later it gets through.
    Wait,
}

/// Rust's function with one thing wrong each. The same jobs have to show it, each in its own way: a
/// function that PostgreSQL can't run at all leaves other jobs as well.
#[test]
#[ignore = "needs BITMAGNET_CLEANUP_ORACLE and POSTGRES_DSN"]
fn a_wrong_cleanup_is_noticed() {
    const UNDATED: &str = "COALESCE(job.ran_at, GREATEST(job.run_after, job.created_at))";
    let sides = Sides::start();
    for (mistake, from, to, shows) in [
        (
            "deletes at the cutoff",
            "> job.archival_duration",
            ">= job.archival_duration",
            Shows::OtherJobs,
        ),
        (
            "leaves failed jobs",
            "IN ('processed', 'failed')",
            "IN ('processed')",
            Shows::OtherJobs,
        ),
        (
            "takes jobs that wait",
            "IN ('processed', 'failed')",
            "IN ('processed', 'failed', 'retry')",
            Shows::OtherJobs,
        ),
        (
            "leaves undated jobs",
            UNDATED,
            "job.ran_at",
            Shows::OtherJobs,
        ),
        (
            "does not look at run_after",
            UNDATED,
            "COALESCE(job.ran_at, job.created_at)",
            Shows::OtherJobs,
        ),
        (
            "does not look at created_at",
            UNDATED,
            "COALESCE(job.ran_at, job.run_after)",
            Shows::OtherJobs,
        ),
        (
            "trips over an endless time",
            "AND pg_catalog.isfinite(finished.at)",
            "",
            Shows::Error("cannot subtract infinite timestamps"),
        ),
        (
            "adds to the date, as Go did",
            "clock.now() - finished.at > job.archival_duration",
            "finished.at + job.archival_duration < clock.now()",
            Shows::Error("timestamp out of range"),
        ),
        (
            "waits for a lock",
            "FOR UPDATE OF job SKIP LOCKED",
            "FOR UPDATE OF job",
            Shows::Wait,
        ),
        (
            "stops after a batch",
            "pg_catalog.count(*) = 1000",
            "false",
            Shows::OtherJobs,
        ),
        ("deletes nothing", "LIMIT 1000", "LIMIT 0", Shows::OtherJobs),
    ] {
        sides.define(&changed(&sides.sweep, from, to));
        let (reason, error) = match shows {
            Shows::OtherJobs => (RUST_IS_WRONG, None),
            Shows::Error(error) => (RUST_FAILS, Some(error)),
            Shows::Wait => (RUST_FAILS, None),
        };
        let noticed = (0..600).find(|seed| {
            let judged = judge(&sides, &jobs(&mut Source::new(*seed, 100)));
            judged.is_err_and(|refusal| {
                assert_ne!(refusal.reason(), GO_IS_WRONG, "{refusal}");
                refusal.reason() == reason
            })
        });
        let run = noticed.unwrap_or_else(|| panic!("nothing shows that Rust {mistake}"));
        assert_eq!(sides.error_of_a_sweep().as_deref(), error, "Rust {mistake}");
        println!("Rust {mistake}: seen in run {run}, {reason}");
    }
}
