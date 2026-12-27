//! The real worker's loop, driven through generated schedules and checked
//! against `docs/dev/rust-rewrite/spec/worker_loop/WorkerLoop.tla`.
//!
//! Ephyra picks the jobs, whether someone else has the filter of blocked torrents
//! for too long, and the step at which SIGTERM arrives. The worker runs on PostgreSQL, stops, and starts again. Everystate
//! then says whether the model allows the run that was recorded, and Ephyra
//! shrinks a schedule whose run it refuses.
//!
//! `EVERYSTATE` names the binary (default: `everystate` on the path). A refused
//! run stays in the directory that the failure names.

use std::path::{Path, PathBuf};
use std::time::Instant;

use bitmagnet_blocking::blocked;
use bitmagnet_campaign::everystate::Model;
use bitmagnet_campaign::prelude::gens;
use bitmagnet_campaign::prelude::*;
use bitmagnet_campaign::{assert_seen, Refusal, Seen as Labels};
use bitmagnet_processor::WorkerLiveness;
use serde_json::json;
use tokio::sync::Notify;
use tracing_subscriber::layer::{Context, Layer, SubscriberExt};

use super::deletes::{allow, refuse};
use super::*;

const CHECK_INTERVAL: Duration = Duration::from_millis(40);
/// A run whose worker idles this long after its last job is over.
const QUIET: Duration = Duration::from_millis(130);
/// Steps after which a run is stopped anyway: with a full exclusion list the
/// worker claims the same job again and again.
const MAX_STEPS: usize = 40;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Job {
    /// Deletes and blocks one torrent, and keeps another.
    Blocks,
    /// Deletes and blocks its only torrent.
    Deletes,
    /// The same, but PostgreSQL refuses the deletion.
    Fails,
    /// Has a hint that this worker abstains from.
    Refused,
    Plain,
}

impl Job {
    /// Whether it is one of the model's jobs that delete.
    fn deletes(self) -> bool {
        matches!(self, Self::Blocks | Self::Deletes | Self::Fails)
    }
}

/// One run of the worker over a queue. Smaller fields make simpler runs.
#[derive(Debug, Clone, PartialEq)]
struct Schedule {
    jobs: Vec<Job>,
    max_excluded: usize,
    /// Someone else has the filter's lock until the worker is started again.
    filter_locked: bool,
    /// SIGTERM arrives in or after this kind of step, once it has come this many
    /// times. Without one, it arrives when the queue is done.
    stop: Option<(&'static str, usize)>,
    /// Whether a job in flight may finish then.
    grace: bool,
}

const STOPS: &[&str] = &["SawClaim", "SawClaim", "SawSettle", "SawRefusal"];

fn schedule(g: &mut Source) -> Schedule {
    let jobs = gens::vec(gens::pick_from(vec![
        Job::Plain,
        Job::Blocks,
        Job::Deletes,
        Job::Fails,
        Job::Refused,
        Job::Refused,
    ]))
    .len(1..=5);
    Schedule {
        jobs: g.draw(&jobs),
        max_excluded: g.int(1..=3usize),
        filter_locked: g.bool_with(0.3),
        stop: g
            .bool_with(0.7)
            .then(|| (*g.pick(STOPS), g.int(1..=3usize))),
        grace: g.bool(),
    }
}

/// Fewer jobs first, then fewer events around them.
fn shrink(
    schedule: &Schedule,
    visit: &mut dyn FnMut(Schedule) -> std::ops::ControlFlow<()>,
) -> std::ops::ControlFlow<()> {
    for at in 0..schedule.jobs.len() {
        if schedule.jobs.len() > 1 {
            let mut smaller = schedule.clone();
            smaller.jobs.remove(at);
            visit(smaller)?;
        }
    }
    for change in [
        |s: &mut Schedule| s.stop = None,
        |s: &mut Schedule| s.filter_locked = false,
        |s: &mut Schedule| s.grace = true,
        |s: &mut Schedule| s.max_excluded = 1,
    ] {
        let mut smaller = schedule.clone();
        change(&mut smaller);
        if smaller != *schedule {
            visit(smaller)?;
        }
    }
    std::ops::ControlFlow::Continue(())
}

/// What the recorder has seen so far.
#[derive(Default)]
struct Seen {
    lines: Vec<Value>,
    /// Job ids in claim order: the model's jobs 1, 2, ...
    ids: Vec<String>,
    stop: Option<(&'static str, usize)>,
    /// The step after which the run is stopped anyway.
    last_step: usize,
    /// Whether that is its only end, the exclusion list being too short.
    endless: bool,
    stopped: bool,
    /// Whether a claimed job has not ended yet, and when one last did.
    busy: bool,
    ended_at: Option<Instant>,
}

/// Records the steps that the model's trace view (`WorkerLoopTrace.tla`) names.
struct Recorder {
    pool: PgPool,
    banned: Vec<Option<String>>,
    seen: Mutex<Seen>,
    stop: Notify,
    liveness: Mutex<Option<Arc<WorkerLiveness>>>,
}

impl Recorder {
    /// Record a step, and say on which line.
    fn saw(&self, action: &str, params: Value, mut state: serde_json::Map<String, Value>) -> usize {
        let mut seen = self.seen.lock().expect("seen lock");
        let steps = seen.lines.len();
        state.insert("seen".into(), json!(steps));
        let mut line = json!({"action": action, "state": state});
        // Everystate takes parameters only for an action that has some.
        if params != json!([]) {
            line["params"] = params;
        }
        seen.lines.push(line);
        let line = seen.lines.len() - 1;
        let due = match &mut seen.stop {
            Some((kind, left)) if action.starts_with(*kind) => {
                *left = left.saturating_sub(1);
                *left == 0
            }
            _ => false,
        };
        if due || steps >= seen.last_step {
            Self::stop_now(&mut seen);
            self.stop.notify_one();
        }
        line
    }

    fn stop_now(seen: &mut Seen) {
        if !seen.stopped {
            seen.stopped = true;
            let steps = seen.lines.len();
            seen.lines
                .push(json!({"action": "SawStop", "state": {"seen": steps}}));
        }
    }

    /// The step a log line of the worker stands for.
    fn logged(
        &self,
        Fields {
            message,
            job_id,
            ends,
        }: &Fields,
    ) {
        let action = match message.as_str() {
            "claimed process_torrent job" => "SawClaim",
            "process_torrent job processed" => "SawSettle",
            "process_torrent job failed; retry scheduled" => "SawFailure",
            "process_torrent job refused" if ends == "left" => "SawRefusal",
            _ => return,
        };
        let mut state = serde_json::Map::new();
        let job = {
            let mut seen = self.seen.lock().expect("seen lock");
            let now = Instant::now();
            if action == "SawClaim" {
                state.insert("loop".into(), json!(self.phase()));
                // Less than a check interval after the last job, the loop
                // cannot have slept. After more, it may have.
                if seen.ended_at.is_some_and(|at| now - at < CHECK_INTERVAL) {
                    state.insert("rested".into(), json!(false));
                }
            } else {
                seen.ended_at = Some(now);
            }
            seen.busy = action == "SawClaim";
            seen.ids.iter().position(|id| id == job_id)
        };
        let job = job.expect("a job of this run");
        self.saw(action, json!([job + 1]), state);
    }

    fn phase(&self) -> &'static str {
        let liveness = self.liveness.lock().expect("liveness lock");
        liveness.as_ref().expect("the worker").phase().label()
    }

    /// The jobs whose torrent has been deleted, and so blocked.
    async fn deleted(&self) -> Value {
        let banned = |job: usize| self.banned[job].as_ref();
        let jobs = || (0..self.banned.len()).filter(|job| banned(*job).is_some());
        let hash = |job: usize| -> InfoHash { banned(job).unwrap().parse().expect("a hash") };
        let hashes: Vec<InfoHash> = jobs().map(hash).collect();
        let ask = async || {
            blocked(soon(&self.pool), &hashes)
                .await
                .expect("ask the filter")
        };
        // A job that was abandoned may still commit. It deletes and blocks at once, so between two
        // equal answers nothing was deleted.
        let mut blocked = ask().await;
        let there: Vec<String> = loop {
            let there = sqlx::query_scalar("SELECT encode(info_hash, 'hex') FROM torrents")
                .fetch_all(&self.pool)
                .await
                .expect("read the torrents");
            let before = std::mem::replace(&mut blocked, ask().await);
            if before == blocked {
                break there;
            }
        };
        let deleted: Vec<usize> = jobs()
            .filter(|job| !there.contains(banned(*job).unwrap()))
            .collect();
        let is_blocked: Vec<usize> = jobs().filter(|job| blocked.contains(&hash(*job))).collect();
        assert_eq!(
            deleted, is_blocked,
            "a torrent is deleted if and only if it is blocked"
        );
        json!(deleted.iter().map(|job| job + 1).collect::<Vec<_>>())
    }

    /// The first step at which the queue has nothing left to do, or the stop.
    async fn until_stopped(&self) {
        loop {
            let _ = tokio::time::timeout(Duration::from_millis(10), self.stop.notified()).await;
            // It idles only after a claim that found nothing, which may take longer
            // than `QUIET`.
            let idle = self.phase() == bitmagnet_processor::WorkerPhase::Idle.label();
            let mut seen = self.seen.lock().expect("seen lock");
            let quiet = seen.ended_at.is_some_and(|at| at.elapsed() >= QUIET);
            let over = quiet && idle && !seen.busy && !seen.endless;
            if over && !seen.stopped {
                Self::stop_now(&mut seen);
            }
            if seen.stopped {
                return;
            }
        }
    }
}

impl<S: tracing::Subscriber> Layer<S> for Recorded {
    fn on_event(&self, event: &tracing::Event<'_>, _: Context<'_, S>) {
        let mut fields = Fields::default();
        event.record(&mut fields);
        self.0.logged(&fields);
    }
}

struct Recorded(Arc<Recorder>);

/// What a log line says that the recorder needs.
#[derive(Default)]
struct Fields {
    message: String,
    job_id: String,
    /// What becomes of a refused job.
    ends: String,
}

impl tracing::field::Visit for Fields {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        match field.name() {
            "message" => self.message = format!("{value:?}"),
            "job_id" => self.job_id = format!("{value:?}"),
            _ => {}
        }
    }

    fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
        if field.name() == "ends" {
            value.clone_into(&mut self.ends);
        }
    }
}

async fn seed(pool: &PgPool, jobs: &[Job]) -> (Vec<String>, Vec<Option<String>>) {
    reset(pool).await;
    refuse(
        pool,
        "DELETE ON torrents",
        "encode(OLD.info_hash, 'hex') LIKE 'fa%'",
    )
    .await;
    let store = QueueStore::new(pool.clone());
    let (mut ids, mut banned) = (Vec::new(), Vec::new());
    for (number, job) in jobs.iter().enumerate() {
        let prefix = if *job == Job::Fails { "fa" } else { "ab" };
        let (hash, kept) = (format!("{prefix}{number:038x}"), format!("cd{number:038x}"));
        ids.push(match job {
            Job::Blocks => enqueue_blocking_job(pool, &hash, &kept).await,
            Job::Plain | Job::Refused | Job::Deletes | Job::Fails => {
                let name = if job.deletes() {
                    BANNED_NAME
                } else {
                    "Synthetic Story.m4b"
                };
                seed_torrent(pool, &hash, name, 60_000_000).await;
                if *job == Job::Refused {
                    seed_sourced_hint(pool, &hash).await;
                }
                enqueue(&store, &supported_params(&[&hash])).await
            }
        });
        banned.push(job.deletes().then_some(hash));
    }
    sqlx::query(
        "UPDATE queue_jobs SET run_after = clock_timestamp() - interval '1 hour' \
         + array_position($1::text[], id) * interval '1 second'",
    )
    .bind(&ids)
    .execute(pool)
    .await
    .expect("order the jobs");
    (ids, banned)
}

/// The rows that the worker left, as the model sees them.
async fn left_behind(recorder: &Recorder) -> serde_json::Map<String, Value> {
    // The server may still be finishing what an abandoned job sent it. Whoever only
    // holds the filter's lock is not at work.
    let deadline = Instant::now() + Duration::from_secs(60);
    while sqlx::query_scalar::<_, bool>(
        "SELECT EXISTS (SELECT FROM pg_stat_activity \
         WHERE datname = current_database() AND backend_type = 'client backend' \
           AND state = 'active' AND pid <> pg_backend_pid())",
    )
    .fetch_one(&recorder.pool)
    .await
    .expect("read what the server does")
    {
        assert!(Instant::now() < deadline, "the server is still at work");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let ids = recorder.seen.lock().expect("seen lock").ids.clone();
    let mut status = Vec::new();
    for id in &ids {
        status.push(match job_status(&recorder.pool, id).await.as_str() {
            // Its backoff is far longer than a run.
            "retry" => "waiting".to_owned(),
            other => other.to_owned(),
        });
    }
    serde_json::Map::from_iter([
        ("status".to_owned(), json!(status)),
        ("deleted".to_owned(), recorder.deleted().await),
    ])
}

/// Run the worker over the schedule, then once more over what it left.
async fn record(schedule: &Schedule) -> Vec<Value> {
    let pool = connect().await;
    let (ids, banned) = seed(&pool, &schedule.jobs).await;
    let refused = schedule.jobs.iter().filter(|job| **job == Job::Refused);
    let recorder = Arc::new(Recorder {
        pool: pool.clone(),
        banned,
        seen: Mutex::new(Seen {
            lines: vec![json!({"state": {"seen": 0}})],
            ids,
            stop: schedule.stop,
            last_step: MAX_STEPS,
            endless: refused.count() > schedule.max_excluded,
            ..Seen::default()
        }),
        stop: Notify::new(),
        liveness: Mutex::new(None),
    });
    let _logs = tracing::subscriber::set_default(
        tracing_subscriber::registry().with(Recorded(Arc::clone(&recorder))),
    );
    tracing::callsite::rebuild_interest_cache();
    let mut filter = None;
    if schedule.filter_locked {
        filter = Some(lock_the_filter(&pool).await);
        recorder.saw("SawLock", json!([]), serde_json::Map::new());
    }
    for again in [false, true] {
        if again {
            if let Some(holder) = filter.take() {
                holder.rollback().await.expect("free the filter");
                recorder.saw("SawFree", json!([]), serde_json::Map::new());
            }
            {
                let mut seen = recorder.seen.lock().expect("seen lock");
                (seen.stop, seen.stopped) = (None, false);
                seen.last_step = seen.lines.len() + MAX_STEPS;
                (seen.busy, seen.ended_at) = (false, Some(Instant::now()));
            }
            recorder.saw("SawStart", json!([]), serde_json::Map::new());
        }
        // A new process has a new pool. The recorder reads through its own.
        let pool = impatient_pool().await;
        let worker = ProcessTorrentWorker::new(
            QueueStore::new(pool.clone()),
            Materializer::from_core().expect("compile embedded classifier"),
            ProcessTorrentWorkerConfig {
                check_interval: CHECK_INTERVAL,
                abstain_cooloff: Duration::from_secs(3_600),
                max_excluded: schedule.max_excluded,
                shutdown_grace: if schedule.grace || again {
                    Duration::from_secs(20)
                } else {
                    Duration::ZERO
                },
                ..ProcessTorrentWorkerConfig::default()
            },
        );
        *recorder.liveness.lock().expect("liveness lock") = Some(worker.liveness());
        tokio::time::timeout(
            Duration::from_secs(60),
            worker.run_until(recorder.until_stopped()),
        )
        .await
        .expect("the worker stops when told");
        drop(worker);
        pool.close().await;
        let state = left_behind(&recorder).await;
        recorder.saw("SawExit", json!([]), state);
    }
    allow(&pool).await;
    let lines = recorder.seen.lock().expect("seen lock").lines.clone();
    lines
}

fn spec_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../docs/dev/rust-rewrite/spec/worker_loop")
}

/// At a split barrier the test has seen the parent claimed, signalled the stop, and
/// waited for exit. The split may have been reported or its reply lost. Only the
/// parent exists at the claim. Spock checks the children and what follows the exit.
pub(super) fn split_exit(replied: bool, status: &str) -> Result<(), Refusal> {
    let mut run = vec![
        json!({"state":{"seen":0}}),
        json!({"action":"SawClaim","params":[1],"state":{"seen":1}}),
        json!({"action":"SawStop","state":{"seen":2}}),
    ];
    if replied {
        run.push(json!({"action":"SawSettle","params":[1],"state":{"seen":3}}));
    }
    run.push(json!({"action":"SawExit","state":{"seen":run.len(),"status":[status]}}));
    allows(&[Job::Plain], 1, &run)
}

/// Whether the model allows the run.
fn conforms(schedule: &Schedule, run: &[Value]) -> Result<(), Refusal> {
    allows(&schedule.jobs, schedule.max_excluded, run)
}

fn allows(jobs: &[Job], max_excluded: usize, run: &[Value]) -> Result<(), Refusal> {
    let numbers = |kind: fn(Job) -> bool| {
        let jobs = jobs.iter().enumerate();
        let of_kind: Vec<String> = jobs
            .filter(|(_, job)| kind(**job))
            .map(|(number, _)| (number + 1).to_string())
            .collect();
        format!("{{{}}}", of_kind.join(", "))
    };
    let config = format!(
        "INIT TraceInit\nNEXT TraceNext\nCONSTANTS\n Deleting = {}\n Stuck = {}\n Plain = {}\n \
         MaxExcluded = {}\n ForgetsOldest = FALSE\n SkipsDeletes = FALSE\n \
         WaitsForItsJob = FALSE\n ClaimsAfterStop = FALSE\n RetriesAtOnce = FALSE\n \
         FilterLasts = FALSE\n MayStall = FALSE\n MayLock = TRUE\n\
         INVARIANTS TypeOK ProcessedMeansDeleted NoSpin\nPROPERTY NoPollAfterStop\n",
        numbers(Job::deletes),
        numbers(|job| job == Job::Refused),
        numbers(|job| job == Job::Plain),
        max_excluded,
    );
    let model = Model {
        name: "worker-loop",
        module: spec_dir().join("WorkerLoopTrace.tla"),
        config,
        files: Vec::new(),
        hidden: 5,
    };
    model.allows(run)
}

fn run(schedule: &Schedule) -> Vec<Value> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime")
        .block_on(record(schedule))
}

fn actions(run: &[Value]) -> Vec<&str> {
    run.iter()
        .map(|line| line["action"].as_str().unwrap_or_default())
        .collect()
}

/// What the run's first process left, or its last one.
fn left(run: &[Value], last: bool) -> &Value {
    let mut exits = run.iter().filter(|line| line["action"] == "SawExit");
    let exit = if last {
        exits.next_back()
    } else {
        exits.next()
    };
    &exit.expect("an exit")["state"]
}

fn in_order(actions: &[&str], first: &str, second: &str) -> bool {
    actions.windows(2).any(|pair| pair == [first, second])
}

/// Schedules that reach the rare moments every time, whatever Ephyra draws.
#[test]
#[ignore = "requires BITMAGNET_PROCESSOR_TEST_DATABASE_URL pointing at disposable migrated PostgreSQL, and everystate"]
fn the_hard_cases_follow_the_model() {
    type Reached = fn(&[Value], &[&str]) -> bool;
    let quiet = Schedule {
        jobs: vec![Job::Plain, Job::Plain, Job::Plain],
        max_excluded: 1,
        filter_locked: false,
        stop: None,
        grace: true,
    };
    let cases: Vec<(&str, Schedule, Reached)> = vec![
        (
            "more refused jobs than the exclusion list holds",
            Schedule {
                jobs: vec![Job::Refused, Job::Refused, Job::Plain],
                ..quiet.clone()
            },
            |run, _| {
                let claims = |job: usize| {
                    let of_job = |line: &&Value| {
                        line["action"] == "SawClaim" && line["params"] == json!([job])
                    };
                    run.iter().filter(of_job).count()
                };
                // The first is claimed once by each process, the second again
                // and again, and the third waits.
                claims(1) == 2 && claims(2) > 4 && claims(3) == 0
            },
        ),
        (
            "a deletion waits for the filter, and the other job goes on",
            Schedule {
                jobs: vec![Job::Deletes, Job::Plain],
                filter_locked: true,
                ..quiet.clone()
            },
            |run, _| {
                let (first, last) = (left(run, false), left(run, true));
                first["status"] == json!(["pending", "processed"])
                    && first["deleted"] == json!([])
                    && last["status"] == json!(["processed", "processed"])
                    && last["deleted"] == json!([1])
            },
        ),
        (
            "a deletion fails, and the next one goes on",
            Schedule {
                jobs: vec![Job::Fails, Job::Blocks],
                ..quiet.clone()
            },
            |run, actions| {
                let first = left(run, false);
                actions.contains(&"SawFailure")
                    && first["status"] == json!(["waiting", "processed"])
                    && first["deleted"] == json!([2])
            },
        ),
        (
            "SIGTERM while a job runs, which ends",
            Schedule {
                stop: Some(("SawClaim", 2)),
                ..quiet.clone()
            },
            |run, actions| {
                in_order(actions, "SawStop", "SawSettle")
                    && left(run, false)["status"] == json!(["processed", "processed", "pending"])
            },
        ),
        (
            "SIGTERM while a job runs, which is abandoned",
            Schedule {
                stop: Some(("SawClaim", 2)),
                grace: false,
                ..quiet
            },
            |_, actions| in_order(actions, "SawStop", "SawExit"),
        ),
    ];
    for (name, schedule, reached) in cases {
        let run = run(&schedule);
        assert!(
            reached(&run, &actions(&run)),
            "not reached: {name}: {run:#?}"
        );
        if let Err(refusal) = conforms(&schedule, &run) {
            panic!("{name}: {}", refusal.shown());
        }
    }
}

#[test]
#[ignore = "requires BITMAGNET_PROCESSOR_TEST_DATABASE_URL pointing at disposable migrated PostgreSQL, and everystate"]
fn the_workers_loop_follows_its_model() {
    let config = Config::default()
        .name("worker_loop")
        .seed(20_261_223)
        .tests(60)
        .timeout(Duration::from_secs(300))
        .no_regressions();
    let report = bitmagnet_campaign::run(
        &config,
        schedule.with_shrink(shrink),
        |schedule: Schedule| {
            let run = run(&schedule);
            conforms(&schedule, &run)?;
            Ok(what_happened(&schedule, &run))
        },
    );
    let wanted = [
        CLAIMS_AGAIN,
        WAITS_TOO_LONG,
        "a deletion fails",
        "a job settles",
        "a job that only deletes has deleted",
        ABANDONS,
    ];
    assert_seen(&report, wanted.map(|label| (label, 1)));
}

const CLAIMS_AGAIN: &str = "a refused job is claimed again, as the list is full";
const WAITS_TOO_LONG: &str = "a deletion waits too long for the filter";
const ABANDONS: &str = "a stop abandons a job";

/// What the worker did in a run, which is two processes.
fn what_happened(schedule: &Schedule, run: &[Value]) -> Labels {
    let actions = actions(run);
    let job = |number: &Value| schedule.jobs[number.as_u64().expect("a number") as usize - 1];
    let of = |kind: &'static str| run.iter().filter(move |line| line["action"] == kind);
    let mut seen = Labels::nothing();
    for number in 1..=schedule.jobs.len() {
        let is_it = |line: &&Value| line["params"][0] == json!(number);
        // Each process claims it once if it can keep it on its list.
        seen.mark(
            schedule.jobs[number - 1] == Job::Refused && of("SawClaim").filter(is_it).count() > 2,
            CLAIMS_AGAIN,
        );
    }
    seen.mark(
        of("SawRefusal").any(|line| job(&line["params"][0]).deletes()),
        WAITS_TOO_LONG,
    );
    seen.mark(actions.contains(&"SawFailure"), "a deletion fails");
    seen.mark(actions.contains(&"SawSettle"), "a job settles");
    let deleted = |exit: &Value| exit["state"]["deleted"].as_array().expect("jobs").clone();
    seen.mark(
        (of("SawExit").flat_map(deleted)).any(|number| job(&number) == Job::Deletes),
        "a job that only deletes has deleted",
    );
    let first = actions.iter().position(|action| *action == "SawExit");
    let first = &actions[..first.expect("an exit")];
    let count = |wanted: &[&str]| {
        first
            .iter()
            .filter(|action| wanted.contains(action))
            .count()
    };
    let ended = count(&["SawSettle", "SawFailure", "SawRefusal"]);
    seen.mark(count(&["SawClaim"]) > ended, ABANDONS);
    seen
}

/// The check can say no: a run with one step missing, or one fact changed, is
/// not a run of the model.
#[test]
#[ignore = "requires BITMAGNET_PROCESSOR_TEST_DATABASE_URL pointing at disposable migrated PostgreSQL, and everystate"]
fn an_altered_run_is_refused() {
    let schedule = Schedule {
        jobs: vec![Job::Blocks, Job::Blocks, Job::Refused, Job::Plain],
        max_excluded: 1,
        filter_locked: false,
        stop: None,
        grace: true,
    };
    let recorded = run(&schedule);
    assert_eq!(conforms(&schedule, &recorded), Ok(()));
    let at = |action: &str| {
        recorded
            .iter()
            .position(|line| line["action"] == action)
            .unwrap_or_else(|| panic!("{action} in {recorded:#?}"))
    };
    let exit = at("SawExit");
    assert_eq!(recorded[exit]["state"]["deleted"], json!([1, 2]));

    let mut without_a_refusal = recorded.clone();
    without_a_refusal.remove(at("SawRefusal"));
    for (steps, line) in without_a_refusal.iter_mut().enumerate() {
        line["state"]["seen"] = json!(steps);
    }
    let mut not_deleted = recorded.clone();
    not_deleted[exit]["state"]["deleted"] = json!([1]);
    let mut unsettled = recorded.clone();
    unsettled[exit]["state"]["status"][3] = json!("pending");
    // Each is refused at the step that was altered, not before or after it.
    for (name, run, step) in [
        ("a refusal is missing", without_a_refusal, at("SawRefusal")),
        ("a processed job has deleted nothing", not_deleted, exit),
        ("a settled job is still pending", unsettled, exit),
    ] {
        let why = conforms(&schedule, &run).expect_err(name).to_string();
        let line = format!("line {} (observation", step + 1);
        assert!(why.contains(&line), "{name}: not at {line}: {why}");
    }
}
