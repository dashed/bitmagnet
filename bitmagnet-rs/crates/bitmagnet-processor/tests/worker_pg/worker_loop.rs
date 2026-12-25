//! The real worker's loop, driven through generated schedules and checked
//! against `docs/dev/rust-rewrite/spec/worker_loop/WorkerLoop.tla`.
//!
//! Ephyra picks the jobs, which flushes fail, and the step at which SIGTERM
//! arrives. The worker runs on PostgreSQL, stops, and starts again. Everystate
//! then says whether the model allows the run that was recorded, and Ephyra
//! shrinks a schedule whose run it refuses.
//!
//! `EVERYSTATE` names the binary (default: `everystate` on the path). A refused
//! run stays in the directory that the failure names.

use std::future::Future;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::OnceLock;
use std::time::Instant;

use bitmagnet_blocking::BlockingError;
use bitmagnet_processor::{BlockingManager, BoxError, DeleteTarget, WorkerLiveness};
use ephyra::prelude::*;
use ephyra::{gens, TestResult};
use futures::future::BoxFuture;
use serde_json::json;
use tokio::sync::Notify;
use tracing_subscriber::layer::{Context, Layer, SubscriberExt};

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
    /// Has a hint that this worker abstains from.
    Refused,
    Plain,
}

impl Job {
    /// Whether it is one of the model's blocking jobs.
    fn blocks(self) -> bool {
        matches!(self, Self::Blocks | Self::Deletes)
    }
}

/// One run of the worker over a queue. Smaller fields make simpler runs.
#[derive(Debug, Clone, PartialEq)]
struct Schedule {
    jobs: Vec<Job>,
    max_excluded: usize,
    /// Flush between any two steps, rather than never.
    timed_flush: bool,
    /// Which blocks and timed flushes fail, by their order in the run.
    failures: Vec<usize>,
    last_flush_fails: bool,
    /// SIGTERM arrives in or after this kind of step, once it has come this many
    /// times. Without one, it arrives when the queue is done.
    stop: Option<(&'static str, usize)>,
    /// Whether a job in flight may finish then.
    grace: bool,
}

const STOPS: &[&str] = &[
    "SawClaim",
    "SawBlock",
    "SawFlushStart",
    "SawFlushStart",
    "SawFlush",
    "SawSettle",
    "SawRefusal",
];

fn schedule(g: &mut Source) -> Schedule {
    let jobs = gens::vec(gens::pick_from(vec![
        Job::Plain,
        Job::Blocks,
        Job::Deletes,
        Job::Refused,
        Job::Refused,
    ]))
    .len(1..=5);
    Schedule {
        jobs: g.draw(&jobs),
        max_excluded: g.int(1..=3usize),
        timed_flush: g.bool(),
        failures: g.draw(&gens::vec(gens::int(0..=5usize)).len(0..=4)),
        last_flush_fails: g.bool_with(0.2),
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
    for at in 0..schedule.failures.len() {
        let mut smaller = schedule.clone();
        smaller.failures.remove(at);
        visit(smaller)?;
    }
    for change in [
        |s: &mut Schedule| s.stop = None,
        |s: &mut Schedule| s.last_flush_fails = false,
        |s: &mut Schedule| s.timed_flush = false,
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
    /// Whether the loop knows of the stop.
    told: bool,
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
    fn logged(&self, message: &str, job_id: &str) {
        let action = match message {
            "claimed process_torrent job" => "SawClaim",
            "process_torrent job processed" => "SawSettle",
            "process_torrent job failed; retry scheduled" => "SawFailure",
            "abstaining from unsupported process_torrent job" => "SawRefusal",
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
        // A blocking job that was abandoned after its flush finds its torrent
        // gone when it runs again, and queues Go's retry job for it. The model
        // has no such job.
        if let Some(job) = job {
            self.saw(action, json!([job + 1]), state);
        }
    }

    fn phase(&self) -> &'static str {
        let liveness = self.liveness.lock().expect("liveness lock");
        liveness.as_ref().expect("the worker").phase().label()
    }

    /// The blocking jobs whose torrent has been deleted.
    async fn gone(&self) -> Value {
        let mut gone = Vec::new();
        for (job, banned) in self.banned.iter().enumerate() {
            if let Some(banned) = banned {
                if !torrent_exists(&self.pool, banned).await {
                    gone.push(job + 1);
                }
            }
        }
        json!(gone)
    }

    async fn saw_with_torrents(&self, action: &str, params: Value, phase: Option<&str>) {
        // The step is recorded before anything is awaited: a job that is cut off
        // here has taken it all the same. Its line then lacks the torrents.
        let phase = phase.map(|phase| ("loop".to_owned(), json!(phase)));
        let line = self.saw(action, params, phase.into_iter().collect());
        let gone = self.gone().await;
        self.seen.lock().expect("seen lock").lines[line]["state"]["gone"] = gone;
        // Let the loop notice a stop here, inside the step.
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    /// The first step at which the queue has nothing left to do, or the stop.
    async fn until_stopped(&self) {
        loop {
            let _ = tokio::time::timeout(Duration::from_millis(10), self.stop.notified()).await;
            // It idles only after a claim that found nothing, which may take longer
            // than `QUIET`. A flush that failed is tried again.
            let idle = self.phase() == bitmagnet_processor::WorkerPhase::Idle.label();
            let mut seen = self.seen.lock().expect("seen lock");
            let last = seen.lines.last();
            let failed = last.is_some_and(|line| line["action"] == "SawFlushFail");
            let quiet = seen.ended_at.is_some_and(|at| at.elapsed() >= QUIET);
            let over = quiet && idle && !failed && !seen.busy && !seen.endless;
            if over && !seen.stopped {
                Self::stop_now(&mut seen);
            }
            if seen.stopped {
                seen.told = true;
                return;
            }
        }
    }

    fn told(&self) -> bool {
        self.seen.lock().expect("seen lock").told
    }
}

impl<S: tracing::Subscriber> Layer<S> for Recorded {
    fn on_event(&self, event: &tracing::Event<'_>, _: Context<'_, S>) {
        #[derive(Default)]
        struct Fields {
            message: String,
            job_id: String,
        }
        impl tracing::field::Visit for Fields {
            fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                match field.name() {
                    "message" => self.message = format!("{value:?}"),
                    "job_id" => self.job_id = format!("{value:?}"),
                    _ => {}
                }
            }
        }
        let mut fields = Fields::default();
        event.record(&mut fields);
        self.0.logged(&fields.message, &fields.job_id);
    }
}

struct Recorded(Arc<Recorder>);

/// The real blocking manager. Some of its flushes find no `bloom_filters`
/// table, so they fail in PostgreSQL, after the torrents' deletion.
struct Watched {
    recorder: Arc<Recorder>,
    manager: PersistentBlockingManager,
    failures: Vec<usize>,
    /// Whether the flush after the stop fails.
    last_flush_fails: bool,
    /// How that flush went.
    last_flush: Mutex<Option<BlockingFinalizeOutcome>>,
    calls: AtomicUsize,
    /// Whether `bloom_filters` is out of the way.
    away: Arc<tokio::sync::Mutex<bool>>,
}

impl Watched {
    /// Move the filter's table away, or back. On its own task: a job that is cut
    /// off here must not leave it half done.
    async fn set_away(&self, away: bool) {
        let (pool, is_away) = (self.recorder.pool.clone(), Arc::clone(&self.away));
        tokio::spawn(async move {
            let mut is_away = is_away.lock().await;
            if *is_away == away {
                return;
            }
            let rename = if away {
                "ALTER TABLE bloom_filters RENAME TO bloom_filters_away"
            } else {
                "ALTER TABLE bloom_filters_away RENAME TO bloom_filters"
            };
            sqlx::query(rename)
                .execute(&pool)
                .await
                .expect("rename the filter's table");
            *is_away = away;
        })
        .await
        .expect("the renaming task");
    }

    async fn run<T>(&self, fails: bool, call: impl Future<Output = T>) -> T {
        self.set_away(fails).await;
        call.await
    }

    fn next_fails(&self) -> bool {
        let call = self.calls.fetch_add(1, Ordering::Relaxed);
        self.failures.contains(&call)
    }
}

impl BlockingManager for Watched {
    fn block<'a>(&'a self, targets: &'a [DeleteTarget]) -> BoxFuture<'a, Result<(), BoxError>> {
        Box::pin(async move {
            let named = targets.first().map(|target| target.info_hash.to_string());
            let job = self
                .recorder
                .banned
                .iter()
                .position(|banned| *banned == named)
                .expect("a blocking job of this run")
                + 1;
            let phase = self.recorder.phase();
            let blocked = self
                .run(
                    self.next_fails(),
                    BlockingManager::block(&self.manager, targets),
                )
                .await;
            let action = if blocked.is_ok() {
                "SawBlock"
            } else {
                "SawBlockFail"
            };
            self.recorder
                .saw_with_torrents(action, json!([job]), Some(phase))
                .await;
            self.set_away(false).await;
            blocked
        })
    }
}

#[async_trait]
impl BlockingFinalizer for Watched {
    async fn finalize(&self) -> Result<BlockingFinalizeOutcome, BlockingError> {
        // After a stop only the last flush starts, which the run's exit reports.
        if self.recorder.told() {
            let outcome = self
                .run(self.last_flush_fails, self.manager.finalize())
                .await;
            *self.last_flush.lock().expect("outcome lock") = outcome.as_ref().ok().copied();
            return outcome;
        }
        let phase = self.recorder.phase();
        self.recorder
            .saw_with_torrents("SawFlushStart", json!([]), Some(phase))
            .await;
        let outcome = self.run(self.next_fails(), self.manager.finalize()).await;
        let (action, params) = match &outcome {
            Ok(outcome) => ("SawFlush", json!([flushed_hashes(*outcome)])),
            Err(_) => ("SawFlushFail", json!([])),
        };
        self.recorder.saw_with_torrents(action, params, None).await;
        self.set_away(false).await;
        outcome
    }
}

async fn seed(pool: &PgPool, jobs: &[Job]) -> (Vec<String>, Vec<Option<String>>) {
    reset(pool).await;
    let store = QueueStore::new(pool.clone());
    let (mut ids, mut banned) = (Vec::new(), Vec::new());
    for (number, job) in jobs.iter().enumerate() {
        let (hash, kept) = (format!("ab{number:038x}"), format!("cd{number:038x}"));
        ids.push(match job {
            Job::Blocks => enqueue_blocking_job(pool, &hash, &kept).await,
            Job::Plain | Job::Refused | Job::Deletes => {
                let name = if *job == Job::Deletes {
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
        banned.push(job.blocks().then_some(hash));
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

/// The rows and the filter that the worker left, as the model sees them.
async fn left_behind(recorder: &Recorder) -> serde_json::Map<String, Value> {
    // The server may still be finishing what an abandoned job sent it.
    while sqlx::query_scalar::<_, bool>(
        "SELECT EXISTS (SELECT FROM pg_stat_activity \
         WHERE datname = current_database() AND backend_type = 'client backend' \
           AND state <> 'idle' AND pid <> pg_backend_pid())",
    )
    .fetch_one(&recorder.pool)
    .await
    .expect("read what the server does")
    {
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
    let fresh = PersistentBlockingManager::new(recorder.pool.clone());
    let mut filter = Vec::new();
    for (job, banned) in recorder.banned.iter().enumerate() {
        if let Some(banned) = banned {
            let hash: InfoHash = banned.parse().expect("info hash");
            if fresh
                .filter(&[hash])
                .await
                .expect("read the filter")
                .is_empty()
            {
                filter.push(job + 1);
            }
        }
    }
    serde_json::Map::from_iter([
        ("status".to_owned(), json!(status)),
        ("filter".to_owned(), json!(filter)),
        ("gone".to_owned(), recorder.gone().await),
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
    for again in [false, true] {
        if again {
            {
                let mut seen = recorder.seen.lock().expect("seen lock");
                (seen.stop, seen.stopped, seen.told) = (None, false, false);
                seen.last_step = seen.lines.len() + MAX_STEPS;
                (seen.busy, seen.ended_at) = (false, Some(Instant::now()));
            }
            recorder.saw("SawStart", json!([]), serde_json::Map::new());
        }
        // A new process has a new pool. The recorder reads through its own.
        let pool = connect().await;
        let watched = Arc::new(Watched {
            recorder: Arc::clone(&recorder),
            // Its own operations flush only on the first block.
            manager: PersistentBlockingManager::with_max_flush_wait(
                pool.clone(),
                Duration::from_secs(3_600),
            ),
            failures: if again {
                vec![]
            } else {
                schedule.failures.clone()
            },
            last_flush_fails: schedule.last_flush_fails && !again,
            last_flush: Mutex::new(None),
            calls: AtomicUsize::new(0),
            away: Arc::default(),
        });
        let worker = ProcessTorrentWorker::new(
            QueueStore::new(pool.clone()),
            Materializer::from_core().expect("compile embedded classifier"),
            watched.clone(),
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
        )
        .with_blocking_flush(
            watched.clone(),
            if schedule.timed_flush {
                Duration::from_millis(1)
            } else {
                Duration::from_secs(3_600)
            },
        );
        *recorder.liveness.lock().expect("liveness lock") = Some(worker.liveness());
        let exit = tokio::time::timeout(
            Duration::from_secs(60),
            worker.run_until(recorder.until_stopped()),
        )
        .await
        .expect("the worker stops when told");
        let last_flush = watched.last_flush.lock().expect("outcome lock").take();
        assert_eq!(exit.is_ok(), last_flush.is_some(), "{exit:?}");
        let result = match last_flush {
            Some(BlockingFinalizeOutcome::NothingPending) => json!(["nothing", 0]),
            Some(outcome) => json!(["flushed", flushed_hashes(outcome)]),
            None => json!(["failed", 0]),
        };
        drop(worker);
        pool.close().await;
        watched.set_away(false).await;
        let state = left_behind(&recorder).await;
        recorder.saw("SawExit", result, state);
    }
    let lines = recorder.seen.lock().expect("seen lock").lines.clone();
    lines
}

fn spec_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../docs/dev/rust-rewrite/spec/worker_loop")
}

/// Whether the model allows the run, or why not and where the run was kept.
fn conforms(schedule: &Schedule, run: &[Value]) -> Result<(), String> {
    static RUNS: OnceLock<PathBuf> = OnceLock::new();
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    let runs = RUNS.get_or_init(|| {
        std::env::temp_dir().join(format!("bitmagnet-worker-loop-{}", std::process::id()))
    });
    let dir = runs.join(NEXT.fetch_add(1, Ordering::Relaxed).to_string());
    std::fs::create_dir_all(&dir).expect("create the run's directory");
    let numbers = |kind: fn(Job) -> bool| {
        let jobs = schedule.jobs.iter().enumerate();
        let of_kind: Vec<String> = jobs
            .filter(|(_, job)| kind(**job))
            .map(|(number, _)| (number + 1).to_string())
            .collect();
        format!("{{{}}}", of_kind.join(", "))
    };
    let config = format!(
        "INIT TraceInit\nNEXT TraceNext\nCONSTANTS\n Blocking = {}\n Stuck = {}\n Plain = {}\n \
         MaxExcluded = {}\n ForgetsOldest = FALSE\n NoTimedFlush = FALSE\n NoFinalFlush = FALSE\n \
         DropsFailedFlush = FALSE\n PollsAfterStop = FALSE\n SkipsDeletes = FALSE\n \
         WaitsForItsJob = FALSE\n ClaimsAfterStop = FALSE\n RetriesAtOnce = FALSE\n MayStall = FALSE\n\
         INVARIANTS TypeOK DeletedIsRemembered ProcessedMeansDeleted CleanExitFlushesAll NoSpin\n\
         PROPERTY NoPollAfterStop\n",
        numbers(Job::blocks),
        numbers(|job| job == Job::Refused),
        numbers(|job| job == Job::Plain),
        schedule.max_excluded,
    );
    let lines: String = run.iter().map(|line| format!("{line}\n")).collect();
    std::fs::write(dir.join("run.cfg"), config).expect("write the run's constants");
    std::fs::write(dir.join("run.jsonl"), lines).expect("write the run");
    let binary = std::env::var_os("EVERYSTATE").unwrap_or_else(|| "everystate".into());
    let output = Command::new(&binary)
        .args(["conform", "-hidden", "5", "-config"])
        .arg(dir.join("run.cfg"))
        .arg("-trace")
        .arg(dir.join("run.jsonl"))
        .arg(spec_dir().join("WorkerLoopTrace.tla"))
        .output()
        .unwrap_or_else(|error| {
            panic!("run {binary:?}: {error}. Install it with `npm install -g everystate@0.4.6`.")
        });
    match output.status.code() {
        Some(0) => {
            std::fs::remove_dir_all(&dir).expect("remove the run");
            Ok(())
        }
        // Refused by the model, or a rule broken on the way.
        Some(12 | 13 | 20) => Err(format!(
            "{}\nthe run: {}",
            String::from_utf8_lossy(&output.stdout),
            dir.display()
        )),
        code => panic!(
            "everystate gave no verdict ({code:?}): {}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        ),
    }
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

/// Whether the run's first process left with `result`.
fn first_exit(run: &[Value], result: &Value) -> bool {
    run.iter()
        .find(|line| line["action"] == "SawExit")
        .is_some_and(|line| line["params"] == *result)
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
        jobs: vec![Job::Blocks, Job::Blocks],
        max_excluded: 1,
        timed_flush: false,
        failures: vec![],
        last_flush_fails: false,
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
            "SIGTERM during a flush between two jobs",
            Schedule {
                jobs: vec![Job::Plain, Job::Plain, Job::Plain],
                timed_flush: true,
                stop: Some(("SawFlushStart", 1)),
                ..quiet.clone()
            },
            |run, actions| {
                let exit = actions.iter().position(|action| *action == "SawExit");
                let left = &run[exit.expect("an exit")]["state"]["status"];
                in_order(actions, "SawFlushStart", "SawStop") && left[2] == "pending"
            },
        ),
        (
            "a block fails, and the next one flushes both hashes",
            Schedule {
                failures: vec![0],
                ..quiet.clone()
            },
            |_, actions| actions.contains(&"SawBlockFail") && actions.contains(&"SawBlock"),
        ),
        (
            "a job that only deletes fails, and the next one flushes both hashes",
            Schedule {
                jobs: vec![Job::Deletes, Job::Deletes],
                failures: vec![0],
                ..quiet.clone()
            },
            |run, actions| {
                let exit = actions.iter().position(|action| *action == "SawExit");
                let left = &run[exit.expect("an exit")]["state"];
                left["status"] == json!(["waiting", "processed"]) && left["gone"] == json!([1, 2])
            },
        ),
        (
            "a job that only deletes is abandoned after its block, and runs again",
            Schedule {
                jobs: vec![Job::Deletes],
                stop: Some(("SawBlock", 1)),
                grace: false,
                ..quiet.clone()
            },
            |_, actions| in_order(actions, "SawStop", "SawExit") && actions.contains(&"SawFailure"),
        ),
        (
            "a timed flush fails, and a later one commits its hash",
            Schedule {
                timed_flush: true,
                failures: vec![0, 1, 2, 3],
                ..quiet.clone()
            },
            |run, actions| {
                let commits =
                    |line: &Value| line["action"] == "SawFlush" && line["params"] != json!([0]);
                actions.contains(&"SawFlushFail") && run.iter().any(commits)
            },
        ),
        (
            "a job is abandoned with its hash in memory, which the exit flushes",
            Schedule {
                stop: Some(("SawBlock", 2)),
                grace: false,
                ..quiet.clone()
            },
            |run, actions| {
                in_order(actions, "SawStop", "SawExit") && first_exit(run, &json!(["flushed", 1]))
            },
        ),
        (
            "the last flush fails",
            Schedule {
                last_flush_fails: true,
                ..quiet
            },
            |run, _| first_exit(run, &json!(["failed", 0])),
        ),
    ];
    for (name, schedule, reached) in cases {
        let run = run(&schedule);
        assert!(
            reached(&run, &actions(&run)),
            "not reached: {name}: {run:#?}"
        );
        if let Err(why) = conforms(&schedule, &run) {
            panic!("{name}: {why}");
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
        // A refusal is one kind of failure, at whatever step: shrink through them.
        .signature(|_| "refused by the model".to_owned())
        .no_regressions();
    let report = check(
        &config,
        schedule.with_shrink(shrink),
        |schedule: Schedule| {
            let run = run(&schedule);
            let actions = actions(&run);
            let refused = schedule.jobs.iter().filter(|job| **job == Job::Refused);
            classify(refused.count() > schedule.max_excluded, "list overflows");
            for (action, name) in [
                ("SawBlockFail", "block fails"),
                ("SawFlushFail", "timed flush fails"),
                ("SawSettle", "a job settles"),
            ] {
                classify(actions.contains(&action), name);
            }
            classify(schedule.jobs.contains(&Job::Deletes), "a job only deletes");
            classify(
                in_order(&actions, "SawStop", "SawExit") && !schedule.grace,
                "stopped without grace",
            );
            classify(
                in_order(&actions, "SawFlushStart", "SawStop"),
                "stop in a flush",
            );
            match conforms(&schedule, &run) {
                Ok(()) => TestResult::Pass,
                Err(why) => TestResult::fail(why),
            }
        },
    );
    println!("{report}");
    report.assert_passed();
    for common in [
        "list overflows",
        "a job settles",
        "a job only deletes",
        "stopped without grace",
    ] {
        assert!(
            report.labels.contains_key(common),
            "no run covered: {common}"
        );
    }
}

/// The check can say no: a run with one step missing, or one fact changed, is
/// not a run of the model.
#[test]
#[ignore = "requires BITMAGNET_PROCESSOR_TEST_DATABASE_URL pointing at disposable migrated PostgreSQL, and everystate"]
fn an_altered_run_is_refused() {
    let schedule = Schedule {
        jobs: vec![Job::Blocks, Job::Blocks, Job::Refused, Job::Plain],
        max_excluded: 1,
        timed_flush: false,
        failures: vec![],
        last_flush_fails: false,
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
    assert_eq!(recorded[exit]["params"], json!(["flushed", 1]));

    let mut without_a_refusal = recorded.clone();
    without_a_refusal.remove(at("SawRefusal"));
    for (steps, line) in without_a_refusal.iter_mut().enumerate() {
        line["state"]["seen"] = json!(steps);
    }
    let mut forgotten_hash = recorded.clone();
    forgotten_hash[exit]["state"]["filter"] = json!([1]);
    let mut unsettled = recorded.clone();
    unsettled[exit]["state"]["status"][3] = json!("pending");
    let mut silent_exit = recorded.clone();
    silent_exit[exit]["params"] = json!(["nothing", 0]);
    // Each is refused at the step that was altered, not before or after it.
    for (name, run, step) in [
        ("a refusal is missing", without_a_refusal, at("SawRefusal")),
        (
            "a deleted torrent's hash is not in the filter",
            forgotten_hash,
            exit,
        ),
        ("a settled job is still pending", unsettled, exit),
        ("the exit reports nothing to flush", silent_exit, exit),
    ] {
        let why = conforms(&schedule, &run).expect_err(name);
        let line = format!("line {} (observation", step + 1);
        assert!(why.contains(&line), "{name}: not at {line}: {why}");
    }
}
