//! What the real sole worker committed, transaction by transaction, against
//! `docs/dev/rust-rewrite/spec/sole_settlement.spock`.
//!
//! `SpecTrace` looks at the database after each poll. Here every commit is a line, every row of
//! the queue is accounted for, and the last line is compared with what a new connection reads.
//!
//! With `SPOCK_TRACE_DIR` set, `campaigns.py traces` gives the same runs to the `spock` binary.

use bitmagnet_campaign::prelude::{gens, Config, GenExt, Source};
use bitmagnet_campaign::{assert_seen, Refusal, Seen};
use bitmagnet_commit_trace::observer::{Commit, HistoryError, Look, Write};
use bitmagnet_commit_trace::process_torrent::{
    Poll, Recorder, Reply, Run, Torrent, COMMITS, PRODUCER, UNOBSERVED, WORKER,
};
use bitmagnet_commit_trace::reader::{Campaign, Expected, Reason, Recording, Verdict};
use serde_json::json;
use sqlx::{Connection as _, PgConnection};

use super::*;

#[path = "committed_effects/source_limit.rs"]
mod source_limit;

/// The most polls that a run here needs.
const MAX_POLLS: usize = 12;

fn torrent(info_hash: &str, kind: &str, content: Option<&str>) -> Torrent {
    Torrent {
        info_hash: info_hash.to_owned(),
        label: SpecTrace::label(info_hash).to_owned(),
        kind: kind.to_owned(),
        content: content.map(str::to_owned),
    }
}

/// A run in progress: the recorder, and a pool for each side, so that a commit carries the
/// name of the side that made it.
struct Stage {
    recorder: Recorder,
    producer: PgPool,
    worker_pool: PgPool,
    worker: ProcessTorrentWorker,
    /// To set up faults, which are not part of the run.
    outside: PgPool,
}

impl Stage {
    async fn set(
        run: &str,
        outside: PgPool,
        torrents: Vec<Torrent>,
        answers: Vec<(&'static str, Answer)>,
    ) -> Self {
        let url = std::env::var(TEST_DATABASE_URL).expect("checked by connect()");
        let recorder = Recorder::start(run, &url, TEST_DATABASE_NAME, torrents)
            .await
            .expect("start recording");
        let pool = |author| {
            PgPoolOptions::new()
                .max_connections(4)
                .connect_with(recorder.connect_as(author))
        };
        let producer = pool(PRODUCER).await.expect("connect the producer");
        let worker_pool = pool(WORKER).await.expect("connect the worker");
        Self {
            worker: forgetful_sole_worker(&worker_pool, &FakeTmdb::new(answers)),
            recorder,
            producer,
            worker_pool,
            outside,
        }
    }

    /// Queues a job of `info_hashes`. Returns its id.
    async fn enqueue(&mut self, info_hashes: &[&str]) -> String {
        let payload = json!({ "InfoHashes": info_hashes }).to_string();
        let id = enqueue_raw(&self.producer, &payload).await;
        self.recorder.committed().await.expect("record the job");
        id
    }

    async fn poll(&mut self) -> (Result<AdmittedConsumeOutcome, String>, Look) {
        let outcome = self.worker.run_once().await;
        let reply = match outcome {
            Ok(AdmittedConsumeOutcome::Settled(ConsumeOutcome::Empty)) => Reply::Idle,
            Ok(AdmittedConsumeOutcome::Settled(_) | AdmittedConsumeOutcome::Split { .. }) => {
                Reply::Settled
            }
            Ok(AdmittedConsumeOutcome::Abstained { .. }) => Reply::Refused,
            Ok(AdmittedConsumeOutcome::Enqueued { .. }) => {
                unreachable!("this queue has no batches")
            }
            Err(_) => Reply::Failed,
        };
        let look = self.recorder.polled(reply).await.expect("record the poll");
        (outcome.map_err(|error| error.to_string()), look)
    }

    /// Polls until the queue has nothing more to do, and ends the run.
    async fn play_out(mut self) -> Run {
        for _ in 0..MAX_POLLS {
            if let (Ok(AdmittedConsumeOutcome::Settled(ConsumeOutcome::Empty)), _) =
                self.poll().await
            {
                return self.end().await;
            }
        }
        panic!("the queue is not empty after {MAX_POLLS} polls");
    }

    async fn end(self) -> Run {
        drop(self.worker);
        self.worker_pool.close().await;
        self.producer.close().await;
        self.recorder.finish().await.expect("a whole history")
    }

    /// Runs `body` in a trigger on `table`, for the rows that meet `condition`. `BEFORE ..` it
    /// changes what a statement writes, and that is what is recorded. `AFTER ..` it runs when
    /// the transaction is about to commit.
    async fn fault(&self, when: &str, table: &str, condition: &str, body: &str) {
        let kind = if when.starts_with("AFTER") {
            ("CONSTRAINT TRIGGER", "DEFERRABLE INITIALLY DEFERRED")
        } else {
            ("TRIGGER", "")
        };
        sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            "CREATE FUNCTION fault() RETURNS trigger LANGUAGE plpgsql AS $$ \
             BEGIN IF {condition} THEN {body} END IF; RETURN NEW; END $$; \
             CREATE {} fault {when} ON {table} {} FOR EACH ROW EXECUTE FUNCTION fault();",
            kind.0, kind.1
        )))
        .execute(&self.outside)
        .await
        .expect("install the fault");
    }

    async fn repair(&self) {
        remove_fault(&self.outside).await;
    }
}

async fn remove_fault(pool: &PgPool) {
    sqlx::raw_sql(
        "DROP FUNCTION IF EXISTS fault() CASCADE; DROP FUNCTION IF EXISTS in_turn() CASCADE",
    )
    .execute(pool)
    .await
    .expect("remove the fault");
}

/// A split makes all its children due at the same moment, so the queue may give them out in any
/// order. With this they come in the order of [`split_stage`], and a run always has the same lines.
async fn give_out_in_turn(pool: &PgPool) {
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "CREATE FUNCTION in_turn() RETURNS trigger LANGUAGE plpgsql AS $$ \
         BEGIN \
           NEW.run_after := NEW.run_after + interval '1 microsecond' * coalesce(array_position( \
             ARRAY['[\"{HASH_LOCAL}\"]', '[\"{HASH_UNKNOWN}\"]', '[\"{HASH_FOUND}\"]'], \
             (NEW.payload->'InfoHashes')::text), 0); \
           RETURN NEW; \
         END $$; \
         CREATE TRIGGER in_turn BEFORE INSERT ON queue_jobs \
         FOR EACH ROW EXECUTE FUNCTION in_turn();"
    )))
    .execute(pool)
    .await
    .expect("give out one child after the other");
}

/// The parent of a split names several torrents, and no other job here does.
const IS_PARENT: &str = "jsonb_array_length(NEW.payload->'InfoHashes') > 1";

/// A queue with a job of three torrents that the loader refuses whole for one of them. Two can
/// be filed: one under the movie that is stored, one under a movie that TMDB finds.
async fn split_stage(run: &str) -> Stage {
    let pool = connect().await;
    remove_fault(&pool).await;
    give_out_in_turn(&pool).await;
    seed_tmdb_fixture(&pool).await;
    seed_too_many_sources(&pool).await;
    Stage::set(
        run,
        pool,
        vec![
            torrent(HASH_LOCAL, "Good", Some("movie/tmdb/42")),
            torrent(HASH_UNKNOWN, "TooBig", None),
            torrent(HASH_FOUND, "Good", Some("movie/tmdb/777")),
        ],
        found_answers(),
    )
    .await
}

/// [`split_stage`]'s job, split and played out while `fault` is there.
async fn split_run(run: &str, fault: Option<[&str; 4]>) -> (String, Run) {
    let mut stage = split_stage(run).await;
    let outside = stage.outside.clone();
    let parent = stage
        .enqueue(&[HASH_LOCAL, HASH_UNKNOWN, HASH_FOUND, HASH_LOCAL])
        .await;
    if let Some([when, table, condition, body]) = fault {
        stage.fault(when, table, condition, body).await;
    }
    let run = stage.play_out().await;
    remove_fault(&outside).await;
    (parent, run)
}

/// The steps that a trace's lines name, with `?` for a commit that could be more than one step.
fn steps(recording: &Recording) -> Vec<String> {
    let lines = recording.lines.iter().skip(1);
    lines
        .map(|line| {
            let line: Value = serde_json::from_str(line).expect("a line");
            line["action"].as_str().unwrap_or("?").to_owned()
        })
        .collect()
}

/// A row that a write left.
fn row(text: Option<&String>) -> Value {
    serde_json::from_str(text.expect("a row")).expect("a row")
}

/// `commit`'s inserts into `queue_jobs`, without what differs from run to run. They are in the order
/// of their fingerprints, as a split adds them.
fn added_jobs(commit: &Commit) -> Vec<Value> {
    let added = commit
        .writes
        .iter()
        .filter(|write| write.relation == "queue_jobs" && write.old.is_none());
    added
        .map(|write| {
            let mut row = row(write.new.as_ref());
            let row = row.as_object_mut().expect("a row");
            for column in ["id", "created_at", "run_after"] {
                assert!(row.remove(column).is_some_and(|value| value.is_string()));
            }
            Value::Object(std::mem::take(row))
        })
        .collect()
}

/// The row of a split's job for `info_hash`, as [`added_jobs`] gives it.
fn child_row(info_hash: &str) -> Value {
    let job = &split_children(&[info_hash])[info_hash];
    json!({
        "queue": "process_torrent",
        "fingerprint": job.fingerprint,
        "payload": serde_json::from_str::<Value>(&job.payload).expect("a payload"),
        "status": "pending",
        "retries": 0,
        "max_retries": 2,
        "priority": 0,
        "error": null,
        "ran_at": null,
        "deadline": null,
        "archival_duration": "168:00:00",
    })
}

/// The one write to the job `id` in `commit`.
fn write_to<'a>(commit: &'a Commit, id: &str) -> &'a Write {
    let mut writes = commit.writes.iter().filter(|write| {
        write.relation == "queue_jobs" && row(write.new.as_ref().or(write.old.as_ref()))["id"] == id
    });
    let write = writes.next().expect("a write to the job");
    assert!(writes.next().is_none(), "two writes to {id}");
    write
}

/// The split and its children, and the last state they lead to.
async fn a_split_that_succeeds() -> Run {
    let (parent, run) = split_run("commits-split", None).await;
    assert_eq!(
        steps(&run.recording),
        [
            "enqueue",
            "split_or_fail",
            "polled", // the parent
            "persist",
            "settle",
            "polled", // the torrent that is stored
            "?",
            "polled", // the one with too many sources, which fails
            "persist",
            "settle",
            "polled", // the one that TMDB finds
            "polled",
        ]
    );
    // The parent is the row that the producer queued. One commit settles it and adds a job for
    // each torrent, and changes nothing else.
    let split = &run.history.commits[1];
    assert_eq!((split.author.as_str(), split.writes.len()), (WORKER, 4));
    let settled = write_to(split, &parent);
    let (before, mut after) = (row(settled.old.as_ref()), row(settled.new.as_ref()));
    assert!(after["ran_at"].is_string());
    assert_eq!(after["status"], "processed");
    for column in ["ran_at", "status"] {
        after[column] = before[column].clone();
    }
    assert_eq!(after, before);
    let mut children = [HASH_LOCAL, HASH_UNKNOWN, HASH_FOUND];
    children.sort_by_key(|hash| child_row(hash)["fingerprint"].to_string());
    assert_eq!(added_jobs(split), children.map(child_row));
    // Each row keeps its identity to the end.
    let label = |hashes: &[&str]| {
        hashes
            .iter()
            .map(|hash| SpecTrace::label(hash).to_owned())
            .collect()
    };
    assert_eq!(run.jobs[0].id, parent);
    assert_eq!(
        run.jobs
            .iter()
            .map(|job| job.torrents.clone())
            .collect::<Vec<BTreeSet<_>>>(),
        [
            label(&children),
            label(&children[..1]),
            label(&children[1..2]),
            label(&children[2..]),
        ]
    );
    assert_eq!(
        run.recording.end,
        Some(json!({
            "active": [],
            "deleted": [],
            "failed": ["unknown"],
            "misfiled": [],
            "persisted": ["found", "local"],
            "rows": [
                [["found"], ["Processed"]],
                [["found", "local", "unknown"], ["Processed"]],
                [["local"], ["Processed"]],
                [["unknown"], ["Failed"]],
            ],
        }))
    );
    run
}

/// Every statement of the split succeeds, and its COMMIT fails. Nothing may be left, and the job
/// is split at the next poll, beside a child that somebody has queued meanwhile.
async fn a_split_that_is_rolled_back() -> Run {
    let pool = connect().await;
    remove_fault(&pool).await;
    seed_tmdb_fixture(&pool).await;
    // As in a_split_commits_with_its_settle_or_not_at_all: these two can't be persisted together.
    seed_hint(
        &pool,
        HASH_FOUND,
        "movie",
        &[("content_source", "'imdb'"), ("content_id", "'tt0000042'")],
    )
    .await;
    let mut stage = Stage::set(
        "commits-rollback",
        pool,
        vec![
            torrent(HASH_LOCAL, "Clashing", Some("movie/tmdb/42")),
            torrent(HASH_FOUND, "Clashing", Some("movie/tmdb/42")),
        ],
        vec![
            ("/find/tt0000042", answer(200, None, FIND_42)),
            ("/movie/42", answer(200, None, DETAILS_42)),
        ],
    )
    .await;
    let parent = stage.enqueue(&[HASH_LOCAL, HASH_FOUND]).await;
    let before = job_row(&stage.outside, &parent).await;
    stage
        .fault(
            "AFTER UPDATE",
            "queue_jobs",
            &format!("NEW.status = 'processed' AND {IS_PARENT}"),
            "RAISE EXCEPTION 'the settle does not commit';",
        )
        .await;

    let (outcome, look) = stage.poll().await;
    let error = outcome.expect_err("the settle fails");
    assert!(error.contains("the settle does not commit"), "{error}");
    // Two children and the parent were written, and all of it was undone.
    assert_eq!((look.commits.len(), look.undone), (0, Some(3)));
    assert_eq!(job_row(&stage.outside, &parent).await, before);
    assert_eq!(queue_job_count(&stage.outside).await, 1);

    stage.repair().await;
    let ActiveJobInsertReceipt::Inserted { id: waiting } = QueueStore::new(stage.producer.clone())
        .insert_job_idempotent(&split_children(&[HASH_FOUND])[HASH_FOUND])
        .await
        .expect("queue a child")
    else {
        panic!("the child was not queued");
    };
    stage.recorder.committed().await.expect("record the child");
    let outside = stage.outside.clone();
    let run = stage.play_out().await;
    // The split that did not commit, and the one that did. One child waits already then, so it
    // adds a single job, as a settle can too, and has no name.
    let parent_twice = ["enqueue", "crash", "polled", "enqueue", "?", "polled"];
    let children = ["persist", "settle", "polled"].repeat(2);
    let expected = [&parent_twice[..], &children, &["polled"]].concat();
    assert_eq!(steps(&run.recording), expected);
    let split = &run.history.commits[2];
    assert_eq!(added_jobs(split), [child_row(HASH_LOCAL)]);
    assert_eq!(
        row(write_to(split, &parent).new.as_ref())["status"],
        "processed"
    );
    assert_eq!(run.jobs.len(), 3);
    assert_eq!((&run.jobs[0].id, &run.jobs[1].id), (&parent, &waiting));

    // The waiting child refreshes the seeded movie. The child that finds it
    // locally then attaches it without writing the movie a second time.
    assert_eq!(
        row(write_to(&run.history.commits[4], &waiting).new.as_ref())["status"],
        "processed"
    );
    let movie = run.history.commits[3]
        .writes
        .iter()
        .find(|write| write.relation == "content")
        .expect("the hinted child updates the movie");
    assert_eq!(
        row(movie.old.as_ref()).get("original_language"),
        Some(&Value::Null)
    );
    assert_eq!(row(movie.new.as_ref())["original_language"], "en");
    assert_eq!(
        run.history
            .commits
            .iter()
            .flat_map(|commit| &commit.writes)
            .filter(|write| write.relation == "content")
            .count(),
        1,
        "local reuse rewrote the movie"
    );
    let language = sqlx::query_scalar::<_, Option<String>>(
        "SELECT original_language FROM content \
         WHERE type = 'movie' AND source = 'tmdb' AND id = '42'",
    )
    .fetch_one(&outside)
    .await
    .expect("read the movie after both children settled");
    assert_eq!(language.as_deref(), Some("en"));

    assert_eq!(
        run.recording.end,
        Some(json!({
            "active": [],
            "deleted": [],
            "failed": [],
            "misfiled": [],
            "persisted": ["found", "local"],
            "rows": [
                [["found"], ["Processed"]],
                [["found", "local"], ["Processed"]],
                [["local"], ["Processed"]],
            ],
        }))
    );
    run
}

/// The two runs together, each commit a step of the model, and the last state the database's.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_PROCESSOR_TEST_DATABASE_URL pointing at disposable migrated PostgreSQL"]
async fn every_commit_of_a_split_is_a_step_of_the_model() {
    let mut campaign = Campaign::default();
    let split = a_split_that_succeeds().await;
    campaign.add("split", &COMMITS.read(&split.recording));
    let rollback = a_split_that_is_rolled_back().await;
    campaign.add("rollback", &COMMITS.read(&rollback.recording));
    campaign.finish(&Expected {
        seen: &[
            "crash",
            "enqueue",
            "persist",
            "polled",
            "settle",
            "split_or_fail",
        ],
        inferred: &["classify"],
        // No torrent is refused or changes here, and only broken workers owe an
        // insert. Nor is there a reason to give a job back.
        not_taken: &[
            "carve",
            "change",
            "fail_to_persist",
            "insert_owed",
            "leave",
            "publish",
            "publish_nothing",
            "refused_write",
            "reject",
        ],
        unobserved: UNOBSERVED,
    });
}

/// Wait for the worker at this split's barrier, even if another advisory lock is in use.
async fn held_up(pool: &PgPool) {
    let waits = "SELECT EXISTS (SELECT FROM pg_locks WHERE locktype = 'advisory' AND NOT granted \
                 AND classid = 0 AND objid = 49 AND objsubid = 1 \
                 AND database = (SELECT oid FROM pg_database WHERE datname = current_database()))";
    tokio::time::timeout(Duration::from_secs(30), async {
        while !sqlx::query_scalar::<_, bool>(waits)
            .fetch_one(pool)
            .await
            .expect("read the locks")
        {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the split must reach the barrier");
}

const HOLD: &str = "PERFORM pg_advisory_xact_lock(49);";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Stop {
    Insert,
    Commit,
    InTime,
}

/// Read every job on a new connection after one poll, before another worker can take one.
/// The hashes come from the original request, not the queue's receipts.
async fn after_stop(
    recorder: &Recorder,
    parent: &str,
    hashes: &[&str],
    wanted: &[&str],
) -> Result<String, Refusal> {
    let mut reader = PgConnection::connect_with(&recorder.connect_as("reader"))
        .await
        .expect("read after the stop");
    let jobs = sqlx::query_as::<_, (String, String, Value, bool)>(
        "SELECT id, status::text, payload, run_after <= clock_timestamp() AND priority = 0 \
         AND retries = 0 AND max_retries = 2 AND queue = 'process_torrent' FROM queue_jobs",
    )
    .fetch_all(&mut reader)
    .await
    .expect("all the jobs");
    let mut children: BTreeSet<_> = wanted.iter().copied().collect();
    let mut status = None;
    for (id, state, payload, due) in &jobs {
        if id == parent {
            if !due || *payload != json!({"InfoHashes": hashes}) {
                return Err(Refusal::new(
                    "the parent changed at the stop",
                    format!("{jobs:?}"),
                ));
            }
            status = Some(state.clone());
        } else {
            let hash = payload["InfoHashes"][0].as_str().unwrap_or_default();
            if !due
                || state != "pending"
                || !children.remove(hash)
                || *payload != json!({"ClassifierWorkflow":"default","InfoHashes":[hash]})
            {
                return Err(Refusal::new(
                    "an unexpected child at the stop",
                    format!("{jobs:?}"),
                ));
            }
        }
    }
    if !children.is_empty() {
        return Err(Refusal::new(
            "a child is missing at the stop",
            format!("{children:?}"),
        ));
    }
    status.ok_or_else(|| Refusal::new("the parent is missing at the stop", parent))
}

async fn stop_during_split(run: &str, hashes: &[&str], at: Stop) -> Result<Seen, Refusal> {
    let mut stage = split_stage(run).await;
    let parent = stage.enqueue(hashes).await;
    let at_commit = format!("NEW.status = 'processed' AND {IS_PARENT}");
    // In the lost reply case let PostgreSQL finish before noticing the disconnect.
    // The setting ends with the transaction that runs the deferred trigger.
    let finish = format!("SET LOCAL client_connection_check_interval = 0; {HOLD}");
    let (when, condition, body) = match at {
        Stop::Insert => ("BEFORE INSERT", "TRUE", HOLD),
        Stop::Commit => ("AFTER UPDATE", &*at_commit, &*finish),
        Stop::InTime => ("AFTER UPDATE", &*at_commit, HOLD),
    };
    stage.fault(when, "queue_jobs", condition, body).await;
    let gives_up = at != Stop::InTime;
    let mut hold = stage.outside.acquire().await.expect("a connection");
    let lock = "SELECT pg_advisory_lock(49)";
    sqlx::query(lock).execute(&mut *hold).await.expect("lock");
    let release = async {
        let unlock = "SELECT pg_advisory_unlock(49)";
        sqlx::query(unlock)
            .execute(&mut *hold)
            .await
            .expect("unlock");
    };

    let config = ProcessTorrentWorkerConfig {
        shutdown_grace: Duration::from_secs(if gives_up { 0 } else { 60 }),
        ..sole_config()
    };
    let tmdb = FakeTmdb::new(found_answers());
    let stopped = tmdb_worker_retrying(&stage.worker_pool, &tmdb, 1, config, None);
    let (told, was_told) = tokio::sync::oneshot::channel();
    let (capture, logs) = capture_logs();
    let mut claimed = false;
    let stop = async {
        held_up(&stage.outside).await;
        let messages = capture.text();
        claimed = capture.claims() == [parent.as_str()]
            && messages.contains(&format!(
                "torrent {HASH_UNKNOWN} has 1025 source rows, above the 1024-row limit"
            ))
            && !messages.contains("process_torrent job split");
        told.send(()).expect("tell the test");
    };
    if gives_up {
        stopped.run_until(stop).await;
        release.await;
    } else {
        tokio::join!(stopped.run_until(stop), async {
            was_told.await.expect("the stop");
            release.await;
        });
    }
    drop(logs);
    drop(hold);
    // The loop does not say what became of the job. Wait for the transaction to
    // finish, and take out the barriers even when Ephyra will try a smaller case.
    let look = stage
        .recorder
        .polled(Reply::Failed)
        .await
        .expect("record the stopped worker");
    stage.repair().await;
    let messages = capture.text();
    let gave_up = messages.contains("abandoning the in-flight");
    let replied = messages.contains(&format!("process_torrent job split job_id={parent} "));
    if !claimed
        || capture.claims() != [parent.as_str()]
        || gave_up != gives_up
        || replied == gave_up
    {
        return Err(Refusal::new(
            "the worker did not stop in the loader split",
            messages,
        ));
    }

    let committed = at != Stop::Insert;
    let wanted = if committed { hashes } else { &[] };
    let status = after_stop(&stage.recorder, &parent, hashes, wanted).await?;
    worker_loop::split_exit(replied, &status)?;
    let distinct: BTreeSet<_> = hashes.iter().copied().collect();
    let count = distinct.len();
    // Undone are the inserts of one statement. The settle would come after them.
    let (commits, undone, state) = if committed {
        (1, 0, "processed")
    } else {
        (0, count as i64, "pending")
    };
    if (look.commits.len(), look.undone, status.as_str()) != (commits, Some(undone), state) {
        return Err(Refusal::new(
            "the split stopped in the wrong state",
            format!("{status} {look:?}"),
        ));
    }
    let played = stage.play_out().await;
    // Two new rows could also come from a carve. The recorder leaves the
    // action unnamed then. Check the actual writes for both sizes.
    let action = if count == 2 { "?" } else { "split_or_fail" };
    let whole = ["enqueue", action, "polled"];
    let retry = ["enqueue", "crash", "polled", action, "polled"];
    let expected: &[&str] = if committed { &whole } else { &retry };
    let actions = steps(&played.recording);
    if !actions
        .get(..expected.len())
        .is_some_and(|first| first == expected)
    {
        return Err(Refusal::new(
            "the next worker did not carry on",
            format!("{actions:?}"),
        ));
    }
    let split = &played.history.commits[1];
    let mut wanted: Vec<_> = distinct.iter().copied().map(child_row).collect();
    wanted.sort_by_key(|row| row["fingerprint"].to_string());
    if split.author != WORKER || split.writes.len() != count + 1 || added_jobs(split) != wanted {
        return Err(Refusal::new(
            "the parent and all its children must commit together",
            format!("{split:?}"),
        ));
    }
    let verdict = COMMITS.read(&played.recording);
    if !matches!(verdict, Verdict::Conforms(_)) {
        return Err(Refusal::from_message(verdict));
    }
    let children = played
        .jobs
        .iter()
        .filter(|job| job.torrents.len() == 1)
        .count();
    let good: BTreeSet<_> = distinct
        .into_iter()
        .filter(|hash| *hash != HASH_UNKNOWN)
        .map(SpecTrace::label)
        .collect();
    let end = played
        .recording
        .end
        .expect("the model checked the final read");
    if children != count
        || end["active"] != json!([])
        || end["failed"] != json!(["unknown"])
        || end["persisted"] != json!(good)
    {
        return Err(Refusal::new("the children did not finish as required", end));
    }
    let mut seen = Seen::nothing();
    seen.mark(status == "pending", "the split rolls back");
    seen.mark(
        status == "processed" && gave_up,
        "the split commits without a reply",
    );
    seen.mark(replied, "the split finishes in time");
    seen.mark(children == 2, "two children");
    seen.mark(children == 3, "three children");
    seen.mark(children < hashes.len(), "a repeated hash gets one child");
    Ok(seen)
}

/// The worker's own loop is told to stop in the middle of a split.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_PROCESSOR_TEST_DATABASE_URL pointing at disposable migrated PostgreSQL, and everystate"]
async fn a_stop_during_a_split_leaves_all_of_it_or_nothing() {
    for (run, at) in [
        ("commits-stop-in-time", Stop::InTime),
        ("commits-stop-at-insert", Stop::Insert),
        ("commits-stop-at-commit", Stop::Commit),
    ] {
        stop_during_split(run, &[HASH_LOCAL, HASH_UNKNOWN, HASH_FOUND], at)
            .await
            .unwrap_or_else(|why| panic!("{run}: {why}"));
    }
}

#[test]
#[ignore = "requires BITMAGNET_PROCESSOR_TEST_DATABASE_URL pointing at disposable migrated PostgreSQL, and everystate"]
fn a_split_stopped_in_the_worker_keeps_every_torrent() {
    let config = Config::default()
        .name("split_stops")
        .seed(20_261_227)
        .tests(24)
        .timeout(Duration::from_secs(180))
        .no_regressions();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("a runtime");
    // Keep the interruption point while shrinking, and require a good neighbour
    // of the hash that exceeds the loader's limit even in the smallest case.
    let stop = |g: &mut Source| *g.pick(&[Stop::Insert, Stop::Commit, Stop::InTime]);
    let hashes = gens::vec(gens::pick_from(vec![HASH_LOCAL, HASH_FOUND, HASH_UNKNOWN]))
        .len(2..=4)
        .filter("a loader split", |hashes| {
            hashes.contains(&HASH_UNKNOWN) && hashes.iter().any(|hash| *hash != HASH_UNKNOWN)
        });
    let mut run = 0;
    let report = bitmagnet_campaign::run(&config, (stop, hashes), |(at, hashes)| {
        run += 1;
        runtime.block_on(stop_during_split(
            &format!("split_stops/{run:05}"),
            &hashes,
            at,
        ))
    });
    let wanted = [
        "a repeated hash gets one child",
        "the split commits without a reply",
        "the split finishes in time",
        "the split rolls back",
        "three children",
        "two children",
    ];
    assert_seen(&report, wanted.map(|label| (label, 1)));
}

/// A job that the worker gives back, here for a TMDB key that is not valid. The poll is on
/// record although nothing came of it, and the job waits as it was.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_PROCESSOR_TEST_DATABASE_URL pointing at disposable migrated PostgreSQL"]
async fn a_job_that_is_given_back_leaves_no_commit() {
    let pool = connect().await;
    remove_fault(&pool).await;
    seed_tmdb_fixture(&pool).await;
    let mut stage = Stage::set(
        "commits-refusal",
        pool,
        vec![torrent(HASH_FOUND, "Locked", Some("movie/tmdb/777"))],
        vec![("/authentication", answer(401, None, "{}"))],
    )
    .await;
    stage.enqueue(&[HASH_FOUND]).await;
    let (outcome, _) = stage.poll().await;
    assert!(
        matches!(outcome, Ok(AdmittedConsumeOutcome::Abstained { .. })),
        "{outcome:?}"
    );
    let run = stage.end().await;
    let refused = Poll {
        reply: Reply::Refused,
        commits: 0,
        undone: Some(0),
    };
    assert_eq!(run.polls, [refused]);
    assert_eq!(steps(&run.recording), ["enqueue", "leave", "polled"]);
    let verdict = COMMITS.read(&run.recording);
    assert!(matches!(verdict, Verdict::Conforms(_)), "{verdict}");
    let end = run.recording.end.as_ref().expect("nothing is open");
    assert_eq!(end["rows"], json!([[["found"], ["Active"]]]));

    // Without that reason, the model does not let a job lie: a worker that gives every job back
    // is refused, and so is one that says there was none.
    let mut idle = run.recording.clone();
    idle.lines.remove(2);
    for mut no_reason in [run.recording, idle] {
        no_reason.lines[0] = no_reason.lines[0].replace("Locked", "Good");
        let Verdict::Refused(refusal) = COMMITS.read(&no_reason) else {
            panic!("{}", COMMITS.read(&no_reason));
        };
        assert_eq!((refusal.line, refusal.reason), (3, Reason::NotEnabled));
    }
}

/// An error does not say how the transaction ended. While it is open, nothing is claimed about
/// it. If it commits after all, the job was settled, whatever the caller was told. Plain
/// statements stand in for the worker here.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_PROCESSOR_TEST_DATABASE_URL pointing at disposable migrated PostgreSQL"]
async fn an_error_is_no_evidence_of_a_rollback() {
    let pool = connect().await;
    remove_fault(&pool).await;
    seed_tmdb_fixture(&pool).await;
    let torrents = vec![torrent(HASH_UNKNOWN, "TooBig", None)];
    let mut stage = Stage::set("commits-lost-reply", pool, torrents, vec![]).await;
    stage.recorder = stage.recorder.with_patience(Duration::from_millis(200));
    let id = stage.enqueue(&[HASH_UNKNOWN]).await;
    let mut settle = stage.worker_pool.begin().await.expect("begin");
    sqlx::query("UPDATE queue_jobs SET status = 'failed' WHERE id = $1")
        .bind(&id)
        .execute(&mut *settle)
        .await
        .expect("settle");

    let look = stage
        .recorder
        .polled(Reply::Failed)
        .await
        .expect("record the poll");
    assert_eq!((look.commits.len(), look.undone), (0, None));
    settle.commit().await.expect("commit after all");
    let look = stage
        .recorder
        .polled(Reply::Failed)
        .await
        .expect("record the poll");
    assert_eq!((look.commits.len(), look.undone), (1, Some(0)));
    let run = stage.end().await;
    assert_eq!(steps(&run.recording), ["enqueue", "?", "polled"]);
    let verdict = COMMITS.read(&run.recording);
    assert!(matches!(verdict, Verdict::Conforms(_)), "{verdict}");
}

/// Three workers that lose or misplace something, each made from the real one by a trigger that
/// changes what a statement does. The worker reports success in all three. The model must
/// refuse each at the commit that did it, for what it did.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_PROCESSOR_TEST_DATABASE_URL pointing at disposable migrated PostgreSQL"]
async fn a_worker_that_loses_or_misplaces_something_is_refused() {
    let of_found = format!("NEW.payload->'InfoHashes' = '[\"{HASH_FOUND}\"]'");
    for (run, fault, line, step, reason) in [
        (
            "commits-missing-parent",
            [
                "BEFORE UPDATE",
                "queue_jobs",
                IS_PARENT,
                "DELETE FROM queue_jobs WHERE id = NEW.id; RETURN NULL;",
            ],
            3,
            "split_or_fail",
            Reason::fields(["rows"]),
        ),
        (
            "commits-missing-child",
            [
                "AFTER INSERT",
                "queue_jobs",
                &of_found,
                "DELETE FROM queue_jobs WHERE id = NEW.id;",
            ],
            3,
            // The recorder names no step for a commit that adds a row and takes it away.
            "?",
            Reason::fields(["active", "rows"]),
        ),
        (
            "commits-wrong-association",
            [
                "BEFORE INSERT",
                "torrent_contents",
                "NEW.content_id = '777'",
                "NEW.content_id := '42';",
            ],
            10,
            "persist",
            Reason::fields(["misfiled", "persisted"]),
        ),
    ] {
        let (_, recorded) = split_run(run, Some(fault)).await;
        let Verdict::Refused(refusal) = COMMITS.read(&recorded.recording) else {
            panic!("{run}: {}", COMMITS.read(&recorded.recording));
        };
        assert_eq!(
            (refusal.line, &refusal.reason),
            (line, &reason),
            "{run}: {}",
            refusal.report
        );
        assert_eq!(steps(&recorded.recording)[line as usize - 2], step, "{run}");
        assert!(
            recorded
                .polls
                .iter()
                .all(|poll| matches!(poll.reply, Reply::Settled | Reply::Idle)),
            "{run}: {:?}",
            recorded.polls
        );
    }
}

async fn refuse_settle(stage: &Stage) {
    stage
        .fault(
            "AFTER UPDATE",
            "queue_jobs",
            "NEW.status = 'processed'",
            "RAISE EXCEPTION 'the settle does not commit';",
        )
        .await;
}

/// A single poll deletes a banned torrent and needs a retry job for another.
/// The deletion commits before the worker tries to settle the parent.
async fn deleting(run: &str, hashes: &[&str], rollback: bool) -> Result<Seen, Refusal> {
    let pool = connect().await;
    remove_fault(&pool).await;
    deletes::seed_with_doomed(&pool).await;
    let mut stage = Stage::set(
        run,
        pool,
        vec![
            torrent(HASH_A, "Doomed", None),
            torrent(HASH_LOCAL, "Good", Some("movie/tmdb/42")),
            torrent(HASH_UNKNOWN, "Flaky", None),
        ],
        vec![("query=Unknown", answer(500, None, "{}"))],
    )
    .await;
    let parent = stage.enqueue(hashes).await;
    let before = job_row(&stage.outside, &parent).await;
    if rollback {
        refuse_settle(&stage).await;
    }
    let (outcome, look) = stage.poll().await;
    stage.repair().await;
    let wanted: &[&str] = if rollback { &[] } else { &[HASH_UNKNOWN] };
    let status = after_stop(&stage.recorder, &parent, hashes, wanted).await;
    let after = job_row(&stage.outside, &parent).await;
    let played = stage.end().await;
    let deleted = deletes::left(HASH_A).await;
    if deleted != deletes::DELETED {
        return Err(Refusal::new(
            "the deletion must be audited and blocked",
            format!("{deleted:?}"),
        ));
    }
    let status = status?;
    let correct = if rollback {
        matches!(&outcome, Err(error) if error.contains("the settle does not commit"))
            && after == before
            && status == "pending"
            && look.commits.len() == 1
            && look.undone == Some(2)
    } else {
        matches!(&outcome, Ok(AdmittedConsumeOutcome::Split { job, children: 1 }) if job.id == parent)
            && status == "processed"
            && look.undone == Some(0)
            && matches!(look.commits.as_slice(), [_, settle]
                if settle.author == WORKER && settle.writes.len() == 2
                    && added_jobs(settle) == [child_row(HASH_UNKNOWN)])
    };
    if !correct {
        return Err(Refusal::new(
            "the settle must include its retry or roll back",
            format!("{outcome:?} {after:?} {look:?}"),
        ));
    }
    // A settle that adds one job has no action name. The model checks its rows.
    let action = if rollback { "crash" } else { "?" };
    let actions = steps(&played.recording);
    if actions != ["enqueue", "persist", action, "polled"] {
        return Err(Refusal::new(
            "the deletion must commit before the settle",
            format!("{actions:?}"),
        ));
    }
    let verdict = COMMITS.read(&played.recording);
    if !matches!(verdict, Verdict::Conforms(_)) {
        return Err(Refusal::from_message(verdict));
    }
    let saved = hashes.contains(&HASH_LOCAL);
    let persisted = if saved { json!(["local"]) } else { json!([]) };
    let end = played
        .recording
        .end
        .expect("the model checked the final read");
    if end["persisted"] != persisted || end["deleted"] != json!(["a"]) {
        return Err(Refusal::new(
            "the write must leave the failed torrent alone",
            end,
        ));
    }
    let mut seen = Seen::nothing();
    seen.mark(rollback, "the deletion survives a failed settle");
    seen.mark(!rollback, "only the failed torrent gets a retry");
    seen.mark(saved, "the deletion also saves a movie");
    seen.mark(!saved, "the deletion needs no movie");
    seen.mark(
        hashes.len() > 2 + usize::from(saved),
        "a hash occurs more than once",
    );
    Ok(seen)
}

#[test]
#[ignore = "requires BITMAGNET_PROCESSOR_TEST_DATABASE_URL pointing at disposable migrated PostgreSQL"]
fn a_deletion_commits_even_if_the_retry_job_does_not() {
    let config = Config::default()
        .name("deletion_commits")
        .seed(20_261_227)
        .tests(24)
        .timeout(Duration::from_secs(180))
        .no_regressions();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("a runtime");
    let rollback = |g: &mut Source| *g.pick(&[true, false]);
    let hashes = gens::vec(gens::pick_from(vec![HASH_A, HASH_LOCAL, HASH_UNKNOWN]))
        .len(2..=4)
        .filter("a deletion beside a failure", |hashes| {
            hashes.contains(&HASH_A) && hashes.contains(&HASH_UNKNOWN)
        });
    let mut run = 0;
    let report = bitmagnet_campaign::run(&config, (rollback, hashes), |(fails, hashes)| {
        run += 1;
        runtime.block_on(deleting(
            &format!("deletion_commits/{run:05}"),
            &hashes,
            fails,
        ))
    });
    let wanted = [
        "a hash occurs more than once",
        "only the failed torrent gets a retry",
        "the deletion also saves a movie",
        "the deletion needs no movie",
        "the deletion survives a failed settle",
    ];
    assert_seen(&report, wanted.map(|label| (label, 1)));
}

/// After the resolver recovers, the job due is either the parent or just the child.
/// No worker should have to delete the same torrent twice.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_PROCESSOR_TEST_DATABASE_URL pointing at disposable migrated PostgreSQL"]
async fn the_next_worker_finishes_what_failed_beside_a_deletion() {
    for rollback in [false, true] {
        let run = if rollback {
            "commits-delete-parent"
        } else {
            "commits-delete-child"
        };
        let pool = connect().await;
        remove_fault(&pool).await;
        deletes::seed_with_doomed(&pool).await;
        let mut stage = Stage::set(
            run,
            pool,
            vec![
                torrent(HASH_A, "Doomed", None),
                torrent(HASH_FOUND, "Flaky", Some("movie/tmdb/777")),
            ],
            vec![("query=Found", answer(500, None, "{}"))],
        )
        .await;
        let hashes = [HASH_A, HASH_FOUND];
        let parent = stage.enqueue(&hashes).await;
        if rollback {
            refuse_settle(&stage).await;
        }
        let (first, look) = stage.poll().await;
        stage.repair().await;
        let children: &[&str] = if rollback { &[] } else { &[HASH_FOUND] };
        let status = after_stop(&stage.recorder, &parent, &hashes, children)
            .await
            .unwrap_or_else(|why| panic!("{run}: {why}"));
        if rollback {
            assert!(first
                .expect_err("the settle fails")
                .contains("the settle does not commit"));
            assert_eq!(status, "pending");
            assert_eq!((look.commits.len(), look.undone), (1, Some(2)));
        } else {
            assert!(
                matches!(first, Ok(AdmittedConsumeOutcome::Split { job, children: 1 }) if job.id == parent)
            );
            assert_eq!(status, "processed");
            assert_eq!((look.commits.len(), look.undone), (2, Some(0)));
        }
        assert_eq!(deletes::left(HASH_A).await, deletes::DELETED);
        // Read the ID to expect before another worker can claim it.
        let due: String = sqlx::query_scalar("SELECT id FROM queue_jobs WHERE status = 'pending'")
            .fetch_one(&stage.outside)
            .await
            .expect("the only pending job");
        assert_eq!(due == parent, rollback);
        let metric =
            bitmagnet_processor::register_already_blocked_metric(&prometheus::Registry::new())
                .expect("the counter");
        let tmdb = FakeTmdb::new(found_answers());
        stage.worker =
            sole_worker(&stage.worker_pool, &tmdb).with_already_blocked_metric(metric.clone());
        let (second, look) = stage.poll().await;
        assert!(
            matches!(&second, Ok(AdmittedConsumeOutcome::Settled(ConsumeOutcome::Processed { job })) if job.id == due),
            "the replacement must process the waiting job: {second:?}"
        );
        assert_eq!(tmdb.count("query=Found"), 1);
        assert_eq!(metric.get(), u64::from(rollback));
        assert_eq!((look.commits.len(), look.undone), (2, Some(0)));
        let settle = &look.commits[1];
        assert_eq!(settle.writes.len(), 1);
        assert_eq!(
            row(write_to(settle, &due).new.as_ref())["status"],
            "processed"
        );

        let played = stage.end().await;
        let action = if rollback { "crash" } else { "?" };
        assert_eq!(
            steps(&played.recording),
            ["enqueue", "persist", action, "polled", "persist", "settle", "polled"]
        );
        let verdict = COMMITS.read(&played.recording);
        assert!(matches!(verdict, Verdict::Conforms(_)), "{run}: {verdict}");
        let end = played.recording.end.expect("the last read");
        assert_eq!(end["active"], json!([]));
        assert_eq!(end["failed"], json!([]));
        assert_eq!(end["persisted"], json!(["found"]));
        assert_eq!(end["deleted"], json!(["a"]));
        assert_eq!(
            deletes::left(HASH_A).await,
            deletes::DELETED,
            "the retry must keep the audit and block"
        );
    }
}

/// A deletion is part of the commit that saves the rest of the job. A worker that skips it
/// is refused, also where it does the rest.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_PROCESSOR_TEST_DATABASE_URL pointing at disposable migrated PostgreSQL"]
async fn a_deletion_is_part_of_a_run_and_a_skipped_one_is_refused() {
    let torrents = || {
        vec![
            torrent(HASH_A, "Doomed", None),
            torrent(HASH_LOCAL, "Good", Some("movie/tmdb/42")),
        ]
    };
    for alone in [true, false] {
        let job: &[&str] = if alone {
            &[HASH_A]
        } else {
            &[HASH_A, HASH_LOCAL]
        };
        for deletes in [true, false] {
            let pool = connect().await;
            remove_fault(&pool).await;
            seed_tmdb_fixture(&pool).await;
            seed_torrent(&pool, HASH_A, BANNED_NAME, 1_000).await;
            let run = format!(
                "commits-{}-{}",
                if deletes { "deletes" } else { "skips-a-delete" },
                if alone { "alone" } else { "beside-good" }
            );
            let mut stage = Stage::set(&run, pool, torrents(), vec![]).await;
            stage.enqueue(job).await;
            if !deletes {
                // The worker looks whether the torrent is gone, so it comes back as that commits.
                let back = "INSERT INTO torrents (info_hash, name, size, private, files_status, \
                            created_at, updated_at) VALUES (OLD.info_hash, OLD.name, OLD.size, \
                            OLD.private, OLD.files_status, OLD.created_at, OLD.updated_at);";
                stage.fault("AFTER DELETE", "torrents", "true", back).await;
            }
            stage.poll().await.0.expect("the worker sees no error");
            stage.repair().await;
            let run = stage.end().await;
            match (deletes, COMMITS.read(&run.recording)) {
                (true, Verdict::Conforms(_)) => {}
                // The transaction that should have deleted it is there, and it is still there after.
                (false, Verdict::Refused(refusal)) => assert_eq!(
                    (refusal.line, &refusal.reason),
                    (3, &Reason::fields(["deleted"])),
                    "{job:?}: {}",
                    refusal.report
                ),
                (_, verdict) => panic!("{job:?}, deletes: {deletes}: {verdict}"),
            }
        }
    }
}

/// The transaction that deletes a torrent has to block its hash too. No row shows that, so the run is
/// refused at the end of the poll.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_PROCESSOR_TEST_DATABASE_URL pointing at disposable migrated PostgreSQL"]
async fn a_deletion_that_does_not_block_the_hash_is_refused() {
    let pool = connect().await;
    remove_fault(&pool).await;
    reset(&pool).await;
    seed_torrent(&pool, HASH_A, BANNED_NAME, 1_000).await;
    let torrents = vec![torrent(HASH_A, "Doomed", None)];
    let mut stage = Stage::set("commits-does-not-block", pool, torrents, vec![]).await;
    stage.enqueue(&[HASH_A]).await;
    stage
        .fault(
            "AFTER DELETE",
            "torrents",
            "true",
            "UPDATE bloom_filters SET oid = NULL;",
        )
        .await;
    stage.poll().await.0.expect("the worker sees no error");
    stage.repair().await;
    let run = stage.end().await;
    let Verdict::Refused(refusal) = COMMITS.read(&run.recording) else {
        panic!("{}", COMMITS.read(&run.recording));
    };
    assert_eq!(
        (refusal.line, &refusal.reason),
        (5, &Reason::fields(["blocked"])),
        "{}",
        refusal.report
    );
}

/// A good run, spoilt afterwards. Without its last commit it is still a run of the model, so
/// only the database can tell. A line that says nothing the model knows is no refusal.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_PROCESSOR_TEST_DATABASE_URL pointing at disposable migrated PostgreSQL"]
async fn a_cut_or_malformed_run_is_told_from_a_refused_one() {
    let (_, good) = split_run("commits-to-spoil", None).await;
    let verdict = COMMITS.read(&good.recording);
    assert!(matches!(verdict, Verdict::Conforms(_)), "{verdict}");

    let mut cut = good.recording.clone();
    let last = steps(&cut)
        .iter()
        .rposition(|step| step == "settle")
        .expect("a settle");
    cut.lines.truncate(last + 1);
    spock_verdict_alone(&cut);
    let Verdict::EndsElsewhere { trace, database } = COMMITS.read(&cut) else {
        panic!("{}", COMMITS.read(&cut));
    };
    assert_eq!(trace["active"], json!([[["found"], 0]]));
    assert_eq!(database["active"], json!([]));

    // The same for the rows themselves.
    let mut history = good.history.clone();
    history.commits.pop();
    assert!(matches!(
        history.check(),
        Err(HistoryError::EndsElsewhere { .. })
    ));
    let mut history = good.history.clone();
    history.commits.remove(1);
    assert_eq!(
        history.check(),
        Err(HistoryError::Gap {
            expected: 2,
            found: 3
        })
    );

    type Spoil = fn(&mut Value);
    let spoils: [(&str, Spoil); 4] = [
        ("a status that the model does not have", |line| {
            line["state"]["rows"][0][1][0] = json!("Vanished");
        }),
        ("a field of another type", |line| {
            line["state"]["failed"] = json!("nothing")
        }),
        ("a field that is left out", |line| {
            line["state"]
                .as_object_mut()
                .expect("a state")
                .remove("rows");
        }),
        ("a step that the model does not have", |line| {
            line["action"] = json!("vanish")
        }),
    ];
    for (what, spoil) in spoils {
        let mut spoilt = good.recording.clone();
        let mut line = serde_json::from_str(&spoilt.lines[2]).expect("a line");
        spoil(&mut line);
        spoilt.lines[2] = line.to_string();
        let verdict = COMMITS.read(&spoilt);
        assert!(
            matches!(verdict, Verdict::Malformed { line: Some(3), .. }),
            "{what}: {verdict}"
        );
    }
}

/// Without the comparison with the database, `recording` passes.
fn spock_verdict_alone(recording: &Recording) {
    let last: Value =
        serde_json::from_str(recording.lines.last().expect("a line")).expect("a line");
    let believed = Recording {
        end: Some(last["state"].clone()),
        ..recording.clone()
    };
    let verdict = COMMITS.read(&believed);
    assert!(matches!(verdict, Verdict::Conforms(_)), "{verdict}");
}
