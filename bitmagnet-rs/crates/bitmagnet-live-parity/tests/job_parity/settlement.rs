//! What becomes of a job, by the contract, and whether the worker did that.
//!
//! [`Sides::expect`] works out the outcome before the worker runs: from the
//! request, `bitmagnet-processor/CONTRACT.md`, and what Go makes of each torrent
//! alone. [`Sides::settle`] then runs the worker, records what each transaction
//! commits, and compares: its reply, the job's row, the jobs it queued, what it
//! wrote besides, and whether `sole_settlement.spock` allows the whole run.
//! Nothing here is taken from the worker's receipts.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Mutex;

use bitmagnet_commit_trace::process_torrent::{
    Poll, RecordError, Recorder, Reply, Torrent as Observed, COMMITS,
};
use bitmagnet_commit_trace::reader::{Checker, Reader, Refusal, Verdict};
use bitmagnet_queue::{AdmittedConsumeOutcome, ConsumeOutcome};
use serde_json::{json, Value};
use sqlx::Connection;

use crate::scenario::Scenario;
use crate::store::{self, Committed};
use crate::{differences, has_torrent, without_jobs, Run, Sides};

#[path = "settlement/eligibility.rs"]
mod eligibility;

/// The models of the worker beside Go, and of the one that is alone.
pub(crate) fn checkers() -> [Mutex<Checker>; 2] {
    ["generated_beside_go", "generated"].map(|model| {
        let checker = Reader { model, ..COMMITS }.open();
        Mutex::new(checker.expect("sole_settlement.spock"))
    })
}

/// The priority of a job that was queued beside the scenario's, so that it runs
/// after it. The jobs of a split have the scenario's own, which is 20 at most.
const LAST: i32 = 21;

/// More polls than any job here needs, with those that it queues.
const MAX_POLLS: usize = 12;

/// How a job ends. The queue's API has one of these for each poll, and only the
/// first two are Go's own.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Fate {
    Processed,
    /// Every torrent failed, and the job runs again later.
    PutOff,
    /// The worker abstains: the job is as it was, for Go to take.
    LeftToGo,
    /// Terminal: alone, the worker does not run it again.
    FailedForGood,
    /// Alone, the worker replaces it, and has done nothing else: with a job for the
    /// torrents that it refuses and one for the others, or with one for each.
    Split,
}

impl Fate {
    pub(crate) const fn label(self) -> &'static str {
        match self {
            Self::Processed => "processed",
            Self::PutOff => "put off",
            Self::LeftToGo => "left to Go",
            Self::FailedForGood => "failed for good",
            Self::Split => "split",
        }
    }
}

/// In the model, what becomes of a torrent does not depend on others.
pub(crate) const FARES_OTHERWISE: &str = "a child fares otherwise after its neighbours";

/// What must become of a scenario's job.
pub(crate) struct Expected {
    pub(crate) fate: Fate,
    /// The request's torrents in the model's terms.
    torrents: Vec<Observed>,
    /// The hashes of each job that the worker has to queue.
    queues: Vec<Vec<String>>,
    /// What Go leaves for the torrents that the worker does not refuse, if the job
    /// is split: after one job for them, or after a job for each.
    pub(crate) others: Option<Run>,
    /// Whether the model has no words for what must happen: [`FARES_OTHERWISE`].
    /// Everything else about the job is still checked.
    pub(crate) excluded: bool,
}

/// What Go makes of a torrent that has a job to itself.
struct Alone {
    fails: bool,
    deleted: bool,
    /// What it is filed under, as `movie/tmdb/42`, if the job wrote that.
    filed: Option<String>,
    /// The `content` row that this names.
    content: Option<String>,
}

impl Alone {
    fn of(run: &Run, hash: &str) -> Self {
        let filed = filed(&run.committed, hash);
        let content = filed.as_ref().and_then(|filed| {
            let mut rows = run.committed["content"].iter();
            rows.find(|row| {
                let row = parsed(row);
                let key = ["type", "source", "id"].map(|column| part(&row, column));
                key.join("/") == *filed
            })
        });
        Self {
            fails: run.error.is_some(),
            deleted: !has_torrent(&run.committed, hash),
            content: content.cloned(),
            filed,
        }
    }
}

fn parsed(row: &str) -> Value {
    serde_json::from_str(row).expect("a row")
}

fn part(row: &Value, column: &str) -> String {
    row[column].as_str().unwrap_or("-").to_owned()
}

/// What the job that has just run filed the torrent under.
pub(crate) fn filed(committed: &Committed, hash: &str) -> Option<String> {
    let rows = committed["torrent_contents"].iter().map(|row| parsed(row));
    let mut new = rows
        .filter(|row| row["info_hash"] == format!("\\x{hash}") && row["updated_at"] == "now")
        .map(|row| {
            ["content_type", "content_source", "content_id"]
                .map(|column| part(&row, column))
                .join("/")
        });
    let filed = new.next();
    assert!(new.next().is_none(), "{hash} is filed twice");
    filed
}

impl Sides {
    /// Works out what must become of the job. `go` is what Go made of it.
    pub(crate) fn expect(&self, scenario: &Scenario, around: Around, go: &Run) -> Expected {
        let sole = scenario.job.sole;
        let hashes = scenario.requested();
        let refused: BTreeSet<String> = (0..scenario.torrents.len())
            .filter(|torrent| scenario.is_refused(*torrent))
            .map(|torrent| scenario.info_hash(torrent))
            .filter(|hash| hashes.contains(hash))
            .collect();
        let mut expected = Expected {
            fate: Fate::LeftToGo,
            torrents: Vec::new(),
            queues: Vec::new(),
            others: None,
            excluded: false,
        };
        // Beside Go, one refused torrent is enough, whatever the others are.
        let alone: BTreeMap<&String, Alone> = if !sole && !refused.is_empty() {
            BTreeMap::new()
        } else {
            let accepted = hashes
                .iter()
                .filter(|hash| scenario.exists(hash) && !refused.contains(*hash));
            accepted
                .map(|hash| {
                    let alone = if hashes.len() == 1 {
                        Alone::of(go, hash)
                    } else {
                        let run = self.run_go_on(scenario, &[std::slice::from_ref(hash)]);
                        Alone::of(&run, hash)
                    };
                    (hash, alone)
                })
                .collect()
        };
        let deleted = |hash: &String| alone.get(hash).is_some_and(|t| t.deleted);
        // Two torrents that would store one title differently.
        let clashes = |hash: &String| {
            alone.get(hash).is_some_and(|t| {
                let mut others = alone.values().filter(|other| other.filed == t.filed);
                t.content.is_some() && others.any(|other| other.content != t.content)
            })
        };
        let fails = |hash: &String| alone.get(hash).map_or(!scenario.exists(hash), |t| t.fails);
        for hash in &hashes {
            let kind = match hash {
                hash if refused.contains(hash) => "Refused",
                hash if fails(hash) => "Flaky",
                hash if clashes(hash) => "Clashing",
                hash if deleted(hash) => "Doomed",
                _ => "Good",
            };
            expected.torrents.push(Observed {
                content: alone.get(hash).and_then(|t| t.filed.clone()),
                info_hash: hash.clone(),
                label: scenario.label(hash).to_owned(),
                kind: kind.to_owned(),
            });
        }
        let clash = hashes.iter().any(clashes);
        // A torrent to delete is as good as one to classify, also where it is the
        // only one. There Go would leave it, on purpose the one difference.
        expected.fate = if refused.is_empty() && !clash {
            if hashes.iter().all(fails) {
                Fate::PutOff
            } else {
                Fate::Processed
            }
        } else if !sole {
            Fate::LeftToGo
        } else if refused.len() == hashes.len() {
            Fate::FailedForGood
        } else {
            Fate::Split
        };
        let accepted = hashes.iter().filter(|hash| !refused.contains(*hash));
        let accepted: Vec<String> = accepted.cloned().collect();
        match expected.fate {
            Fate::Split => {
                // The refused ones go first. If the others clash, their job is split again.
                expected.queues = if refused.is_empty() {
                    hashes.iter().map(|hash| vec![hash.clone()]).collect()
                } else {
                    let refused = hashes.iter().filter(|hash| refused.contains(*hash));
                    vec![refused.cloned().collect(), accepted.clone()]
                };
                let mut jobs: Vec<&[String]> = if clash {
                    accepted.iter().map(std::slice::from_ref).collect()
                } else {
                    vec![&accepted]
                };
                if around.child_waits && refused.is_empty() {
                    // The first one was queued behind the others.
                    jobs.rotate_left(1);
                }
                let after = self.run_go_on(scenario, &jobs);
                for torrent in expected.torrents.iter_mut().filter(|_| clash) {
                    let filed = filed(&after.committed, &torrent.info_hash);
                    expected.excluded |= filed.is_some() != torrent.content.is_some();
                    torrent.content = filed;
                }
                expected.others = Some(after);
            }
            Fate::Processed => {
                let failed = hashes.iter().filter(|hash| fails(hash));
                let failed: Vec<String> = failed.cloned().collect();
                if !failed.is_empty() {
                    expected.queues = vec![failed];
                }
            }
            Fate::PutOff | Fate::LeftToGo | Fate::FailedForGood => {}
        }
        expected
    }
}

impl Expected {
    /// Whether the worker refuses some torrents of the job, and not all.
    pub(crate) fn refuses_a_part(&self) -> bool {
        self.fate == Fate::Split && self.torrents.iter().any(|t| t.kind == "Refused")
    }

    /// The rows of the jobs that are to be queued, as [`queued`] gives them.
    fn rows(&self, scenario: &Scenario) -> Vec<String> {
        // Go's job for what failed has no priority of its own.
        let priority = match self.fate {
            Fate::Split => scenario.job.priority,
            _ => 0,
        };
        let row = |hashes: &Vec<String>| {
            let payload = scenario.republished(hashes);
            let mut row = json!({
                "queue": "process_torrent",
                "payload": parsed(&payload),
                "status": "pending",
                "retries": 0,
                "max_retries": 2,
                "priority": priority,
                "error": null,
                "ran_at": null,
                "deadline": null,
                "archival_duration": "168:00:00",
            });
            if hashes.len() == 1 {
                row["fingerprint"] =
                    json!(bitmagnet_queue::fingerprint("process_torrent", &payload));
            }
            canonical(row)
        };
        self.queues.iter().map(row).collect()
    }
}

/// A job's row without what differs from run to run. The order of its torrents
/// is Go's to choose, and the fingerprint covers it.
fn canonical(mut row: Value) -> String {
    let hashes = row["payload"]["InfoHashes"].as_array_mut();
    let hashes = hashes.expect("a job names its torrents");
    let several = hashes.len() > 1;
    hashes.sort_by_key(Value::to_string);
    let columns = row.as_object_mut().expect("a row");
    for column in ["id", "created_at", "run_after"] {
        columns.remove(column);
    }
    if several {
        columns.remove("fingerprint");
    }
    let sorted: BTreeMap<_, _> = columns.iter().collect();
    json!(sorted).to_string()
}

/// What the worker did wrong. A job can have several of these.
#[derive(Debug, PartialEq)]
pub(crate) enum Objection {
    /// It says that the job ended otherwise than the contract does.
    Reply {
        expected: Fate,
        found: Fate,
        text: String,
    },
    /// It says one thing, and the database shows another.
    Contradicted(Poll),
    /// The worker committed something that no job like this leads to, and that
    /// the model cannot express.
    NoWords(String),
    /// The columns of the job's row that are not as this end leaves them.
    Job(Vec<String>),
    /// A job that is due at the wrong time.
    Schedule(&'static str, Value),
    /// Jobs that should have been queued, and jobs that should not.
    Queue {
        missing: Vec<String>,
        unexpected: Vec<String>,
    },
    /// Tables that a job with this end leaves alone.
    Wrote(BTreeSet<String>),
    /// After the queued jobs ran too, the rows are not Go's.
    After { reason: String, shown: String },
    /// The model does not allow what was committed.
    Model {
        refusal: Refusal,
        lines: Vec<String>,
    },
}

impl Objection {
    /// The same for a generated campaign.
    pub(crate) fn refusal(&self) -> bitmagnet_campaign::Refusal {
        let reason = match self {
            Self::Reply {
                expected, found, ..
            } => {
                format!("the job is {}, not {}", found.label(), expected.label())
            }
            Self::Contradicted(_) => {
                "the worker says one thing, and the database shows another".into()
            }
            Self::NoWords(_) => "a commit that no job leads to".into(),
            Self::Job(_) => "the row of the job is wrong".into(),
            Self::Schedule(reason, _) => (*reason).into(),
            Self::Queue { .. } => "other jobs are queued".into(),
            Self::Wrote(tables) => {
                let tables: Vec<&str> = tables.iter().map(String::as_str).collect();
                format!("it wrote to {}", tables.join(", "))
            }
            Self::After { reason, .. } => format!("after the queued jobs: {reason}"),
            Self::Model { refusal, .. } => format!("the model refuses it: {:?}", refusal.reason),
        };
        let shown = match self {
            Self::After { shown, .. } => shown.clone(),
            Self::Model { refusal, lines } => format!(
                "line {}: {}\nthe run:\n{}",
                refusal.line,
                refusal.report,
                lines.join("\n")
            ),
            other => format!("{other:#?}"),
        };
        bitmagnet_campaign::Refusal::new(reason, shown)
    }
}

/// How a poll ended, and the error or reason that came with it. `None` if there
/// was no job. An error says nothing of what was committed.
pub(crate) type Polled = Result<Option<(Fate, String)>, String>;

/// What the worker did with a scenario's job.
pub(crate) struct Settled {
    pub(crate) fate: Fate,
    pub(crate) run: Run,
    pub(crate) objections: Vec<Objection>,
    /// Spock's answer, unless it was not asked: [`FARES_OTHERWISE`].
    pub(crate) verdict: Option<Verdict>,
}

/// What may happen around a job that is split.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub(crate) struct Around {
    /// The job of its first torrent is queued already.
    pub(crate) child_waits: bool,
    /// The first COMMIT that settles a job fails.
    pub(crate) commit_fails: bool,
}

impl Sides {
    /// One poll of the real worker.
    pub(crate) fn poll(&self, scenario: &Scenario) -> Polled {
        let worker = self.rust[usize::from(scenario.job.sole)].lock();
        let worker = worker.expect("the worker");
        let outcome = self.runtime.block_on(worker.run_once());
        Ok(match outcome.map_err(|error| error.to_string())? {
            AdmittedConsumeOutcome::Settled(outcome) => match outcome {
                ConsumeOutcome::Empty => None,
                ConsumeOutcome::Processed { .. } => Some((Fate::Processed, String::new())),
                ConsumeOutcome::RetryScheduled { .. } => Some((Fate::PutOff, String::new())),
                ConsumeOutcome::Failed { error, .. } => Some((Fate::FailedForGood, error)),
            },
            AdmittedConsumeOutcome::Abstained { reason, .. } => Some((Fate::LeftToGo, reason)),
            // One new job is for what failed, and the job itself is done.
            AdmittedConsumeOutcome::Split { children: 1, .. } => {
                Some((Fate::Processed, String::new()))
            }
            AdmittedConsumeOutcome::Split { .. } => Some((Fate::Split, String::new())),
            AdmittedConsumeOutcome::Enqueued { .. } => unreachable!("this queue has no batches"),
        })
    }

    /// Runs the job, recording every commit as `name`, and says what is wrong with
    /// them. `poll` is one poll of the worker.
    pub(crate) fn settle(
        &self,
        name: &str,
        scenario: &Scenario,
        around: Around,
        expected: &Expected,
        poll: &dyn Fn() -> Polled,
    ) -> Settled {
        self.runtime.block_on(store::seed(&self.rust_db, scenario));
        let torrents = expected.torrents.clone();
        let observer = self.observer.lock().expect("the observer").take();
        let recorder = self.runtime.block_on(async {
            match observer {
                Some(observer) => Recorder::resume(name, observer, torrents).await,
                None => Recorder::start(name, &self.rust_url, &self.rust_name, torrents).await,
            }
        });
        let mut recorder = recorder.expect("start recording");
        let job = self.enqueue(&self.producer, &scenario.payload(), scenario.job.priority);
        let split = expected.fate == Fate::Split;
        if around.child_waits && split {
            let child = scenario.republished(&expected.queues[0]);
            self.enqueue(&self.producer, &child, LAST);
        }
        self.runtime
            .block_on(recorder.committed())
            .expect("record the jobs");
        let mut objections = Vec::new();
        if around.commit_fails && split {
            self.fail_a_commit(&mut recorder, poll, &mut objections);
            // With another job waiting, the worker would take that one.
            if !around.child_waits {
                // Not recorded: the model knows no worker that leaves a job alone.
                // `refused_settles.spock` is about that.
                let polled = poll().expect("poll the queue");
                assert!(polled.is_none(), "it took a job again at once: {polled:?}");
            }
            self.restart(scenario.job.sole);
        }

        let before = jobs(&recorder);
        let (fate, text) = poll()
            .expect("poll the queue")
            .expect("the worker did not claim the job");
        let known = self.record(&mut recorder, reply(Some(fate)), &mut objections);
        let run = Run {
            error: self.error_of(&job, fate),
            committed: self.runtime.block_on(store::read(&self.rust_db, &job)),
            asked: self.tmdb.asked("rust"),
        };
        if fate != expected.fate {
            objections.push(Objection::Reply {
                expected: expected.fate,
                found: fate,
                text,
            });
        }
        let after = jobs(&recorder);
        let wrong = wrong_columns(&before[&job], after.get(&job), expected.fate);
        if !wrong.is_empty() {
            objections.push(Objection::Job(wrong));
        }
        let queue = |jobs: &BTreeMap<String, Value>| -> Vec<String> {
            let others = jobs.iter().filter(|(id, _)| **id != job);
            others.map(|(_, row)| canonical(row.clone())).collect()
        };
        let mut wanted = queue(&before);
        for row in expected.rows(scenario) {
            // A job that waits already is not queued again, whatever its priority.
            let same = |other: &String| parsed(other)["fingerprint"] == parsed(&row)["fingerprint"];
            if around.child_waits && wanted.iter().any(same) {
                continue;
            }
            wanted.push(row);
        }
        let (missing, unexpected) = apart(&wanted, &queue(&after));
        if !missing.is_empty() || !unexpected.is_empty() {
            objections.push(Objection::Queue {
                missing,
                unexpected,
            });
        }
        if expected.fate != Fate::Processed && !known.is_empty() {
            objections.push(Objection::Wrote(known));
        }

        if objections.is_empty() && split {
            self.run_the_queue(&mut recorder, expected, poll, &mut objections);
        }
        let verdict = self.replay(recorder, scenario, expected, &mut objections);
        Settled {
            fate,
            run,
            objections,
            verdict,
        }
    }

    /// Records a poll. Returns the tables that it wrote to, besides the queue.
    fn record(
        &self,
        recorder: &mut Recorder,
        reply: Reply,
        objections: &mut Vec<Objection>,
    ) -> BTreeSet<String> {
        let before = jobs(recorder);
        match self.runtime.block_on(recorder.polled(reply)) {
            Ok(look) => {
                if let Some(wrong) = self.schedule(recorder, &before) {
                    objections.push(wrong);
                }
                let writes = look.commits.into_iter().flat_map(|commit| commit.writes);
                writes
                    .map(|write| write.relation)
                    .filter(|relation| relation != "queue_jobs")
                    .collect()
            }
            Err(RecordError::Contradicted(poll)) => {
                objections.push(Objection::Contradicted(poll));
                BTreeSet::new()
            }
            // The commit that has no words was judged when it came.
            Err(RecordError::NotWhole) => BTreeSet::new(),
            Err(error @ RecordError::Row { .. }) => {
                objections.push(Objection::NoWords(error.to_string()));
                BTreeSet::new()
            }
            Err(error) => panic!("record the poll: {error}"),
        }
    }

    /// The job's error as Go's handler returns it, if it is to run again.
    fn error_of(&self, job: &str, fate: Fate) -> Option<Vec<String>> {
        if fate != Fate::PutOff {
            return None;
        }
        let error: String = self
            .runtime
            .block_on(
                sqlx::query_scalar("SELECT error FROM queue_jobs WHERE id = $1")
                    .bind(job)
                    .fetch_one(&self.rust_db),
            )
            .expect("the job's error");
        // Go's queue server adds this to what the handler returns.
        let error = error
            .strip_prefix("job failed to process: ")
            .expect("Go's wording");
        Some(crate::lines(error))
    }

    /// Polls while no job can commit as processed. Nothing may come of it, and the
    /// worker leaves the job alone for a while then.
    fn fail_a_commit(
        &self,
        recorder: &mut Recorder,
        poll: &dyn Fn() -> Polled,
        objections: &mut Vec<Objection>,
    ) {
        let before = recorder.image().clone();
        self.outside(
            "CREATE FUNCTION no_commit() RETURNS trigger LANGUAGE plpgsql AS \
             $$ BEGIN RAISE EXCEPTION 'the settle does not commit'; END $$; \
             CREATE CONSTRAINT TRIGGER no_commit AFTER UPDATE ON queue_jobs \
             DEFERRABLE INITIALLY DEFERRED FOR EACH ROW \
             WHEN (NEW.status = 'processed') EXECUTE FUNCTION no_commit()",
        );
        let outcome = poll();
        self.outside("DROP FUNCTION no_commit() CASCADE");
        let error = outcome.expect_err("the settle fails");
        assert!(error.contains("the settle does not commit"), "{error}");
        self.record(recorder, Reply::Failed, objections);
        if *recorder.image() != before {
            objections.push(Objection::Job(vec!["written by a rollback".to_owned()]));
        }
    }

    /// Changes the worker's database, on a connection of its own.
    fn outside(&self, sql: &'static str) {
        self.runtime.block_on(async {
            let mut connection = sqlx::PgConnection::connect(&self.rust_url)
                .await
                .expect("connect");
            sqlx::raw_sql(sql)
                .execute(&mut connection)
                .await
                .expect("change the database");
        });
    }

    /// Runs the jobs that the worker queued. In the end every table is as Go
    /// leaves it.
    fn run_the_queue(
        &self,
        recorder: &mut Recorder,
        expected: &Expected,
        poll: &dyn Fn() -> Polled,
        objections: &mut Vec<Objection>,
    ) {
        for _ in 0..MAX_POLLS {
            let polled = poll().expect("poll the queue");
            self.record(
                recorder,
                reply(polled.as_ref().map(|(fate, _)| *fate)),
                objections,
            );
            if polled.is_none() || !objections.is_empty() {
                break;
            }
        }
        let go = expected.others.as_ref().expect("Go ran the others");
        let rust = Run {
            committed: self.runtime.block_on(store::read(&self.rust_db, "")),
            // These are of the last job alone.
            ..go.clone()
        };
        let differences = differences(&without_jobs(go), &without_jobs(&rust));
        if let Err(refusal) = bitmagnet_campaign::Refusal::of(differences) {
            objections.push(Objection::After {
                reason: refusal.reason().to_owned(),
                shown: refusal.to_string(),
            });
        }
    }

    /// Ends the recording: the commits must lead to what a new connection reads,
    /// and the model must allow them.
    fn replay(
        &self,
        recorder: Recorder,
        scenario: &Scenario,
        expected: &Expected,
        objections: &mut Vec<Objection>,
    ) -> Option<Verdict> {
        let (recorded, observer) = self.runtime.block_on(async {
            if recorder.is_whole() {
                let (run, observer) = recorder.pause().await.expect("a whole history");
                return (Some(run.recording), observer);
            }
            let mut observer = recorder.give_up();
            observer.history().await.expect("a whole history");
            (None, observer)
        });
        *self.observer.lock().expect("the observer") = Some(observer);
        let recording = recorded.filter(|_| !expected.excluded)?;
        let checker = &self.models[usize::from(scenario.job.sole)];
        let mut checker = checker.lock().expect("Spock failed earlier");
        let verdict = checker.read(&recording);
        match &verdict {
            Verdict::Conforms(_) => {}
            Verdict::Refused(refusal) => objections.push(Objection::Model {
                refusal: refusal.clone(),
                lines: recording.lines,
            }),
            other => panic!("{other}\n{}", recording.lines.join("\n")),
        }
        Some(verdict)
    }
}

/// What a fate looks like to the recorder.
fn reply(fate: Option<Fate>) -> Reply {
    match fate {
        None => Reply::Idle,
        Some(Fate::LeftToGo) => Reply::Refused,
        Some(_) => Reply::Settled,
    }
}

/// The rows of the queue by id, as the commits so far left them.
fn jobs(recorder: &Recorder) -> BTreeMap<String, Value> {
    let rows = recorder.image().rows("queue_jobs").map(parsed);
    rows.map(|row| (part(&row, "id"), row)).collect()
}

/// The columns of a job's row that are not as a job with this `fate` has them.
fn wrong_columns(before: &Value, after: Option<&Value>, fate: Fate) -> Vec<String> {
    let Some(after) = after else {
        return vec!["the row is gone".to_owned()];
    };
    let (status, changes): (_, &[&str]) = match fate {
        Fate::Processed | Fate::Split => ("processed", &["ran_at", "status"]),
        Fate::PutOff => ("retry", &["error", "ran_at", "run_after", "status"]),
        Fate::FailedForGood => ("failed", &["error", "ran_at", "status"]),
        Fate::LeftToGo => ("pending", &[]),
    };
    let columns = before.as_object().expect("a row").keys();
    columns
        .filter(|column| {
            let changed = before[*column] != after[*column];
            changed != changes.contains(&column.as_str())
                || *column == "status" && after["status"] != status
        })
        .map(|column| format!("{column}: {} became {}", before[column], after[column]))
        .collect()
}

/// What only `wanted` has, and what only `found` has.
fn apart(wanted: &[String], found: &[String]) -> (Vec<String>, Vec<String>) {
    let only = |rows: &[String], others: &[String]| {
        let mut only = rows.to_vec();
        for other in others {
            if let Some(at) = only.iter().position(|row| row == other) {
                only.remove(at);
            }
        }
        only
    };
    (only(wanted, found), only(found, wanted))
}
