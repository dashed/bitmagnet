//! The `process_torrent` queue in the terms of `sole_settlement.spock`.
//!
//! Everything in a trace is read from committed rows: which torrents a job names from its
//! payload, what became of it from its row, and what a torrent was filed under from
//! `torrent_contents`. What the worker says it did is only compared with that.
//!
//! Whether a hash is blocked is in no row: the filter is a large object. So the last line of each
//! poll has what the filter answers then, and the lines of the commits before it leave that out.

use std::collections::{BTreeMap, BTreeSet};
use std::ffi::OsString;
use std::io::ErrorKind;
use std::path::PathBuf;
use std::time::Duration;

use bitmagnet_blocking::{blocked, BlockError};
use bitmagnet_model::InfoHash;
use serde_json::{json, Map, Value};
use spock_trace::{Trace, TraceEvent, TRACE_DIR_ENV};
use sqlx::postgres::PgConnectOptions;

use crate::observer::{Commit, History, Image, Look, Observer, ObserverError};
use crate::reader::{Reader, Recording};

/// Checks a run commit by commit.
pub const COMMITS: Reader = Reader {
    spec: "docs/dev/rust-rewrite/spec/sole_settlement.spock",
    model: "commits",
    fields: &[
        "active",
        "deleted",
        "failed",
        "misfiled",
        "persisted",
        "rows",
    ],
};

/// The model's fields that no line gives. `kind` is given once, by the first line.
pub const UNOBSERVED: &[&str] = &[
    "changes",
    "claimed",
    "crashes",
    "failed_twice",
    "phase",
    "wanted",
    "wrongly_deleted",
];

/// The tables a job can touch.
pub const TABLES: &[&str] = &[
    "content",
    "content_attributes",
    "content_collections",
    "content_collections_content",
    "queue_jobs",
    "torrent_contents",
    "torrent_files",
    "torrent_hints",
    "torrent_tags",
    "torrents",
    "torrents_torrent_sources",
];

/// The author of the commits that queue jobs.
pub const PRODUCER: &str = "producer";
/// The author of the worker's commits.
pub const WORKER: &str = "worker";

/// A torrent of the fixture.
#[derive(Debug, Clone)]
pub struct Torrent {
    /// In lower-case hex.
    pub info_hash: String,
    /// Its name in the model.
    pub label: String,
    /// The model's `Kind`.
    pub kind: String,
    /// What a job should file it under, as `movie/tmdb/42`, with `-` for a NULL. `None` if no
    /// job should. This is the fixture's own expectation, not the worker's answer.
    pub content: Option<String>,
}

/// A row of `queue_jobs`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Job {
    pub id: String,
    /// The labels of the torrents that its payload names.
    pub torrents: BTreeSet<String>,
}

/// What the worker says of a poll.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reply {
    /// It settled a job, or put it off for a retry.
    Settled,
    /// It gave a job back as it was.
    Refused,
    /// There was no job.
    Idle,
    /// An error, which does not say whether anything was committed.
    Failed,
}

/// A poll, whether or not anything came of it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Poll {
    pub reply: Reply,
    /// The transactions that it committed.
    pub commits: usize,
    /// The row writes that were rolled back, or `None` if that was not known when it returned.
    pub undone: Option<i64>,
}

/// Why rows cannot be put in the terms of the model.
#[derive(Debug, thiserror::Error)]
pub enum RecordError {
    #[error(transparent)]
    Observer(#[from] ObserverError),
    #[error("ask the filter: {0}")]
    Filter(#[from] BlockError),
    #[error("the trace file: {0}")]
    File(#[from] std::io::Error),
    #[error("the model has no words for this row: {why}: {row}")]
    Row { why: &'static str, row: String },
    #[error("an earlier commit is not in the run, since the model has no words for it")]
    NotWhole,
    #[error("the worker's reply is not what the database shows: {0:?}")]
    Contradicted(Poll),
}

/// A finished run.
#[derive(Debug, Clone)]
pub struct Run {
    pub recording: Recording,
    pub history: History,
    /// Every row that `queue_jobs` had, in the order they were committed.
    pub jobs: Vec<Job>,
    pub polls: Vec<Poll>,
}

/// Records a run of the worker, a line for each commit.
pub struct Recorder {
    observer: Observer,
    trace: Trace,
    image: Image,
    torrents: Vec<Torrent>,
    before: Before,
    jobs: Vec<Job>,
    polls: Vec<Poll>,
    undecided: bool,
    /// Whether every commit so far has a line.
    whole: bool,
}

/// What the torrents were before the run.
struct Before {
    /// The labels of those that had a row. A job can also name one that never existed.
    present: BTreeSet<String>,
    /// The rows that filed each, by label.
    filed: BTreeMap<String, BTreeMap<String, String>>,
    /// The labels of those whose hash was blocked.
    blocked: BTreeSet<String>,
}

impl Recorder {
    /// Starts a run over `torrents` in the disposable database `database` at `url`. The lines
    /// also go to `sole_settlement/<run>.jsonl` under `SPOCK_TRACE_DIR`, if that is set.
    ///
    /// # Errors
    ///
    /// If the database refuses, or has a job that cannot be put in the terms of the model, or the
    /// run has a file already.
    pub async fn start(
        run: &str,
        url: &str,
        database: &str,
        torrents: Vec<Torrent>,
    ) -> Result<Self, RecordError> {
        let observer = Observer::start(url, database, TABLES).await?;
        Self::record_with(observer, run, torrents).await
    }

    /// Starts another run with the observer of an [earlier one](Self::pause), from the rows of
    /// now.
    ///
    /// # Errors
    ///
    /// As [`Self::start`].
    pub async fn resume(
        run: &str,
        mut observer: Observer,
        torrents: Vec<Torrent>,
    ) -> Result<Self, RecordError> {
        observer.restart().await?;
        Self::record_with(observer, run, torrents).await
    }

    async fn record_with(
        mut observer: Observer,
        run: &str,
        torrents: Vec<Torrent>,
    ) -> Result<Self, RecordError> {
        let image = observer.start_image().clone();
        let before = Before {
            present: present(&image, &torrents)?,
            filed: torrents
                .iter()
                .map(|torrent| Ok((torrent.label.clone(), filed_under(&image, torrent)?)))
                .collect::<Result<_, RecordError>>()?,
            blocked: in_filter(&mut observer, &torrents).await?,
        };
        let mut recorder = Self {
            observer,
            trace: trace_of(run, std::env::var_os(TRACE_DIR_ENV))?,
            image,
            torrents,
            before,
            jobs: Vec::new(),
            polls: Vec::new(),
            undecided: false,
            whole: true,
        };
        for row in recorder.image.rows("queue_jobs") {
            let row = JobRow::read(row, &recorder.torrents)?;
            recorder.jobs.push(row.job);
        }
        let mut state = recorder.state(&recorder.image)?;
        for torrent in &recorder.torrents {
            state.insert(format!("kind[{}]", torrent.label), json!(torrent.kind));
        }
        recorder.trace.init(state);
        Ok(recorder)
    }

    /// As [`Observer::with_patience`].
    #[must_use]
    pub fn with_patience(mut self, patience: Duration) -> Self {
        self.observer = self.observer.with_patience(patience);
        self
    }

    /// How a program connects so that its commits carry the name `author`: [`PRODUCER`] or
    /// [`WORKER`].
    #[must_use]
    pub fn connect_as(&self, author: &str) -> PgConnectOptions {
        self.observer.connect_as(author)
    }

    /// The rows after the commits so far. [`Self::finish`] checks them against the database.
    #[must_use]
    pub fn image(&self) -> &Image {
        &self.image
    }

    /// Whether every commit so far has a line. If not, no more are written, and every later call
    /// is a [`RecordError::NotWhole`].
    #[must_use]
    pub fn is_whole(&self) -> bool {
        self.whole
    }

    /// Records what was committed since the last call, by somebody other than the worker.
    ///
    /// # Errors
    ///
    /// If it cannot be read, or put in the terms of the model.
    pub async fn committed(&mut self) -> Result<Look, RecordError> {
        let look = self.observer.look().await?;
        self.record_all(&look.commits)?;
        self.undecided = look.undone.is_none();
        Ok(look)
    }

    /// Records a poll of the worker that has just returned: each commit, then whether the job's
    /// transaction was rolled back, then the end of the poll. A poll that changed nothing has
    /// its last line too. While a transaction is still open, neither of the last two is known,
    /// and neither is written.
    ///
    /// # Errors
    ///
    /// If the worker says that it settled a job and no job was settled, or that it did not and
    /// something was written. Otherwise as [`Self::committed`].
    pub async fn polled(&mut self, reply: Reply) -> Result<Look, RecordError> {
        let look = self.observer.look().await?;
        let settled = self.record_all(&look.commits)?;
        self.undecided = look.undone.is_none();
        let poll = Poll {
            reply,
            commits: look.commits.len(),
            undone: look.undone,
        };
        self.polls.push(poll);
        if let Some(undone) = look.undone {
            let as_it_says = match reply {
                Reply::Settled => settled,
                Reply::Refused | Reply::Idle => look.commits.is_empty() && undone == 0,
                Reply::Failed => true,
            };
            if !as_it_says {
                return Err(RecordError::Contradicted(poll));
            }
            let mut state = self.state(&self.image)?;
            match reply {
                Reply::Failed if !settled => self.trace.step("crash", (), state.clone()),
                Reply::Refused => self.trace.step("leave", (), state.clone()),
                _ => {}
            }
            state.insert("blocked".to_owned(), json!(self.blocked(&state).await?));
            self.trace.step("polled", (), state);
        }
        Ok(look)
    }

    /// Ends the run, and reads the database once more on a new connection.
    ///
    /// # Errors
    ///
    /// If the commits do not lead to what is there, or one of them has no line. Otherwise as
    /// [`Self::committed`].
    pub async fn finish(self) -> Result<Run, RecordError> {
        let (run, observer) = self.pause().await?;
        observer.finish().await?;
        Ok(run)
    }

    /// As [`Self::finish`], but keeps the observer for [another run](Self::resume).
    ///
    /// # Errors
    ///
    /// As [`Self::finish`].
    pub async fn pause(mut self) -> Result<(Run, Observer), RecordError> {
        self.committed().await?;
        let Self {
            mut observer,
            trace,
            torrents,
            before,
            jobs,
            polls,
            undecided,
            ..
        } = self;
        let history = observer.history().await?;
        let end = state(&history.end, &torrents, &before, &jobs)?;
        let run = Run {
            recording: Recording {
                lines: trace.lines(),
                end: (!undecided).then_some(Value::Object(end)),
            },
            history,
            jobs,
            polls,
        };
        Ok((run, observer))
    }

    /// Gives the run up, and keeps its observer for [another](Self::resume). This is for a run
    /// that the model has no words for: [`Observer::history`] still checks all its commits.
    #[must_use]
    pub fn give_up(self) -> Observer {
        self.observer
    }

    /// Writes a line for each of `commits`. Returns whether one of them settled a job, or put one
    /// off. If one has no words in the model, the lines end there for good, since a file with a
    /// gap would look like a whole run. [`Self::image`] still follows all of them.
    fn record_all(&mut self, commits: &[Commit]) -> Result<bool, RecordError> {
        let mut settled = if self.whole {
            Ok(false)
        } else {
            Err(RecordError::NotWhole)
        };
        for commit in commits {
            self.image.apply(commit).map_err(ObserverError::from)?;
            if let Ok(before) = settled {
                settled = self.record(commit).map(|now| before || now);
            }
        }
        self.whole = settled.is_ok();
        settled
    }

    /// Writes the line of `commit`, which [`Self::image`] has already.
    fn record(&mut self, commit: &Commit) -> Result<bool, RecordError> {
        let effects = Effects::of(commit, &self.torrents)?;
        self.jobs.extend(effects.added.iter().cloned());
        let state = self.state(&self.image)?;
        self.trace.push(match effects.step(&commit.author) {
            Some((action, args)) => TraceEvent::step(action, args, state),
            None => TraceEvent::saw(state),
        });
        Ok(!effects.ended.is_empty() || !effects.put_off.is_empty())
    }

    /// The torrents that the run has blocked. The filter does not say when that was, so one that was
    /// blocked before the run counts only once the run has deleted it.
    async fn blocked(&mut self, state: &Map<String, Value>) -> Result<Vec<String>, RecordError> {
        let deleted = state["deleted"].as_array().expect("a set");
        let mut blocked = in_filter(&mut self.observer, &self.torrents).await?;
        blocked.retain(|label| {
            !self.before.blocked.contains(label) || deleted.contains(&json!(label))
        });
        Ok(blocked.into_iter().collect())
    }

    fn state(&self, image: &Image) -> Result<Map<String, Value>, RecordError> {
        state(image, &self.torrents, &self.before, &self.jobs)
    }
}

/// A row of `queue_jobs` as the model sees it.
#[derive(Debug, Clone, PartialEq, Eq)]
struct JobRow {
    job: Job,
    status: String,
    retries: u64,
}

impl JobRow {
    fn read(text: &str, torrents: &[Torrent]) -> Result<Self, RecordError> {
        let unknown = |why| RecordError::Row {
            why,
            row: text.to_owned(),
        };
        let row: Value = serde_json::from_str(text).map_err(|_| unknown("not JSON"))?;
        if row["queue"] != "process_torrent" {
            return Err(unknown("another queue"));
        }
        let hashes = row["payload"]["InfoHashes"].as_array();
        let hashes = hashes.ok_or_else(|| unknown("no InfoHashes"))?;
        let labels = hashes.iter().map(|hash| {
            let known = torrents.iter().find(|torrent| *hash == torrent.info_hash);
            known.map(|torrent| torrent.label.clone())
        });
        let status = row["status"].as_str().ok_or_else(|| unknown("no status"))?;
        if !["pending", "retry", "processed", "failed"].contains(&status) {
            return Err(unknown("its status"));
        }
        Ok(Self {
            job: Job {
                id: row["id"]
                    .as_str()
                    .ok_or_else(|| unknown("no id"))?
                    .to_owned(),
                torrents: labels
                    .collect::<Option<_>>()
                    .ok_or_else(|| unknown("a torrent that is not in the fixture"))?,
            },
            status: status.to_owned(),
            retries: row["retries"]
                .as_u64()
                .ok_or_else(|| unknown("no retries"))?,
        })
    }

    fn is_active(&self) -> bool {
        self.status == "pending" || self.status == "retry"
    }

    /// The runs that failed so far. Go counts a retry when it runs, so a row's first failure
    /// leaves `retries` at 0.
    fn failed_runs(&self) -> u64 {
        if self.status == "retry" {
            self.retries + 1
        } else {
            0
        }
    }
}

/// The lines of `run`, which also go to its file if there is a folder `dir`.
fn trace_of(run: &str, dir: Option<OsString>) -> Result<Trace, RecordError> {
    let Some(dir) = dir.filter(|dir| !dir.is_empty()) else {
        return Ok(Trace::new());
    };
    let dir = PathBuf::from(dir).join("sole_settlement");
    let file = dir.join(format!("{run}.jsonl"));
    // `to_file` would replace an earlier run, and nothing would check that one.
    if file.exists() {
        let why = format!("{} is there already", file.display());
        return Err(std::io::Error::new(ErrorKind::AlreadyExists, why).into());
    }
    Ok(Trace::to_file(file)?)
}

/// Those of `torrents` whose hash is blocked now, by label.
async fn in_filter(
    observer: &mut Observer,
    torrents: &[Torrent],
) -> Result<BTreeSet<String>, RecordError> {
    let hashes: Vec<InfoHash> = (torrents.iter())
        .map(|torrent| torrent.info_hash.parse().expect("an info hash"))
        .collect();
    let blocked = blocked(observer.connection(), &hashes).await?;
    let torrents = torrents.iter().zip(&hashes);
    Ok(torrents
        .filter(|(_, hash)| blocked.contains(hash))
        .map(|(torrent, _)| torrent.label.clone())
        .collect())
}

/// Those of `torrents` that have a row, by label.
fn present(image: &Image, torrents: &[Torrent]) -> Result<BTreeSet<String>, RecordError> {
    let mut hashes = BTreeSet::new();
    for text in image.rows("torrents") {
        let row: Value = serde_json::from_str(text).map_err(|_| RecordError::Row {
            why: "not JSON",
            row: text.to_owned(),
        })?;
        hashes.insert(row["info_hash"].as_str().unwrap_or_default().to_owned());
    }
    let there = torrents
        .iter()
        .filter(|torrent| hashes.contains(&format!("\\x{}", torrent.info_hash)));
    Ok(there.map(|torrent| torrent.label.clone()).collect())
}

/// The rows that file a torrent, each with what it is filed under: `type/source/id`, with `-`
/// for a NULL.
fn filed_under(image: &Image, torrent: &Torrent) -> Result<BTreeMap<String, String>, RecordError> {
    let mut filed = BTreeMap::new();
    for text in image.rows("torrent_contents") {
        let row: Value = serde_json::from_str(text).map_err(|_| RecordError::Row {
            why: "not JSON",
            row: text.to_owned(),
        })?;
        if row["info_hash"] == format!("\\x{}", torrent.info_hash) {
            let part = |column: &str| row[column].as_str().unwrap_or("-").to_owned();
            let under = format!(
                "{}/{}/{}",
                part("content_type"),
                part("content_source"),
                part("content_id")
            );
            filed.insert(text.to_owned(), under);
        }
    }
    Ok(filed)
}

/// The model's state, as far as the rows of `image` show it. `jobs` are the rows that
/// `queue_jobs` had until then.
fn state(
    image: &Image,
    torrents: &[Torrent],
    before: &Before,
    jobs: &[Job],
) -> Result<Map<String, Value>, RecordError> {
    let mut rows = BTreeMap::new();
    for text in image.rows("queue_jobs") {
        let row = JobRow::read(text, torrents)?;
        rows.insert(row.job.id.clone(), (row, text));
    }
    let mut active = BTreeMap::new();
    let mut failed = BTreeSet::new();
    let mut by_torrents: BTreeMap<&BTreeSet<String>, Vec<&str>> = BTreeMap::new();
    for job in jobs {
        let Some((row, text)) = rows.get(&job.id) else {
            by_torrents
                .entry(&job.torrents)
                .or_default()
                .push("Missing");
            continue;
        };
        let became = match row.status.as_str() {
            "processed" => "Processed",
            "failed" => "Failed",
            _ => "Active",
        };
        by_torrents
            .entry(&row.job.torrents)
            .or_default()
            .push(became);
        if row.is_active()
            && active
                .insert(&row.job.torrents, row.failed_runs())
                .is_some()
        {
            return Err(RecordError::Row {
                why: "a second active job of the same torrents",
                row: (*text).to_owned(),
            });
        }
        if became == "Failed" {
            failed.extend(&row.job.torrents);
        }
    }
    if let Some((_, text)) = rows.iter().find_map(|(id, row)| {
        let known = jobs.iter().any(|job| job.id == *id);
        (!known).then_some(row)
    }) {
        return Err(RecordError::Row {
            why: "nobody was seen adding it",
            row: (*text).to_owned(),
        });
    }
    let present = present(image, torrents)?;
    let deleted: BTreeSet<&String> = before.present.difference(&present).collect();
    let mut persisted = BTreeSet::new();
    let mut misfiled = BTreeSet::new();
    for torrent in torrents.iter().filter(|t| !deleted.contains(&t.label)) {
        // Filing it again as it was filed before writes a new row, with a new time.
        let filed = filed_under(image, torrent)?;
        if filed == before.filed[&torrent.label] {
            continue;
        }
        if torrent.content.iter().eq(filed.values()) {
            persisted.insert(&torrent.label);
        } else {
            misfiled.insert(&torrent.label);
        }
    }
    let pairs = |map: Vec<Value>| Value::Array(map);
    Ok(Map::from_iter([
        (
            "active".to_owned(),
            pairs(active.iter().map(|job| json!(job)).collect()),
        ),
        ("deleted".to_owned(), json!(deleted)),
        ("failed".to_owned(), json!(failed)),
        ("misfiled".to_owned(), json!(misfiled)),
        ("persisted".to_owned(), json!(persisted)),
        (
            "rows".to_owned(),
            pairs(by_torrents.iter().map(|job| json!(job)).collect()),
        ),
    ]))
}

/// What one commit did, for telling which step of the model it is.
#[derive(Debug, Default, PartialEq, Eq)]
struct Effects {
    /// Rows that were added, all active.
    added: Vec<Job>,
    /// Active rows that were settled or taken away, and whether each failed.
    ended: Vec<(Job, bool)>,
    /// Rows that stay active after another failed run.
    put_off: Vec<Job>,
    /// Whether it wrote to `torrent_contents`, or deleted a torrent.
    filed: bool,
    /// Whether it did anything else to a job.
    other: bool,
}

impl Effects {
    fn of(commit: &Commit, torrents: &[Torrent]) -> Result<Self, RecordError> {
        let mut effects = Self::default();
        // Each job's row before the commit and after it.
        let mut jobs: BTreeMap<String, (Option<JobRow>, Option<JobRow>)> = BTreeMap::new();
        let mut order = Vec::new();
        for write in &commit.writes {
            effects.filed |= write.relation == "torrent_contents"
                || (write.relation == "torrents" && write.new.is_none());
            if write.relation != "queue_jobs" {
                continue;
            }
            let read = |row: &Option<String>| {
                let row = row.as_deref().map(|row| JobRow::read(row, torrents));
                row.transpose()
            };
            let (old, new) = (read(&write.old)?, read(&write.new)?);
            let id = [&old, &new].into_iter().flatten().next();
            let id = id.expect("a write has a row").job.id.clone();
            if !jobs.contains_key(&id) {
                order.push(id.clone());
            }
            jobs.entry(id).or_insert((old, None)).1 = new;
        }
        for id in order {
            let (before, after) = jobs.remove(&id).expect("just added");
            match (before, after) {
                (None, Some(new)) if new.is_active() => effects.added.push(new.job),
                (Some(old), None) if old.is_active() => effects.ended.push((old.job, false)),
                (Some(old), Some(new)) if old.is_active() && !new.is_active() => {
                    effects.ended.push((old.job, new.status == "failed"));
                }
                (Some(old), Some(new)) if old != new && old.is_active() && new.is_active() => {
                    effects.put_off.push(new.job);
                }
                _ => effects.other = true,
            }
        }
        Ok(effects)
    }

    /// The step of the model that has these effects, and its arguments. `None` if more than one
    /// could have them, or none: then the state after it has to tell.
    fn step(&self, author: &str) -> Option<(&'static str, Value)> {
        if self.other || !self.put_off.is_empty() {
            return None;
        }
        match (author, &*self.ended, &*self.added, self.filed) {
            (PRODUCER, [], [job], false) => Some(("enqueue", json!([job.torrents]))),
            // One or two new jobs can also be what a carve leaves, or a settle.
            (WORKER, [(job, _)], [_, _, _, ..], false) => {
                Some(("split_or_fail", json!([job.torrents])))
            }
            // A failed job was refused whole, or could not be classified.
            (WORKER, [(_, false)], [], false) => Some(("settle", json!([]))),
            (WORKER, [], [_], false) => Some(("publish", json!([]))),
            (WORKER, [], [], true) => Some(("persist", json!([]))),
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_commit_that_two_steps_could_make_has_no_name() {
        let job = |torrents: &[&str]| Job {
            id: torrents.concat(),
            torrents: torrents.iter().map(|&label| label.to_owned()).collect(),
        };
        let name = |added: &[&[&str]]| {
            let effects = Effects {
                added: added.iter().map(|torrents| job(torrents)).collect(),
                ended: vec![(job(&["a", "b", "c"]), false)],
                ..Effects::default()
            };
            effects.step(WORKER).map(|(name, _)| name)
        };
        assert_eq!(name(&[]), Some("settle"));
        assert_eq!(name(&[&["a"]]), None);
        assert_eq!(name(&[&["a"], &["b", "c"]]), None);
        assert_eq!(name(&[&["a"], &["b"], &["c"]]), Some("split_or_fail"));
    }

    #[test]
    fn no_run_replaces_another() {
        let dir = std::env::temp_dir().join(format!("commit-trace-{}", std::process::id()));
        let record = |run: &str| trace_of(run, Some(dir.clone().into()));
        record("one").expect("a new run").init(Map::new());
        let file = dir.join("sole_settlement/one.jsonl");
        let lines = std::fs::read_to_string(&file).expect("its file");

        let again = record("one").err().map(|error| error.to_string());
        let another = record("folder/one").map(drop);
        let left = std::fs::read_to_string(&file).expect("its file");
        std::fs::remove_dir_all(&dir).expect("remove the folder");
        assert!(again.is_some_and(|why| why.ends_with("one.jsonl is there already")));
        another.expect("another run");
        assert_eq!((lines.lines().count(), left), (1, lines));
    }
}
