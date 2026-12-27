//! A changed deletion candidate and an unchanged movie in one job. A second
//! worker must finish the right job even if the first never heard the answer.

use std::path::Path;

use bitmagnet_campaign::everystate::Model;
use bitmagnet_campaign::prelude::{gens, Config};
use bitmagnet_campaign::{assert_seen, Refusal, Seen};

use super::*;
use crate::{
    deletes::{self, HASH_DOOMED},
    stale,
};

#[path = "go.rs"]
mod go;

/// Keep exactly the observations accepted by ChangedReply for the Lean comparison.
fn recording(name: &str) -> impl FnMut(&[Value]) {
    let mut out = std::env::var_os("SPOCK_TRACE_DIR").map(|dir| {
        std::fs::create_dir_all(&dir).expect("create the trace directory");
        std::fs::File::create_new(Path::new(&dir).join(name)).expect("a new changed-job trace")
    });
    move |steps| {
        if let Some(file) = &mut out {
            let mut line = serde_json::to_vec(steps).expect("encode the changed-job observations");
            line.push(b'\n');
            std::io::Write::write_all(file, &line).expect("record the changed-job observations");
        }
    }
}

struct Run {
    parent: String,
    payload: Value,
    child: Option<String>,
    repeated: bool,
    renamed: Option<String>,
    steps: Vec<Value>,
}

async fn association(pool: &PgPool, hash: &str) -> Value {
    let rows = associations(pool, hash).await;
    match rows.as_slice() {
        [] => json!("absent"),
        [(id, row)] => {
            if hash == HASH_LOCAL {
                assert_eq!(id.as_deref(), Some("42"));
                assert_eq!(row["content_source"], "tmdb");
            } else {
                assert!(id.is_none() && row["content_source"].is_null());
            }
            row["content_type"].clone()
        }
        _ => panic!("multiple associations for {hash}: {rows:?}"),
    }
}

impl Run {
    /// Neither the proxy nor a poll's return value supplies any of these rows.
    async fn record(&mut self, pool: &PgPool, action: &str, fate: Option<Fate>, report: &str) {
        let jobs = stale::queued_besides(pool, &[]).await;
        let parent = &jobs[0];
        assert_eq!(parent.id, self.parent);
        assert_eq!(parent.payload, self.payload);
        let mut distinct = BTreeSet::new();
        self.repeated |= parent
            .torrents()
            .into_iter()
            .any(|hash| !distinct.insert(hash));
        assert_eq!((parent.priority, parent.max_retries), (7, 2));
        let (status, shape) = match &jobs[1..] {
            [] if self.child.is_none() => ("absent", "absent"),
            [child] => {
                if self.child.is_none() {
                    assert_eq!(child.pause, 5);
                    self.child = Some(child.id.clone());
                }
                assert_eq!(self.child.as_ref(), Some(&child.id));
                assert_eq!((child.max_retries, child.retries), (2, 0));
                let mut expected = self.payload.clone();
                expected["InfoHashes"] = json!([HASH_DOOMED]);
                let shape = if child.priority != 7 {
                    "wrong priority"
                } else if child.payload != expected {
                    "wrong request"
                } else {
                    "changed"
                };
                (child.status.as_str(), shape)
            }
            others => panic!("the changed job disappeared or was duplicated: {others:?}"),
        };
        let row: Option<(String, String)> = sqlx::query_as(
            "SELECT xmin::text, name FROM torrents WHERE info_hash = decode($1,'hex')",
        )
        .bind(HASH_DOOMED)
        .fetch_optional(pool)
        .await
        .expect("read the renamed row");
        let version = match row {
            Some((_, name)) if name == BANNED_NAME => 0,
            Some((xmin, name)) if name == "Synthetic Story.m4b" => {
                assert_eq!(&*self.renamed.get_or_insert_with(|| xmin.clone()), &xmin);
                1
            }
            _ => -1,
        };
        let notes: Vec<(String, String, bool, i32)> =
            sqlx::query_as("SELECT job_id, queue, claim IS NOT NULL, pauses FROM queue_job_starts")
                .fetch_all(pool)
                .await
                .expect("read committed starts");
        for (id, queue, active, pauses) in &notes {
            assert_eq!(id, self.current());
            assert_eq!(queue, PROCESS_TORRENT);
            assert!(*active);
            assert_eq!(*pauses, 0);
        }
        let left = deletes::left(HASH_DOOMED).await;
        let persist = match action {
            "Persist" => json!(format!("{:?}", fate.expect("a persist decision"))),
            _ => self
                .steps
                .last()
                .map_or(json!("None"), |row| row["state"]["persist"].clone()),
        };
        let state = json!({
            "seen":self.steps.len(), "parent":parent.status, "retries":parent.retries,
            "child":status, "shape":shape, "version":version, "notes":notes.len(),
            "kind":association(pool, HASH_DOOMED).await, "other":association(pool, HASH_LOCAL).await,
            "blocked":left.blocked, "audited":left.audited, "persist":persist,"report":report,
        });
        let mut line = json!({"state":state});
        if !self.steps.is_empty() {
            line["action"] = json!(action);
        }
        if let Some(end) = fate {
            line["params"] = json!([format!("{end:?}")]);
        }
        self.steps.push(line);
    }

    fn current(&self) -> &str {
        self.child.as_deref().unwrap_or(&self.parent)
    }

    fn first_result(&self, ends: (Fate, Fate)) -> Result<(), Refusal> {
        let last = &self.steps[3]["state"];
        let error = |why: &str| Err(Refusal::new(why, last));
        if last["version"] == -1 {
            return error("the stale deletion removed the renamed torrent");
        }
        if ends.0 == Fate::Acknowledged && ends.1 != Fate::RolledBack && self.child.is_none() {
            return error("the changed torrent has no child");
        }
        if last["shape"] == "wrong priority" {
            return error("the changed job lost its priority");
        }
        Ok(())
    }
}

fn held(worker: &Driven, purpose: Commit) {
    assert_eq!(worker.held.as_ref().expect("a held commit").commit, purpose);
}

fn reported(result: &Polled, id: &str) -> &'static str {
    match result {
        Err(_) => "Error",
        Ok(AdmittedConsumeOutcome::Split { job, children: 1 }) if job.id == id => "Split",
        Ok(AdmittedConsumeOutcome::Settled(ConsumeOutcome::RetryScheduled { job, .. }))
            if job.id == id =>
        {
            "Retry"
        }
        Ok(AdmittedConsumeOutcome::Settled(ConsumeOutcome::Processed { job })) if job.id == id => {
            "Processed"
        }
        other => panic!("unexpected result for {id}: {other:?}"),
    }
}

async fn first_poll(
    run: &mut Run,
    pool: &PgPool,
    options: &PgConnectOptions,
    ends: (Fate, Fate),
) -> (Fate, Fate) {
    let mut first = Driven::start(options.clone().application_name("first"), found_answers()).await;
    let rename = deletes::changes()
        .into_iter()
        .find(|c| c.name == "another name, which is not banned")
        .expect("the rename");
    let result =
        stale::after_snapshot(first.poll(), pool, async |hold| rename.make(hold).await).await;
    assert!(result.is_none());
    held(&first, Commit::Persist);
    run.record(pool, "Compared", None, "None").await;
    assert!(first.end_commit(ends.0).await.is_none());
    held(&first, Commit::Settle);
    run.record(pool, "Persist", Some(ends.0), "None").await;
    let said = first.end_commit(ends.1).await.expect("first poll");
    run.record(pool, "Settle", Some(ends.1), reported(&said, &run.parent))
        .await;
    let [(Commit::Persist, written), (Commit::Settle, settled)] = first.ended[..] else {
        panic!("unexpected commits: {:?}", first.ended);
    };
    first.kill().await;
    (written, settled)
}

async fn finish(run: &mut Run, pool: &PgPool, options: &PgConnectOptions) {
    let mut second =
        Driven::start(options.clone().application_name("second"), found_answers()).await;
    run.record(pool, "Restart", None, "None").await;
    make_ready(pool, run.current()).await;
    run.record(pool, "Ready", None, "None").await;
    assert!(second.poll().await.is_none());
    held(&second, Commit::Persist);
    run.record(pool, "Reclaim", None, "None").await;
    assert!(second.end_commit(Fate::Acknowledged).await.is_none());
    held(&second, Commit::Settle);
    run.record(pool, "Rewrite", None, "None").await;
    let said = second
        .end_commit(Fate::Acknowledged)
        .await
        .expect("replacement poll");
    run.record(pool, "Finish", None, reported(&said, run.current()))
        .await;
    assert!(matches!(
        second.poll().await,
        Some(Ok(AdmittedConsumeOutcome::Settled(ConsumeOutcome::Empty)))
    ));
    run.record(pool, "Empty", None, "Empty").await;
    second.kill().await;
}

async fn seed(pool: &PgPool, hashes: &[&str]) -> Run {
    deletes::seed_with_doomed(pool).await;
    // Rust drops repeats while building a job. Leave the Go-style raw request
    // intact until the worker reads it, including its order and repeated hash.
    let mut payload = serde_json::to_value(flags_on_params(hashes)).expect("an ordinary request");
    payload["InfoHashes"] = json!(hashes);
    let parent = enqueue_raw_at(pool, &payload.to_string(), 7).await;
    let run = Run {
        parent,
        payload,
        child: None,
        repeated: false,
        renamed: None,
        steps: Vec::new(),
    };
    assert_eq!(run.payload["InfoHashes"], json!(hashes));
    run
}

async fn history(
    url: &str,
    options: &PgConnectOptions,
    hashes: &[&str],
    ends: (Fate, Fate),
) -> Result<(Run, (Fate, Fate)), Refusal> {
    let pool = connect().await;
    let mut run = seed(&pool, hashes).await;
    let mut observer = Observer::start(url, TEST_DATABASE_NAME, process_torrent::TABLES)
        .await
        .expect("start recording");
    run.record(&pool, "Init", None, "None").await;
    let observed = first_poll(&mut run, &pool, options, ends).await;
    assert_eq!(observed, ends);
    let look = observer.look().await.expect("read committed effects");
    let first: Vec<_> = look
        .commits
        .iter()
        .filter(|c| c.author == "first")
        .map(purpose)
        .collect();
    let expected: Vec<_> = [(Commit::Persist, ends.0), (Commit::Settle, ends.1)]
        .into_iter()
        .filter_map(|(commit, end)| (end != Fate::RolledBack).then_some(commit))
        .collect();
    assert_eq!(first, expected);
    assert_eq!(
        look.undone.map(|n| n > 0),
        Some([ends.0, ends.1].contains(&Fate::RolledBack))
    );
    let verdict = run.first_result(ends);
    if verdict.is_ok() {
        finish(&mut run, &pool, options).await;
        let look = observer.look().await.expect("read replacement commits");
        let later: Vec<_> = look
            .commits
            .iter()
            .filter(|c| c.author == "second")
            .map(purpose)
            .collect();
        assert_eq!(later, [Commit::Persist, Commit::Settle]);
        assert_eq!(look.undone, Some(0));
    }
    observer
        .finish()
        .await
        .expect("the history and a fresh snapshot agree");
    pool.close().await;
    verdict?;
    Ok((run, observed))
}

fn model() -> Model<'static> {
    Model {
        name: "changed-reply",
        module: Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../../docs/dev/rust-rewrite/spec/changed_reply/ChangedReply.tla"),
        config: "INIT Init\nNEXT Next\n".into(),
        files: Vec::new(),
        hidden: 0,
    }
}

fn refuses(chart: &Model<'_>, steps: &[Value], n: usize, field: &str, bad: Value) {
    let mut prefix = steps[..n].to_vec();
    let step = &mut prefix[n - 1];
    assert_ne!(step["state"][field], bad);
    step["state"][field] = bad;
    let name = steps[n - 1]["action"].as_str().expect("an action");
    let refusal = chart
        .allows(&prefix)
        .expect_err("the model must refuse the change");
    assert_eq!(refusal.reason(), format!("the model refuses {name}"));
    assert!(
        refusal
            .shown()
            .contains(&format!("line {n} (observation {n} of {n})")),
        "{refusal}"
    );
}

/// A permitted prefix alone cannot establish recovery. Check all ten rows and
/// change a single observed fact at a time in the first generated schedule.
fn replay(steps: &[Value], controls: bool) -> Result<(), Refusal> {
    if steps.len() != 10 || steps[9]["action"] != "Empty" {
        return Err(Refusal::new("an incomplete restart", json!(steps)));
    }
    let chart = model();
    chart.allows(steps)?;
    if controls {
        for (n, field, bad) in [
            (3, "kind", json!("absent")),
            (4, "shape", json!("wrong")),
            (4, "child", json!("absent")),
            (8, "kind", json!("ebook")),
            (9, "notes", json!(1)),
        ] {
            refuses(&chart, steps, n, field, bad);
        }
    }
    Ok(())
}

pub(super) fn check() {
    use Fate::{Acknowledged as Ack, ReplyLost, RolledBack};
    let config = Config::default()
        .name("changed_reply")
        .seed(20_261_227)
        .tests(4)
        .timeout(Duration::from_secs(240))
        .no_regressions();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("a runtime");
    let url = std::env::var(TEST_DATABASE_URL).expect("a migrated database");
    let (roles, worker, mut admin) = runtime.block_on(async {
        let admin = connect().await.acquire().await.expect("connect").detach();
        let (roles, worker) = Roles::make(&url, "process_torrent.sql")
            .await
            .expect("the worker role");
        (
            roles,
            PgConnectOptions::from_str(&worker).expect("the worker address"),
            admin,
        )
    });
    let extra = gens::vec(gens::pick_from(vec![HASH_DOOMED, HASH_LOCAL])).len(1..=2);
    let mut checked = false;
    let mut record = recording("changed_rust.jsonl");
    let report =
        bitmagnet_campaign::run(&config, (gens::bool(), extra), |(reverse, mut hashes)| {
            // Keep both versions and a duplicate through shrinking. For each
            // input try the same commits on a fresh fixture with at most one fault.
            hashes.extend([HASH_DOOMED, HASH_LOCAL]);
            if reverse {
                hashes.reverse();
            }
            let mut seen = Seen::nothing();
            let mut completed = BTreeSet::new();
            for ends in [
                (Ack, Ack),
                (Ack, ReplyLost),
                (Ack, RolledBack),
                (ReplyLost, Ack),
                (RolledBack, Ack),
            ] {
                let (run, observed) = runtime.block_on(history(&url, &worker, &hashes, ends))?;
                replay(&run.steps, !checked)?;
                record(&run.steps);
                checked = true;
                completed.insert(observed);
                seen.mark(run.repeated, "a repeated hash");
                seen.mark(run.child.is_some(), "a changed job restarts");
                seen.mark(run.child.is_none(), "a parent restarts");
            }
            seen.mark(completed.len() == 5, "all five commit schedules");
            Ok(seen)
        });
    runtime
        .block_on(roles.drop(&mut admin))
        .expect("drop the worker role");
    assert_seen(
        &report,
        [
            ("a changed job restarts", 4),
            ("a parent restarts", 4),
            ("a repeated hash", 4),
            ("all five commit schedules", 4),
        ],
    );
}
