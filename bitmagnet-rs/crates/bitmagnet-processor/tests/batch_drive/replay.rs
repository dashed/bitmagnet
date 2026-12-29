//! A process can die after a chunk commits, while a page waits for a retry.
//! In Rust that commit includes the settlement of its parent.

use super::*;
use bitmagnet_commit_trace::observer::{History, Observer};
use bitmagnet_commit_trace::reader::{Reader, Recording, Verdict};

const MODEL: Reader = Reader {
    spec: "docs/dev/rust-rewrite/spec/batch_queue.spock",
    model: "driven",
    fields: &[
        "batches",
        "pages",
        "running",
        "disturbed",
        "unread",
        "started",
        "failed",
        "phase",
        "crashes",
        "failures",
    ],
};

/// Page zero when the second request arrives. A reader that saw the old
/// version must be followed by a new job. A waiting job can read it once.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum PageZero {
    Waiting,
    Running,
}

/// A label for comparison across runs. Keep the actual IDs for the commit reader.
fn label(job: &Value) -> Result<String> {
    let payload = job["payload"].to_string();
    if job["queue"] == PROCESS_TORRENT_BATCH {
        let (batch, chunk) = row_of(&payload)?;
        ensure!(job["payload"] == serde_json::to_value(request_of(&batch, chunk)?)?);
        return Ok(format!("{batch}{chunk}"));
    }
    ensure!(job["queue"] == PROCESS_TORRENT && job["priority"] == 4);
    let fingerprint = job["fingerprint"].as_str().context("a page fingerprint")?;
    Ok(match identify_page(&payload, fingerprint)? {
        (page, 0) => format!("p{page}"),
        (page, copy) => format!("p{page}.{copy}"),
    })
}

/// Which parents committed with which children. Times set by the driver to
/// select the next job are separate transactions by a different connection.
fn check_chunks(history: &History, count: usize, page: PageZero) -> Result<()> {
    let mut chunks = Vec::new();
    for commit in &history.commits {
        if commit.author != WORKER_NAME {
            continue;
        }
        let mut jobs = Vec::new();
        for change in &commit.writes {
            if change.relation == "queue_jobs" {
                let row = change.new.as_deref().context("a job disappeared")?;
                jobs.push(serde_json::from_str::<Value>(row)?);
            }
        }
        let Some((parent, children)) = jobs.split_last() else {
            // The start of a job is a commit of its own.
            continue;
        };
        let mut names = children.iter().map(label).collect::<Result<Vec<_>>>()?;
        names.sort();
        chunks.push(json!([
            label(parent)?,
            parent["status"],
            parent["retries"],
            names
        ]));
    }
    ensure!(
        chunks
            == [
                json!(["a0", "processed", 0, ["a1", "p0", "p1"]]),
                match page {
                    PageZero::Waiting => json!(["b0", "processed", 0, ["b1"]]),
                    PageZero::Running => json!(["b0", "processed", 0, ["b1", "p0.1"]]),
                },
                json!(["a1", "retry", 0, []]),
                json!(["a1", "processed", 1, ["p2", "p3"]]),
                json!(["b1", "processed", 0, []]),
            ][..count],
        "each parent must commit with its own jobs: {chunks:?}"
    );
    Ok(())
}

fn check_end(history: &History, page: PageZero) -> Result<()> {
    check_chunks(history, 5, page)?;
    let mut settled = Vec::new();
    for row in history.end.rows("queue_jobs") {
        let job: Value = serde_json::from_str(row)?;
        ensure!(job["status"] == "processed", "unfinished work");
        settled.push(format!("{}-{}", label(&job)?, job["retries"]));
    }
    settled.sort();
    let mut expected = vec![
        "a0-0", "a1-1", "b0-0", "b1-0", "p0-0", "p1-1", "p2-0", "p3-1",
    ];
    if page == PageZero::Running {
        expected.push("p0.1-0");
        expected.sort_unstable();
    }
    ensure!(
        settled == expected,
        "the parents and pages that finished: {settled:?}"
    );
    ensure!(history.end.rows("queue_job_starts").next().is_none());
    Ok(())
}

async fn waiting(worker: &Worker) -> Result<String> {
    sqlx::query_scalar(
        "SELECT to_jsonb(queue_jobs)::text || xmin::text FROM queue_jobs \
         WHERE queue = 'process_torrent' AND status = 'retry' AND retries = 0 AND payload = $1 \
         AND run_after >= ran_at + interval '10 seconds'",
    )
    .bind(payload_of(1))
    .fetch_one(&worker.pool)
    .await
    .context("the waiting page lost its retry")
}

async fn empty_poll(worker: &Worker) -> Result<()> {
    let outcome = consume_process_torrent(
        &worker.store,
        ProcessTorrentAdmission::Sole,
        &[],
        |_| async { JobVerdict::Complete },
    )
    .await?;
    ensure!(
        matches!(
            outcome,
            AdmittedConsumeOutcome::Settled(ConsumeOutcome::Empty)
        ),
        "no page should be eligible"
    );
    Ok(())
}

fn schedule(page: PageZero) -> Vec<(&'static str, Value)> {
    let mut steps = vec![("start", json!(["a"])), ("run", json!([["a", 0]]))];
    if page == PageZero::Running {
        steps.push(("begin", json!([[0, 0]])));
    }
    steps.extend([("start", json!(["b"])), ("run", json!([["b", 0]]))]);
    if page == PageZero::Running {
        steps.push(("finish", json!([[0, 0]])));
    }
    let copy = u64::from(page == PageZero::Running);
    steps.extend([
        ("begin", json!([[0, copy]])),
        ("finish", json!([[0, copy]])),
        ("begin", json!([[1, 0]])),
        ("finish", json!([[1, 0]])),
        ("fail", json!([["a", 1]])),
        ("run", json!([["a", 1]])),
        ("run", json!([["b", 1]])),
        ("begin", json!([[2, 0]])),
        ("finish", json!([[2, 0]])),
        ("begin", json!([[3, 0]])),
        ("finish", json!([[3, 0]])),
    ]);
    steps
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Stop {
    None,
    KillAfterCommit,
    TermBeforeCommit,
}

/// The first program alone gets a pipe. The regular driver still owns the
/// child, including cleanup if any expectation fails.
fn arm(worker: &mut Worker) -> Result<()> {
    ensure!(worker.worker.is_none());
    let mut child = worker_command(&worker.worker_url)?
        .env("RUST_LOG", "off,bitmagnet_program::stop=info")
        .env("NO_COLOR", "1")
        .stdout(Stdio::piped())
        .spawn()?;
    worker.stop_at_update = child.stdout.take();
    worker.worker = Some(child);
    ensure!(worker.stop_at_update.is_some());
    Ok(())
}

/// The trigger holds the processed update open. From another connection
/// the first request must still be the only job, with no children visible.
async fn still_pending(worker: &Worker, id: &str) -> Result<()> {
    let alone: bool = sqlx::query_scalar(
        "SELECT count(*) = 1 AND count(*) FILTER(WHERE id = $1 AND queue = $2 \
         AND status = 'pending' AND retries = 0) = 1 FROM queue_jobs",
    )
    .bind(id)
    .bind(PROCESS_TORRENT_BATCH)
    .fetch_one(&worker.pool)
    .await?;
    ensure!(
        alone,
        "before release only the pending parent should be visible"
    );
    ensure!(worker.at_barrier().await?, "lost the settlement barrier");
    Ok(())
}

/// A successful signal send alone would allow the process to hear it only
/// after settlement. Wait for the program's first stop reason before release.
pub(super) async fn signal(
    worker: &mut Worker,
    id: &str,
    output: std::process::ChildStdout,
) -> Result<()> {
    use tokio::io::{AsyncBufReadExt, BufReader};

    still_pending(worker, id).await?;
    let child = worker.worker.as_mut().context("the first worker")?;
    ensure!(child.try_wait()?.is_none());
    let status = Command::new("kill")
        .args(["-TERM", &child.id().to_string()])
        .status()?;
    ensure!(status.success(), "send SIGTERM to the batch worker");
    let mut lines = BufReader::new(tokio::process::ChildStdout::from_std(output)?).lines();
    let line = tokio::time::timeout(TIMEOUT, lines.next_line())
        .await??
        .context("worker exited without acknowledging SIGTERM")?;
    ensure!(
        line.contains("stopping") && line.contains("reason=SIGTERM"),
        "expected the batch worker to acknowledge SIGTERM"
    );
    ensure!(child.try_wait()?.is_none(), "worker left before release");
    still_pending(worker, id).await
}

async fn wait_for_exit(worker: &mut Worker) -> Result<()> {
    ensure!(worker.stop_at_update.is_none(), "the stop was never sent");
    let child = worker.worker.as_mut().context("the first worker")?;
    let deadline = Instant::now() + TIMEOUT;
    loop {
        if let Some(status) = child.try_wait()? {
            ensure!(status.success(), "batch shutdown failed: {status}");
            break;
        }
        ensure!(Instant::now() < deadline, "the batch worker did not stop");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    worker.worker.take();
    worker.wait_for_disconnect().await
}

async fn play(
    worker: &mut Worker,
    observer: &mut Observer,
    stop: Stop,
    page: PageZero,
) -> Result<Recording> {
    let mut lines = vec![json!({"state": worker.state().await?}).to_string()];
    let mut retry = None;
    if stop == Stop::TermBeforeCommit {
        arm(worker)?;
    }
    for (action, args) in schedule(page) {
        if action == "fail" {
            // Count writes rolled back by this insert alone.
            observer.look().await?;
        }
        ensure!(
            worker.step(action, &args).await? == "took",
            "refused {action} {args}"
        );
        if action == "fail" {
            ensure!(
                observer.look().await?.undone.is_some_and(|count| count > 0),
                "the failed chunk should roll back its insert"
            );
        }
        lines.push(json!({"action":action,"args":args,"state":worker.state().await?}).to_string());
        if action == "run" && args == json!([["a", 0]]) {
            let held = observer.history().await?;
            check_chunks(&held, 1, page)?;
            if page == PageZero::Waiting {
                retry = Some(waiting(worker).await?);
            }
            if stop == Stop::TermBeforeCommit {
                wait_for_exit(worker).await?;
            } else {
                ensure!(worker
                    .worker
                    .as_mut()
                    .context("a live process")?
                    .try_wait()?
                    .is_none());
                if stop == Stop::KillAfterCommit {
                    worker.kill().await?;
                }
            }
            ensure!(
                worker.worker.is_none() == (stop != Stop::None),
                "the requested stop"
            );
            // No clock change. The retry is still too early, and the next
            // chunk waits for the driver. This is not a Spock in-flight kill.
            empty_poll(worker).await?;
            ensure!(
                observer.history().await?.end == held.end,
                "the early poll changed the queue"
            );
        }
        if page == PageZero::Running && args == json!([[0, 0]]) {
            if action == "begin" {
                // Choosing page zero deliberately delays the other jobs.
                // Compare page one's retry across the request from here.
                retry = Some(waiting(worker).await?);
            } else if action == "finish" {
                ensure!(
                    worker.read.get(&0) == Some(&1),
                    "the first read must be the old version"
                );
                ensure!(
                    worker.active_page_jobs().await?.contains_key(&(0, 1)),
                    "the old read needs a new page job"
                );
            }
        }
        if action == "run" && args == json!([["b", 0]]) {
            ensure!(
                retry.take() == Some(waiting(worker).await?),
                "the next request changed a retry"
            );
        }
    }
    empty_poll(worker).await?;
    ensure!(
        worker.read == BTreeMap::from([(0, 2), (1, 2), (2, 2), (3, 2)]),
        "every page must read the second version"
    );
    Ok(Recording {
        lines,
        end: Some(worker.state().await?),
    })
}

async fn recorded(
    worker: &mut Worker,
    url: &str,
    name: &str,
    stop: Stop,
    page: PageZero,
) -> Result<Recording> {
    worker.reset().await?;
    let mut observer = Observer::start(url, name, &["queue_jobs", "queue_job_starts"]).await?;
    let run = play(worker, &mut observer, stop, page).await;
    worker.kill().await?;
    let history = observer.finish().await?;
    let observed = run?;
    check_end(&history, page)?;
    Ok(observed)
}

async fn pair(worker: &mut Worker, url: &str, name: &str) -> Result<()> {
    let mut checker = MODEL.open().map_err(anyhow::Error::msg)?;
    for page in [PageZero::Waiting, PageZero::Running] {
        let uninterrupted = recorded(worker, url, name, Stop::None, page).await?;
        let restarted = recorded(worker, url, name, Stop::KillAfterCommit, page).await?;
        let stopped = if page == PageZero::Waiting {
            Some(recorded(worker, url, name, Stop::TermBeforeCommit, page).await?)
        } else {
            None
        };
        for observed in [&uninterrupted, &restarted].into_iter().chain(&stopped) {
            let verdict = checker.read(observed);
            ensure!(
                matches!(verdict, Verdict::Conforms(_)),
                "{page:?}: {verdict}"
            );
            ensure!(
                observed == &uninterrupted,
                "a restart changed the observations with page zero {page:?}"
            );
        }
    }
    Ok(())
}

pub(crate) async fn compare(template: &str) -> Result<()> {
    let prefix = "bitmagnet_batch_replay";
    let name = format!("{prefix}_{}", std::process::id());
    let mut database = Database::copy(template, prefix).await?;
    let result = async {
        let settings = Settings::read("kills=1 failures=1 runners=2")?;
        let mut worker = Worker::new(&settings, &mut database).await?;
        let result = pair(&mut worker, &database.url, &name).await;
        result.and(worker.stop().await)
    }
    .await;
    result.and(database.drop().await)
}
