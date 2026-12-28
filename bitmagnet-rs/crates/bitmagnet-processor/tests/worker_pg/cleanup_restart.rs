//! Who cleans up finished jobs on the way to Rust, after a restart and on
//! the way back? Start the Go queue registry with both queues disabled and
//! the batch executable with its real settings. See queue_cleanup.spock for
//! the individual sweeps. CleanupRestart checks when the test can let go.

use std::os::unix::process::ExitStatusExt;
use std::path::Path;
use std::process::Stdio;

use anyhow::{ensure, Context};
use bitmagnet_campaign::everystate::Model;
use bitmagnet_campaign::prelude::{gens, Config};
use bitmagnet_campaign::{assert_seen, Refusal, Seen};
use bitmagnet_commit_trace::observer::Observer;
use bitmagnet_commit_trace::reader::{Checker, Reader as Spock, Reason, Recording, Verdict};
use serde_json::json;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::{Child, Command};
use tokio::time::{sleep, timeout};

use super::*;

#[path = "cleanup_restart/owners.rs"]
mod owners;

const LIMIT: Duration = Duration::from_secs(40);

fn named(who: &str) -> anyhow::Result<Url> {
    let mut url = Url::parse(&std::env::var(TEST_DATABASE_URL)?)?;
    let rest = url
        .query_pairs()
        .filter(|(k, _)| k != "application_name")
        .map(|(k, v)| (k.into_owned(), v.into_owned()))
        .collect::<Vec<_>>();
    url.query_pairs_mut()
        .clear()
        .extend_pairs(rest)
        .append_pair("application_name", who);
    Ok(url)
}

async fn go(who: &str) -> anyhow::Result<Child> {
    queue_server(
        who,
        "TestCleanupOnlyStartup",
        "BITMAGNET_START_CLEANUP_ONLY",
        "1",
    )
    .await
}

async fn queue_server(who: &str, test: &str, setting: &str, mode: &str) -> anyhow::Result<Child> {
    let mut child = Command::new(std::env::var("BITMAGNET_QUEUE_SERVER_TEST")?)
        .env_clear()
        .env(TEST_DATABASE_URL, named(who)?.as_str())
        .env(setting, mode)
        .arg(format!("-test.run=^{test}$"))
        .arg("-test.timeout=3m")
        .kill_on_drop(true)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()?;
    let mut out = BufReader::new(child.stdout.as_mut().unwrap());
    let mut line = String::new();
    timeout(LIMIT, out.read_line(&mut line)).await??;
    ensure!(line == "swept\n", "Go did not report a startup sweep");
    Ok(child)
}

async fn rust(pool: &PgPool, who: &str, cleanup: bool) -> anyhow::Result<Child> {
    // A valid request over an empty page. A startup without cleanup can
    // finish it too. Waiting for the commit avoids a timer-based absence test.
    sqlx::query(
        "INSERT INTO queue_jobs(id, fingerprint, queue, status, payload, max_retries,
            run_after, archival_duration, created_at)
         VALUES ($1,$1,'process_torrent_batch','pending',
            '{\"UpdatedBefore\":\"2100-01-01T00:00:00Z\",\"ChunkSize\":3,\"BatchSize\":2}',
            0,now(),'7 days',now())",
    )
    .bind(who)
    .execute(pool)
    .await?;
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_bitmagnet-process-torrent-batch"));
    cmd.env_clear()
        .args(["--check-interval-seconds", "1"])
        .env("BITMAGNET_POSTGRES_DSN", named(who)?.as_str());
    if cleanup {
        cmd.env("BITMAGNET_QUEUE_CLEANUP", "true");
    }
    let mut child = cmd
        .kill_on_drop(true)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()?;
    timeout(LIMIT, async {
        loop {
            ensure!(child.try_wait()?.is_none(), "Rust exited before the poll");
            let status: String =
                sqlx::query_scalar("SELECT status::text FROM queue_jobs WHERE id = $1")
                    .bind(who)
                    .fetch_one(pool)
                    .await?;
            match status.as_str() {
                "processed" => return Ok::<_, anyhow::Error>(child),
                "pending" => sleep(Duration::from_millis(20)).await,
                _ => anyhow::bail!("probe did not settle successfully"),
            }
        }
    })
    .await
    .context("waiting for a batch poll")?
}

async fn stop(mut child: Child) -> anyhow::Result<()> {
    ensure!(child.try_wait()?.is_none(), "worker left before the stop");
    // Go waits for EOF. The batch executable handles SIGTERM.
    if child.stdin.take().is_none() {
        let signal = Command::new("kill")
            .args(["-TERM", &child.id().unwrap().to_string()])
            .status()
            .await?;
        ensure!(signal.success(), "send SIGTERM to batch worker");
    }
    ensure!(
        timeout(LIMIT, child.wait()).await??.success(),
        "worker shutdown failed"
    );
    Ok(())
}

struct Round {
    pool: PgPool,
    observer: Observer,
    chart: Vec<Value>,
    sweeps: Vec<Value>,
    deleted: usize,
    hours_left: i32,
}

impl Round {
    // One projected job in queue_cleanup. Time is synthetic. Starting with
    // under one day left, advancing a day makes it overdue.
    async fn marker(pool: &PgPool) -> anyhow::Result<Value> {
        let row: Option<(String, bool, bool)> = sqlx::query_as(
            "SELECT status::text, ran_at IS NOT NULL,
                    coalesce(ran_at,greatest(run_after,created_at)) + archival_duration < now()
             FROM queue_jobs WHERE id = 'debt'",
        )
        .fetch_optional(pool)
        .await?;
        let rows = match row {
            None => json!([]),
            Some((state, _, _)) if state == "pending" => json!([[["a", 0], "Waiting"]]),
            Some((state, dated, due)) => {
                ensure!(state == "processed", "unexpected marker status");
                json!([[["a",0],{"Finished":{"end":"Processed","dated":dated,"left": -i32::from(due)}}]])
            }
        };
        Ok(json!({"rows":rows}))
    }

    async fn job(&mut self, action: &str, args: Value) -> anyhow::Result<()> {
        let state = Self::marker(&self.pool).await?;
        self.sweeps
            .push(json!({"action":action,"args":args,"state":state}));
        Ok(())
    }

    async fn debt(&mut self) -> anyhow::Result<()> {
        sqlx::query("INSERT INTO queue_jobs(id,fingerprint,queue,status,payload,run_after,archival_duration,created_at)
                     VALUES ('debt','debt','process_torrent','pending','{}',now(),'7 days',now()-interval '8 days')")
            .execute(&self.pool).await?;
        self.job("enqueue", json!([["a", 0]])).await?;
        sqlx::query("UPDATE queue_jobs SET status='processed',run_after=now()-interval '7 days'+make_interval(hours=>$1) WHERE id='debt'")
            .bind(self.hours_left).execute(&self.pool).await?;
        self.job("finish_by_hand", json!([["a", 0], "Processed", 0]))
            .await?;
        sqlx::query("UPDATE queue_jobs SET run_after=run_after-interval '1 day' WHERE id='debt'")
            .execute(&self.pool)
            .await?;
        self.job("tick", json!([])).await
    }

    async fn step(&mut self, action: &str) -> anyhow::Result<()> {
        let batches: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM queue_jobs WHERE queue='process_torrent_batch'
             AND status='processed' AND ran_at IS NOT NULL AND retries=0",
        )
        .fetch_one(&self.pool)
        .await?;
        self.chart
            .push(json!({"action":action,"state":{"deletes":self.deleted,"batches":batches}}));
        Ok(())
    }

    // Only the intended writer may clear the marker. In Rust the deletion
    // must commit before the first batch settlement, even after a restart.
    async fn witness(&mut self, who: &str, action: &str) -> anyhow::Result<()> {
        let mut effects = vec![];
        for commit in self.observer.look().await?.commits {
            let before = effects.len();
            for w in commit.writes {
                let Some(old) = w.old else { continue };
                match w.new {
                    None => {
                        let old: Value = serde_json::from_str(&old)?;
                        ensure!(old["id"] == "debt", "removed a protected job");
                        self.deleted += 1;
                        effects.push("delete");
                    }
                    Some(row) => {
                        let new: Value = serde_json::from_str(&row)?;
                        if new["queue"] == "process_torrent_batch" {
                            ensure!(
                                new["id"] == who && new["status"] == "processed",
                                "unexpected batch write"
                            );
                            effects.push("batch");
                        } else {
                            ensure!(new["id"] == "debt", "updated a protected job");
                        }
                    }
                }
            }
            if effects.len() != before {
                ensure!(
                    commit.author == who && effects.len() == before + 1,
                    "expected one effect committed by {who}"
                );
            }
        }
        let expected: &[&str] = match action {
            "PollOnly" => &["batch"],
            "RustSweeps" => &["delete", "batch"],
            "GoSweeps" => &["delete"],
            _ => unreachable!(),
        };
        ensure!(
            effects == expected,
            "{action} did not commit the required effects in order\nsaw {effects:?}"
        );
        self.step(action).await
    }

    async fn start_batch(&mut self, who: &str, action: &str) -> anyhow::Result<Child> {
        self.step("AskRust").await?;
        let mut child = rust(&self.pool, who, true).await?;
        self.witness(who, "RustSweeps").await?;
        self.job(action, json!(["Rust"])).await?;
        ensure!(child.try_wait()?.is_none(), "Rust left before switchover");
        Ok(child)
    }

    async fn stop_go(&mut self, owner: Child) -> anyhow::Result<()> {
        stop(owner).await?;
        self.step("StopGo").await?;
        self.job("turn_off", json!(["Go"])).await
    }
}

async fn exercise(
    spock: &mut Checker,
    early: bool,
    probe: bool,
    hours_left: i32,
) -> anyhow::Result<Seen> {
    let pool = connect().await;
    reset(&pool).await;
    sqlx::query("INSERT INTO queue_jobs(id,fingerprint,queue,status,payload,run_after,ran_at,archival_duration,created_at)
                 SELECT id,id,'process_torrent',status::queue_job_status,'{}',now(),now()-ago,'7 days',now()
                 FROM (VALUES ('recent','processed',interval '6 days'),('queued','pending',NULL)) t(id,status,ago)")
        .execute(&pool).await?;
    let observer = Observer::start(
        &std::env::var(TEST_DATABASE_URL)?,
        TEST_DATABASE_NAME,
        &["queue_jobs"],
    )
    .await?;
    let initial = Round::marker(&pool).await?;
    let mut r = Round {
        pool,
        observer,
        hours_left,
        deleted: 0,
        chart: vec![json!({"state":{"deletes":0,"batches":0}})],
        sweeps: vec![json!({"state":initial})],
    };

    r.debt().await?;
    let owner = go("first-go").await?;
    r.witness("first-go", "GoSweeps").await?;
    r.job("sweep", json!(["Go"])).await?;

    r.debt().await?;
    if probe {
        r.step("AskProbe").await?;
        stop(rust(&r.pool, "probe", false).await?).await?;
        r.witness("probe", "PollOnly").await?;
    }
    let mut first = r.start_batch("first-rust", "turn_on").await?;
    let retained = if early {
        Some(owner)
    } else {
        r.stop_go(owner).await?;
        None
    };
    timeout(LIMIT, first.kill()).await??;
    ensure!(
        first.wait().await?.signal() == Some(9),
        "batch worker was not killed"
    );
    r.step("KillRust").await?;
    r.job("kill", json!(["Rust", false])).await?;
    r.debt().await?;
    let next = r.start_batch("restart", "start_again").await?;
    if let Some(owner) = retained {
        r.stop_go(owner).await?;
    }

    r.debt().await?;
    r.step("AskGo").await?;
    let back = go("restored-go").await?;
    r.witness("restored-go", "GoSweeps").await?;
    r.job("turn_on", json!(["Go"])).await?;
    stop(next).await?;
    r.step("StopRust").await?;
    r.job("turn_off", json!(["Rust"])).await?;
    stop(back).await?;
    let history = r.observer.finish().await?;
    history.check()?;
    ensure!(
        history
            .start
            .rows("queue_jobs")
            .all(|row| history.end.rows("queue_jobs").any(|end| end == row)),
        "changed a protected job"
    );
    // The final read is independent of every earlier observation and of
    // the writes that the observer recorded.
    let mut trace = Recording {
        lines: r.sweeps.iter().map(Value::to_string).collect(),
        end: Some(Round::marker(&r.pool).await?),
    };
    let verdict = spock.read(&trace);
    ensure!(
        matches!(verdict, Verdict::Conforms(_)),
        "cleanup projection {verdict:?}"
    );
    let restored = r.sweeps.len() - 2;
    r.sweeps[restored]["state"] = r.sweeps[restored - 1]["state"].clone();
    trace.lines[restored] = r.sweeps[restored].to_string();
    ensure!(
        spock.refusal(&trace).unwrap()
            == Some((u32::try_from(restored + 1)?, Reason::fields(["rows"]))),
        "Spock must reject the missing Go deletion in rows"
    );
    let chart = Model {
        name: "cleanup-restart",
        module: Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../../docs/dev/rust-rewrite/spec/cleanup_restart/CleanupRestart.tla"),
        config: "INIT Init\nNEXT Next\nCONSTANTS CreditPoll=FALSE NeverRestart=FALSE\n\
                 INVARIANT NoEarlyRelease\n"
            .into(),
        files: Vec::new(),
        hidden: 0,
    };
    chart
        .allows(&r.chart)
        .map_err(|why| anyhow::anyhow!("{why}"))?;
    r.chart[1]["state"]["deletes"] = json!(0);
    ensure!(
        chart.allows(&r.chart).unwrap_err().reason() == "the model refuses GoSweeps",
        "wrong refusal"
    );

    let last = |action: &str| r.chart.iter().rposition(|line| line["action"] == action);
    let restarted_first = last("RustSweeps").unwrap() < last("StopGo").unwrap();
    let polled = last("PollOnly").is_some();
    let label = CASES[usize::from(restarted_first) * 2 + usize::from(polled)];
    Ok([label].into_iter().collect())
}

const CASES: [&str; 4] = [
    "stop Go then restart Rust",
    "poll then stop Go then restart Rust",
    "restart Rust then stop Go",
    "poll then restart Rust then stop Go",
];

#[test]
#[ignore = "requires disposable migrated PostgreSQL and BITMAGNET_QUEUE_SERVER_TEST"]
fn startup_and_recovery() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let mut spock = Spock {
        spec: "docs/dev/rust-rewrite/spec/queue_cleanup.spock",
        model: "driven",
        fields: &["rows"],
    }
    .open()
    .expect("queue_cleanup::driven");
    let cfg = Config::default()
        .name("cleanup_restart")
        .tests(16)
        .seed(20_261_228)
        .timeout(Duration::from_secs(180))
        .no_regressions();
    let report = bitmagnet_campaign::run(
        &cfg,
        (gens::bool(), gens::bool(), gens::int(1_i32..=23)),
        |(early, probe, hours)| {
            rt.block_on(exercise(&mut spock, early, probe, hours))
                .map_err(|error| Refusal::from_message(format!("{error:#}")))
        },
    );
    assert_seen(&report, CASES.map(|label| (label, 1)));
}
