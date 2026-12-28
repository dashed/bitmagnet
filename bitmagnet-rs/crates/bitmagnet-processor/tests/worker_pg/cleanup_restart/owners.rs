//! Two one-torrent pages with Go absent. The first child settles in Rust.
//! The second is outside Rust's shared range and must survive the hand back
//! to Go, at the same identity and with the same payload.
use super::*;
use crate::claims_first::{lock, until_one_waits_for};
use bitmagnet_commit_trace::observer::History;

const BOUND: i32 = 20;

async fn marker(pool: &PgPool, name: &str) -> anyhow::Result<()> {
    sqlx::query("INSERT INTO queue_jobs(id,fingerprint,queue,status,payload,run_after,ran_at,archival_duration,created_at)
        VALUES ($1,$1,'process_torrent','processed','{}',now(),now()-interval '8 days','168:00:00',now())")
        .bind(name).execute(pool).await?;
    Ok(())
}

async fn owner(pool: &PgPool, mode: &str) -> anyhow::Result<Child> {
    marker(pool, mode).await?;
    let child = queue_server(mode, "TestQueueOwnerStartup", "BITMAGNET_QUEUE_OWNER", mode).await?;
    let gone: bool = sqlx::query_scalar("SELECT NOT EXISTS(SELECT 1 FROM queue_jobs WHERE id=$1)")
        .bind(mode)
        .fetch_one(pool)
        .await?;
    ensure!(gone, "Go left the startup marker");
    Ok(child)
}

// Keep the real producer's payload, fingerprint, run_after and retention.
// At this point no consumer can be running in the background. Move the
// priority of a stored job explicitly to exercise the old cut at 20.
async fn page(pool: &PgPool, hash: &str, stored: i32) -> anyhow::Result<String> {
    let (parent, after, title) = if hash == HASH_A {
        ("page1", "0".repeat(40), "Synthetic Story.m4b")
    } else {
        ("page2", HASH_A.to_owned(), "Synthetic Story.epub")
    };
    seed_torrent(pool, hash, title, 60_000_000).await;
    let payload = json!({
        "InfoHashGreaterThan":after, "UpdatedBefore":"2100-01-01T00:00:00Z",
        "ClassifierWorkflow":"default","ClassifierFlags":{"apis_enabled":false,"local_search_enabled":false,"tmdb_enabled":false},
        "ChunkSize":3,"BatchSize":2
    });
    sqlx::query("INSERT INTO queue_jobs(id,fingerprint,queue,status,payload,max_retries,run_after,archival_duration,created_at)
        VALUES ($1,$1,'process_torrent_batch','pending',$2,0,now(),'168:00:00',now())")
        .bind(parent).bind(payload).execute(pool).await?;
    settled(pool, parent).await?;
    let pending:Vec<(String,i32,String,Value)>=sqlx::query_as(
        "SELECT id,priority,fingerprint,payload FROM queue_jobs WHERE queue='process_torrent' AND status='pending'")
        .fetch_all(pool).await?;
    let [(id, priority, fingerprint, payload)] = pending.as_slice() else {
        anyhow::bail!("the page did not produce exactly one child");
    };
    let expected = process_torrent_job(&supported_params(&[hash]), QueueJobOptions::default())?;
    ensure!(
        *priority == 4
            && *fingerprint == expected.fingerprint
            && *payload == serde_json::from_str::<Value>(&expected.payload)?,
        "the batch produced a different request"
    );
    if stored != *priority {
        let changes = sqlx::query(
            "UPDATE queue_jobs SET priority=$2 WHERE id=$1 AND status='pending' AND priority=4",
        )
        .bind(id)
        .bind(stored)
        .execute(pool)
        .await?;
        ensure!(changes.rows_affected() == 1, "set the historical priority");
    }
    Ok(id.clone())
}

async fn settled(pool: &PgPool, id: &str) -> anyhow::Result<()> {
    timeout(LIMIT, async {
        loop {
            let state: String =
                sqlx::query_scalar("SELECT status::text FROM queue_jobs WHERE id=$1")
                    .bind(id)
                    .fetch_one(pool)
                    .await?;
            match state.as_str() {
                "pending" => sleep(Duration::from_millis(20)).await,
                "processed" => return Ok(()),
                _ => anyhow::bail!("work did not settle"),
            }
        }
    })
    .await
    .context("waiting for settlement")?
}

// The two models see only single jobs. The commit observer checks their
// batch parents and cleaner starts independently.
struct Runs {
    pool: PgPool,
    jobs: Vec<String>,
    chart: Vec<Value>,
    steps: Vec<Value>,
}

impl Runs {
    async fn record(
        &mut self,
        action: &str,
        params: Value,
        step: &str,
        args: Value,
    ) -> anyhow::Result<()> {
        let mut status = vec![];
        let mut written = vec![];
        let (mut go, mut rust) = (vec![], vec![]);
        let mut holder = "None";
        let mut phase = "Absent";
        let mut finishes = 0;
        for (index, id) in self.jobs.iter().enumerate() {
            let label = ["j1", "j2"][index];
            let row: (String, bool, i32) = sqlx::query_as(
                "SELECT status::text,ran_at IS NOT NULL,retries FROM queue_jobs WHERE id=$1",
            )
            .bind(id)
            .fetch_one(&self.pool)
            .await?;
            phase = match (row.0.as_str(), row.1, row.2) {
                ("pending", false, 0) => "Pending",
                ("processed", true, 0) => {
                    finishes += 1;
                    "Processed"
                }
                _ => anyhow::bail!("unexpected single job outcome"),
            };
            status.push(json!([label, phase]));
            let content: Option<String> = sqlx::query_scalar(
                "SELECT content_type::text FROM torrent_contents WHERE info_hash=decode($1,'hex')",
            )
            .bind([HASH_A, HASH_B][index])
            .fetch_optional(&self.pool)
            .await?;
            if let Some(kind) = content {
                ensure!(kind == ["audiobook", "ebook"][index], "unexpected content");
                written.push(label);
            }
        }

        if matches!(action, "GoPoll" | "RustPoll") && phase == "Pending" {
            let id = self.jobs.last().unwrap();
            let free = sqlx::query("SELECT id FROM queue_jobs WHERE id=$1 FOR UPDATE SKIP LOCKED")
                .bind(id)
                .fetch_optional(&self.pool)
                .await?;
            if free.is_none() {
                let name:String=sqlx::query_scalar(
                    "SELECT application_name FROM pg_stat_activity JOIN pg_locks USING(pid)
                     WHERE datname=current_database() AND relation='torrents'::regclass AND NOT granted")
                    .fetch_one(&self.pool).await?;
                let label = ["j1", "j2"][self.jobs.len() - 1];
                holder = match name.as_str() {
                    "rust" => {
                        rust.push(label);
                        "Rust"
                    }
                    "back" => {
                        go.push(label);
                        "Go"
                    }
                    _ => anyhow::bail!("unexpected job owner"),
                };
            }
        }
        let mut chart = json!({"state":{"seen":self.chart.len(),"phase":phase,"holder":holder,
                                     "finishes":finishes,"files":written.len()}});
        let mut record = json!({"state":{"status":status,"go":go,"rust":rust,"written":written}});
        if !action.is_empty() {
            chart["action"] = json!(action);
            if params != json!([]) {
                chart["params"] = params;
            }
            record["action"] = json!(step);
            record["args"] = args;
        }
        self.chart.push(chart);
        self.steps.push(record);
        Ok(())
    }

    async fn submit(&mut self, hash: &str, priority: i32) -> anyhow::Result<i32> {
        let id = page(&self.pool, hash, priority).await?;
        let actual: i32 =
            sqlx::query_scalar("SELECT priority FROM queue_jobs WHERE id=$1 AND run_after<=now()")
                .bind(&id)
                .fetch_one(&self.pool)
                .await?;
        ensure!(actual == priority, "wrong stored priority");
        let rank = match actual.cmp(&BOUND) {
            std::cmp::Ordering::Less => 0,
            std::cmp::Ordering::Equal => 1,
            std::cmp::Ordering::Greater => 2,
        };
        let key = ["j1", "j2"][self.jobs.len()];
        self.jobs.push(id);
        self.record(
            "Submit",
            json!([self.jobs.len(), rank, true]),
            "enqueue",
            json!([key, rank, true, true]),
        )
        .await?;
        Ok(actual)
    }

    async fn change(&mut self, who: &str, mode: &str) -> anyhow::Result<()> {
        let (action, step) = if who == "Go" {
            ("ChangeGo", "switch_go")
        } else {
            ("ChangeRust", "switch_rust")
        };
        self.record(action, json!([mode]), step, json!([mode]))
            .await
    }
}

// The writer's identity comes from its own connection. Check the original
// parent jobs, the two distinct child IDs and their queue settlements.
fn committed(history: &History, jobs: &[String]) -> anyhow::Result<()> {
    history.check()?;
    let mut swept = vec![];
    let mut finished = vec![];
    let mut parents = vec![];
    let mut children = vec![];
    let mut filed = vec![];
    for tx in &history.commits {
        for w in &tx.writes {
            if w.relation == "torrent_contents" {
                let row: Value =
                    serde_json::from_str(w.new.as_deref().context("lost a classification")?)?;
                filed.push((
                    tx.author.as_str(),
                    row["content_type"].as_str().unwrap().to_owned(),
                ));
                continue;
            }
            if let Some(new) = &w.new {
                let row: Value = serde_json::from_str(new)?;
                let id = row["id"].as_str().unwrap();
                if let Some(old) = &w.old {
                    let before: Value = serde_json::from_str(old)?;
                    ensure!(
                        ["id", "queue", "fingerprint", "payload"]
                            .into_iter()
                            .all(|field| before[field] == row[field]),
                        "queue job identity or payload changed"
                    );
                }
                if w.old.is_none()
                    && row["status"] == "pending"
                    && row["queue"] == "process_torrent"
                {
                    ensure!(
                        tx.author == "batch" && row["priority"] == 4,
                        "wrong source of a child"
                    );
                    children.push((tx.position, id.to_owned()));
                }
                if w.old.is_some() && row["status"] == "processed" {
                    if id == "page1" || id == "page2" {
                        parents.push(tx.position);
                    }
                    finished.push((tx.author.as_str(), id.to_owned()));
                }
            } else {
                let row: Value = serde_json::from_str(w.old.as_ref().unwrap())?;
                swept.push((tx.author.as_str(), row["id"].as_str().unwrap().to_owned()));
            }
        }
    }
    ensure!(
        swept
            == [
                ("first", "first".into()),
                ("batch", "warm".into()),
                ("standby", "standby".into()),
                ("back", "back".into())
            ],
        "wrong cleanup owner\n{swept:?}"
    );
    ensure!(
        finished
            == [
                ("batch", "batch".into()),
                ("batch", "page1".into()),
                ("rust", jobs[0].clone()),
                ("batch", "page2".into()),
                ("back", jobs[1].clone())
            ],
        "wrong job owner\n{finished:?}"
    );
    ensure!(
        filed == [("rust", "audiobook".into()), ("back", "ebook".into())],
        "wrong content writer\n{filed:?}"
    );
    ensure!(
        parents.len() == 2
            && children == [(parents[0], jobs[0].clone()), (parents[1], jobs[1].clone())],
        "the parent settlement and child insert must commit together"
    );
    ensure!(
        history.end.rows("queue_jobs").count() == 5
            && history.end.rows("torrent_contents").count() == 2,
        "unexpected final database image"
    );
    Ok(())
}

async fn exercise(spock: &mut Checker, priority: i32, second: i32) -> anyhow::Result<Seen> {
    let pool = connect().await;
    reset(&pool).await;
    let observer = Observer::start(
        &std::env::var(TEST_DATABASE_URL)?,
        TEST_DATABASE_NAME,
        &["queue_jobs", "torrent_contents"],
    )
    .await?;
    let first = owner(&pool, "first").await?;
    let rust_pool = PgPoolOptions::new()
        .max_connections(4)
        .connect(named("rust")?.as_str())
        .await?;
    let resolver = Arc::new(CountingResolver::default());
    let consumer = |sole| {
        counting_worker(
            &rust_pool,
            &resolver,
            ProcessTorrentWorkerConfig {
                organic_max_priority: Some(BOUND),
                sole,
                ..fast_config()
            },
        )
    };
    let shared = consumer(false);
    ensure!(
        shared.admission()
            == ProcessTorrentAdmission::Organic {
                max_priority: BOUND
            },
        "wrong initial admission"
    );
    let mut r = Runs {
        pool: pool.clone(),
        jobs: vec![],
        chart: vec![],
        steps: vec![],
    };
    r.record("", json!([]), "", json!([])).await?;
    marker(&pool, "warm").await?;
    let batch = rust(&pool, "batch", true).await?;
    let remaining: i64 = sqlx::query_scalar("SELECT count(*) FROM queue_jobs WHERE id='warm'")
        .fetch_one(&pool)
        .await?;
    ensure!(remaining == 0, "a batch poll alone does not release Go");

    let only = consumer(true);
    ensure!(
        only.admission() == ProcessTorrentAdmission::Sole,
        "Go cannot leave until Rust is sole"
    );
    r.change("Rust", "Sole").await?;
    stop(first).await?;
    r.change("Go", "Off").await?;

    let stored = r.submit(HASH_A, priority).await?;
    let holder = lock(&pool, "torrents").await;
    {
        let poll = only.run_once();
        tokio::pin!(poll);
        tokio::select! {
            result=&mut poll => { result?; anyhow::bail!("sole worker missed the ready child"); }
            ()=until_one_waits_for(&pool,"torrents")=>{}
        }
        r.record("RustPoll", json!([]), "rust_polls", json!([]))
            .await?;
        holder.rollback().await?;
        ensure!(
            matches!(poll.await?,AdmittedConsumeOutcome::Settled(ConsumeOutcome::Processed{job}) if job.id==r.jobs[0]),
            "Rust did not process the batch child"
        );
    }
    r.record("RustFinish", json!([true]), "rust_finishes", json!([true]))
        .await?;
    let before = versions(&pool, &r.jobs[0]).await?;

    r.submit(HASH_B, second).await?;
    let standby = owner(&pool, "standby").await?;
    r.change("Go", "Standby").await?;
    // No batch producer remains. The standby already owns cleanup.
    stop(batch).await?;
    drop(only);
    r.change("Rust", "BesideGo").await?;
    ensure!(
        matches!(
            shared.run_once().await?,
            AdmittedConsumeOutcome::Settled(ConsumeOutcome::Empty)
        ),
        "bounded worker took the high job"
    );
    r.record("RustPoll", json!([]), "rust_polls", json!([]))
        .await?;

    // Keep the new Go process from taking the job until the controller
    // has seen its startup sweep. Then observe the claim just as in Rust.
    let mut delay = pool.begin().await?;
    sqlx::query("SELECT id FROM queue_jobs WHERE id=$1 FOR UPDATE")
        .bind(&r.jobs[1])
        .fetch_one(&mut *delay)
        .await?;
    let gate = lock(&pool, "torrents").await;
    let back = owner(&pool, "back").await?;
    stop(standby).await?;
    r.change("Go", "Active").await?;
    delay.rollback().await?;
    until_one_waits_for(&pool, "torrents").await;
    r.record("GoPoll", json!([]), "go_polls", json!([])).await?;
    gate.rollback().await?;
    settled(&pool, &r.jobs[1]).await?;
    r.record("GoFinish", json!([true]), "go_finishes", json!([true]))
        .await?;
    stop(back).await?;
    ensure!(
        before == versions(&pool, &r.jobs[0]).await?,
        "Go rewrote completed work"
    );
    ensure!(
        resolver.calls.load(Ordering::SeqCst) == 0,
        "a disabled resolver was called"
    );
    committed(&observer.finish().await?, &r.jobs)?;
    r.record("", json!([]), "", json!([])).await?;
    let end = r.steps.pop().unwrap()["state"].take();
    r.chart.pop();
    let trace = Recording {
        lines: r.steps.iter().map(Value::to_string).collect(),
        end: Some(end),
    };
    let verdict = spock.read(&trace);
    ensure!(
        matches!(verdict, Verdict::Conforms(_)),
        "both workers\n{verdict:?}"
    );
    let chart = Model {
        name: "owner-restart",
        module: Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../../docs/dev/rust-rewrite/spec/priority_handoff/PriorityHandoff.tla"),
        config: "INIT Init\nNEXT Next\n".into(),
        files: vec![],
        hidden: 0,
    };
    chart
        .allows(&r.chart)
        .map_err(|why| anyhow::anyhow!("{why}"))?;
    // Keep the action and payload intact. Only erase the observed Rust claim.
    let at = r
        .steps
        .iter()
        .position(|line| line["state"]["rust"] == json!(["j1"]))
        .unwrap();
    r.chart[at]["state"]["holder"] = json!("None");
    ensure!(
        chart.allows(&r.chart).unwrap_err().reason() == "the model refuses RustPoll",
        "wrong chart refusal"
    );
    r.steps[at]["state"]["rust"] = json!([]);
    let mut missed = trace;
    missed.lines[at] = r.steps[at].to_string();
    ensure!(
        spock.refusal(&missed).unwrap() == Some((u32::try_from(at + 1)?, Reason::fields(["rust"]))),
        "Spock must reject the missing Rust claim"
    );
    let mut seen = Seen::nothing();
    seen.mark(stored == 4, "original priority");
    seen.mark(stored == 21, "first above the old bound");
    seen.mark(stored == i32::MAX, "largest priority");
    Ok(seen)
}

async fn versions(pool: &PgPool, id: &str) -> anyhow::Result<(String, String)> {
    Ok(sqlx::query_as(
        "SELECT j.xmin::text,c.xmin::text FROM queue_jobs j CROSS JOIN torrent_contents c
                     WHERE j.id=$1 AND c.info_hash=decode($2,'hex')",
    )
    .bind(id)
    .bind(HASH_A)
    .fetch_one(pool)
    .await?)
}

#[test]
#[ignore = "requires disposable migrated PostgreSQL and BITMAGNET_QUEUE_SERVER_TEST"]
fn rust_handles_one_child_and_go_handles_the_next() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let mut spock = Spock {
        spec: "docs/dev/rust-rewrite/spec/both_workers.spock",
        model: "driven_handoff",
        fields: &["status", "go", "rust", "written"],
    }
    .open()
    .expect("both_workers::driven_handoff");
    let cfg = Config::default()
        .name("queue_rollback")
        .tests(8)
        .seed(20_261_228)
        .timeout(Duration::from_secs(300))
        .no_regressions();
    let report = bitmagnet_campaign::run(
        &cfg,
        (gens::int(0usize..3), gens::int(21_i32..=99)),
        |(choice, second)| {
            rt.block_on(exercise(&mut spock, [4, 21, i32::MAX][choice], second))
                .map_err(|err| Refusal::from_message(format!("{err:#}")))
        },
    );
    assert_seen(
        &report,
        [
            ("original priority", 1),
            ("first above the old bound", 1),
            ("largest priority", 1),
        ],
    );
}
