//! Takes the steps `spock test` picks from
//! `docs/dev/rust-rewrite/spec/refused_settles.spock` with the real
//! `process_torrent` worker, on PostgreSQL.
//! `docs/dev/rust-rewrite/spec/drive-refused-settles.sh` starts it.
//!
//! What is real: `ProcessTorrentWorker::run_once` with its claim, classifier,
//! writer and settle, the list of the jobs that it leaves alone, and the rights
//! of its role. What stands in: a trigger refuses the settle of a job, and the
//! driver sets the clock, so that a job is left alone for as many polls as in
//! the model.
//!
//! The state is read back over a connection of the driver's own. A settle that
//! was refused has left nothing in the rows. So the trigger counts each try in a
//! sequence, which no rollback takes back.

// Computing the layout of serve, including the worker poll, takes more
// than the default 128 nested compiler queries.
#![recursion_limit = "256"]

mod drive;

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use anyhow::{bail, ensure, Context as _, Result};
use bitmagnet_processor::{Materializer, ProcessTorrentWorker, ProcessTorrentWorkerConfig};
use bitmagnet_queue::{
    process_torrent_job, ActiveJobInsertReceipt, AdmittedConsumeOutcome, ProcessTorrentParams,
    ProtocolId, QueueJobOptions, QueueStore,
};
use drive::{Database, Drive};
use serde_json::{json, Value};
use sqlx::postgres::PgPoolOptions;
use sqlx::PgPool;

/// Names a migrated database. The driver works in a copy of it.
const TEMPLATE_URL: &str = "BITMAGNET_PROCESSOR_TEST_DATABASE_URL";

/// The model's jobs, and whether PostgreSQL refuses to settle them at first. Then
/// they are also the first that a claim takes.
const JOBS: [(&str, bool); 3] = [("bad1", true), ("bad2", true), ("good", false)];
/// The model's `POLLS_ALONE`.
const POLLS_ALONE: u32 = 2;
const TIMEOUT: Duration = Duration::from_secs(60);

/// What is broken on purpose.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Fault {
    None,
    ForgetsAtOnce,
    ForEver,
    GivesUp,
}

fn main() -> Result<()> {
    // `cargo test` runs this too. Only spock talks to it.
    let Ok(settings) = std::env::var("SPOCK_DRIVE_REFUSED_SETTLES") else {
        println!("SPOCK_DRIVE_REFUSED_SETTLES not set: run by spock test");
        return Ok(());
    };
    let mut settings = settings.split_whitespace();
    let places = settings.next().context("how many places")?.parse()?;
    let fault = match settings.next() {
        None => Fault::None,
        Some("forgets-at-once") => Fault::ForgetsAtOnce,
        Some("for-ever") => Fault::ForEver,
        Some("gives-up") => Fault::GivesUp,
        Some(other) => bail!("unknown fault {other}"),
    };
    // Only with one thread can the driver move the clock.
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?
        .block_on(serve(places, fault))
}

async fn serve(places: usize, fault: Fault) -> Result<()> {
    let mut database = Database::copy(TEMPLATE_URL, "bitmagnet_refused_drive").await?;
    let served = async {
        let program = database.roles("process_torrent.sql").await?;
        let mut refused = Refused::new(&database.url, &program, places, fault).await?;
        drive::answer(&mut refused).await
    }
    .await;
    database.drop().await?;
    served
}

struct Refused {
    pool: PgPool,
    store: QueueStore,
    /// The worker's connections, with the rights that it has when deployed.
    program: PgPool,
    worker: ProcessTorrentWorker,
    config: ProcessTorrentWorkerConfig,
    /// How far the clock goes with each poll.
    tick: Duration,
    /// Sets the info hashes of a run apart.
    run: u32,
}

fn new_worker(
    program: &PgPool,
    config: &ProcessTorrentWorkerConfig,
) -> Result<ProcessTorrentWorker> {
    Ok(ProcessTorrentWorker::new(
        QueueStore::new(program.clone()),
        Materializer::from_core()?,
        config.clone(),
    ))
}

impl Refused {
    async fn new(url: &str, program: &str, places: usize, fault: Fault) -> Result<Self> {
        let pool = PgPoolOptions::new().max_connections(2).connect(url).await?;
        let refuse = if fault == Fault::GivesUp {
            "NEW.status := 'failed'"
        } else {
            "RAISE EXCEPTION 'drive: no right to settle %', job USING ERRCODE = '42501'"
        };
        sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            "CREATE TABLE drive_job (id text PRIMARY KEY, name text NOT NULL, was text NOT NULL); \
             CREATE TABLE drive_refused (name text PRIMARY KEY); \
             CREATE FUNCTION drive_settle() RETURNS trigger LANGUAGE plpgsql \
             SECURITY DEFINER SET search_path = public AS $$ \
             DECLARE job text := (SELECT name FROM drive_job WHERE id = NEW.id); \
             BEGIN \
               PERFORM nextval('drive_tried_' || job); \
               IF EXISTS (SELECT FROM drive_refused WHERE name = job) THEN {refuse}; END IF; \
               RETURN NEW; END $$; \
             CREATE TRIGGER drive_settle BEFORE UPDATE ON queue_jobs FOR EACH ROW \
               EXECUTE FUNCTION drive_settle()"
        )))
        .execute(&pool)
        .await
        .context("install the trigger")?;
        for (job, _) in JOBS {
            let sequence = format!("CREATE SEQUENCE drive_tried_{job}");
            sqlx::raw_sql(sqlx::AssertSqlSafe(sequence))
                .execute(&pool)
                .await?;
        }

        let mut config = ProcessTorrentWorkerConfig {
            max_excluded: places,
            ..ProcessTorrentWorkerConfig::default()
        };
        // A job that is refused at one poll is still left alone two ticks later, and
        // no longer after three.
        let tick = config.abstain_cooloff * 2 / (2 * POLLS_ALONE + 1);
        match fault {
            Fault::ForgetsAtOnce => config.abstain_cooloff = Duration::ZERO,
            Fault::ForEver => config.abstain_cooloff = tick * 1_000_000,
            Fault::None | Fault::GivesUp => {}
        }
        let program = PgPoolOptions::new()
            .max_connections(4)
            .connect(program)
            .await?;
        Ok(Self {
            store: QueueStore::new(pool.clone()),
            pool,
            worker: new_worker(&program, &config)?,
            program,
            config,
            tick,
            run: 0,
        })
    }

    async fn enqueue(&self, job: &str) -> Result<bool> {
        let known: bool =
            sqlx::query_scalar("SELECT EXISTS (SELECT FROM drive_job WHERE name = $1)")
                .bind(job)
                .fetch_one(&self.pool)
                .await?;
        if known {
            return Ok(false);
        }
        let place = JOBS.iter().position(|(name, _)| *name == job);
        let place = place.with_context(|| format!("no job {job}"))?;
        let hash = format!("{:08x}{:032x}", self.run, place);
        sqlx::query(
            "INSERT INTO torrents (info_hash, name, size, private, files_status, created_at, \
             updated_at) VALUES (decode($1, 'hex'), 'Synthetic Story.m4b', 60000000, false, \
             'single', now(), now())",
        )
        .bind(&hash)
        .execute(&self.pool)
        .await?;
        let off = |flag: &str| (flag.to_owned(), Value::Bool(false));
        let params = ProcessTorrentParams {
            classifier_workflow: "default".to_owned(),
            classifier_flags: Some(BTreeMap::from(
                ["apis_enabled", "local_search_enabled", "tmdb_enabled"].map(off),
            )),
            info_hashes: vec![ProtocolId::from_hex(&hash)?].into(),
            ..ProcessTorrentParams::default()
        };
        // The worst order: whoever is refused comes first.
        let options = QueueJobOptions::default().with_priority(i32::from(!JOBS[place].1));
        let new = process_torrent_job(&params, options)?;
        let ActiveJobInsertReceipt::Inserted { id } =
            self.store.insert_job_idempotent(&new).await?
        else {
            bail!("{job} is there already");
        };
        sqlx::query("INSERT INTO drive_job SELECT id, $2, q::text FROM queue_jobs q WHERE id = $1")
            .bind(&id)
            .bind(job)
            .execute(&self.pool)
            .await?;
        Ok(true)
    }

    async fn repair(&self) -> Result<bool> {
        let repaired = sqlx::query("DELETE FROM drive_refused")
            .execute(&self.pool)
            .await?;
        Ok(repaired.rows_affected() > 0)
    }

    async fn polls(&self) -> Result<()> {
        self.forget_tries().await?;
        tokio::time::pause();
        tokio::time::advance(self.tick).await;
        tokio::time::resume();
        let ended = tokio::time::timeout(TIMEOUT, self.worker.run_once())
            .await
            .context("the poll did not end")?;
        match ended {
            Ok(AdmittedConsumeOutcome::Abstained { reason, .. }) => {
                bail!("the worker left a job to others: {reason}")
            }
            Err(error) if self.tried().await?.is_empty() => {
                bail!("the poll failed before a settle: {error}")
            }
            // The state says what became of the job.
            _ => Ok(()),
        }
    }

    async fn forget_tries(&self) -> Result<()> {
        for (job, _) in JOBS {
            sqlx::query("SELECT setval($1::regclass, 1, false)")
                .bind(format!("drive_tried_{job}"))
                .execute(&self.pool)
                .await?;
        }
        Ok(())
    }

    /// The jobs that the last poll tried to settle.
    async fn tried(&self) -> Result<BTreeSet<String>> {
        // `last_value` is NULL for a sequence that nobody has asked.
        let tries: Vec<(String, i64)> = sqlx::query_as(
            "SELECT substr(sequencename, length('drive_tried_') + 1), last_value \
             FROM pg_sequences \
             WHERE starts_with(sequencename, 'drive_tried_') AND last_value IS NOT NULL",
        )
        .fetch_all(&self.pool)
        .await?;
        let twice = tries.iter().find(|(_, times)| *times > 1);
        ensure!(twice.is_none(), "one poll settled a job twice: {twice:?}");
        Ok(tries.into_iter().map(|(job, _)| job).collect())
    }
}

impl Drive for Refused {
    async fn reset(&mut self) -> Result<()> {
        sqlx::raw_sql(
            "TRUNCATE queue_jobs, queue_job_starts, torrents, drive_job, drive_refused CASCADE",
        )
        .execute(&self.pool)
        .await?;
        for (job, _) in JOBS.iter().filter(|(_, refused)| *refused) {
            sqlx::query("INSERT INTO drive_refused VALUES ($1)")
                .bind(job)
                .execute(&self.pool)
                .await?;
        }
        self.forget_tries().await?;
        // One that leaves nobody alone yet.
        self.worker = new_worker(&self.program, &self.config)?;
        self.run += 1;
        Ok(())
    }

    async fn step(&mut self, action: &str, args: &Value) -> Result<&'static str> {
        let took = match action {
            "enqueue" => self.enqueue(args[0].as_str().context("a job")?).await?,
            "repair" => self.repair().await?,
            "polls" => {
                self.polls().await?;
                true
            }
            _ => return Ok("unsupported"),
        };
        Ok(if took { "took" } else { "refused" })
    }

    async fn state(&mut self) -> Result<Value> {
        let refused: Vec<String> = sqlx::query_scalar("SELECT name FROM drive_refused")
            .fetch_all(&self.pool)
            .await?;
        // A job waits only if its whole row is as it was.
        let jobs: Vec<(Option<String>, bool, bool)> = sqlx::query_as(
            "SELECT name, coalesce(q::text = was, false), status = 'processed' \
             FROM queue_jobs q LEFT JOIN drive_job USING (id)",
        )
        .fetch_all(&self.pool)
        .await?;
        let (mut waiting, mut settled) = (BTreeSet::new(), BTreeSet::new());
        for (job, waits, done) in jobs {
            let job = job.context("the worker has added a job")?;
            if waits {
                waiting.insert(job);
            } else if done {
                settled.insert(job);
            }
        }
        Ok(json!({
            "refused": refused,
            "waiting": waiting,
            "settled": settled,
            "tried": self.tried().await?,
        }))
    }
}
