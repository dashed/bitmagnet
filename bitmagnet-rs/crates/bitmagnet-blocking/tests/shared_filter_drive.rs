//! Takes the steps `spock test` picks from `docs/dev/rust-rewrite/spec/shared_filter.spock`,
//! on PostgreSQL. `docs/dev/rust-rewrite/spec/drive-shared-filter.sh` starts it.
//!
//! What is real: each process of the model is one, which is killed with `SIGKILL`. It calls
//! [`delete_and_block`], or `Block` of Go's manager. A trigger in the test database stops each
//! transaction in its `COMMIT`, until the driver lets go of a lock.
//!
//! Every reply is read back from the database: which torrents there are, who has locked them, what
//! is blocked, and what each process waits for. A process says itself what it still has to block. The
//! driver keeps what it asked for, and counts.

#[allow(dead_code)] // Its other users need the roles in it too.
#[path = "../../bitmagnet-processor/tests/drive/mod.rs"]
mod drive;

use std::collections::{BTreeMap, BTreeSet};
use std::process::Stdio;
use std::time::{Duration, Instant};

use anyhow::{anyhow, bail, ensure, Context as _, Result};
use bitmagnet_blocking::{blocked, delete_and_block, Doomed};
use bitmagnet_bloom::{RandomDecrementStartSource, StableBloomFilter, StableBloomGeometry};
use bitmagnet_db::Reader;
use bitmagnet_model::InfoHash;
use drive::{Database, Drive};
use serde_json::{json, Value};
use sqlx::postgres::types::Oid;
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use sqlx::{ConnectOptions as _, PgConnection, PgPool};
use tokio::io::{AsyncBufReadExt as _, AsyncWriteExt as _, BufReader, Lines};
use tokio::process::{Child, ChildStdin, ChildStdout, Command};

/// Names a migrated database. The driver works in a copy of it.
const TEMPLATE_URL: &str = "BITMAGNET_PROCESSOR_TEST_DATABASE_URL";
/// Who the driver starts besides `rust`: `go` or `rust2`, and then perhaps a [`Mistake`].
const SETTINGS: &str = "SPOCK_DRIVE_FILTER";
/// The test program of `internal/blocking`.
const GO: &str = "SPOCK_DRIVE_GO";
/// Tells a process which database to use, and that it isn't the driver.
const PROCESS_URL: &str = "SHARED_FILTER_URL";
const PROCESS_MISTAKE: &str = "SHARED_FILTER_MISTAKE";

const TORRENTS: u8 = 3;
const TIMEOUT: Duration = Duration::from_secs(60);

/// What the database says if it does not let a torrent go.
const REFUSAL: &str = "refused by the driver";

/// Each transaction that deletes, if only torrents that aren't there, waits in its `COMMIT` for a
/// lock named after its process. The driver holds those.
const STOPS_IN_COMMIT: &str = "
    CREATE TABLE refused (info_hash bytea);
    CREATE FUNCTION refuse() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
        IF EXISTS (SELECT FROM refused WHERE info_hash = OLD.info_hash) THEN
            RAISE 'refused by the driver';
        END IF;
        RETURN OLD;
    END $$;
    CREATE TRIGGER refuse BEFORE DELETE ON torrents FOR EACH ROW EXECUTE FUNCTION refuse();
    CREATE TABLE attempts (process text);
    CREATE FUNCTION note_attempt() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
        INSERT INTO attempts VALUES (current_setting('application_name'));
        RETURN NULL;
    END $$;
    CREATE TRIGGER note_attempt AFTER DELETE ON torrents
        FOR EACH STATEMENT EXECUTE FUNCTION note_attempt();
    CREATE FUNCTION wait_in_commit() RETURNS trigger LANGUAGE plpgsql SET lock_timeout = 0 AS $$ BEGIN
        PERFORM pg_advisory_xact_lock(34, hashtext(NEW.process));
        RETURN NULL;
    END $$;
    CREATE CONSTRAINT TRIGGER wait_in_commit AFTER INSERT ON attempts
        DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION wait_in_commit()";

#[tokio::main]
async fn main() -> Result<()> {
    if let Ok(url) = std::env::var(PROCESS_URL) {
        return process(&url).await;
    }
    // `cargo test` runs this too. Only spock talks to it.
    let Ok(settings) = std::env::var(SETTINGS) else {
        println!("{SETTINGS} not set: run by spock test");
        return Ok(());
    };
    let (other, mistake) = settings.split_once(' ').unwrap_or((&settings, ""));
    // The classified Go writer takes the immediate role called rust in
    // shared_filter. Its peer is the ordinary Go manager, unchanged.
    let other = if settings == "classified" {
        "go"
    } else {
        other
    };
    ensure!(["go", "rust2"].contains(&other), "unknown process {other}");
    let database = Database::copy(TEMPLATE_URL, "bitmagnet_shared_filter").await?;
    let drive = SharedFilter::new(&database.url, ["rust", other], mistake).await;
    let answered = match drive {
        Ok(mut drive) => drive::answer(&mut drive).await,
        Err(error) => Err(error),
    };
    database.drop().await?;
    answered
}

struct SharedFilter {
    /// Holds every process in its `COMMIT`, and reads the state.
    admin: PgConnection,
    /// Asks the filter.
    asks: PgPool,
    /// Someone else who writes torrents.
    writer: PgConnection,
    written: Option<u8>,
    refused: Option<u8>,
    processes: BTreeMap<&'static str, Process>,
    faults: u32,
    returned: u32,
}

impl SharedFilter {
    async fn new(url: &str, names: [&str; 2], mistake: &str) -> Result<Self> {
        let options: PgConnectOptions = url.parse()?;
        let options = options.application_name("driver");
        let mut admin = options.connect().await?;
        sqlx::raw_sql("TRUNCATE torrents CASCADE")
            .execute(&mut admin)
            .await?;
        sqlx::raw_sql(STOPS_IN_COMMIT).execute(&mut admin).await?;
        let mut processes = BTreeMap::new();
        for name in ["go", "rust", "rust2"] {
            if names.contains(&name) {
                hold(&mut admin, name).await?;
                processes.insert(name, Process::start(name, url, mistake)?);
            }
        }
        Ok(Self {
            admin,
            asks: PgPoolOptions::new()
                .max_connections(1)
                .connect_lazy_with(options.clone()),
            writer: options.connect().await?,
            written: None,
            refused: None,
            processes,
            faults: 0,
            returned: 0,
        })
    }

    fn process(&mut self, name: &Value) -> Result<(&'static str, &mut Process)> {
        let name = name.as_str().context("a process")?;
        let (name, process) = self
            .processes
            .iter_mut()
            .find(|(known, _)| **known == name)
            .with_context(|| format!("unknown process {name}"))?;
        Ok((*name, process))
    }

    async fn cut_off(&mut self, name: &'static str) -> Result<()> {
        let process = self.processes.get_mut(name).context("a process")?;
        process.child.kill().await?;
        // A server that waits for a lock, or that commits, doesn't look whether its client is there.
        // An idle one does, and may be gone before it is told to go.
        let deadline = Instant::now() + TIMEOUT;
        while sqlx::query_scalar::<_, bool>(
            "SELECT pg_terminate_backend(pid, 1000) FROM pg_stat_activity \
             WHERE datname = current_database() AND application_name = $1",
        )
        .bind(name)
        .fetch_optional(&mut self.admin)
        .await?
        .is_some()
        {
            ensure!(Instant::now() < deadline, "a connection of {name} stays");
        }
        *process = Process::start(name, &process.url, &process.mistake)?;
        Ok(())
    }

    async fn insert(&mut self, torrent: u8) -> Result<()> {
        sqlx::query(
            "INSERT INTO torrents (info_hash, name, size, private, created_at, updated_at, \
             files_status) VALUES ($1, 'a torrent', 1, false, now(), now(), 'single')",
        )
        .bind(hash(torrent).as_slice())
        .execute(&mut self.admin)
        .await?;
        Ok(())
    }

    /// Which transactions have written the pages of the filter.
    async fn writers(&mut self) -> Result<Vec<String>> {
        let writers = "SELECT DISTINCT xmin::text FROM pg_largeobject ORDER BY 1";
        Ok(sqlx::query_scalar(writers)
            .fetch_all(&mut self.admin)
            .await?)
    }

    /// Waits until each process is done or waits for a lock, and says for which one.
    async fn settled(&mut self) -> Result<BTreeMap<&'static str, String>> {
        let deadline = Instant::now() + TIMEOUT;
        loop {
            for process in self.processes.values_mut() {
                process.hear(Duration::ZERO).await?;
            }
            // Whoever gets a lock has it as soon as the other lets go. So who doesn't have it here
            // does wait. But PostgreSQL tells a client of an error before it lets go of the locks of
            // that transaction. So who has answered is only done when it has none left.
            // Autovacuum shortens the table of the large objects now and then, and holds it for a
            // moment. Whoever waits for a whole table goes on by itself, so that is no step.
            let locks: Vec<(String, Option<String>)> = sqlx::query_as(
                "SELECT a.application_name, CASE WHEN l.granted THEN NULL \
                 WHEN l.locktype IN ('transactionid', 'tuple') THEN 'ForATorrent' \
                 WHEN l.locktype <> 'advisory' THEN 'ForAMoment' \
                 WHEN l.objsubid = 2 THEN 'ToCommit' ELSE 'ForTheFilter' END \
                 FROM pg_locks l JOIN pg_stat_activity a USING (pid) \
                 WHERE a.datname = current_database()",
            )
            .fetch_all(&mut self.admin)
            .await?;
            let has_locks: BTreeSet<&str> = locks.iter().map(|(name, _)| name.as_str()).collect();
            let waits: BTreeMap<&str, &String> = locks
                .iter()
                .filter_map(|(name, wait)| Some((name.as_str(), wait.as_ref()?)))
                .collect();
            let mut at = BTreeMap::new();
            for (name, process) in &self.processes {
                match (process.asked.is_some(), waits.get(name)) {
                    (false, _) if !has_locks.contains(name) => at.insert(*name, "Idle".to_owned()),
                    (true, Some(wait)) if *wait != "ForAMoment" => {
                        at.insert(*name, (*wait).clone())
                    }
                    _ => None,
                };
            }
            if at.len() == self.processes.len() {
                return Ok(at);
            }
            ensure!(Instant::now() < deadline, "still busy: {locks:?}");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }
}

impl Drive for SharedFilter {
    async fn reset(&mut self) -> Result<()> {
        sqlx::raw_sql("ROLLBACK").execute(&mut self.writer).await?;
        let names: Vec<&str> = self.processes.keys().copied().collect();
        // Also one that is idle. It may remember something, as Go's manager does.
        for name in names {
            self.cut_off(name).await?;
        }
        for sql in [
            "SELECT lo_unlink(oid) FROM bloom_filters WHERE oid IS NOT NULL",
            "DELETE FROM bloom_filters",
            "DELETE FROM refused",
            "DELETE FROM torrents",
            "DELETE FROM attempts",
        ] {
            sqlx::raw_sql(sql).execute(&mut self.admin).await?;
        }
        for torrent in 0..TORRENTS {
            self.insert(torrent).await?;
        }
        (self.written, self.refused) = (None, None);
        (self.faults, self.returned) = (0, 0);
        Ok(())
    }

    async fn step(&mut self, action: &str, args: &Value) -> Result<&'static str> {
        match action {
            "begin" => {
                let torrents: BTreeSet<u8> = serde_json::from_value(args[1].clone())?;
                let (name, process) = self.process(&args[0])?;
                process.ask(torrents).await?;
                self.settled().await?;
                if self.processes[name].refused {
                    return Ok("refused");
                }
            }
            "can_wait" => {
                let torrent = serde_json::from_value(args[1].clone())?;
                let (_, process) = self.process(&args[0])?;
                process.can_wait(torrent).await?;
                self.settled().await?;
            }
            "interval_ends" => {
                let (name, process) = self.process(&args[0])?;
                let owes_nothing = process.owed.is_empty();
                let before = self.writers().await?;
                self.processes
                    .get_mut(name)
                    .context("a process")?
                    .ask(BTreeSet::new())
                    .await?;
                self.settled().await?;
                if owes_nothing {
                    ensure!(
                        before == self.writers().await?,
                        "{name} owes nothing, and has written"
                    );
                }
            }
            "commit" => {
                let (name, _) = self.process(&args[0])?;
                sqlx::query("SELECT pg_advisory_unlock(34, hashtext($1))")
                    .bind(name)
                    .execute(&mut self.admin)
                    .await?;
                let process = self.processes.get_mut(name).context("a process")?;
                process.hear(TIMEOUT).await?;
                ensure!(process.asked.is_none(), "{name} doesn't commit");
                hold(&mut self.admin, name).await?;
            }
            "is_cut_off" => {
                let (name, _) = self.process(&args[0])?;
                self.cut_off(name).await?;
                self.faults += 1;
            }
            "write" => {
                let torrent = serde_json::from_value(args[0].clone())?;
                sqlx::raw_sql("BEGIN").execute(&mut self.writer).await?;
                sqlx::query("UPDATE torrents SET updated_at = now() WHERE info_hash = $1")
                    .bind(hash(torrent).as_slice())
                    .execute(&mut self.writer)
                    .await?;
                self.written = Some(torrent);
            }
            "write_ends" => {
                sqlx::raw_sql("COMMIT").execute(&mut self.writer).await?;
                self.written = None;
            }
            "refuse" => {
                let torrent = serde_json::from_value(args[0].clone())?;
                sqlx::query("INSERT INTO refused VALUES ($1)")
                    .bind(hash(torrent).as_slice())
                    .execute(&mut self.admin)
                    .await?;
                self.refused = Some(torrent);
                self.faults += 1;
            }
            "refuse_ends" => {
                sqlx::raw_sql("DELETE FROM refused")
                    .execute(&mut self.admin)
                    .await?;
                self.refused = None;
            }
            "returns" => {
                self.insert(serde_json::from_value(args[0].clone())?)
                    .await?;
                self.returned += 1;
            }
            // The test campaign reads the final state again, without an action.
            "read" => {}
            _ => return Ok("unsupported"),
        }
        Ok("took")
    }

    async fn state(&mut self) -> Result<Value> {
        let at = self.settled().await?;
        let all: Vec<InfoHash> = (0..TORRENTS).map(hash).collect();
        let soon = tokio::time::Instant::now() + Duration::from_secs(60);
        let filter = blocked(Reader::until(&self.asks, soon), &all).await?;
        // A row that is deleted, or written, names the transaction that did it. Such a transaction
        // holds a lock on its own number until it ends.
        let rows: Vec<(Vec<u8>, Option<String>)> = sqlx::query_as(
            "SELECT t.info_hash, a.application_name FROM torrents t \
             LEFT JOIN pg_locks l ON l.locktype = 'transactionid' AND l.granted \
             AND l.transactionid = t.xmax LEFT JOIN pg_stat_activity a USING (pid)",
        )
        .fetch_all(&mut self.admin)
        .await?;
        let mut there = BTreeSet::new();
        let mut holds: BTreeMap<&str, BTreeSet<u8>> = BTreeMap::new();
        for (info_hash, holder) in &rows {
            let torrent = info_hash[19];
            there.insert(torrent);
            if let Some(holder) = holder {
                holds.entry(holder).or_default().insert(torrent);
            }
        }
        let each = |value: &dyn Fn(&str, &Process) -> Value| -> Vec<Value> {
            self.processes
                .iter()
                .map(|(name, process)| json!([name, value(name, process)]))
                .collect()
        };
        Ok(json!({
            "there": there,
            "filter": filter.iter().map(|hash| hash.as_slice()[19]).collect::<Vec<_>>(),
            "at": at.iter().collect::<Vec<_>>(),
            "wants": each(&|_, process| json!(process.wants())),
            "holds": each(&|name, _| json!(holds.get(name).cloned().unwrap_or_default())),
            "written": self.written,
            "refused": self.refused,
            "failed": each(&|_, process| json!(process.failed)),
            "owed": each(&|_, process| json!(process.owed)),
            // The model has it for those that break a rule.
            "skips": [],
            "faults": self.faults,
            "returned": self.returned,
        }))
    }
}

async fn hold(admin: &mut PgConnection, name: &str) -> Result<()> {
    sqlx::query("SELECT pg_advisory_lock(34, hashtext($1))")
        .bind(name)
        .execute(admin)
        .await?;
    Ok(())
}

fn hash(torrent: u8) -> InfoHash {
    format!("{torrent:040x}").parse().expect("an info hash")
}

/// One that deletes and blocks. It reads the hashes of a request from a line, and answers with one.
struct Process {
    child: Child,
    requests: ChildStdin,
    replies: Lines<BufReader<ChildStdout>>,
    asked: Option<BTreeSet<u8>>,
    /// It answered that it does nothing.
    refused: bool,
    /// It answered that it could not delete these, and was not asked again.
    failed: BTreeSet<u8>,
    /// It said last that it still has to block these.
    owed: BTreeSet<u8>,
    url: String,
    mistake: String,
    classified: bool,
}

impl Process {
    /// `url` is of the database. The process connects under its own name.
    fn start(name: &str, url: &str, mistake: &str) -> Result<Self> {
        let classified = name == "rust" && std::env::var(SETTINGS).as_deref() == Ok("classified");
        let mut command = if name == "go" || classified {
            let mut go =
                Command::new(std::env::var_os(GO).with_context(|| format!("{GO} not set"))?);
            go.arg("-test.run=^TestSharedFilterProcess$").env(
                "SHARED_FILTER_CLASSIFIED",
                if classified { "1" } else { "0" },
            );
            go
        } else {
            Command::new(std::env::current_exe()?)
        };
        let mut own = reqwest::Url::parse(url)?;
        own.query_pairs_mut().append_pair("application_name", name);
        let mut child = command
            .env(PROCESS_URL, own.as_str())
            .env(PROCESS_MISTAKE, mistake)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .with_context(|| format!("start {name}"))?;
        Ok(Self {
            requests: child.stdin.take().context("its stdin")?,
            replies: BufReader::new(child.stdout.take().context("its stdout")?).lines(),
            child,
            asked: None,
            refused: false,
            failed: BTreeSet::new(),
            owed: BTreeSet::new(),
            url: url.to_owned(),
            mistake: mistake.to_owned(),
            classified,
        })
    }

    /// To delete and block these at once, or whatever it still has to if there are none.
    async fn ask(&mut self, torrents: BTreeSet<u8>) -> Result<()> {
        let hashes: Vec<String> = torrents.iter().map(|&t| hash(t).to_string()).collect();
        self.say(&hashes.join(" ")).await?;
        self.failed.retain(|torrent| !torrents.contains(torrent));
        self.asked = Some(&torrents | &self.owed);
        Ok(())
    }

    async fn can_wait(&mut self, torrent: u8) -> Result<()> {
        self.say(&format!("can-wait {}", hash(torrent))).await?;
        self.failed.remove(&torrent);
        self.asked = Some(BTreeSet::new());
        Ok(())
    }

    async fn say(&mut self, line: &str) -> Result<()> {
        self.requests
            .write_all(format!("{line}\n").as_bytes())
            .await?;
        Ok(self.requests.flush().await?)
    }

    /// What its transaction is to delete, going by the code. What it does delete is read from the
    /// database.
    fn wants(&self) -> BTreeSet<u8> {
        self.asked.clone().unwrap_or_default()
    }

    /// Takes its answer, if one comes in this time.
    async fn hear(&mut self, patience: Duration) -> Result<()> {
        let Some(asked) = &self.asked else {
            return Ok(());
        };
        let Ok(reply) = tokio::time::timeout(patience, self.replies.next_line()).await else {
            return Ok(());
        };
        let reply = reply?.context("a process has ended")?;
        // Ours has nothing left to do later, and says nothing about it.
        let (answer, owed) = reply.split_once('\t').unwrap_or((&reply, ""));
        let answer = if self.classified {
            answer
                .strip_prefix("classified ")
                .context("the classified Go writer did not answer")?
        } else {
            answer
        };
        match answer {
            "done" => {}
            "refused" => self.refused = true,
            error if error.contains(REFUSAL) => self.failed.extend(asked - &self.owed),
            error => bail!("{error}"),
        }
        self.asked = None;
        self.owed = (owed.split_whitespace())
            .map(|hash| Ok(hash.parse::<InfoHash>()?.as_slice()[19]))
            .collect::<Result<_>>()?;
        Ok(())
    }
}

/// The Rust process that [`Process`] starts. Go's is in `internal/blocking`.
async fn process(url: &str) -> Result<()> {
    let mistake = std::env::var(PROCESS_MISTAKE)?;
    // It gives up after 5 s if nobody says otherwise. A slow machine needs longer for some steps of
    // the driver, and to give up is no step of the model.
    let options: PgConnectOptions = url.parse()?;
    let options = options.options([("lock_timeout", "2min"), ("statement_timeout", "2min")]);
    let pool = PgPoolOptions::new()
        .max_connections(1)
        .connect_with(options)
        .await?;
    let mut requests = BufReader::new(tokio::io::stdin()).lines();
    let mut kept = Vec::new();
    while let Some(request) = requests.next_line().await? {
        let hashes = request
            .split_whitespace()
            .map(|hash| hash.parse().map_err(|error| anyhow!("{hash}: {error}")))
            .collect::<Result<Vec<InfoHash>>>()?;
        let done = match mistake.as_str() {
            // The second is a mistake of Go's.
            "" | "skips-after-a-failure" => delete_and_block(&pool, Doomed::AskedFor(&hashes))
                .await
                .map_err(anyhow::Error::from),
            "refuses-everything" => Err(anyhow!("refused")),
            "keeps-what-failed" => {
                kept.extend(hashes);
                let done = delete_and_block(&pool, Doomed::AskedFor(&kept)).await;
                if done.is_ok() {
                    kept.clear();
                }
                done.map_err(anyhow::Error::from)
            }
            mistake => broken(&pool, &hashes, mistake).await,
        };
        match done {
            Ok(()) => println!("done"),
            Err(error) => println!("{}", format!("{error:#}").replace('\n', " ")),
        }
    }
    Ok(())
}

/// What [`delete_and_block`] must not be.
async fn broken(pool: &PgPool, hashes: &[InfoHash], mistake: &str) -> Result<()> {
    // At an empty interval there is no filter update to put in the wrong order.
    if hashes.is_empty() {
        return Ok(delete_and_block(pool, Doomed::AskedFor(hashes)).await?);
    }
    let filter = "SELECT oid, lo_get(oid) FROM bloom_filters WHERE key = 'blocked_torrents'";
    let lock =
        "SELECT pg_advisory_xact_lock(hashtextextended('bloom_filters:blocked_torrents', 0))";
    let mut transaction = pool.begin().await?;
    if mistake == "takes-the-filter-first" {
        sqlx::raw_sql(lock).execute(&mut *transaction).await?;
    }
    for hash in hashes {
        sqlx::query("DELETE FROM torrents WHERE info_hash = $1")
            .bind(hash.as_slice())
            .execute(&mut *transaction)
            .await?;
    }
    let read: Option<(Oid, Vec<u8>)> = sqlx::query_as(filter)
        .fetch_optional(&mut *transaction)
        .await?;
    let Some((oid, bytes)) = read else {
        transaction.rollback().await?;
        return Ok(delete_and_block(pool, Doomed::AskedFor(hashes)).await?);
    };
    if mistake == "reads-before-the-wait" {
        sqlx::raw_sql(lock).execute(&mut *transaction).await?;
    }
    let geometry = StableBloomGeometry::new(100_000_000, 2, 5, 49)?;
    let mut filter = StableBloomFilter::from_bytes(&bytes, geometry)?;
    for hash in hashes {
        filter.add(hash.as_slice(), &mut RandomDecrementStartSource::new());
    }
    let mut bytes = Vec::new();
    filter.write_to(&mut bytes)?;
    sqlx::query("SELECT lo_put($1, 0, $2)")
        .bind(oid)
        .bind(bytes)
        .execute(&mut *transaction)
        .await?;
    transaction.commit().await?;
    Ok(())
}
