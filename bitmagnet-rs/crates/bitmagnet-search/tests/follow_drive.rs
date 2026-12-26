//! Takes the steps that `spock test` picks from
//! `docs/dev/rust-rewrite/spec/index_follow.spock` with the real follower of a search
//! index. `docs/dev/rust-rewrite/spec/drive-index-follower.sh` starts it.
//!
//! What is real: the follower, in a process of its own, which is killed with
//! `SIGKILL`; PostgreSQL, whose triggers record the deletions and how far they were
//! pruned; the statement with which `merge-base` prunes; and the Tantivy index and the
//! watermark file, on disk. The errors are real too: a table is missing, or a directory
//! cannot be written. Only a lost answer is made up, and a commit whose last step or
//! whose sync fails.
//! What stands in: the driver sets the clock and the time of each change. The follower
//! stops where it asks its index to refresh a batch, and goes on when spock says so. The
//! index lies on a [`Disk`], which fails those two, and which can lose what was not synced
//! when the driver cuts the power.
//!
//! Every reply is read back: the rows from PostgreSQL, the watermark from its file, and
//! the documents with the server's own search over a second reader of the index files.
//! The driver counts only the changes and the failures that it caused.

#[path = "support/disk.rs"]
mod disk;

use std::collections::BTreeMap;
use std::io::{BufRead as _, BufReader, Write as _};
use std::os::unix::fs::PermissionsExt as _;
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::mpsc::{self, Receiver};
use std::time::Duration;

use anyhow::{bail, ensure, Context as _, Result};
use bitmagnet_db::{ChangeSource, DeletionsAfter};
use bitmagnet_model::InfoHash;
use bitmagnet_search::follow::{FollowConfig, FollowedIndex, Follower, Refreshed};
use bitmagnet_search::pathsearch::watermark::{read_watermark, write_watermark};
use bitmagnet_search::pathsearch::{self, PathSearchServer};
use bitmagnet_search::proto::{Pagination, PathCandidatesRequest, SearchRequest};
use bitmagnet_search::{index, query, Fields, SearchServer};
use disk::{Commits, Disk};
use serde_json::{json, Value};
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use sqlx::{ConnectOptions as _, PgPool, Row as _};
use tantivy::{Index, IndexReader, ReloadPolicy};

/// Names a migrated database. The driver works in a copy of it.
const TEMPLATE_URL: &str = "BITMAGNET_SEARCH_TEST_DATABASE_URL";

/// The model's time zero, in epoch seconds.
const BEGIN: i64 = 1_700_000_000;
/// Every torrent's name has this word, so one query lists the whole index.
const EVERY_NAME: &str = "probe";
const TIMEOUT: Duration = Duration::from_secs(60);

fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    // `cargo test` runs this too. Only spock and the driver itself pass such arguments.
    let Some(role) = args
        .first()
        .filter(|role| ["drive", "follow"].contains(&&***role))
    else {
        println!("run by spock test, see docs/dev/rust-rewrite/spec/drive-index-follower.sh");
        return Ok(());
    };
    let setup = Setup::parse(&args[1..])?;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    runtime.block_on(async {
        match (role.as_str(), setup.index) {
            ("drive", _) => drive(setup).await,
            (_, Kind::Main) => follow::<SearchServer>(&setup).await,
            (_, Kind::Path) => follow::<PathSearchServer>(&setup).await,
        }
    })
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Kind {
    Main,
    Path,
}

/// What a test block passes in `args`: the model's constants, the index, and a bug.
#[derive(Debug, Clone)]
struct Setup {
    index: Kind,
    bug: String,
    torrents: i64,
    last: i64,
    lag: i64,
    page: i64,
    batch: usize,
    changes: i64,
    failures: i64,
    late: i64,
    /// Deletions are pruned once they are this old, if it is given.
    margin: Option<i64>,
    /// The driver's copy of the database, and where the follower keeps its files. Only the
    /// driver sets them.
    database: String,
    dir: PathBuf,
}

impl Setup {
    fn parse(args: &[String]) -> Result<Self> {
        let mut given = BTreeMap::new();
        for arg in args {
            let (name, value) = arg.split_once('=').context("arguments are name=value")?;
            given.insert(name, value);
        }
        let mut take = |name: &str| given.remove(name).with_context(|| format!("no {name}="));
        let setup = Self {
            index: match take("index")? {
                "main" => Kind::Main,
                "path" => Kind::Path,
                other => bail!("no index {other}"),
            },
            torrents: take("torrents")?.parse()?,
            last: take("last")?.parse()?,
            lag: take("lag")?.parse()?,
            page: take("page")?.parse()?,
            batch: take("batch")?.parse()?,
            changes: take("changes")?.parse()?,
            failures: take("failures")?.parse()?,
            late: take("late")?.parse()?,
            margin: take("margin").ok().map(str::parse).transpose()?,
            bug: take("bug").unwrap_or("none").to_owned(),
            database: take("database").unwrap_or_default().to_owned(),
            dir: take("dir").unwrap_or_default().into(),
        };
        ensure!(given.is_empty(), "unknown arguments {given:?}");
        Ok(setup)
    }

    fn to_args(&self) -> Vec<String> {
        let index = if self.index == Kind::Main {
            "main"
        } else {
            "path"
        };
        vec![
            format!("index={index}"),
            format!("torrents={}", self.torrents),
            format!("last={}", self.last),
            format!("lag={}", self.lag),
            format!("page={}", self.page),
            format!("batch={}", self.batch),
            format!("changes={}", self.changes),
            format!("failures={}", self.failures),
            format!("late={}", self.late),
            format!("bug={}", self.bug),
            format!("database={}", self.database),
            format!("dir={}", self.dir.display()),
        ]
    }

    fn carve_lag_secs(&self) -> i64 {
        self.lag - i64::from(self.bug == "short-lag")
    }

    /// How the commits go.
    fn commits(&self) -> Commits {
        if self.bug == "skips-the-sync" {
            Commits::SkipTheSync
        } else {
            Commits::Work
        }
    }

    fn index_dir(&self) -> PathBuf {
        self.dir.join("index")
    }

    fn watermark_file(&self) -> PathBuf {
        self.dir.join("watermark")
    }
}

fn template() -> Result<PgConnectOptions> {
    let url = std::env::var(TEMPLATE_URL).with_context(|| format!("{TEMPLATE_URL} not set"))?;
    Ok(url.parse()?)
}

/// To the driver's copy of the database.
async fn connect(setup: &Setup) -> Result<PgPool> {
    ensure!(!setup.database.is_empty(), "no database=");
    // The follower says `public.` where it looks for prunes, so it never sees the first one.
    let copy = template()?
        .database(&setup.database)
        .options([("search_path", "hidden,public")]);
    let pool = PgPoolOptions::new().max_connections(2);
    Ok(pool.connect_with(copy).await?)
}

// --- The follower's process. The driver writes a line, and gets one back.

/// Runs the real follower: `tick <now>` starts a tick, and the answer says which torrents
/// it asks for, or that the tick has ended.
async fn follow<I: Opens>(setup: &Setup) -> Result<()> {
    let pool = connect(setup).await?;
    let config = FollowConfig {
        interval_secs: 1,
        carve_lag_secs: setup.carve_lag_secs(),
        batch_size: setup.batch,
        key_page_size: setup.page,
        watermark_file: setup.watermark_file(),
        ..FollowConfig::default()
    };
    let disk = Disk::open(&setup.dir)?;
    disk.set_commits(setup.commits());
    let index = I::open_on(disk.clone())?;
    // The sources are a constant of the index, so the follower without one is another type.
    if setup.bug == "ignores-contents" {
        let gated = Gated::<I, false> {
            index,
            disk,
            setup: setup.clone(),
        };
        return tick_on_request(Follower::new(pool.clone(), gated, config)?, &pool, setup).await;
    }
    let gated = Gated::<I, true> {
        index,
        disk,
        setup: setup.clone(),
    };
    tick_on_request(Follower::new(pool.clone(), gated, config)?, &pool, setup).await
}

async fn tick_on_request<I: FollowedIndex>(
    mut follower: Follower<I>,
    pool: &PgPool,
    setup: &Setup,
) -> Result<()> {
    answer(&json!("ready"))?;
    loop {
        let request = next_line()?;
        let now: i64 = request
            .strip_prefix("tick ")
            .with_context(|| format!("not a tick: {request}"))?
            .parse()?;
        let file = setup.watermark_file();
        let upto = now - setup.lag;
        // Only forward. A watermark set back is another bug, and would be caught in its place.
        if setup.bug == "saves-first" && read_watermark(&file)?.is_some_and(|at| at < upto) {
            write_watermark(&file, upto)?;
        }
        if setup.bug != "refuses-a-large-window" || !is_too_large(pool, setup, now).await? {
            follower.step(now).await;
        }
        let stuck = matches!(follower.deletions(), Some(DeletionsAfter::Pruned { .. }));
        answer(&json!({ "ended": { "stuck": stuck } }))?;
    }
}

/// The old rule: with more deletions than the read limit, the tick failed.
async fn is_too_large(pool: &PgPool, setup: &Setup, now: i64) -> Result<bool> {
    let deletions: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM deleted_torrents \
         WHERE deleted_at > to_timestamp($1) AND deleted_at <= to_timestamp($2)",
    )
    .bind(read_watermark(&setup.watermark_file())?)
    .bind(now - setup.lag)
    .fetch_one(pool)
    .await?;
    Ok(deletions > setup.page)
}

fn answer(line: &Value) -> Result<()> {
    let mut stdout = std::io::stdout().lock();
    writeln!(stdout, "{line}")?;
    Ok(stdout.flush()?)
}

fn next_line() -> Result<String> {
    let mut line = String::new();
    if std::io::stdin().lock().read_line(&mut line)? == 0 {
        std::process::exit(0);
    }
    Ok(line.trim().to_owned())
}

trait Opens: FollowedIndex {
    fn open_on(disk: Disk) -> Result<Self>
    where
        Self: Sized;
}

impl Opens for SearchServer {
    fn open_on(disk: Disk) -> Result<Self> {
        disk::main_index(disk)
    }
}

impl Opens for PathSearchServer {
    fn open_on(disk: Disk) -> Result<Self> {
        disk::path_index(disk)
    }
}

/// The real index, which waits for the driver before it refreshes a batch.
struct Gated<I, const ALL_SOURCES: bool> {
    index: I,
    disk: Disk,
    setup: Setup,
}

impl<I: FollowedIndex, const ALL_SOURCES: bool> FollowedIndex for Gated<I, ALL_SOURCES> {
    const SOURCES: &'static [ChangeSource] = if ALL_SOURCES {
        I::SOURCES
    } else {
        &[ChangeSource::Deleted, ChangeSource::Torrents]
    };

    async fn refresh(&self, pool: &PgPool, info_hashes: &[InfoHash]) -> Result<Refreshed> {
        let asked: Vec<u8> = info_hashes.iter().map(|hash| hash.as_slice()[0]).collect();
        answer(&json!({ "asked": asked }))?;
        let request = next_line()?;
        let mut info_hashes = info_hashes.to_vec();
        if self.setup.bug == "keeps-dead-documents" {
            let found = bitmagnet_db::read_torrents_with_files(pool, &info_hashes).await?;
            info_hashes = found.iter().map(|torrent| torrent.info_hash).collect();
        }
        match request.as_str() {
            "fail the rename" => self.disk.set_commits(Commits::FailAtTheRename),
            "fail the sync" => self.disk.set_commits(Commits::FailAtTheSync),
            _ => {}
        }
        let done = self.index.refresh(pool, &info_hashes).await;
        self.disk.set_commits(self.setup.commits());
        let done = done?;
        match request.as_str() {
            // If the index does not report a failure, the follower must be seen to go on.
            "go" | "fail the rename" | "fail the sync" => Ok(done),
            "lose the answer" => bail!("the answer is lost"),
            "wait for the kill" => {
                answer(&json!("committed"))?;
                next_line()?;
                bail!("not killed")
            }
            other => bail!("unknown request {other}"),
        }
    }

    fn set_watermark_epoch(&self, epoch: i64) {
        self.index.set_watermark_epoch(epoch);
    }
}

// --- The driver

/// Drives in a copy of the migrated database, so that several drivers can run at once.
async fn drive(mut setup: Setup) -> Result<()> {
    let template = template()?;
    let from = template.get_database().context("no database is named")?;
    setup.database = format!("bitmagnet_follow_drive_{}", std::process::id());
    let copy = &setup.database;
    let drop = format!(r#"DROP DATABASE IF EXISTS "{copy}" WITH (FORCE)"#);
    let create = format!(r#"CREATE DATABASE "{copy}" TEMPLATE "{from}""#);
    // One statement each: neither runs in a transaction.
    run_on_server(&template, &drop).await?;
    run_on_server(&template, &create).await?;
    let answered = answer_all(&setup).await;
    let dropped = run_on_server(&template, &drop).await;
    answered.and(dropped)
}

async fn run_on_server(template: &PgConnectOptions, statement: &str) -> Result<()> {
    let mut server = template.clone().database("postgres").connect().await?;
    sqlx::raw_sql(sqlx::AssertSqlSafe(statement.to_owned()))
        .execute(&mut server)
        .await
        .with_context(|| statement.to_owned())?;
    Ok(())
}

async fn answer_all(setup: &Setup) -> Result<()> {
    let pool = connect(setup).await?;
    plant(setup, &pool).await?;
    let mut drive: Option<Drive> = None;
    for line in std::io::stdin().lock().lines() {
        let request: Value = serde_json::from_str(&line?)?;
        let took = match request["op"].as_str() {
            Some("quit") => break,
            Some("reset") => {
                drop(drive.take());
                match Drive::start(setup, &pool).await {
                    Ok(started) => {
                        drive = Some(started);
                        Ok(Some(true))
                    }
                    Err(error) => Err(error),
                }
            }
            Some("step") => {
                let drive = drive.as_mut().context("a step before a reset")?;
                drive.step(&request).await
            }
            _ => bail!("unknown request {request}"),
        };
        let reply = match (took, &drive) {
            (Ok(took), Some(drive)) => drive.state().await.map(|state| {
                let outcome = match took {
                    Some(true) => "took",
                    Some(false) => "refused",
                    None => "unsupported",
                };
                json!({ "outcome": outcome, "state": state })
            }),
            (Err(error), _) => Err(error),
            (Ok(_), None) => bail!("no run"),
        };
        answer(&reply.unwrap_or_else(|error| json!({ "error": format!("{error:#}") })))?;
    }
    Ok(())
}

/// The bugs that are in PostgreSQL. The triggers go on, with a table that the follower does
/// not look at, and the driver does ([`connect`]).
async fn plant(setup: &Setup, pool: &PgPool) -> Result<()> {
    let instead = match setup.bug.as_str() {
        // As before migration 44. The follower goes on, and only its log says anything.
        "cannot-tell" => "",
        "trusts-the-oldest" => {
            "CREATE VIEW public.deleted_torrents_pruned AS \
             SELECT min(deleted_at) AS up_to FROM public.deleted_torrents"
        }
        _ => return Ok(()),
    };
    let hide = "CREATE SCHEMA hidden; \
         ALTER TABLE public.deleted_torrents_pruned SET SCHEMA hidden; \
         DO $$ BEGIN EXECUTE replace( \
             pg_get_functiondef('public.record_pruned_deletions'::regproc), \
             'public.deleted_torrents_pruned', 'hidden.deleted_torrents_pruned'); END $$";
    sqlx::raw_sql(hide).execute(pool).await?;
    sqlx::raw_sql(instead).execute(pool).await?;
    Ok(())
}

/// The follower's process and what it writes.
struct Process {
    child: Child,
    stdin: ChildStdin,
    lines: Receiver<String>,
}

impl Process {
    fn start(setup: &Setup) -> Result<Self> {
        let mut child = Command::new(std::env::current_exe()?)
            .arg("follow")
            .args(setup.to_args())
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()?;
        let stdout = child.stdout.take().context("stdout")?;
        let (sender, lines) = mpsc::channel();
        std::thread::spawn(move || {
            for line in BufReader::new(stdout).lines().map_while(Result::ok) {
                if sender.send(line).is_err() {
                    break;
                }
            }
        });
        let stdin = child.stdin.take().context("stdin")?;
        let process = Self {
            child,
            stdin,
            lines,
        };
        ensure!(process.next()? == json!("ready"), "the follower started");
        Ok(process)
    }

    fn ask(&mut self, line: &str) -> Result<Value> {
        writeln!(self.stdin, "{line}")?;
        self.next()
    }

    /// `SIGKILL`, so nothing is flushed or released by the follower itself.
    fn kill(&mut self) -> Result<()> {
        let _ = self.child.kill();
        self.child.wait()?;
        Ok(())
    }

    fn next(&self) -> Result<Value> {
        let line = self.lines.recv_timeout(TIMEOUT);
        Ok(serde_json::from_str(
            &line.context("the follower gave no answer")?,
        )?)
    }
}

impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.kill();
    }
}

struct Drive {
    setup: Setup,
    pool: PgPool,
    /// Fields are dropped in this order: the follower is dead before its files are deleted.
    process: Process,
    dir: tempfile::TempDir,
    /// The torrents that the follower has asked for. It waits while there are any.
    asked: Vec<i64>,
    /// It has said, at the end of a tick, that it needs a new index.
    stuck: bool,
    now: i64,
    changes: i64,
    failures: i64,
}

/// When a row was written, and by which change.
type Write = (i64, i64);

impl Drive {
    /// A new run: every torrent has its rows, and the real follower has indexed them.
    async fn start(setup: &Setup, pool: &PgPool) -> Result<Self> {
        sqlx::query(
            "TRUNCATE torrents, torrent_contents, deleted_torrents, deleted_torrents_pruned, \
             content CASCADE",
        )
        .execute(pool)
        .await?;
        let dir = tempfile::tempdir()?;
        let setup = Setup {
            dir: dir.path().to_owned(),
            ..setup.clone()
        };
        write_watermark(&setup.watermark_file(), BEGIN - 1)?;
        let mut drive = Self {
            process: Process::start(&setup)?,
            setup,
            pool: pool.clone(),
            dir,
            asked: Vec::new(),
            stuck: false,
            now: 0,
            changes: -1,
            failures: 0,
        };
        for torrent in 0..drive.setup.torrents {
            drive.write_torrent(torrent, 0).await?;
            drive.write_contents(torrent, 0).await?;
        }
        drive.changes = 0;
        let mut request = format!("tick {}", BEGIN + drive.setup.carve_lag_secs());
        loop {
            let reply = drive.process.ask(&request)?;
            drive.hear(&reply)?;
            if drive.asked.is_empty() {
                break;
            }
            request = "go".to_owned();
        }
        ensure!(drive.watermark()? == 0, "the first window is done");
        Ok(drive)
    }

    /// The change that is being made. The model gives them the numbers from 2.
    fn change(&self) -> i64 {
        self.changes + 2
    }

    /// Whether the step was taken, or refused, or is unknown.
    async fn step(&mut self, request: &Value) -> Result<Option<bool>> {
        let action = request["action"].as_str().unwrap_or_default();
        let args = &request["args"];
        let number = |at: usize| args[at].as_i64().with_context(|| format!("args {args}"));
        Ok(Some(match action.rsplit("::").next().unwrap_or_default() {
            "put" => self.put(number(0)?, number(1)?).await?,
            "classify" => self.classify(number(0)?, number(1)?).await?,
            "delete" => self.delete(&[number(0)?], number(1)?).await?,
            "delete_all" => {
                let all: Vec<i64> = self.torrents().await?.into_keys().collect();
                self.delete(&all, number(0)?).await?
            }
            "prune" => self.prune(number(0)?, true).await?,
            "prune_in_vain" => self.prune(number(0)?, false).await?,
            "pass_time" => {
                let has_time = self.now < self.setup.last;
                self.now += i64::from(has_time);
                has_time
            }
            "take_up" => self.take_up()?,
            "refresh" => self.refresh()?,
            "restart" => {
                let is_idle = self.asked.is_empty();
                if is_idle {
                    self.restart()?;
                }
                is_idle
            }
            "fail" => self.fail(args[0].as_str().context("a failure")?).await?,
            // The driver has one kind: all is lost that can be, except for the watermark.
            "cut_power" if *args != json!([false, self.watermark()?]) => return Ok(None),
            "cut_power" => self.cut_power()?,
            _ => return Ok(None),
        }))
    }

    // --- Changes. The model's rules on them are rules on the world, so the driver keeps them.

    async fn may_change(&self, torrent: i64, stamp: i64) -> Result<bool> {
        let newest: Option<i64> = sqlx::query_scalar(
            "SELECT max(at)::bigint FROM (\
             SELECT extract(epoch FROM updated_at) AS at FROM torrents WHERE info_hash = $1 \
             UNION ALL SELECT extract(epoch FROM updated_at) FROM torrent_contents \
             WHERE info_hash = $1 \
             UNION ALL SELECT extract(epoch FROM deleted_at) FROM deleted_torrents \
             WHERE info_hash = $1) AS times",
        )
        .bind(hash(torrent))
        .fetch_one(&self.pool)
        .await?;
        Ok(self.changes < self.setup.changes
            && self.now + self.setup.lag < self.setup.last
            && 0 < stamp
            && stamp <= self.now
            && self.now <= stamp + self.setup.late
            && newest.is_none_or(|newest| BEGIN + stamp >= newest))
    }

    async fn put(&mut self, torrent: i64, stamp: i64) -> Result<bool> {
        if !self.may_change(torrent, stamp).await? {
            return Ok(false);
        }
        self.write_torrent(torrent, stamp).await?;
        self.changes += 1;
        Ok(true)
    }

    async fn write_torrent(&self, torrent: i64, stamp: i64) -> Result<()> {
        sqlx::query(
            "INSERT INTO torrents (info_hash, name, size, private, created_at, updated_at) \
             VALUES ($1, $2, 1, false, to_timestamp($3), to_timestamp($3)) \
             ON CONFLICT (info_hash) DO UPDATE \
             SET name = excluded.name, updated_at = excluded.updated_at",
        )
        .bind(hash(torrent))
        .bind(format!("{EVERY_NAME} {}", name_of(self.change())))
        .bind(BEGIN + stamp)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn classify(&mut self, torrent: i64, stamp: i64) -> Result<bool> {
        if !self.may_change(torrent, stamp).await? || !self.torrents().await?.contains_key(&torrent)
        {
            return Ok(false);
        }
        self.write_contents(torrent, stamp).await?;
        self.changes += 1;
        Ok(true)
    }

    /// As the processor does: the torrent's earlier rows go.
    async fn write_contents(&self, torrent: i64, stamp: i64) -> Result<()> {
        let mut tx = self.pool.begin().await?;
        sqlx::query("DELETE FROM torrent_contents WHERE info_hash = $1")
            .bind(hash(torrent))
            .execute(&mut *tx)
            .await?;
        sqlx::query(
            "INSERT INTO torrent_contents \
             (info_hash, languages, release_group, created_at, updated_at) \
             VALUES ($1, '[]', $2, to_timestamp($3), to_timestamp($3))",
        )
        .bind(hash(torrent))
        .bind(name_of(self.change()))
        .bind(BEGIN + stamp)
        .execute(&mut *tx)
        .await?;
        Ok(tx.commit().await?)
    }

    /// One transaction. The trigger gives all its rows one time.
    async fn delete(&mut self, torrents: &[i64], stamp: i64) -> Result<bool> {
        let there = self.torrents().await?;
        if torrents.is_empty() {
            return Ok(false);
        }
        for torrent in torrents {
            if !there.contains_key(torrent) || !self.may_change(*torrent, stamp).await? {
                return Ok(false);
            }
        }
        let hashes: Vec<Vec<u8>> = torrents.iter().copied().map(hash).collect();
        let mut tx = self.pool.begin().await?;
        sqlx::query("DELETE FROM torrents WHERE info_hash = ANY($1)")
            .bind(&hashes)
            .execute(&mut *tx)
            .await?;
        sqlx::query(
            "UPDATE deleted_torrents SET deleted_at = to_timestamp($2) WHERE info_hash = ANY($1)",
        )
        .bind(&hashes)
        .bind(BEGIN + stamp)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        self.changes += 1;
        Ok(true)
    }

    /// The statement of `merge-base`, in a transaction that is committed or rolled back.
    async fn prune(&mut self, upto: i64, commits: bool) -> Result<bool> {
        let may = self
            .setup
            .margin
            .is_some_and(|margin| upto + margin <= self.now);
        let old: Option<i64> = sqlx::query_scalar(
            "SELECT max(extract(epoch FROM deleted_at))::bigint FROM deleted_torrents \
             WHERE deleted_at <= to_timestamp($1)",
        )
        .bind(BEGIN + upto)
        .fetch_one(&self.pool)
        .await?;
        let (true, Some(newest)) = (may, old) else {
            return Ok(false);
        };
        let mut tx = self.pool.begin().await?;
        bitmagnet_db::prune_deleted_torrents(&mut *tx, BEGIN + upto).await?;
        if commits {
            tx.commit().await?;
            return Ok(true);
        }
        tx.rollback().await?;
        if self.setup.bug == "marks-outside" {
            sqlx::query(
                "INSERT INTO deleted_torrents_pruned (up_to) VALUES (to_timestamp($1)) \
                 ON CONFLICT (one_row) DO UPDATE SET up_to = excluded.up_to",
            )
            .bind(newest)
            .execute(&self.pool)
            .await?;
        }
        Ok(true)
    }

    // --- The follower

    fn hear(&mut self, reply: &Value) -> Result<()> {
        if let Some(asked) = reply["asked"].as_array() {
            self.asked = asked.iter().filter_map(Value::as_i64).collect();
            self.stuck = false;
            return Ok(());
        }
        self.asked = Vec::new();
        self.stuck = reply["ended"]["stuck"]
            .as_bool()
            .with_context(|| format!("the follower answered {reply}"))?;
        Ok(())
    }

    /// Start a tick. One that asks for nothing, moves nothing and has nothing to say had
    /// nothing to do.
    fn take_up(&mut self) -> Result<bool> {
        if !self.asked.is_empty() {
            return Ok(false);
        }
        let before = self.watermark()?;
        let reply = self.process.ask(&format!("tick {}", BEGIN + self.now))?;
        self.hear(&reply)?;
        Ok(!self.asked.is_empty() || self.stuck || self.watermark()? != before)
    }

    fn refresh(&mut self) -> Result<bool> {
        if self.asked.is_empty() {
            return Ok(false);
        }
        let reply = self.process.ask("go")?;
        self.hear(&reply)?;
        Ok(true)
    }

    async fn fail(&mut self, how: &str) -> Result<bool> {
        if self.failures >= self.setup.failures || self.asked.is_empty() {
            return Ok(false);
        }
        match how {
            "ReadFails" => {
                rename(&self.pool, "torrents", "gone").await?;
                let reply = self.process.ask("go");
                rename(&self.pool, "gone", "torrents").await?;
                self.hear(&reply?)?;
            }
            "CommitFails" => {
                let index = self.setup.index_dir();
                std::fs::set_permissions(&index, std::fs::Permissions::from_mode(0o555))?;
                ensure!(
                    std::fs::write(index.join("probe"), "").is_err(),
                    "the driver must not run as root, which can write anywhere"
                );
                let reply = self.process.ask("go");
                std::fs::set_permissions(&index, std::fs::Permissions::from_mode(0o755))?;
                self.hear(&reply?)?;
            }
            "SaveFails" => {
                // The follower writes this file first, and then renames it.
                let blocker = self.setup.dir.join("watermark.tmp");
                std::fs::create_dir(&blocker)?;
                let reply = self.process.ask("go");
                std::fs::remove_dir(&blocker)?;
                self.hear(&reply?)?;
            }
            "RenameFails" => {
                let reply = self.process.ask("fail the rename")?;
                self.hear(&reply)?;
            }
            "SyncFails" => {
                let reply = self.process.ask("fail the sync")?;
                self.hear(&reply)?;
            }
            "AnswerLost" => {
                let reply = self.process.ask("lose the answer")?;
                self.hear(&reply)?;
            }
            "KilledAfterCommit" => {
                let reply = self.process.ask("wait for the kill")?;
                ensure!(reply == json!("committed"), "the follower answered {reply}");
                self.restart()?;
            }
            "Killed" => self.restart()?,
            _ => bail!("unknown failure {how}"),
        }
        self.failures += 1;
        Ok(true)
    }

    fn restart(&mut self) -> Result<()> {
        self.process.kill()?;
        self.start_process()
    }

    fn start_process(&mut self) -> Result<()> {
        // The index has one writer, so the old process must be gone before the new one starts.
        self.process = Process::start(&self.setup)?;
        self.asked = Vec::new();
        self.stuck = false;
        Ok(())
    }

    fn cut_power(&mut self) -> Result<bool> {
        // The model has no cut before the first window either.
        let has_begun = !self.asked.is_empty() || self.watermark()? > 0;
        if self.failures >= self.setup.failures || !has_begun {
            return Ok(false);
        }
        self.process.kill()?;
        self.failures += 1;
        // A new directory: this process has readers on the old one.
        let left = self.dir.path().join(format!("after-{}", self.failures));
        disk::after_a_power_cut(&self.setup.dir, &left)?;
        self.setup.dir = left;
        self.start_process()?;
        Ok(true)
    }

    // --- What there is, read back

    async fn state(&self) -> Result<Value> {
        let torrents = self.torrents().await?;
        let contents = self
            .writes(
                "SELECT info_hash, extract(epoch FROM updated_at)::bigint, release_group \
                 FROM torrent_contents",
            )
            .await?;
        let deleted: Vec<(Vec<u8>, i64)> = sqlx::query_as(
            "SELECT info_hash, extract(epoch FROM deleted_at)::bigint FROM deleted_torrents",
        )
        .fetch_all(&self.pool)
        .await?;
        let deleted: Vec<(u8, i64)> = deleted
            .into_iter()
            .map(|(hash, at)| (hash[0], at - BEGIN))
            .collect();
        let pruned: Option<i64> = sqlx::query_scalar(
            "SELECT (SELECT extract(epoch FROM up_to)::bigint FROM deleted_torrents_pruned)",
        )
        .fetch_one(&self.pool)
        .await?;
        let on_disk = disk::synced(&self.setup.dir).context("the index was never synced")?;
        let index = self.index(&self.setup.index_dir())?;
        let mut state = json!({
            "now": self.now,
            "torrents": pairs(&torrents),
            "contents": pairs(&contents),
            "deleted": deleted,
            "pruned": pruned.map_or(0, |at| at - BEGIN),
            "index": pairs(&index),
            "on_disk": pairs(&self.index(&on_disk)?),
            "watermark": self.watermark()?,
            "asked": self.asked,
            "stuck": self.stuck,
            "changes": self.changes,
            "failures": self.failures,
        });
        // While it asks, its window is not to be seen from outside.
        if self.asked.is_empty() {
            state["phase"] = json!("Idle");
        }
        Ok(state)
    }

    async fn torrents(&self) -> Result<BTreeMap<i64, Write>> {
        self.writes("SELECT info_hash, extract(epoch FROM updated_at)::bigint, name FROM torrents")
            .await
    }

    async fn writes(&self, sql: &'static str) -> Result<BTreeMap<i64, Write>> {
        let mut writes = BTreeMap::new();
        for row in sqlx::query(sql).fetch_all(&self.pool).await? {
            let (hash, at, name): (Vec<u8>, i64, String) =
                (row.try_get(0)?, row.try_get(1)?, row.try_get(2)?);
            let write = (at - BEGIN, change_of(&name)?);
            let earlier = writes.insert(i64::from(hash[0]), write);
            ensure!(earlier.is_none(), "two rows for torrent {}", hash[0]);
        }
        Ok(writes)
    }

    fn watermark(&self) -> Result<i64> {
        let epoch = read_watermark(&self.setup.watermark_file())?;
        Ok(epoch.context("the watermark file is gone")? - BEGIN)
    }

    fn index(&self, dir: &Path) -> Result<BTreeMap<i64, Write>> {
        match self.setup.index {
            Kind::Main => Self::main_index(dir),
            Kind::Path => self.path_index(dir),
        }
    }

    /// A search of the main index for every torrent.
    fn main_index(dir: &Path) -> Result<BTreeMap<i64, Write>> {
        let index = index::open_or_create(dir)?;
        let fields = Fields::from_schema(&index.schema())?;
        let request = SearchRequest {
            query: EVERY_NAME.to_owned(),
            filters: None,
            pagination: Some(Pagination {
                offset: 0,
                limit: 100,
            }),
            sort: Vec::new(),
        };
        let response = query::run_search(&index, &reader(&index)?, &fields, request)?;
        let mut found = BTreeMap::new();
        for hit in response.hits {
            let document = hit.document.context("a hit without a document")?;
            let shown = (
                change_of(&document.torrent_name)?,
                change_of(&document.release_group)?,
            );
            let torrent = i64::from(document.info_hash[0]);
            let other = found.insert(torrent, shown);
            ensure!(other.is_none(), "two documents for torrent {torrent}");
        }
        Ok(found)
    }

    /// A search of the path index for each name that a torrent has had. A candidate is
    /// only a hash.
    fn path_index(&self, dir: &Path) -> Result<BTreeMap<i64, Write>> {
        let index = pathsearch::index::open_or_create(dir)?;
        let fields = pathsearch::schema::Fields::from_schema(&index.schema())?;
        let reader = reader(&index)?;
        let candidates = |query: String| -> Result<Vec<i64>> {
            let request = PathCandidatesRequest {
                query,
                limit: 100,
                oversample: 0,
                sort: Vec::new(),
            };
            let found = pathsearch::query::run_path_candidates(&index, &reader, &fields, request)?;
            let hashes = found.candidates.iter();
            Ok(hashes.map(|hit| i64::from(hit.info_hash[0])).collect())
        };
        let mut found = BTreeMap::new();
        for change in 1..=self.change() {
            for torrent in candidates(name_of(change))? {
                let other = found.insert(torrent, (change, 0));
                ensure!(other.is_none(), "two names for torrent {torrent}");
            }
        }
        let all = candidates(EVERY_NAME.to_owned())?.len();
        ensure!(all == found.len(), "{all} documents, but {found:?}");
        Ok(found)
    }
}

/// Reads the index as it is now. The server's readers start a thread that waits for commits,
/// and two of those for every step are more than spock's limit on memory allows.
fn reader(index: &Index) -> tantivy::Result<IndexReader> {
    let builder = index.reader_builder();
    builder.reload_policy(ReloadPolicy::Manual).try_into()
}

fn pairs(map: &BTreeMap<i64, Write>) -> Vec<(i64, Write)> {
    map.iter()
        .map(|(torrent, write)| (*torrent, *write))
        .collect()
}

/// The model's order of torrents is the order of their hashes.
fn hash(torrent: i64) -> Vec<u8> {
    vec![u8::try_from(torrent).expect("a few torrents"); 20]
}

fn name_of(change: i64) -> String {
    format!("change{change}x")
}

fn change_of(name: &str) -> Result<i64> {
    let number = name
        .rsplit("change")
        .next()
        .and_then(|rest| rest.strip_suffix('x'));
    Ok(number
        .with_context(|| format!("no change in {name:?}"))?
        .parse()?)
}

async fn rename(pool: &PgPool, from: &str, to: &str) -> Result<()> {
    let sql = format!("ALTER TABLE {from} RENAME TO {to}");
    sqlx::query(sqlx::AssertSqlSafe(sql)).execute(pool).await?;
    Ok(())
}
