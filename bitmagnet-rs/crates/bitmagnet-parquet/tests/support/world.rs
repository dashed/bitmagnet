//! A PostgreSQL database with a few torrents, a tree that the real `bitmagnet-parquet` publishes
//! them to, and the disk that the tree lies on.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::{Arc, Mutex};

use anyhow::{ensure, Context as _, Result};
use bitmagnet_model::BlobFile;
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use sqlx::{ConnectOptions as _, PgPool};

use super::disk::{Contents, Disk};
use super::traced::{Bug, Stop, Traced};
use super::tree::{self, Files, Layer};

/// Names a migrated database. A [`World`] works in a copy of it.
const TEMPLATE_URL: &str = "BITMAGNET_PARQUET_TEST_DATABASE_URL";

/// The time zero of the changes, in epoch seconds.
pub(crate) const BEGIN: i64 = 1_700_000_000;
/// From one change to the next.
pub(crate) const UNIT: i64 = 100;
/// The program reads up to this many seconds before its clock.
const LAG: i64 = 30;

/// When change number `change` was made.
pub(crate) fn time_of(change: i64) -> i64 {
    BEGIN + UNIT * change
}

pub(crate) fn hash(torrent: u8) -> String {
    hex::encode([torrent; 20])
}

/// Whether a path is the directory of a generation or of a segment, or lies in one. It may not
/// have its last name yet.
pub(crate) fn is_in_a_version(root: &Path, path: &Path) -> bool {
    let below = path.strip_prefix(root).unwrap_or(path);
    let version = below.components().nth(1);
    version.is_some_and(|name| {
        let name = name.as_os_str().as_encoded_bytes();
        name.starts_with(b"v") || name.starts_with(b"draft")
    })
}

pub(crate) struct World {
    pool: PgPool,
    database: PgConnectOptions,
    /// Holds the trees: one until the power is cut, and then another.
    dir: tempfile::TempDir,
    cuts: usize,
    root: PathBuf,
    disk: Arc<Mutex<Disk>>,
    bug: Bug,
    /// The last change of each torrent, a deletion too.
    changes: BTreeMap<String, i64>,
}

impl World {
    /// Runs `work` in a copy of the database, which is dropped afterwards.
    pub(crate) async fn with_database<T>(
        work: impl AsyncFnOnce(PgConnectOptions) -> Result<T>,
    ) -> Result<T> {
        let url = std::env::var(TEMPLATE_URL)
            .with_context(|| format!("{TEMPLATE_URL} names a migrated database"))?;
        let template: PgConnectOptions = url.parse()?;
        let from = template.get_database().context("no database is named")?;
        let copy = format!("bitmagnet_parquet_{}", std::process::id());
        let drop = format!(r#"DROP DATABASE IF EXISTS "{copy}" WITH (FORCE)"#);
        let create = format!(r#"CREATE DATABASE "{copy}" TEMPLATE "{from}""#);
        run_on_server(&template, &drop).await?;
        run_on_server(&template, &create).await?;
        let done = work(template.clone().database(&copy)).await;
        run_on_server(&template, &drop).await?;
        done
    }

    /// No torrents, and an empty tree.
    pub(crate) async fn new(database: &PgConnectOptions) -> Result<Self> {
        let pool = PgPoolOptions::new()
            .max_connections(1)
            .connect_with(database.clone())
            .await?;
        sqlx::query("TRUNCATE torrents, deleted_torrents, deleted_torrents_pruned CASCADE")
            .execute(&pool)
            .await?;
        let dir = tempfile::tempdir()?;
        let root = dir.path().join("tree-0");
        std::fs::create_dir(&root)?;
        Ok(Self {
            pool,
            database: database.clone(),
            disk: Arc::new(Mutex::new(Disk::of(&root)?)),
            dir,
            cuts: 0,
            root,
            bug: Bug::None,
            changes: BTreeMap::new(),
        })
    }

    /// From here on, the program behaves like a broken one.
    pub(crate) fn plant(&mut self, bug: Bug) {
        self.bug = bug;
    }

    /// Adds a torrent, or writes it again, with one file that says which change this is.
    pub(crate) async fn put(&mut self, torrent: u8, change: i64) -> Result<()> {
        self.changes.insert(hash(torrent), change);
        let file = BlobFile {
            index: 0,
            path: format!("change{change}.mkv"),
            extension: "mkv".to_owned(),
            size: u64::try_from(change)?,
        };
        sqlx::query(
            "INSERT INTO torrents (info_hash, name, size, private, created_at, updated_at, \
             files_data) VALUES ($1, 'probe', 1, false, to_timestamp($2), to_timestamp($2), $3) \
             ON CONFLICT (info_hash) DO UPDATE \
             SET updated_at = excluded.updated_at, files_data = excluded.files_data",
        )
        .bind(vec![torrent; 20])
        .bind(time_of(change))
        .bind(bitmagnet_model::serialize_files(&[file])?)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// The trigger records the deletion, and this sets its time.
    pub(crate) async fn delete(&mut self, torrent: u8, change: i64) -> Result<()> {
        self.changes.insert(hash(torrent), change);
        let mut tx = self.pool.begin().await?;
        sqlx::query("DELETE FROM torrents WHERE info_hash = $1")
            .bind(vec![torrent; 20])
            .execute(&mut *tx)
            .await?;
        sqlx::query(
            "UPDATE deleted_torrents SET deleted_at = to_timestamp($2) WHERE info_hash = $1",
        )
        .bind(vec![torrent; 20])
        .bind(time_of(change))
        .execute(&mut *tx)
        .await?;
        Ok(tx.commit().await?)
    }

    /// What PostgreSQL holds, in the form in which a tree is read.
    pub(crate) async fn torrents(&self) -> Result<BTreeMap<String, Files>> {
        let rows: Vec<(Vec<u8>, Option<Vec<u8>>)> =
            sqlx::query_as("SELECT info_hash, files_data FROM torrents")
                .fetch_all(&self.pool)
                .await?;
        rows.into_iter()
            .map(|(hash, blob)| {
                let files = blob.map(|blob| bitmagnet_model::deserialize_files(&blob));
                let files = files.transpose()?.unwrap_or_default();
                let files = files.into_iter().map(|file| (file.path, file.size));
                Ok((hex::encode(hash), files.collect()))
            })
            .collect()
    }

    /// Starts a command of the real program, at the time of change number `now`. As in a shell,
    /// `NAME=value` can come before it.
    pub(crate) fn start(&self, arguments: &[&str], now: i64) -> Result<(Traced, Stop)> {
        let program = Path::new(env!("CARGO_BIN_EXE_bitmagnet-parquet"));
        self.start_other(program, arguments, now)
    }

    /// The same, with another version of the program.
    pub(crate) fn start_other(
        &self,
        program: &Path,
        arguments: &[&str],
        now: i64,
    ) -> Result<(Traced, Stop)> {
        let (variables, arguments) = match arguments {
            [first, rest @ ..] if first.contains('=') => (first.split_once('='), rest),
            _ => (None, arguments),
        };
        let mut command = Command::new(program);
        command
            .envs(variables)
            .arg("--root")
            .arg(&self.root)
            .args(arguments)
            .env("BITMAGNET_POSTGRES_DSN", self.url())
            .env("RUST_LOG", "warn")
            .stdin(Stdio::null())
            .stdout(Stdio::null());
        Traced::start(
            command,
            Arc::clone(&self.disk),
            time_of(now) + LAG,
            self.bug,
        )
    }

    pub(crate) fn root(&self) -> &Path {
        &self.root
    }

    /// As if the machine had been left alone for a while.
    pub(crate) fn sync_everything(&mut self) -> Result<()> {
        *self.disk.lock().expect("the disk") = Disk::of(&self.root)?;
        Ok(())
    }

    /// `prune` only deletes segments that were written some time ago, by the clock of the
    /// filesystem.
    pub(crate) fn age_the_segments(&self) -> Result<()> {
        for segment in std::fs::read_dir(self.root.join("seg"))? {
            let segment = std::fs::File::open(segment?.path())?;
            segment.set_modified(std::time::SystemTime::UNIX_EPOCH)?;
        }
        Ok(())
    }

    fn url(&self) -> String {
        self.database.to_url_lossy().to_string()
    }

    /// The names that a power cut may take back or keep: those that were not synced.
    pub(crate) fn pending(&self) -> Result<BTreeSet<&'static str>> {
        let left = self.left(&BTreeSet::new(), Contents::Empty)?;
        let mut pending = BTreeSet::new();
        for name in tree::NAMES {
            if named(&self.root.join(name))? != named(&left.path().join(name))? {
                pending.insert(name);
            }
        }
        Ok(pending)
    }

    /// What a power cut would leave now, in a directory of its own.
    pub(crate) fn left(
        &self,
        kept: &BTreeSet<&str>,
        contents: Contents,
    ) -> Result<tempfile::TempDir> {
        let left = tempfile::tempdir_in(self.dir.path())?;
        self.write_left(kept, contents, left.path())?;
        Ok(left)
    }

    /// Checks the promise of a tree, now and after each power cut that is possible now:
    /// whatever has a name can be read in full, and the base and the segments have every change
    /// up to the watermark.
    pub(crate) async fn check(&self) -> Result<()> {
        let torrents = self.torrents().await?;
        self.check_tree(&self.root, &torrents).context("now")?;
        let pending: Vec<&str> = self.pending()?.into_iter().collect();
        for chosen in 0..1_u32 << pending.len() {
            let kept = pending.iter().enumerate();
            let kept: BTreeSet<&str> = kept
                .filter(|(at, _)| chosen & 1 << at != 0)
                .map(|(_, name)| *name)
                .collect();
            for contents in [Contents::Empty, Contents::CutShort, Contents::Zeros] {
                let left = self.left(&kept, contents)?;
                self.check_tree(left.path(), &torrents).with_context(|| {
                    format!("after a power cut that kept the renames of {kept:?}")
                })?;
            }
        }
        Ok(())
    }

    /// A reader sees every change up to the watermark, too.
    pub(crate) async fn check_what_a_reader_sees(&self) -> Result<()> {
        let torrents = self.torrents().await?;
        let mut layers = self.layers(&self.root)?;
        if let Some(delta) = tree::current(&self.root, tree::DELTA)? {
            layers.push(tree::layer(&delta, true)?);
        }
        self.check_layers(&self.root, layers, &torrents)
    }

    fn check_tree(&self, root: &Path, torrents: &BTreeMap<String, Files>) -> Result<()> {
        if let Some(delta) = tree::current(root, tree::DELTA)? {
            tree::layer(&delta, true)?;
        }
        self.check_layers(root, self.layers(root)?, torrents)
    }

    /// The base and the segments.
    fn layers(&self, root: &Path) -> Result<Vec<Layer>> {
        let mut layers = Vec::new();
        if let Some(base) = tree::current(root, tree::BASE)? {
            layers.push(tree::layer(&base, false)?);
        }
        let manifest = tree::manifest(root)?;
        for segment in manifest
            .map(|manifest| manifest.segments)
            .unwrap_or_default()
        {
            layers.push(tree::segment(root, &segment)?);
        }
        Ok(layers)
    }

    fn check_layers(
        &self,
        root: &Path,
        layers: Vec<Layer>,
        torrents: &BTreeMap<String, Files>,
    ) -> Result<()> {
        let Some(watermark) = tree::watermark(root)? else {
            return Ok(());
        };
        let found = tree::layered(layers);
        for (hash, change) in &self.changes {
            ensure!(
                time_of(*change) > watermark || found.get(hash) == torrents.get(hash),
                "torrent {hash} last changed in change {change}, and the watermark is {}. The \
                 files have {:?}, and PostgreSQL has {:?}",
                (watermark - BEGIN) as f64 / UNIT as f64,
                found.get(hash),
                torrents.get(hash)
            );
        }
        Ok(())
    }

    fn write_left(&self, kept: &BTreeSet<&str>, contents: Contents, to: &Path) -> Result<()> {
        let kept = kept.iter().map(|name| self.root.join(name)).collect();
        let disk = self.disk.lock().expect("the disk");
        Ok(disk.after_a_power_cut(&kept, contents, to)?)
    }

    /// Every program must have been killed. The next ones find what the power cut left.
    pub(crate) fn cut_power(&mut self, kept: &BTreeSet<&str>, contents: Contents) -> Result<()> {
        self.cuts += 1;
        let next = self.dir.path().join(format!("tree-{}", self.cuts));
        self.write_left(kept, contents, &next)?;
        *self.disk.lock().expect("the disk") = Disk::of(&next)?;
        self.root = next;
        Ok(())
    }
}

/// What a name holds, whether it is a link or a small file.
fn named(path: &Path) -> Result<Option<Vec<u8>>> {
    use std::os::unix::ffi::OsStringExt as _;
    let held = if path.is_symlink() {
        std::fs::read_link(path).map(|target| target.into_os_string().into_vec())
    } else {
        std::fs::read(path)
    };
    match held {
        Ok(held) => Ok(Some(held)),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error).with_context(|| path.display().to_string()),
    }
}

async fn run_on_server(template: &PgConnectOptions, statement: &str) -> Result<()> {
    let mut server = template.clone().database("postgres").connect().await?;
    sqlx::raw_sql(sqlx::AssertSqlSafe(statement.to_owned()))
        .execute(&mut server)
        .await
        .with_context(|| statement.to_owned())?;
    Ok(())
}
