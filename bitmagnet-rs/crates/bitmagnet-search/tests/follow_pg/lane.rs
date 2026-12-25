//! A follower of a real index on disk, whose ticks go wrong as planned.

use std::collections::BTreeMap;
use std::future::Future;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use bitmagnet_db::{ChangeSource, DeletionsAfter};
use bitmagnet_model::InfoHash;
use bitmagnet_search::follow::{FollowConfig, FollowedIndex, Follower, Refreshed};
use bitmagnet_search::pathsearch::PathSearchServer;
use bitmagnet_search::proto::path_search_service_server::PathSearchService;
use bitmagnet_search::proto::{PathCandidate, PathCandidatesRequest, SortBy};
use bitmagnet_search::SearchServer;
use sqlx::{PgPool, Row};
use tokio::sync::Notify;
use tonic::Request;

use super::disk::{self, Commits, Disk};
use super::fixture::*;

/// The lag of every follower here, in seconds.
pub(crate) const LAG: i64 = 1;

/// What a tick's planned error or kill does to the refresh of a page.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) enum Failure {
    /// The commit cannot write to the disk.
    BeforeCommit,
    /// The commit has written its files, and fails in its last step.
    AtTheRename,
    /// The commit is made, and the sync after it fails.
    SyncFails,
    /// The commit is on disk, and the follower gets an error.
    AnswerLost,
    /// The commit is on disk, and the process ends before the follower goes on.
    Killed,
}

/// What goes wrong in a tick.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) enum Trouble {
    None,
    /// At this refresh of the tick, counted from zero.
    Refresh(u32, Failure),
    /// PostgreSQL has no such table while the tick runs.
    NoTable(&'static str),
    /// The watermark file cannot be written.
    NoSave,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Event {
    /// A page of torrents was refreshed, and the follower was told so ..
    Page(Vec<InfoHash>),
    /// .. or was not told.
    PageUnanswered(Vec<InfoHash>),
    PageFailed,
    /// The follower reported this watermark.
    Watermark(i64),
    Killed,
}

/// PostgreSQL's torrents: the name, and the ids of their content rows.
pub(crate) type Truth = BTreeMap<Vec<u8>, (String, Vec<String>)>;

pub(crate) async fn truth(pool: &PgPool) -> Truth {
    sqlx::query(
        "SELECT t.info_hash, t.name, \
         array_remove(array_agg(tc.id ORDER BY tc.id), NULL) AS rows \
         FROM torrents t LEFT JOIN torrent_contents tc USING (info_hash) GROUP BY 1, 2",
    )
    .fetch_all(pool)
    .await
    .expect("read the torrents")
    .into_iter()
    .map(|row| (row.get("info_hash"), (row.get("name"), row.get("rows"))))
    .collect()
}

/// An index that a follower keeps, as these tests read it.
pub(crate) trait Subject: FollowedIndex + Clone {
    const NAME: &'static str;
    /// The binary that builds it from nothing.
    const BACKFILL: &'static str;
    fn open(disk: Disk) -> Self;
    /// What a search finds, per torrent.
    fn finds(&self, torrents: &Truth) -> impl Future<Output = BTreeMap<Vec<u8>, String>>;
    /// What it should find.
    fn wants(torrents: &Truth) -> BTreeMap<Vec<u8>, String>;
}

impl Subject for SearchServer {
    const NAME: &'static str = "main";
    const BACKFILL: &'static str = env!("CARGO_BIN_EXE_backfill");

    fn open(disk: Disk) -> Self {
        disk::main_index(disk).expect("open the main index")
    }

    async fn finds(&self, _: &Truth) -> BTreeMap<Vec<u8>, String> {
        let mut found: BTreeMap<Vec<u8>, Vec<String>> = BTreeMap::new();
        for document in documents(self).await {
            let kind = bitmagnet_model::ContentType::from_proto_value(document.content_type)
                .map_or("?".to_owned(), |kind| kind.as_str().to_owned());
            let id = format!("{}:{kind}:?:?", hex(&document.info_hash));
            let torrent = found.entry(document.info_hash).or_default();
            torrent.push(format!("{} {id}", document.torrent_name));
        }
        let joined = found.into_iter().map(|(hash, mut documents)| {
            documents.sort();
            (hash, documents.join(", "))
        });
        joined.collect()
    }

    /// One document per content row: a torrent without one is not in this index.
    fn wants(torrents: &Truth) -> BTreeMap<Vec<u8>, String> {
        let with_rows = torrents.iter().filter(|(_, (_, rows))| !rows.is_empty());
        with_rows
            .map(|(hash, (name, rows))| {
                let documents: Vec<String> = rows.iter().map(|id| format!("{name} {id}")).collect();
                (hash.clone(), documents.join(", "))
            })
            .collect()
    }
}

impl Subject for PathSearchServer {
    const NAME: &'static str = "path";
    const BACKFILL: &'static str = env!("CARGO_BIN_EXE_bitmagnet-pathsearch-backfill");

    fn open(disk: Disk) -> Self {
        disk::path_index(disk).expect("open the path index")
    }

    /// A candidate is only a hash, so look each torrent up by its current name.
    async fn finds(&self, torrents: &Truth) -> BTreeMap<Vec<u8>, String> {
        let mut found: BTreeMap<Vec<u8>, String> = candidates(self, EVERY_NAME)
            .await
            .into_iter()
            .map(|hash| (hash, "an old name".to_owned()))
            .collect();
        for (hash, (name, _)) in torrents {
            let version = name.split(' ').nth(1).expect("a version");
            if candidates(self, version).await.contains(hash) {
                found.insert(hash.clone(), name.clone());
            }
        }
        found
    }

    fn wants(torrents: &Truth) -> BTreeMap<Vec<u8>, String> {
        let names = torrents.iter();
        names
            .map(|(hash, (name, _))| (hash.clone(), name.clone()))
            .collect()
    }
}

/// The hashes that a query of the path index returns.
pub(crate) async fn candidates(index: &PathSearchServer, query: &str) -> Vec<Vec<u8>> {
    let found = best(index, query, Vec::new()).await;
    found.into_iter().map(|found| found.info_hash).collect()
}

/// All torrents of the path index with their times, the newest first.
pub(crate) async fn times(index: &PathSearchServer) -> Vec<(Vec<u8>, u64)> {
    let newest_first = SortBy {
        field: "published_at".to_owned(),
        descending: true,
    };
    let found = best(index, EVERY_NAME, vec![newest_first]).await;
    let times = found.into_iter();
    times.map(|it| (it.info_hash, it.sort_value)).collect()
}

async fn best(index: &PathSearchServer, query: &str, sort: Vec<SortBy>) -> Vec<PathCandidate> {
    let request = PathCandidatesRequest {
        query: query.to_owned(),
        limit: 100,
        oversample: 0,
        sort,
    };
    let response = index.path_candidates(Request::new(request)).await;
    response.expect("path candidates").into_inner().candidates
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn set_mode(dir: &Path, mode: u32) {
    let mode = std::fs::Permissions::from_mode(mode);
    std::fs::set_permissions(dir, mode).expect("change the directory's mode");
}

/// The real index, with a planned failure in one of its refreshes.
#[derive(Clone)]
struct Flaky<I> {
    index: I,
    disk: Disk,
    /// Where the index is.
    dir: PathBuf,
    failure: Arc<Mutex<Option<(u32, Failure)>>>,
    killed: Arc<Notify>,
    events: Arc<Mutex<Vec<Event>>>,
}

impl<I> Flaky<I> {
    fn saw(&self, event: Event) {
        self.events.lock().expect("events").push(event);
    }

    /// The failure that is due at this refresh.
    fn due(&self) -> Option<Failure> {
        let mut planned = self.failure.lock().expect("failure");
        match planned.as_mut() {
            Some((0, failure)) => Some(*failure),
            Some((left, _)) => {
                *left -= 1;
                None
            }
            None => None,
        }
    }
}

impl<I: Subject> FollowedIndex for Flaky<I> {
    const SOURCES: &'static [ChangeSource] = I::SOURCES;

    async fn refresh(&self, pool: &PgPool, info_hashes: &[InfoHash]) -> anyhow::Result<Refreshed> {
        let due = self.due();
        if due == Some(Failure::BeforeCommit) {
            set_mode(&self.dir, 0o555);
            let failed = self.index.refresh(pool, info_hashes).await;
            set_mode(&self.dir, 0o755);
            self.saw(Event::PageFailed);
            return Err(failed.expect_err("the index is written without a disk"));
        }
        let planned = match due {
            Some(Failure::AtTheRename) => Some((Commits::FailAtTheRename, Event::PageFailed)),
            Some(Failure::SyncFails) => {
                let page = Event::PageUnanswered(info_hashes.to_vec());
                Some((Commits::FailAtTheSync, page))
            }
            _ => None,
        };
        if let Some((commits, event)) = planned {
            self.disk.set_commits(commits);
            let failed = self.index.refresh(pool, info_hashes).await;
            self.disk.set_commits(Commits::Work);
            self.saw(event);
            return Err(failed.expect_err("the index reports the failure"));
        }
        let done = match self.index.refresh(pool, info_hashes).await {
            Ok(done) => done,
            Err(error) => {
                self.saw(Event::PageFailed);
                return Err(error);
            }
        };
        let page = info_hashes.to_vec();
        match due {
            None => {
                self.saw(Event::Page(page));
                Ok(done)
            }
            Some(Failure::Killed) => {
                self.saw(Event::Page(page));
                self.killed.notify_one();
                std::future::pending().await
            }
            Some(_) => {
                self.saw(Event::PageUnanswered(page));
                anyhow::bail!("planned: the answer is lost")
            }
        }
    }

    fn set_watermark_epoch(&self, epoch: i64) {
        self.index.set_watermark_epoch(epoch);
        self.saw(Event::Watermark(epoch));
    }
}

/// One index with its follower and its files.
pub(crate) struct Lane<I: Subject> {
    pub(crate) dir: tempfile::TempDir,
    config: FollowConfig,
    pool: PgPool,
    running: Option<(Flaky<I>, Follower<Flaky<I>>)>,
}

impl<I: Subject> Lane<I> {
    /// An empty index whose watermark is `begin`.
    pub(crate) fn new(pool: &PgPool, begin: i64, config: FollowConfig) -> Self {
        let dir = tempfile::tempdir().expect("a directory for the index");
        set_watermark(dir.path(), begin);
        Self::open(pool, dir, config)
    }

    /// Starts the follower on the index and the watermark that a directory has.
    pub(crate) fn open(pool: &PgPool, dir: tempfile::TempDir, config: FollowConfig) -> Self {
        let config = FollowConfig {
            interval_secs: 1,
            carve_lag_secs: LAG,
            watermark_file: dir.path().join("watermark"),
            ..config
        };
        let mut lane = Self {
            dir,
            config,
            pool: pool.clone(),
            running: None,
        };
        lane.start();
        lane
    }

    /// End the process, if it runs, and start it again.
    pub(crate) fn start(&mut self) {
        self.stop();
        let disk = Disk::open(self.dir.path()).expect("a directory for the index");
        let flaky = Flaky {
            index: I::open(disk.clone()),
            disk,
            dir: self.dir.path().join("index"),
            failure: Arc::default(),
            killed: Arc::default(),
            events: Arc::default(),
        };
        let follower = Follower::new(self.pool.clone(), flaky.clone(), self.config.clone());
        flaky.events.lock().expect("events").clear();
        self.running = Some((flaky, follower.expect("start the follower")));
    }

    /// Start again after a kill. A process that is up keeps what it has in memory.
    pub(crate) fn start_if_down(&mut self) {
        if self.running.is_none() {
            self.start();
        }
    }

    pub(crate) fn stop(&mut self) {
        self.running = None;
    }

    /// Until the next start.
    pub(crate) fn set_commits(&self, commits: Commits) {
        self.running
            .as_ref()
            .expect("running")
            .0
            .disk
            .set_commits(commits);
    }

    /// End the process and lose what was not synced, except the watermark. Then start again.
    pub(crate) fn cut_power(&mut self, forgets_the_last_list: bool) {
        self.lose_power(forgets_the_last_list);
        self.start();
    }

    /// The same without the start.
    pub(crate) fn lose_power(&mut self, forgets_the_last_list: bool) {
        self.stop();
        if forgets_the_last_list {
            disk::forget_the_last_list(self.dir.path()).expect("the list of the sync before");
        }
        let dir = tempfile::tempdir().expect("a directory for what is left");
        disk::after_a_power_cut(self.dir.path(), dir.path()).expect("an index that was synced");
        self.config.watermark_file = dir.path().join("watermark");
        self.dir = dir;
    }

    pub(crate) fn index(&self) -> &I {
        &self.running.as_ref().expect("running").0.index
    }

    pub(crate) fn watermark(&self) -> i64 {
        watermark(self.dir.path()).expect("a watermark")
    }

    /// What the follower's last look said about the deletions after its watermark.
    pub(crate) fn deletions(&self) -> Option<&DeletionsAfter> {
        self.running.as_ref().expect("running").1.deletions()
    }

    /// One tick of the follower at the time `now`, and what the index saw of it. After
    /// a kill, the process is down.
    pub(crate) async fn tick(&mut self, now: i64, trouble: Trouble) -> Vec<Event> {
        let (flaky, follower) = self.running.as_mut().expect("running");
        let blocker = self.dir.path().join("watermark.tmp");
        match trouble {
            Trouble::None => {}
            Trouble::Refresh(at, failure) => {
                *flaky.failure.lock().expect("failure") = Some((at, failure));
            }
            Trouble::NoTable(table) => rename(&self.pool, table, "gone").await,
            Trouble::NoSave => std::fs::create_dir(&blocker).expect("block the watermark file"),
        }
        let killed = tokio::select! {
            _ = follower.step(now) => false,
            () = flaky.killed.notified() => true,
        };
        *flaky.failure.lock().expect("failure") = None;
        let mut events = std::mem::take(&mut *flaky.events.lock().expect("events"));
        if killed {
            events.push(Event::Killed);
            self.stop();
        }
        match trouble {
            Trouble::NoTable(table) => rename(&self.pool, "gone", table).await,
            Trouble::NoSave => std::fs::remove_dir(&blocker).expect("unblock the watermark file"),
            Trouble::None | Trouble::Refresh(..) => {}
        }
        events
    }
}

async fn rename(pool: &PgPool, from: &str, to: &str) {
    let sql = format!("ALTER TABLE {from} RENAME TO {to}");
    sqlx::query(sqlx::AssertSqlSafe(sql))
        .execute(pool)
        .await
        .expect("rename a table");
}
