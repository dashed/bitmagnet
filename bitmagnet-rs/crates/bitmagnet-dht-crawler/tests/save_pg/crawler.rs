//! The part of the crawler that saves torrents: the real
//! [`DhtPersistTorrentWorker`] with its real PostgreSQL adapters.
//!
//! The connections of its writer go through [`CommitProxy`], which holds each `BEGIN`
//! until the test lets it go, and each `COMMIT` until the test says how it ends. What it
//! asks before it saves goes through a [`Proxy`] that can fall silent.

use std::net::{Ipv4Addr, SocketAddr};
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bitmagnet_db::PgPool;
use bitmagnet_dht::{dht_scrape_channel, DhtScrapeReceiver, Id20};
use bitmagnet_dht_crawler::{
    dht_persist_torrent_channel, DhtInfoHashBlockFilter, DhtLookupError, DhtPersistTorrentInput,
    DhtPersistTorrentRequest, DhtPersistTorrentWorker, DhtPersistTorrentWorkerConfig,
    DhtPersistTorrentWorkerExit, DhtPersistTorrentWorkerStats, DhtPersistTorrentWorkerStatsHandle,
    DhtSaveFilter, DhtTorrentPlanConfig, PgBlockedTorrents, PgDhtTorrentBatchWriter,
    PgDhtTorrentTriageLookup, PgDhtTorrentV2Lookup, PgSaveLimits,
};
use bitmagnet_metainfo::CheckedInfo;
use sha1::{Digest as _, Sha1};
use sqlx::postgres::{PgPoolOptions, PgSslMode};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

use super::commit_proxy::{Begin, CommitProxy, Fate, Held};
use super::database::{hex, Database};
use super::proxy::Proxy;

const TIMEOUT: Duration = Duration::from_secs(60);
/// How long it waits for the answer to a question. An answer that takes longer only costs time.
const ANSWER_WITHIN: Duration = Duration::from_millis(500);

/// The crawler lists at most this many files of a torrent.
pub(super) const FILES: u64 = 3;

/// Where a crawler has stopped.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Stop {
    /// Its statements have run, and its `COMMIT` is held.
    Commits,
    /// It waits for a transaction that another crawler has left open.
    Waits,
    /// It is about to begin a try: the same torrents again, or the next part of its batch.
    Rests,
    /// Its batch has ended.
    Ended,
}

/// What the crawler has counted.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(super) struct Counted {
    /// Torrents.
    pub(super) saved: usize,
    pub(super) rejected: usize,
    pub(super) given_up: usize,
    pub(super) unknown: usize,
    /// Times that a part was halved.
    pub(super) halved: usize,
    /// Tries that say nothing about the batch.
    pub(super) busy: usize,
}

impl Counted {
    fn of(stats: &DhtPersistTorrentWorkerStats) -> Self {
        let count = |count: u64| usize::try_from(count).expect("a count");
        Self {
            saved: count(stats.projected_persisted),
            rejected: count(stats.writer_rejected_projected),
            given_up: count(stats.writer_too_slow_projected),
            unknown: count(stats.writer_outcome_unknown_projected),
            halved: count(stats.writer_halvings),
            busy: count(stats.writer_busy),
        }
    }

    /// The torrents that have ended.
    pub(super) const fn ended(self) -> usize {
        self.saved + self.rejected + self.given_up + self.unknown
    }

    pub(super) const fn since(self, before: Self) -> Self {
        Self {
            saved: self.saved - before.saved,
            rejected: self.rejected - before.rejected,
            given_up: self.given_up - before.given_up,
            unknown: self.unknown - before.unknown,
            halved: self.halved - before.halved,
            busy: self.busy - before.busy,
        }
    }
}

pub(super) struct Crawler {
    /// As PostgreSQL knows it.
    pub(super) name: String,
    proxy: CommitProxy,
    /// What it asks goes through here.
    questions: Arc<Proxy>,
    held: Option<Held>,
    begin: Option<Begin>,
    input: DhtPersistTorrentInput,
    batch_limit: usize,
    /// The torrents of the batch that it has.
    batch: usize,
    scrapes: DhtScrapeReceiver,
    scraped: usize,
    /// When it got its batch.
    before: Counted,
    stats: DhtPersistTorrentWorkerStatsHandle,
    time_is_up: Option<oneshot::Sender<()>>,
    task: JoinHandle<DhtPersistTorrentWorkerExit>,
}

impl Crawler {
    /// A crawler that saves as soon as it has this many requests, and has all the time of the test for it.
    pub(super) async fn start(database: &Database, name: &str, batch_limit: usize) -> Self {
        Self::start_with(database, name, batch_limit, with_time).await
    }

    /// As [`Self::start`], with another setting of its writer.
    pub(super) async fn start_with(
        database: &Database,
        name: &str,
        batch_limit: usize,
        set: impl FnOnce(PgDhtTorrentBatchWriter) -> PgDhtTorrentBatchWriter,
    ) -> Self {
        Self::start_as(database, name, batch_limit, false, set).await
    }

    /// As [`Self::start`], with a mistake: it takes no answer for a good one.
    pub(super) async fn start_that_goes_on(
        database: &Database,
        name: &str,
        batch_limit: usize,
    ) -> Self {
        Self::start_as(database, name, batch_limit, true, with_time).await
    }

    async fn start_as(
        database: &Database,
        name: &str,
        batch_limit: usize,
        goes_on: bool,
        set: impl FnOnce(PgDhtTorrentBatchWriter) -> PgDhtTorrentBatchWriter,
    ) -> Self {
        let (questions, options) = Proxy::start(database.crawler_options.clone()).await;
        let asks = PgPoolOptions::new()
            .max_connections(2)
            .connect_lazy_with(options);
        let blocked =
            Arc::new(PgBlockedTorrents::new(asks.clone()).with_answer_within(ANSWER_WITHIN));
        let saved = PgDhtTorrentTriageLookup::new(asks.clone()).with_answer_within(ANSWER_WITHIN);
        let filter: Arc<dyn DhtInfoHashBlockFilter> = if goes_on {
            Arc::new(GoesOn(blocked.clone()))
        } else {
            blocked.clone()
        };
        let lookup = PgDhtTorrentV2Lookup::new(asks).with_answer_within(ANSWER_WITHIN);
        let proxy = CommitProxy::before_transactions(server(database).await).await;
        let name = format!("crawler {name}");
        let pool = pool_through(&proxy, database, &name);
        let writer = PgDhtTorrentBatchWriter::new(pool);
        let (input, requests) = dht_persist_torrent_channel();
        let (scrape, scrapes) = dht_scrape_channel();
        let (worker, stats) = DhtPersistTorrentWorker::with_config(
            requests,
            scrape,
            DhtSaveFilter::new(filter, blocked, Arc::new(saved)),
            Arc::new(lookup),
            Arc::new(set(writer)),
            DhtPersistTorrentWorkerConfig {
                batch_limit: NonZeroUsize::new(batch_limit).expect("a batch"),
                batch_interval: Duration::from_secs(3_600),
                pause: Duration::from_millis(1),
                plan_config: DhtTorrentPlanConfig {
                    save_pieces: true,
                    save_files_threshold: FILES,
                },
                ..DhtPersistTorrentWorkerConfig::default()
            },
        );
        let (time_is_up, stop) = oneshot::channel();
        Self {
            name,
            proxy,
            questions,
            held: None,
            begin: None,
            input,
            batch_limit,
            batch: 0,
            scrapes,
            scraped: 0,
            before: Counted::default(),
            stats,
            time_is_up: Some(time_is_up),
            task: tokio::spawn(worker.run(async {
                stop.await.expect("somebody stops it, or kills it");
            })),
        }
    }

    /// Hands it a batch, and lets it run until it stops.
    pub(super) async fn save(
        &mut self,
        database: &Database,
        torrents: &[DhtPersistTorrentRequest],
    ) -> Stop {
        self.take(database, torrents).await;
        self.again(database).await
    }

    /// Hands it a batch, and lets it run until it is about to begin.
    pub(super) async fn take(
        &mut self,
        database: &Database,
        torrents: &[DhtPersistTorrentRequest],
    ) {
        self.give(torrents).await;
        assert_eq!(self.go_on(database).await, Stop::Rests, "before it begins");
    }

    async fn give(&mut self, torrents: &[DhtPersistTorrentRequest]) {
        assert!(self.held.is_none(), "it has a batch already");
        assert!((1..=self.batch_limit).contains(&torrents.len()));
        (self.batch, self.before) = (torrents.len(), Counted::of(&self.stats.snapshot()));
        // It saves once it has `batch_limit` requests, and drops repeated ones.
        for request in torrents.iter().cycle().take(self.batch_limit) {
            self.input
                .send(request.clone())
                .await
                .expect("the crawler takes requests");
        }
    }

    /// Hands it a batch, and gives no answer to what it asks about it. Returns whether it asks again.
    pub(super) async fn save_unanswered(&mut self, torrents: &[DhtPersistTorrentRequest]) -> bool {
        self.questions.hold_after(0);
        let before = self.stats.snapshot().asked_again;
        self.give(torrents).await;
        let deadline = Instant::now() + TIMEOUT;
        loop {
            if let Some(begin) = self.proxy.begin() {
                self.begin = Some(begin);
                return false;
            }
            if self.stats.snapshot().asked_again > before {
                return true;
            }
            assert!(!self.task.is_finished(), "the crawler has ended");
            assert!(Instant::now() < deadline, "the crawler does not give up");
            tokio::time::sleep(Duration::from_millis(3)).await;
        }
    }

    /// Now it gets its answer, and runs until it stops.
    pub(super) async fn answered(&mut self, database: &Database) -> Stop {
        self.questions.open();
        assert_eq!(self.go_on(database).await, Stop::Rests, "before it begins");
        self.again(database).await
    }

    /// Lets it begin the next attempt, and run until a trigger puts it to sleep.
    pub(super) async fn again_until_it_sleeps(&mut self, database: &Database) {
        self.begin.take().expect("it is about to begin").go();
        database.sleeps(&self.name).await;
    }

    /// The `COMMIT` that is held.
    pub(super) fn held(&mut self) -> Held {
        self.held.take().expect("a commit is held")
    }

    /// Tells it that the time for a stop is up. Returns how it ends, and after how long.
    pub(super) async fn stop(&mut self) -> (DhtPersistTorrentWorkerExit, Duration) {
        let since = Instant::now();
        let time_is_up = self.time_is_up.take().expect("it is stopped once");
        time_is_up.send(()).expect("it runs");
        let ended = tokio::time::timeout(TIMEOUT, &mut self.task).await;
        let exit = ended.expect("it ends").expect("it doesn't panic");
        (exit, since.elapsed())
    }

    /// Lets it begin the next attempt, and run until it stops.
    pub(super) async fn again(&mut self, database: &Database) -> Stop {
        self.begin.take().expect("it is about to begin").go();
        self.go_on(database).await
    }

    /// Lets it run until it commits, waits, is about to begin a try or has ended its batch.
    pub(super) async fn go_on(&mut self, database: &Database) -> Stop {
        let deadline = Instant::now() + TIMEOUT;
        loop {
            if let Ok(held) =
                tokio::time::timeout(Duration::from_millis(3), self.proxy.held()).await
            {
                self.held = Some(held);
                return Stop::Commits;
            }
            if let Some(begin) = self.proxy.begin() {
                self.begin = Some(begin);
                return Stop::Rests;
            }
            if self.has_ended() {
                return Stop::Ended;
            }
            if database.waits_for_another_save(&self.name).await {
                return Stop::Waits;
            }
            assert!(!self.task.is_finished(), "the crawler has ended");
            assert!(Instant::now() < deadline, "the crawler does not go on");
        }
    }

    /// Ends the `COMMIT` that is held. Returns once PostgreSQL has ended the
    /// transaction, and the crawler has stopped again.
    pub(super) async fn end(&mut self, database: &Database, fate: Fate) -> Stop {
        let held = self.held.take().expect("a commit is held");
        held.end(fate).await;
        database.no_transaction_of(&self.name).await;
        self.go_on(database).await
    }

    /// Leaves the `COMMIT` that is held without an answer until the crawler gives it up. PostgreSQL
    /// never gets it, and rolls back.
    pub(super) async fn give_up(&mut self, database: &Database) -> Stop {
        let held = self.held.take().expect("a commit is held");
        let stop = self.go_on(database).await;
        drop(held);
        stop
    }

    /// What it has counted for its batch.
    pub(super) fn counted(&self) -> Counted {
        Counted::of(&self.stats.snapshot()).since(self.before)
    }

    /// Whether each torrent of its batch has ended, and those that are saved have gone on to be scraped.
    fn has_ended(&mut self) -> bool {
        while self.scrapes.try_recv().is_ok() {
            self.scraped += 1;
        }
        let counted = self.counted();
        assert!(self.scraped <= counted.saved, "{counted:?}");
        if counted.ended() < self.batch || self.scraped < counted.saved {
            return false;
        }
        assert_eq!(counted.ended(), self.batch, "{counted:?}");
        self.scraped = 0;
        true
    }

    /// Ends it as `SIGKILL` would: at once, with all its connections.
    pub(super) async fn kill(self, database: &Database) {
        self.task.abort();
        let _ = self.task.await;
        self.proxy.cut().await;
        database.no_transaction_of(&self.name).await;
    }
}

/// All the time of the test.
fn with_time(writer: PgDhtTorrentBatchWriter) -> PgDhtTorrentBatchWriter {
    writer.with_limits(PgSaveLimits {
        work: 10 * TIMEOUT,
        lock: 10 * TIMEOUT,
        answer: 10 * TIMEOUT,
    })
}

/// The filter of a crawler that takes no answer for a good one.
struct GoesOn(Arc<PgBlockedTorrents>);

#[async_trait::async_trait]
impl DhtInfoHashBlockFilter for GoesOn {
    async fn filter(&self, info_hashes: &[Id20]) -> Result<Vec<Id20>, DhtLookupError> {
        match self.0.filter(info_hashes).await {
            Err(DhtLookupError::NoAnswer { .. }) => Ok(info_hashes.to_vec()),
            answer => answer,
        }
    }
}

/// Saves one batch without a proxy, and returns what the crawler counted.
pub(super) async fn save_directly(
    database: &Database,
    batch: &[DhtPersistTorrentRequest],
) -> DhtPersistTorrentWorkerStats {
    let (input, requests) = dht_persist_torrent_channel();
    let (scrape, _scrapes) = dht_scrape_channel();
    let (worker, stats) = DhtPersistTorrentWorker::new(
        requests,
        scrape,
        database.save_filter.clone(),
        Arc::new(PgDhtTorrentV2Lookup::new(database.crawler_pool.clone())),
        Arc::new(PgDhtTorrentBatchWriter::new(database.crawler_pool.clone())),
    );
    for request in batch {
        input.send(request.clone()).await.expect("a request");
    }
    drop(input);
    tokio::time::timeout(TIMEOUT, worker.run(std::future::pending()))
        .await
        .expect("the crawler ends once nobody sends it anything");
    stats.snapshot()
}

/// PostgreSQL's address.
pub(super) async fn server(database: &Database) -> SocketAddr {
    let options = &database.options;
    tokio::net::lookup_host((options.get_host(), options.get_port()))
        .await
        .expect("look up PostgreSQL")
        .next()
        .expect("PostgreSQL's address")
}

/// Connections of a crawler with this name, all through the proxy.
pub(super) fn pool_through(proxy: &CommitProxy, database: &Database, name: &str) -> PgPool {
    let options = (database.crawler_options.clone())
        .host(&proxy.address.ip().to_string())
        .port(proxy.address.port())
        .ssl_mode(PgSslMode::Disable)
        .application_name(name);
    PgPoolOptions::new()
        .max_connections(2)
        .connect_lazy_with(options)
}

/// A torrent with two files, as another peer sent it.
pub(super) fn torrent(marker: &str) -> DhtPersistTorrentRequest {
    let name = format!("Synthetic Story {marker}");
    let mut raw = b"d5:filesl".to_vec();
    for (path, length) in [("story.mkv", 4_096), ("story.srt", 512)] {
        raw.extend_from_slice(
            format!("d6:lengthi{length}e4:pathl{}:{path}ee", path.len()).as_bytes(),
        );
    }
    raw.extend_from_slice(
        format!(
            "e4:name{}:{name}12:piece lengthi16384e6:pieces20:",
            name.len()
        )
        .as_bytes(),
    );
    raw.extend_from_slice(&[7; 20]);
    raw.push(b'e');
    request(&raw)
}

/// The torrent with this info dictionary.
pub(super) fn request(raw_info: &[u8]) -> DhtPersistTorrentRequest {
    request_as(Sha1::digest(raw_info).into(), raw_info)
}

pub(super) fn request_as(hash: [u8; 20], raw_info: &[u8]) -> DhtPersistTorrentRequest {
    DhtPersistTorrentRequest {
        info_hash: Id20::from_slice(&hash).expect("20 bytes"),
        source_node_addr: SocketAddr::from((Ipv4Addr::new(192, 0, 2, 1), 6_881)),
        meta_info: Arc::new(
            CheckedInfo::new(hash, raw_info)
                .and_then(CheckedInfo::admit)
                .expect("a torrent that may be saved")
                .into(),
        ),
    }
}

pub(super) fn hashes(torrents: &[DhtPersistTorrentRequest]) -> Vec<String> {
    torrents
        .iter()
        .map(|torrent| hex(torrent.info_hash))
        .collect()
}
