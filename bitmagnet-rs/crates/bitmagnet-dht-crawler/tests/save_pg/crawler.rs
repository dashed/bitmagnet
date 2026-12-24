//! The part of the crawler that saves torrents: the real
//! [`DhtPersistTorrentWorker`] with its real PostgreSQL adapters.
//!
//! All its connections go through [`CommitProxy`], which holds each `BEGIN` until
//! the test lets it go, and each `COMMIT` until the test says how it ends.

use std::net::{Ipv4Addr, SocketAddr};
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bitmagnet_dht::{dht_scrape_channel, DhtScrapeReceiver, Id20};
use bitmagnet_dht_crawler::{
    dht_persist_torrent_channel, DhtPersistTorrentInput, DhtPersistTorrentRequest,
    DhtPersistTorrentWorker, DhtPersistTorrentWorkerConfig, DhtPersistTorrentWorkerExit,
    DhtPersistTorrentWorkerStats, DhtPersistTorrentWorkerStatsHandle, DhtTorrentPlanConfig,
    PgDhtTorrentBatchWriter, PgDhtTorrentV2Lookup,
};
use bitmagnet_metainfo::parse_info_bytes;
use sha1::{Digest as _, Sha1};
use sqlx::postgres::{PgPoolOptions, PgSslMode};
use tokio::task::JoinHandle;

use super::commit_proxy::{Begin, CommitProxy, Fate, Held};
use super::database::{hex, Database};

const TIMEOUT: Duration = Duration::from_secs(60);

/// The crawler lists at most this many files of a torrent.
pub(super) const FILES: u64 = 3;

/// Where a crawler has stopped.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Stop {
    /// Its statements have run, and its `COMMIT` is held.
    Commits,
    /// It waits for a transaction that another crawler has left open.
    Waits,
    /// An attempt has failed, and it is about to begin the next one.
    Rests,
    /// Its batch has ended, and this is what it counted.
    Ended(Answer),
}

/// What the crawler made of a batch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Answer {
    Saved,
    Rejected,
    Unknown,
}

pub(super) struct Crawler {
    /// As PostgreSQL knows it.
    pub(super) name: String,
    proxy: CommitProxy,
    held: Option<Held>,
    begin: Option<Begin>,
    input: DhtPersistTorrentInput,
    batch_limit: usize,
    /// The torrents of the batch that it has.
    batch: usize,
    scrapes: DhtScrapeReceiver,
    scraped: usize,
    counted: DhtPersistTorrentWorkerStats,
    stats: DhtPersistTorrentWorkerStatsHandle,
    task: JoinHandle<DhtPersistTorrentWorkerExit>,
}

impl Crawler {
    /// A crawler that saves as soon as it has this many requests.
    pub(super) async fn start(database: &Database, name: &str, batch_limit: usize) -> Self {
        let options = database.options.clone();
        let server: SocketAddr = tokio::net::lookup_host((options.get_host(), options.get_port()))
            .await
            .expect("look up PostgreSQL")
            .next()
            .expect("PostgreSQL's address");
        let proxy = CommitProxy::before_transactions(server).await;
        let name = format!("crawler {name}");
        let pool = PgPoolOptions::new().max_connections(2).connect_lazy_with(
            options
                .host(&proxy.address.ip().to_string())
                .port(proxy.address.port())
                .ssl_mode(PgSslMode::Disable)
                .application_name(&name),
        );
        let (input, requests) = dht_persist_torrent_channel();
        let (scrape, scrapes) = dht_scrape_channel();
        let (worker, stats) = DhtPersistTorrentWorker::with_config(
            requests,
            scrape,
            Arc::new(PgDhtTorrentV2Lookup::new(pool.clone())),
            Arc::new(PgDhtTorrentBatchWriter::new(pool).with_pause(Duration::from_millis(1))),
            DhtPersistTorrentWorkerConfig {
                batch_limit: NonZeroUsize::new(batch_limit).expect("a batch"),
                batch_interval: Duration::from_secs(3_600),
                plan_config: DhtTorrentPlanConfig {
                    save_pieces: true,
                    save_files_threshold: FILES,
                },
                ..DhtPersistTorrentWorkerConfig::default()
            },
        );
        Self {
            name,
            proxy,
            held: None,
            begin: None,
            input,
            batch_limit,
            batch: 0,
            scrapes,
            scraped: 0,
            counted: DhtPersistTorrentWorkerStats::default(),
            stats,
            task: tokio::spawn(worker.run(std::future::pending())),
        }
    }

    /// Hands it a batch, and lets it run until it stops.
    pub(super) async fn save(
        &mut self,
        database: &Database,
        torrents: &[DhtPersistTorrentRequest],
    ) -> Stop {
        assert!(self.held.is_none(), "it has a batch already");
        assert!((1..=self.batch_limit).contains(&torrents.len()));
        self.batch = torrents.len();
        // It saves once it has `batch_limit` requests, and drops repeated ones.
        for request in torrents.iter().cycle().take(self.batch_limit) {
            self.input
                .send(request.clone())
                .await
                .expect("the crawler takes requests");
        }
        assert_eq!(self.go_on(database).await, Stop::Rests, "before it begins");
        self.again(database).await
    }

    /// Lets it begin the next attempt, and run until it stops.
    pub(super) async fn again(&mut self, database: &Database) -> Stop {
        self.begin.take().expect("it is about to begin").go();
        self.go_on(database).await
    }

    /// Lets it run until it commits, waits, has failed or has ended its batch.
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
            if let Some(answer) = self.answer() {
                return Stop::Ended(answer);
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

    /// What it counted for its batch, once the batch has ended.
    fn answer(&mut self) -> Option<Answer> {
        let now = self.stats.snapshot();
        let since = |count: fn(&DhtPersistTorrentWorkerStats) -> u64| {
            usize::try_from(count(&now) - count(&self.counted)).expect("a count")
        };
        while self.scrapes.try_recv().is_ok() {
            self.scraped += 1;
        }
        let ended = since(|stats| stats.writer_successes)
            + since(|stats| stats.writer_rejections)
            + since(|stats| stats.writer_outcomes_unknown);
        if ended == 0 {
            return None;
        }
        let outcomes = (
            since(|stats| stats.projected_persisted),
            since(|stats| stats.writer_rejected_projected),
            since(|stats| stats.writer_outcome_unknown_projected),
        );
        let scrapes_ended = since(|stats| stats.scrape_sent)
            + since(|stats| stats.scrape_suppressed_writer_rejected)
            + since(|stats| stats.scrape_suppressed_writer_unknown);
        if scrapes_ended < self.batch {
            return None;
        }
        assert_eq!(ended, 1, "one batch, one end: {now:?}");
        let batch = self.batch;
        let answer = match outcomes {
            (saved, 0, 0) if saved == batch => Answer::Saved,
            (0, rejected, 0) if rejected == batch => Answer::Rejected,
            (0, 0, unknown) if unknown == batch => Answer::Unknown,
            other => panic!("a batch of {batch} is counted as {other:?}"),
        };
        while self.scrapes.try_recv().is_ok() {
            self.scraped += 1;
        }
        // It asks for the peers of the torrents that it knows are saved.
        let expected = if answer == Answer::Saved { batch } else { 0 };
        assert_eq!(self.scraped, expected, "scrapes after {answer:?}");
        (self.scraped, self.counted) = (0, now);
        Some(answer)
    }

    /// Ends it as `SIGKILL` would: at once, with all its connections.
    pub(super) async fn kill(self, database: &Database) {
        self.task.abort();
        let _ = self.task.await;
        self.proxy.cut().await;
        database.no_transaction_of(&self.name).await;
    }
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
        meta_info: Arc::new(parse_info_bytes(hash, raw_info).expect("valid metainfo")),
    }
}

pub(super) fn hashes(torrents: &[DhtPersistTorrentRequest]) -> Vec<String> {
    torrents
        .iter()
        .map(|torrent| hex(torrent.info_hash))
        .collect()
}
