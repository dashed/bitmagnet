//! Keeps a search index equal to PostgreSQL, from inside the process that serves it.
//!
//! The follower shares the server's single Tantivy `IndexWriter`: Tantivy takes one
//! writer lock per index directory, so a separate follower process could not run.
//!
//! ## The watermark
//!
//! The watermark is a time in a file, and it promises that **the index has every
//! change up to that time**. In a server, only [`Follower`] writes it. A tick takes the
//! window `(watermark, now - lag]`, reads the rows that name changed torrents in
//! pages ([`read_changed_torrent_keys`]), and hands them, a batch at a time, to
//! [`FollowedIndex::refresh`]. That reads what PostgreSQL holds for those torrents
//! *now*, so it does not matter which table named a torrent, how often, or in what
//! order: a row in `deleted_torrents` removes the documents of a torrent that is
//! gone, and rebuilds those of one that came back. Only when no page is left does
//! the watermark move, to the end of the window.
//!
//! Old rows of `deleted_torrents` get pruned, by programs that don't know who has read
//! them. An index that is further behind has missed a deletion and would keep the
//! torrent for good. So PostgreSQL remembers how far it was pruned (migration 44), and
//! [`Checkpoint::advance`] looks there before it moves the watermark. If a deletion is
//! gone, the tick fails and says that a new index is needed. The watermark stays where
//! it is and ages, like that of any index that is behind.
//!
//! An error or a kill leaves the watermark where it was, and the next tick applies
//! the same window again, to the same effect. Memory is bounded by one page of keys
//! and one batch of torrents, however large the window is.
//!
//! ## What it does not see
//!
//! * **Late commits.** A row has the time at which its transaction began, or the time
//!   on its writer's clock. If it becomes visible more than the lag after that, its
//!   window may be gone, and it is missed until the torrent changes again.
//! * **Pruned deletions, before migration 44.** The follower goes on, and its log says
//!   that it can't tell whether it has missed one.
//! * **Changes to `content` alone**, such as a new title, which also write no row
//!   for the torrents that show it.
//!
//! ## An index that lags or is wrong
//!
//! `search_follow_watermark_age_seconds` and the health check's `watermark_epoch`
//! show the lag. A backlog drains by itself, in windows of at most
//! [`FollowConfig::max_window_secs`]. To apply changes again, stop the server and
//! write an older epoch into the watermark file. That costs one read and one commit
//! per batch, and is enough unless deletions since then have been pruned. If they
//! have, which the follower then says, or if the watermark is lost, build the index
//! again: `bitmagnet-backfill` into an empty directory also writes the watermark that
//! belongs to it.

use std::collections::BTreeMap;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use anyhow::{bail, Context};
use bitmagnet_common::backoff::next_round_secs;
use bitmagnet_db::{
    admit_compatibility_generation, connect, deletions_after, read_changed_torrent_keys,
    stream_torrents_for_index_info_hashes, BinaryCompatibility, ChangeSource, CompatibilityRecord,
    DbConfig, DeletionsAfter, PgPool, TorrentForIndex,
};
use bitmagnet_model::{BlobFile, InfoHash};
use tracing::{info, warn};

use crate::proto::TorrentDocument;
use crate::server::{SearchServer, TorrentDocumentReplacement};
use crate::transform::build_document;
use crate::watermark::{current_epoch, read_watermark, write_watermark};
use crate::writer::OnDisk;

pub const DEFAULT_FOLLOW_INTERVAL_SECS: u64 = 15;
pub const DEFAULT_CARVE_LAG_SECS: i64 = 30;
pub const DEFAULT_FOLLOW_MAX_WINDOW_SECS: i64 = 3600;
pub const DEFAULT_FOLLOW_BATCH_SIZE: usize = 1000;
pub const DEFAULT_KEY_PAGE_SIZE: i64 = 100_000;
const DEFAULT_WATERMARK_FILE_NAME: &str = "watermark";

/// Follow-loop runtime configuration, normally built from CLI flags/env.
#[derive(Debug, Clone)]
pub struct FollowConfig {
    /// Optional PostgreSQL DSN override. Empty means use `BITMAGNET_POSTGRES_*`.
    pub postgres_dsn: String,
    /// Steady-state poll interval.
    pub interval_secs: u64,
    /// Commit-visibility lag for the upper bound of each carve window. It must be
    /// longer than any transaction that writes torrents takes to commit.
    pub carve_lag_secs: i64,
    /// Maximum epoch-second width for a single carved follow window.
    pub max_window_secs: i64,
    /// How many changed torrents are refreshed and committed at a time.
    pub batch_size: usize,
    /// How many rows that name changed torrents are read at a time. They are small,
    /// and each read sorts all rows that have the same time, so make this large.
    pub key_page_size: i64,
    /// Atomic sidecar watermark file. The serving binary resolves an omitted
    /// flag/env value to `<index-path>/watermark`.
    pub watermark_file: PathBuf,
}

impl FollowConfig {
    #[must_use]
    fn normalized(mut self) -> Self {
        self.interval_secs = self.interval_secs.max(1);
        self.carve_lag_secs = self.carve_lag_secs.max(1);
        self.max_window_secs = self.max_window_secs.max(1);
        self.batch_size = self.batch_size.max(1);
        self.key_page_size = self.key_page_size.max(1);
        self
    }
}

impl Default for FollowConfig {
    fn default() -> Self {
        Self {
            postgres_dsn: String::new(),
            interval_secs: DEFAULT_FOLLOW_INTERVAL_SECS,
            carve_lag_secs: DEFAULT_CARVE_LAG_SECS,
            max_window_secs: DEFAULT_FOLLOW_MAX_WINDOW_SECS,
            batch_size: DEFAULT_FOLLOW_BATCH_SIZE,
            key_page_size: DEFAULT_KEY_PAGE_SIZE,
            watermark_file: PathBuf::from(DEFAULT_WATERMARK_FILE_NAME),
        }
    }
}

/// The watermark file of the index at `index_path`, unless another one is named.
#[must_use]
pub fn resolve_watermark_file(index_path: &Path, explicit: Option<&Path>) -> PathBuf {
    explicit.map_or_else(
        || index_path.join(DEFAULT_WATERMARK_FILE_NAME),
        Path::to_path_buf,
    )
}

/// A backfill's watermark lies this far before its start, for the transactions that
/// were open then. Applying an hour again costs little next to the backfill.
const BACKFILL_OVERLAP_SECS: i64 = 3600;

/// Give an index that a backfill has built the watermark that is true of it, and say
/// whether there is one. `_last_commit` shows that the index is on disk before that.
///
/// Only a backfill that began at `started_at` with no documents, and read every row
/// since, knows that it has every earlier change. One that was limited or resumed
/// misses rows, and one over an older index keeps the documents of torrents that
/// were deleted meanwhile. Those leave the file as it is.
///
/// # Errors
/// Returns an error if the watermark file cannot be written.
pub fn seed_watermark(
    file: &Path,
    started_at: i64,
    from_nothing: bool,
    read_every_row: bool,
    _last_commit: &OnDisk,
) -> anyhow::Result<bool> {
    let is_whole = from_nothing && read_every_row;
    if is_whole {
        write_watermark(file, started_at.saturating_sub(BACKFILL_OVERLAP_SECS))
            .context("seeding the follow watermark")?;
    }
    Ok(is_whole)
}

/// One lagged follow window.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct FollowWindow {
    since: i64,
    until: i64,
}

/// An index that a [`Follower`] keeps equal to PostgreSQL.
pub trait FollowedIndex: Send + Sync + 'static {
    /// The tables whose rows can change this index's documents.
    const SOURCES: &'static [ChangeSource];

    /// Make the documents of these torrents what PostgreSQL holds for them now, and
    /// none for a torrent that is gone. When this returns, the change is on disk
    /// and searches see it. A hash may be given twice.
    fn refresh(
        &self,
        pool: &PgPool,
        info_hashes: &[InfoHash],
    ) -> impl Future<Output = anyhow::Result<Refreshed>> + Send;

    /// Report the watermark to the outside.
    fn set_watermark_epoch(&self, epoch: i64);
}

/// What a [`FollowedIndex::refresh`] did.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct Refreshed {
    /// Torrents that have documents now, and how many documents.
    pub present: u64,
    pub documents: u64,
    /// Torrents that have none.
    pub absent: u64,
    pub blob_errors: u64,
    pub info_hash_decode_skips: u64,
}

/// Counters of one window, for the log.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
struct FollowStats {
    batches: u64,
    /// Rows of `torrents` and `torrent_contents` whose torrent has documents.
    upserts: u64,
    documents: u64,
    /// Rows of `deleted_torrents` whose torrent has no documents ..
    deletes: u64,
    /// .. and those whose torrent came back.
    readded: u64,
    /// Rows of the other tables whose torrent has no documents.
    skips: u64,
    blob_errors: u64,
    info_hash_decode_skips: u64,
}

impl FollowStats {
    fn add(&mut self, source: ChangeSource, batch: Refreshed) {
        self.batches += 1;
        self.documents += batch.documents;
        self.blob_errors += batch.blob_errors;
        self.info_hash_decode_skips += batch.info_hash_decode_skips;
        let (present, absent) = match source {
            ChangeSource::Deleted => (&mut self.readded, &mut self.deletes),
            ChangeSource::Torrents | ChangeSource::Contents => (&mut self.upserts, &mut self.skips),
        };
        *present += batch.present;
        *absent += batch.absent;
    }
}

/// The watermark: in its file, and as the loop last read or wrote it.
#[derive(Debug)]
struct Checkpoint {
    file: PathBuf,
    epoch: i64,
    /// What the last look said about the deletions after it, if there was one.
    deletions: Option<DeletionsAfter>,
}

impl Checkpoint {
    /// Without a file, begin at `start`. A file that cannot be read is an error: to
    /// begin at `start` would skip every change since the time it held.
    fn open(file: &Path, start: i64) -> anyhow::Result<Self> {
        let epoch = match read_watermark(file)? {
            Some(epoch) => epoch,
            None => {
                write_watermark(file, start).context("initializing the search watermark")?;
                start
            }
        };
        Ok(Self {
            file: file.to_owned(),
            epoch,
            deletions: None,
        })
    }

    /// Fails if a deletion after the watermark was pruned.
    async fn look_for_missed_deletions(&mut self, pool: &PgPool) -> anyhow::Result<()> {
        let deletions = deletions_after(pool, self.epoch)
            .await
            .context("looking for pruned deletions")?;
        if deletions == DeletionsAfter::Unknown && self.deletions != Some(DeletionsAfter::Unknown) {
            warn!(
                "PostgreSQL has not migration 44, so this follower can't tell whether deletions \
                 were pruned that the index has not read"
            );
        }
        self.deletions = Some(deletions.clone());
        if let DeletionsAfter::Pruned { up_to } = deletions {
            bail!(
                "deletions up to {up_to} were pruned, and this index has not read those after \
                 its watermark ({}). It can have torrents that are gone, and needs to be built \
                 again, by a backfill into an empty directory",
                self.epoch
            );
        }
        Ok(())
    }

    /// [`Follower::follow_window`] calls this, once the index has the whole window.
    ///
    /// Deletions can be pruned while the window is read. A look before that, however
    /// late, would leave a gap, so the look belongs to this step.
    async fn advance(&mut self, pool: &PgPool, epoch: i64) -> anyhow::Result<()> {
        self.look_for_missed_deletions(pool).await?;
        write_watermark(&self.file, epoch).context("writing the search watermark")?;
        self.epoch = epoch;
        Ok(())
    }
}

/// Applies PostgreSQL's changes to an index, window by window, and owns the
/// watermark that says how far it got.
#[must_use = "it follows nothing until it runs"]
pub struct Follower<I> {
    pool: PgPool,
    index: I,
    config: FollowConfig,
    checkpoint: Checkpoint,
    consecutive_failures: u32,
}

impl<I: FollowedIndex> Follower<I> {
    /// Connects to the PostgreSQL that `config` names.
    ///
    /// # Errors
    /// Returns an error for a bad DSN, or a watermark file that cannot be read or written.
    pub async fn connect(config: FollowConfig, index: I) -> anyhow::Result<Self> {
        let mut db_config = DbConfig::from_env().context("reading postgres config from env")?;
        if !config.postgres_dsn.is_empty() {
            db_config.dsn = config.postgres_dsn.clone();
        }
        let pool = connect(&db_config)
            .await
            .context("connecting to postgres")?;
        Self::new(pool, index, config)
    }

    /// # Errors
    /// Returns an error if the watermark file cannot be read, or a new one written.
    pub fn new(pool: PgPool, index: I, config: FollowConfig) -> anyhow::Result<Self> {
        let config = config.normalized();
        let start = lagged_until(current_epoch(), config.carve_lag_secs);
        let checkpoint = Checkpoint::open(&config.watermark_file, start)?;
        index.set_watermark_epoch(checkpoint.epoch);
        Ok(Self {
            pool,
            index,
            config,
            checkpoint,
            consecutive_failures: 0,
        })
    }

    /// Keeps the index equal to PostgreSQL, and never ends. An error ends its tick and is logged, and
    /// the next one comes after an exponential backoff.
    pub async fn run(mut self) {
        info!(
            watermark_epoch = self.checkpoint.epoch,
            watermark_age_secs = self.watermark_age(),
            interval_secs = self.config.interval_secs,
            carve_lag_secs = self.config.carve_lag_secs,
            max_window_secs = self.config.max_window_secs,
            batch_size = self.config.batch_size,
            key_page_size = self.config.key_page_size,
            watermark_file = %self.config.watermark_file.display(),
            "search follow loop starting"
        );
        loop {
            let pause = self.step(current_epoch()).await;
            #[expect(
                clippy::disallowed_methods,
                reason = "the interval, or the shared wait after a failure"
            )]
            tokio::time::sleep(pause).await;
        }
    }

    /// One tick at the time `now_epoch`. Returns how long to wait for the next.
    pub async fn step(&mut self, now_epoch: i64) -> Duration {
        let Some(window) = carve_window(
            self.checkpoint.epoch,
            now_epoch,
            self.config.carve_lag_secs,
            self.config.max_window_secs,
        ) else {
            info!(
                watermark_epoch = self.checkpoint.epoch,
                watermark_age_secs = self.watermark_age(),
                "search follow watermark current"
            );
            return Duration::from_secs(self.config.interval_secs);
        };
        let backlog_remaining = window_has_backlog(window, now_epoch, self.config.carve_lag_secs);

        let started = Instant::now();
        match self.follow_window(window).await {
            Ok(stats) => {
                self.consecutive_failures = 0;
                info!(
                    since = window.since,
                    until = window.until,
                    batches = stats.batches,
                    upserts = stats.upserts,
                    documents = stats.documents,
                    deletes = stats.deletes,
                    readded = stats.readded,
                    skips = stats.skips,
                    blob_errors = stats.blob_errors,
                    info_hash_decode_skips = stats.info_hash_decode_skips,
                    backlog_remaining,
                    watermark_epoch = self.checkpoint.epoch,
                    watermark_age_secs = self.watermark_age(),
                    duration_ms = started.elapsed().as_millis() as u64,
                    "search follow tick complete"
                );
            }
            Err(error) => {
                self.consecutive_failures = self.consecutive_failures.saturating_add(1);
                warn!(
                    error = format!("{error:#}"),
                    since = window.since,
                    until = window.until,
                    consecutive_failures = self.consecutive_failures,
                    backoff_secs =
                        next_round_secs(self.config.interval_secs, self.consecutive_failures),
                    watermark_epoch = self.checkpoint.epoch,
                    watermark_age_secs = self.watermark_age(),
                    duration_ms = started.elapsed().as_millis() as u64,
                    "search follow tick failed; backing off"
                );
            }
        }
        Duration::from_secs(follow_sleep_secs(
            self.config.interval_secs,
            self.consecutive_failures,
            backlog_remaining,
        ))
    }

    /// Bring every change of the window into the index, and then, and only then,
    /// move the watermark to its end.
    async fn follow_window(&mut self, window: FollowWindow) -> anyhow::Result<FollowStats> {
        // Only to save the work: without this, each try reads the window in vain.
        self.checkpoint
            .look_for_missed_deletions(&self.pool)
            .await?;
        let mut stats = FollowStats::default();
        for &source in I::SOURCES {
            let mut after = None;
            loop {
                let page = read_changed_torrent_keys(
                    &self.pool,
                    source,
                    window.since,
                    window.until,
                    after.as_ref(),
                    self.config.key_page_size,
                )
                .await
                .with_context(|| format!("reading changes ({source:?})"))?;
                if page.is_empty() {
                    break;
                }
                for batch in page.chunks(self.config.batch_size) {
                    let info_hashes: Vec<InfoHash> =
                        batch.iter().map(|key| key.info_hash).collect();
                    let refreshed = self
                        .index
                        .refresh(&self.pool, &info_hashes)
                        .await
                        .with_context(|| format!("refreshing changed torrents ({source:?})"))?;
                    stats.add(source, refreshed);
                }
                after = page.into_iter().last();
            }
        }
        self.checkpoint.advance(&self.pool, window.until).await?;
        self.index.set_watermark_epoch(window.until);
        Ok(stats)
    }

    /// Verify that this follower's binary compatibility generation is admitted by PostgreSQL.
    ///
    /// Fails closed if the database compatibility generation has moved ahead of what this
    /// follower supports, preventing a stale follower from advancing its watermark silently.
    ///
    /// # Errors
    /// Returns an error if PostgreSQL is unreachable, inconsistent, or at a newer generation.
    pub async fn admit_compatibility(&self) -> anyhow::Result<CompatibilityRecord> {
        let binary = BinaryCompatibility::retired_ready("bitmagnet-search-follower", true, true);
        admit_compatibility_generation(&self.pool, &binary)
            .await
            .context("checking follower database compatibility generation")
    }

    /// What the last look said about the deletions after the watermark. `None` before the
    /// first one.
    #[must_use]
    pub fn deletions(&self) -> Option<&DeletionsAfter> {
        self.checkpoint.deletions.as_ref()
    }

    fn watermark_age(&self) -> i64 {
        current_epoch().saturating_sub(self.checkpoint.epoch).max(0)
    }
}

/// Rows of `torrent_contents` read at a time. A batch of torrents is refreshed as
/// one commit, so all its documents are in memory at once, but not its file blobs.
const CONTENTS_PAGE: i64 = 1000;

impl FollowedIndex for SearchServer {
    const SOURCES: &'static [ChangeSource] = &[
        ChangeSource::Deleted,
        ChangeSource::Torrents,
        ChangeSource::Contents,
    ];

    async fn refresh(&self, pool: &PgPool, info_hashes: &[InfoHash]) -> anyhow::Result<Refreshed> {
        let mut done = Refreshed::default();
        let replacements = read_replacements(pool, info_hashes, &mut done).await?;
        for replacement in &replacements {
            if replacement.documents.is_empty() {
                done.absent += 1;
            } else {
                done.present += 1;
                done.documents += replacement.documents.len() as u64;
            }
        }
        self.apply_follow_batch(&replacements)
            .await
            .context("committing refreshed torrents")?;
        Ok(done)
    }

    fn set_watermark_epoch(&self, epoch: i64) {
        SearchServer::set_watermark_epoch(self, epoch);
    }
}

/// The documents of each of these torrents, as PostgreSQL has them now.
async fn read_replacements(
    pool: &PgPool,
    info_hashes: &[InfoHash],
    done: &mut Refreshed,
) -> anyhow::Result<Vec<TorrentDocumentReplacement>> {
    let mut docs_by_hash: BTreeMap<InfoHash, Vec<TorrentDocument>> = info_hashes
        .iter()
        .map(|info_hash| (*info_hash, Vec::new()))
        .collect();
    let mut cursor: Option<String> = None;
    loop {
        let page = stream_torrents_for_index_info_hashes(
            pool,
            info_hashes,
            cursor.as_deref(),
            CONTENTS_PAGE,
        )
        .await
        .context("reading scoped torrent_contents page")?;
        done.info_hash_decode_skips += page.skipped_info_hash_decodes;
        for row in &page {
            let files = decode_files(row, done);
            docs_by_hash
                .entry(row.info_hash)
                .or_default()
                .push(build_document(row, &files));
        }
        match page.last_seen_id {
            Some(last_seen_id) => cursor = Some(last_seen_id),
            None => break,
        }
    }
    Ok(docs_by_hash
        .into_iter()
        .map(|(info_hash, documents)| TorrentDocumentReplacement {
            info_hash: info_hash.as_slice().to_vec(),
            documents,
        })
        .collect())
}

fn decode_files(row: &TorrentForIndex, done: &mut Refreshed) -> Vec<BlobFile> {
    match row.files() {
        Ok(files) => files,
        Err(error) => {
            done.blob_errors += 1;
            warn!(info_hash = %row.info_hash, %error, "skipping undecodable file blob");
            Vec::new()
        }
    }
}

/// Compute the next lagged carve window, capped to a bounded width. Returns `None` until lagged now has
/// moved beyond the durable watermark.
fn carve_window(
    watermark: i64,
    now_epoch: i64,
    carve_lag_secs: i64,
    max_window_secs: i64,
) -> Option<FollowWindow> {
    let lagged_until = lagged_until(now_epoch, carve_lag_secs);
    let max_until = watermark.saturating_add(max_window_secs.max(1));
    let until = lagged_until.min(max_until);
    (until > watermark).then_some(FollowWindow {
        since: watermark,
        until,
    })
}

fn lagged_until(now_epoch: i64, carve_lag_secs: i64) -> i64 {
    let lag = carve_lag_secs.max(0);
    now_epoch.saturating_sub(lag).max(0)
}

fn window_has_backlog(window: FollowWindow, now_epoch: i64, carve_lag_secs: i64) -> bool {
    window.until < lagged_until(now_epoch, carve_lag_secs)
}

/// Seconds to sleep after a tick. A successful capped window should immediately
/// carve the next backlog slice; failures still use exponential backoff.
fn follow_sleep_secs(
    interval_secs: u64,
    consecutive_failures: u32,
    backlog_remaining: bool,
) -> u64 {
    if consecutive_failures == 0 && backlog_remaining {
        0
    } else {
        next_round_secs(interval_secs, consecutive_failures)
    }
}

#[cfg(test)]
mod tests {
    use super::{
        carve_window, follow_sleep_secs, seed_watermark, window_has_backlog, Checkpoint,
        FollowWindow, BACKFILL_OVERLAP_SECS, DEFAULT_FOLLOW_MAX_WINDOW_SECS,
    };
    use crate::watermark::read_watermark;
    use crate::writer::commit;

    #[test]
    fn only_a_whole_backfill_from_nothing_seeds_a_watermark() {
        let dir = tempfile::tempdir().expect("a directory");
        let file = dir.path().join("watermark");
        let index = tantivy::Index::create_in_ram(crate::schema::build_schema());
        let on_disk = commit(&mut crate::index::writer(&index).unwrap()).unwrap();
        let seed = |from_nothing, read_every_row| {
            seed_watermark(&file, 1_700_000_000, from_nothing, read_every_row, &on_disk).unwrap()
        };
        for (from_nothing, read_every_row) in [(false, false), (true, false), (false, true)] {
            assert!(!seed(from_nothing, read_every_row));
            assert_eq!(read_watermark(&file).unwrap(), None);
        }
        assert!(seed(true, true));
        let seeded = 1_700_000_000 - BACKFILL_OVERLAP_SECS;
        assert_eq!(read_watermark(&file).unwrap(), Some(seeded));
    }

    #[test]
    fn a_checkpoint_without_a_file_begins_at_the_start_and_writes_it() {
        let dir = tempfile::tempdir().expect("a directory");
        let file = dir.path().join("watermark");
        assert_eq!(
            Checkpoint::open(&file, 1_700_000_000).unwrap().epoch,
            1_700_000_000
        );
        // The next start does not move it.
        assert_eq!(
            Checkpoint::open(&file, 1_800_000_000).unwrap().epoch,
            1_700_000_000
        );
    }

    /// To begin at the present instead would skip every change since the lost time.
    #[test]
    fn a_checkpoint_that_cannot_be_read_is_an_error_and_stays() {
        let dir = tempfile::tempdir().expect("a directory");
        let file = dir.path().join("watermark");
        for spoiled in ["", "soon"] {
            std::fs::write(&file, spoiled).expect("spoil the file");
            assert!(
                Checkpoint::open(&file, 1_700_000_000).is_err(),
                "{spoiled:?}"
            );
            assert_eq!(std::fs::read_to_string(&file).unwrap(), spoiled);
        }
        std::fs::remove_file(&file).unwrap();
        std::fs::create_dir(&file).expect("a directory in its place");
        assert!(Checkpoint::open(&file, 1_700_000_000).is_err());
    }

    #[test]
    fn carve_window_uses_lagged_now_and_waits_when_not_ready() {
        assert_eq!(
            carve_window(100, 129, 30, DEFAULT_FOLLOW_MAX_WINDOW_SECS),
            None
        );
        assert_eq!(
            carve_window(100, 130, 30, DEFAULT_FOLLOW_MAX_WINDOW_SECS),
            None,
            "the window is half-open and only advances when until > watermark"
        );
        assert_eq!(
            carve_window(100, 131, 30, DEFAULT_FOLLOW_MAX_WINDOW_SECS),
            Some(FollowWindow {
                since: 100,
                until: 101
            })
        );
    }

    #[test]
    fn carve_window_saturates_lagged_now_at_zero() {
        assert_eq!(
            carve_window(0, 10, 30, DEFAULT_FOLLOW_MAX_WINDOW_SECS),
            None
        );
        assert_eq!(
            carve_window(0, 31, 30, DEFAULT_FOLLOW_MAX_WINDOW_SECS),
            Some(FollowWindow { since: 0, until: 1 })
        );
    }

    #[test]
    fn carve_window_caps_huge_since_gap() {
        assert_eq!(
            carve_window(100, 10_000, 30, 3_600),
            Some(FollowWindow {
                since: 100,
                until: 3_700
            })
        );
    }

    #[test]
    fn capped_windows_advance_consecutively_across_backlog() {
        let now = 10_000;
        let lag = 30;
        let max_window = 3_600;

        let first = carve_window(0, now, lag, max_window).expect("first window");
        assert_eq!(
            first,
            FollowWindow {
                since: 0,
                until: 3_600
            }
        );
        assert!(window_has_backlog(first, now, lag));

        let second = carve_window(first.until, now, lag, max_window).expect("second window");
        assert_eq!(
            second,
            FollowWindow {
                since: 3_600,
                until: 7_200
            }
        );
        assert!(window_has_backlog(second, now, lag));

        let third = carve_window(second.until, now, lag, max_window).expect("third window");
        assert_eq!(
            third,
            FollowWindow {
                since: 7_200,
                until: 9_970
            }
        );
        assert!(!window_has_backlog(third, now, lag));
    }

    #[test]
    fn capped_window_success_skips_full_interval_sleep() {
        assert_eq!(follow_sleep_secs(15, 0, true), 0);
        assert_eq!(follow_sleep_secs(15, 0, false), 15);
        assert_eq!(
            follow_sleep_secs(15, 2, true),
            30,
            "failed ticks still use backoff even when backlog remains"
        );
    }
}

#[cfg(kani)]
mod proofs {
    use super::*;

    #[kani::proof]
    fn carve_window_leaves_no_gap_respects_lag_and_bounds_width() {
        let watermark: i64 = kani::any();
        let now_epoch: i64 = kani::any();
        let carve_lag_secs: i64 = kani::any();
        let max_window_secs: i64 = kani::any();

        let lagged = lagged_until(now_epoch, carve_lag_secs);
        assert!(lagged >= 0, "lagged_until must never be negative");
        assert!(
            lagged <= now_epoch.max(0),
            "lagged_until must never exceed clamped now_epoch"
        );

        let window = carve_window(watermark, now_epoch, carve_lag_secs, max_window_secs);
        assert!(
            window.is_some() == (lagged > watermark),
            "carve_window returns Some iff lagged_until exceeds watermark"
        );

        if let Some(w) = window {
            assert!(
                w.since == watermark,
                "window must begin exactly at watermark"
            );
            assert!(
                w.until > w.since,
                "window must advance strictly past watermark"
            );
            assert!(w.until <= lagged, "window must never cross lagged_until");
            let cap = max_window_secs.max(1);
            assert!(
                w.until.saturating_sub(w.since) <= cap,
                "window width must not exceed max_window_secs"
            );

            let has_backlog = window_has_backlog(w, now_epoch, carve_lag_secs);
            assert!(
                has_backlog == (w.until < lagged),
                "backlog exists iff window ends strictly before lagged_until"
            );
            if has_backlog {
                let next = carve_window(w.until, now_epoch, carve_lag_secs, max_window_secs)
                    .expect("remaining backlog must carve a consecutive next window");
                assert!(
                    next.since == w.until,
                    "consecutive windows must leave no gap"
                );
                assert!(
                    next.until > w.until,
                    "consecutive backlog window must strictly advance"
                );
            }
        }

        kani::cover!(window.is_none());
        kani::cover!(window.is_some_and(|w| !window_has_backlog(w, now_epoch, carve_lag_secs)));
        kani::cover!(window.is_some_and(|w| window_has_backlog(w, now_epoch, carve_lag_secs)));
    }

    #[kani::proof]
    fn follow_sleep_secs_drains_backlog_immediately_only_after_success() {
        let interval_secs: u64 = kani::any();
        let consecutive_failures: u32 = kani::any();
        let backlog_remaining: bool = kani::any();
        kani::assume(interval_secs >= 1 && interval_secs <= 3_600);

        let sleep = follow_sleep_secs(interval_secs, consecutive_failures, backlog_remaining);
        assert!(
            (sleep == 0) == (consecutive_failures == 0 && backlog_remaining),
            "zero sleep is permitted iff the last tick succeeded and backlog remains"
        );
        if consecutive_failures == 0 && !backlog_remaining {
            assert!(
                sleep == interval_secs,
                "after a caught-up success, sleep must equal interval_secs"
            );
        } else if consecutive_failures > 0 {
            assert!(
                sleep == next_round_secs(interval_secs, consecutive_failures) && sleep >= 1,
                "after a failure, sleep must use positive backoff"
            );
        }

        kani::cover!(sleep == 0);
        kani::cover!(consecutive_failures == 0 && !backlog_remaining);
        kani::cover!(consecutive_failures > 0 && backlog_remaining);
    }
}
