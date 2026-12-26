//! A new classification. The server only queues jobs: the worker is the only one that writes what a
//! torrent was found to be.

use std::collections::BTreeMap;

use bitmagnet_db::{
    place::{Jobs, Torrents},
    Write,
};
use bitmagnet_model::ContentType;
use bitmagnet_model::InfoHash;
use bitmagnet_queue::{
    ensure_jobs_due_now, insert_job_once, process_torrent_batch_job, process_torrent_job, GoTime,
    ProcessTorrentBatchParams, ProcessTorrentParams, ProtocolId, QueueJobOptions,
    CLASSIFY_MODE_DEFAULT, CLASSIFY_MODE_REMATCH,
};
use chrono::Utc;
use serde_json::Value;

use super::{lock, IfGone, Lock, Steps, Stopped};

/// How a torrent is classified.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Classify {
    /// Where to look for its content.
    pub search: ContentSearch,
    /// Look as if no content were known. Otherwise a torrent keeps the one that it has.
    pub rematch: bool,
}

/// Where to look for the film or the series that a torrent could be, by its title.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ContentSearch {
    /// Nowhere.
    None,
    /// Among those that the database has.
    Local,
    /// There first, and then at services such as TMDB.
    Apis,
}

impl Classify {
    /// The classifier looks everywhere unless a job says otherwise. A job that says nothing is the
    /// same as one of the crawler.
    fn flags(self) -> Option<BTreeMap<String, Value>> {
        let off: &[&str] = match self.search {
            ContentSearch::None => &["apis_enabled", "local_search_enabled"],
            ContentSearch::Local => &["apis_enabled"],
            ContentSearch::Apis => return None,
        };
        let off = off
            .iter()
            .map(|flag| ((*flag).to_owned(), Value::Bool(false)));
        Some(off.collect())
    }

    const fn mode(self) -> i32 {
        if self.rematch {
            CLASSIFY_MODE_REMATCH
        } else {
            CLASSIFY_MODE_DEFAULT
        }
    }
}

/// Has torrents classified again, each in a job of its own that is due now. The answer is how many.
///
/// If such a job waits already, that is the one, so whoever asks twice gets one job. If it has run
/// meanwhile, there is another one, which finds the same again.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReprocessTorrents {
    /// Which torrents. Their jobs are due in this order.
    pub torrents: Vec<InfoHash>,
    /// How.
    pub how: Classify,
}

impl Steps for ReprocessTorrents {
    type Told = usize;
    type End = Jobs;

    async fn take(&self, write: Write) -> Result<Write<Jobs, usize>, Stopped> {
        let locked = write.without_a_job(Torrents, async |mut transaction, ()| {
            lock(
                &mut transaction,
                &self.torrents,
                Lock::Stays,
                IfGone::Refuse,
            )
            .await
        });
        let locked = locked.await?;
        // In the order of the request, as their jobs are due like that.
        let jobs: Vec<_> = (self.torrents.iter())
            .map(|torrent| {
                let params = ProcessTorrentParams {
                    classify_mode: self.how.mode(),
                    classifier_flags: self.how.flags(),
                    info_hashes: ProtocolId::from_bytes(*torrent.as_bytes()).into(),
                    ..ProcessTorrentParams::default()
                };
                // Whoever asks for a few torrents waits for them, so they come before the crawler's.
                process_torrent_job(&params, QueueJobOptions::default()).expect("it is JSON")
            })
            .collect();
        let statement = ensure_jobs_due_now(&jobs).expect("a job as the queue makes it");
        let queued = locked.step(Jobs, async |mut transaction, _| {
            statement.execute(&mut *transaction).await?;
            Ok::<_, Stopped>(jobs.len())
        });
        queued.await
    }
}

/// Has all torrents of some kind classified again, if nobody has written them since. The answer is
/// `false` if an earlier try with the same `id` has queued it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReprocessMany {
    /// The ID that its job gets, a UUID.
    pub id: String,
    /// Which torrents.
    pub torrents: Which,
    /// How.
    pub how: Classify,
}

/// Some of the torrents.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Which {
    /// All of them.
    All,
    /// Those that were never classified.
    Orphans,
    /// Those of these types. `None` is "unknown".
    Types(Vec<Option<ContentType>>),
}

impl Steps for ReprocessMany {
    type Told = bool;
    type End = Jobs;

    async fn take(&self, write: Write) -> Result<Write<Jobs, bool>, Stopped> {
        let types = match &self.torrents {
            Which::All | Which::Orphans => &[][..],
            Which::Types(types) => types,
        };
        let types = types
            .iter()
            .map(|one| one.map(|one| one.as_str().to_owned()));
        let params = ProcessTorrentBatchParams {
            updated_before: GoTime::from_utc(Utc::now()),
            classify_mode: self.how.mode(),
            classifier_flags: self.how.flags(),
            content_types: types.collect(),
            orphans: self.torrents == Which::Orphans,
            ..ProcessTorrentBatchParams::default()
        };
        let job = process_torrent_batch_job(&params, QueueJobOptions::default());
        let job = job.expect("it is JSON");
        let statement = insert_job_once(&self.id, &job).expect("a job as the queue makes it");
        let queued = write.step(Jobs, async |mut transaction, ()| {
            let added = statement.fetch_optional(&mut *transaction).await?;
            Ok::<_, Stopped>(added.is_some())
        });
        queued.await
    }
}
