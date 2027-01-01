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
    ProcessTorrentBatchParams, ProcessTorrentParams, ProtocolId, QueueJob, QueueJobOptions,
    CLASSIFY_MODE_DEFAULT, CLASSIFY_MODE_REMATCH,
};
use chrono::{DateTime, SubsecRound as _, Utc};
use serde_json::Value;
use sqlx::{postgres::PgArguments, query::Query, Postgres};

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
/// `false` if an earlier try with the same `id` has queued it, including after overdue cleanup or
/// operator purge removes the `queue_jobs` row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReprocessMany {
    /// The ID that its job and durable receipt get, a UUID.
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

impl ReprocessMany {
    fn batch_job(&self, cutoff: DateTime<Utc>) -> QueueJob {
        let types = match &self.torrents {
            Which::All | Which::Orphans => &[][..],
            Which::Types(types) => types,
        };
        let types = types
            .iter()
            .map(|one| one.map(|one| one.as_str().to_owned()));
        let params = ProcessTorrentBatchParams {
            updated_before: GoTime::from_utc(cutoff),
            classify_mode: self.how.mode(),
            classifier_flags: self.how.flags(),
            content_types: types.collect(),
            orphans: self.torrents == Which::Orphans,
            ..ProcessTorrentBatchParams::default()
        };
        process_torrent_batch_job(&params, QueueJobOptions::default()).expect("it is JSON")
    }
}

/// Records a durable receipt for a bulk reprocess request with its original `updated_before`
/// cutoff. Returns the `request_id` only when newly inserted.
///
/// Neither `queue_delete_overdue_jobs()` nor operator `POST /api/queue/purge` deletes rows
/// from `public.reprocess_batch_requests`, and the `api_changes` role has only `SELECT` and
/// `INSERT` privileges on it.
fn insert_reprocess_batch_receipt<'a>(
    request_id: &'a str,
    updated_before: DateTime<Utc>,
) -> Query<'a, Postgres, PgArguments> {
    sqlx::query(
        "INSERT INTO public.reprocess_batch_requests (request_id, updated_before) \
         VALUES ($1, $2) \
         ON CONFLICT (request_id) DO NOTHING \
         RETURNING request_id",
    )
    .bind(request_id)
    .bind(updated_before)
}

impl Steps for ReprocessMany {
    type Told = bool;
    type End = Jobs;

    async fn take(&self, write: Write) -> Result<Write<Jobs, bool>, Stopped> {
        // Align to PostgreSQL timestamptz microsecond precision so the durable receipt's
        // `updated_before` matches the job payload's `UpdatedBefore` identically.
        let cutoff = Utc::now().trunc_subsecs(6);
        let job = self.batch_job(cutoff);
        let receipt_statement = insert_reprocess_batch_receipt(&self.id, cutoff);
        let statement = insert_job_once(&self.id, &job).expect("a job as the queue makes it");
        let queued = write.step(Jobs, async |mut transaction, ()| {
            let receipt = receipt_statement.fetch_optional(&mut *transaction).await?;
            let added = if receipt.is_some() {
                statement.fetch_optional(&mut *transaction).await?
            } else {
                None
            };
            Ok::<_, Stopped>(added.is_some())
        });
        queued.await
    }
}

#[cfg(test)]
mod tests {
    use chrono::TimeZone as _;
    use sqlx::Execute as _;

    use super::*;

    #[test]
    fn batch_job_uses_exact_microsecond_cutoff() {
        let cutoff = Utc
            .with_ymd_and_hms(2026, 12, 31, 10, 20, 30)
            .unwrap()
            .checked_add_signed(chrono::TimeDelta::nanoseconds(123_456_789))
            .unwrap()
            .trunc_subsecs(6);
        let request = ReprocessMany {
            id: "00000000-0000-4000-8000-000000000001".to_owned(),
            torrents: Which::All,
            how: Classify {
                search: ContentSearch::Local,
                rematch: true,
            },
        };
        let job = request.batch_job(cutoff);
        let payload: Value = serde_json::from_str(&job.payload).expect("valid JSON");
        assert_eq!(payload["UpdatedBefore"], "2026-12-31T10:20:30.123456Z");
        assert_eq!(
            DateTime::parse_from_rfc3339(payload["UpdatedBefore"].as_str().unwrap())
                .unwrap()
                .with_timezone(&Utc),
            cutoff
        );
    }

    #[test]
    fn receipt_statement_inserts_idempotently_into_durable_table() {
        let cutoff = Utc.with_ymd_and_hms(2026, 12, 31, 10, 20, 30).unwrap();
        let query = insert_reprocess_batch_receipt("req-1", cutoff);
        assert_eq!(
            query.sql(),
            "INSERT INTO public.reprocess_batch_requests (request_id, updated_before) \
             VALUES ($1, $2) \
             ON CONFLICT (request_id) DO NOTHING \
             RETURNING request_id"
        );
    }
}
