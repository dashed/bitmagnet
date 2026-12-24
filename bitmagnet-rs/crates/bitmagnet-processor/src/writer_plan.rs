//! Composition of the supported processor writer intent.
//!
//! The loader, classifier materializer, volatile-field projection, and
//! transaction kernel deliberately landed as separate parity gates. This
//! module joins the first three into the exact input image expected by
//! [`crate::persist_write_set`]. [`persist_writer_plan`] is the deliberately
//! dormant mutation seam: it publishes partial-failure retry intent before
//! delegating to that transaction kernel. No queue consumer or application
//! runtime calls it yet; the ingest-shadow runtime remains comparison-only.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use bitmagnet_model::InfoHash;
use bitmagnet_queue::{
    process_torrent_job, JobError, ProcessTorrentAdmission, ProcessTorrentParams, ProtocolId,
    QueueJob, QueueJobOptions, QueueStore,
};
use futures::future::BoxFuture;
use sqlx::PgPool;

use crate::live::ResolveScope;
use crate::load::{ContentAmbiguity, HintAdmission};
use crate::persist::{persist_write_set_with_episode_objects, validate_persistence_input};
use crate::supported_subset::{
    has_explicit_attach_flags_off, has_explicit_attach_flags_on, has_explicit_default_workflow,
    has_only_boolean_attach_flags, has_organic_workflow,
};
use crate::{
    load_writer_torrents, project_torrent_persistence, resolved_workflow, BlockingManager,
    BoxError, ContentPersistence, ContentPersistenceKey, InputVersion, MaterializeError,
    Materializer, PersistError, TorrentContentPersistence, WriteSet, WriterLoadError,
    WriterLoadedTorrent, WriterProjectionError,
};

pub use bitmagnet_queue::ActiveJobInsertReceipt as RetryPublishReceipt;

/// Why the queue's only consumer carved a loaded torrent out of its job.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CarveReason {
    /// An explicit hint the writer cannot reproduce.
    Hint,
    /// Associations Go picks among by row order.
    Ambiguous,
}

impl CarveReason {
    /// The reason's name, in a stored error and as a metric label.
    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::Hint => "hint",
            Self::Ambiguous => "ambiguous",
        }
    }
}

/// One structured member of Go's ordered processor `errors.Join` ledger.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WriterFailureCause {
    /// One aggregate error for every requested torrent absent from the load,
    /// preserving request order and duplicate missing hashes for inspection.
    MissingHashes { info_hashes: Vec<String> },
    /// One raw classifier error for a loaded torrent.
    Classifier {
        info_hash: String,
        rendered_error: String,
    },
    /// A loaded torrent the queue's only consumer carved out of the job
    /// before classification ([`ProcessTorrentAdmission::Sole`]), for a
    /// refusal a retry would meet again. Go has no such failure: it
    /// processes these torrents. `error` is the refusal in the writer's own
    /// words and names the hash; it holds no upstream text.
    Carved {
        info_hash: String,
        reason: CarveReason,
        error: String,
    },
}

impl fmt::Display for WriterFailureCause {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::MissingHashes { info_hashes } => {
                write!(formatter, "missing {} info hashes", info_hashes.len())
            }
            Self::Classifier { rendered_error, .. } => formatter.write_str(rendered_error),
            Self::Carved { reason, error, .. } => write!(formatter, "{}: {error}", reason.label()),
        }
    }
}

/// Ordered failure image used by all-failed and retry-publication errors.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct WriterFailures {
    causes: Vec<WriterFailureCause>,
}

impl WriterFailures {
    #[must_use]
    pub fn causes(&self) -> &[WriterFailureCause] {
        &self.causes
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.causes.is_empty()
    }

    /// The ledger of `causes`, in order.
    #[cfg(test)]
    pub(crate) fn from_causes(causes: Vec<WriterFailureCause>) -> Self {
        Self { causes }
    }

    /// The reason of each torrent carved out of the job, in order.
    #[must_use]
    pub fn carved_reasons(&self) -> Vec<CarveReason> {
        self.causes
            .iter()
            .filter_map(|cause| match cause {
                WriterFailureCause::Carved { reason, .. } => Some(*reason),
                _ => None,
            })
            .collect()
    }

    /// Whether there are failures and every one is a carved torrent, so a
    /// retry would meet each of them again.
    #[must_use]
    pub fn all_carved(&self) -> bool {
        !self.causes.is_empty()
            && self
                .causes
                .iter()
                .all(|cause| matches!(cause, WriterFailureCause::Carved { .. }))
    }

    fn retry_info_hashes(&self) -> Vec<&str> {
        let mut info_hashes = Vec::new();
        for cause in &self.causes {
            match cause {
                WriterFailureCause::MissingHashes {
                    info_hashes: missing,
                } => info_hashes.extend(missing.iter().map(String::as_str)),
                WriterFailureCause::Classifier { info_hash, .. }
                | WriterFailureCause::Carved { info_hash, .. } => {
                    info_hashes.push(info_hash.as_str());
                }
            }
        }
        info_hashes
    }
}

impl fmt::Display for WriterFailures {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (index, cause) in self.causes.iter().enumerate() {
            if index > 0 {
                formatter.write_str("\n")?;
            }
            write!(formatter, "{cause}")?;
        }
        Ok(())
    }
}

impl std::error::Error for WriterFailures {}

/// A fully materialized supported-subset writer intent.
///
/// `persistence` is keyed by generated `torrent_contents.id` and has exactly
/// one entry for every row in `write_set.torrent_contents`. The fields are
/// private so callers cannot break that keyset after validation. Holding this
/// value performs no database mutation. Complete attached content is keyed by
/// its three-column identity in a separate, equally validated map. So is the
/// version of each torrent to save or delete that the classifier read.
///
/// Failed hashes remain canonical in the write-set for comparison. The plan also
/// carries separate ordered retry intent, because queue payload order and missing-
/// hash multiplicity are fingerprint-significant. Matching Go's mutation boundary
/// requires any persisting runtime to enqueue that retry successfully before
/// persisting the successful portion of the same plan.
#[derive(Debug, PartialEq)]
pub struct WriterPlan {
    write_set: WriteSet,
    persistence: BTreeMap<String, TorrentContentPersistence>,
    content_persistence: BTreeMap<ContentPersistenceKey, ContentPersistence>,
    versions: BTreeMap<String, InputVersion>,
    retry_info_hashes: Vec<String>,
    retry_job: Option<QueueJob>,
    failures: WriterFailures,
    /// Info hashes whose empty episodes Go stores as `{}` rather than `NULL`.
    empty_episode_objects: BTreeSet<String>,
}

impl WriterPlan {
    /// Borrow the canonical classification-derived and retry intent.
    #[must_use]
    pub fn write_set(&self) -> &WriteSet {
        &self.write_set
    }

    /// Borrow the exact volatile metadata keyed by `torrent_contents.id`.
    #[must_use]
    pub fn persistence(&self) -> &BTreeMap<String, TorrentContentPersistence> {
        &self.persistence
    }

    /// Borrow complete attached content keyed independently of the stable
    /// comparison write-set.
    #[must_use]
    pub fn content_persistence(&self) -> &BTreeMap<ContentPersistenceKey, ContentPersistence> {
        &self.content_persistence
    }

    /// Hashes that a persisting writer must republish before persisting successes.
    ///
    /// Missing requested hashes form an order- and duplicate-preserving prefix;
    /// loaded classifier failures follow in Rust's first-request processing order.
    /// The canonical comparison set remains available through [`Self::write_set`].
    #[must_use]
    pub fn retry_info_hashes(&self) -> &[String] {
        &self.retry_info_hashes
    }

    /// Borrow the canonical partial-failure retry job, when this plan has both
    /// work (torrents to classify or to delete) and failed hashes.
    ///
    /// An all-failed plan deliberately has no retry job: Go returns the source
    /// job's error instead of publishing a replacement in that case.
    #[must_use]
    pub fn retry_job(&self) -> Option<&QueueJob> {
        self.retry_job.as_ref()
    }

    /// Borrow Go's ordered missing/classifier failure ledger.
    #[must_use]
    pub fn failures(&self) -> &WriterFailures {
        &self.failures
    }
}

/// Durable publication boundary for a partial-failure `process_torrent` retry.
///
/// The coordinator supplies a Go-compatible [`QueueJob`]: its missing-hash prefix
/// is exact, while its loaded-failure suffix is one valid Go completion order.
/// Its fingerprint and max-retry value are derived by the shared queue contract.
/// An implementation must return only after the job has either been inserted
/// durably or an active-fingerprint conflict has been accepted as
/// `ON CONFLICT DO NOTHING` success.
pub trait RetryPublisher: Send + Sync {
    fn publish_retry<'a>(
        &'a self,
        job: &'a QueueJob,
    ) -> BoxFuture<'a, Result<RetryPublishReceipt, BoxError>>;
}

impl RetryPublisher for QueueStore {
    fn publish_retry<'a>(
        &'a self,
        job: &'a QueueJob,
    ) -> BoxFuture<'a, Result<RetryPublishReceipt, BoxError>> {
        Box::pin(async move {
            self.insert_job_idempotent(job)
                .await
                .map_err(|error| Box::new(error) as BoxError)
        })
    }
}

/// Durable side-effect receipt from successful writer-plan coordination.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PersistWriterPlanReceipt {
    /// Present only for a partial-success plan that published retry intent.
    pub retry: Option<RetryPublishReceipt>,
    /// False only for a plan with nothing to classify, delete or retry.
    pub persisted: bool,
}

/// Persist one validated writer plan with Go's retry-before-persist ordering.
///
/// Partial failures publish their canonical replacement job before the blocking
/// manager or PostgreSQL writer is invoked. Publication failure therefore leaves
/// the live write-set untouched. Publication is intentionally outside the writer
/// transaction, so a later persistence failure leaves the retry durable, exactly
/// as Go does. An all-failed plan returns [`PersistWriterPlanError::AllFailed`]
/// without publishing or persisting; the source queue job remains responsible for
/// its ordinary retry lifecycle.
///
/// A deletion is work like a classification: it does not wait for another torrent
/// of the job to succeed. Go differs. It ignores the deletions of a job in which
/// no torrent is classified, and acknowledges or fails that job without them.
///
/// A torrent is written only if it is still what was classified. If it is not, or
/// if someone is writing it, a new job classifies it again, as `request` asks. It
/// is queued before this returns. Go differs in that too: it writes what it
/// worked out, whatever has happened to the torrent meanwhile.
///
/// This is for a caller that is not a job itself. The worker queues the new job in
/// the transaction that settles the old one.
pub async fn persist_writer_plan<B, R>(
    pool: &PgPool,
    request: &ProcessTorrentParams,
    plan: &WriterPlan,
    retry_publisher: &R,
    blocking_manager: &B,
) -> Result<PersistWriterPlanReceipt, PersistWriterPlanError>
where
    B: BlockingManager + ?Sized,
    R: RetryPublisher + ?Sized,
{
    let (receipt, put_back) =
        persist_for_job(pool, request, 0, plan, retry_publisher, blocking_manager).await?;
    if let Some(PutBack { torrents, job }) = put_back {
        tracing::info!(
            torrents,
            "torrents changed while they were being classified; queueing a job for them"
        );
        QueueStore::new(pool.clone())
            .insert_job_idempotent(&job)
            .await
            .map_err(|source| PersistWriterPlanError::PutBack {
                torrents,
                source: source.into(),
            })?;
    }
    Ok(receipt)
}

/// [`persist_writer_plan`] for a job of this `priority`, which has to queue the
/// returned job when it settles. If the settle fails, the job runs again as a
/// whole.
pub(crate) async fn persist_for_job<B, R>(
    pool: &PgPool,
    request: &ProcessTorrentParams,
    priority: i32,
    plan: &WriterPlan,
    retry_publisher: &R,
    blocking_manager: &B,
) -> Result<(PersistWriterPlanReceipt, Option<PutBack>), PersistWriterPlanError>
where
    B: BlockingManager + ?Sized,
    R: RetryPublisher + ?Sized,
{
    let persister = PgWriterPlanPersister {
        pool,
        blocking_manager,
    };
    let (receipt, changed) = persist_writer_plan_with(plan, retry_publisher, &persister).await?;
    let put_back = PutBack::new(request, priority, &changed).map_err(|source| {
        PersistWriterPlanError::PutBack {
            torrents: changed.len(),
            source: source.into(),
        }
    })?;
    Ok((receipt, put_back))
}

/// How long a torrent that was put back is left alone. Whoever is writing it is
/// done by then, so it is not put back time and again meanwhile.
const PUT_BACK_PAUSE: Duration = Duration::from_secs(5);

/// The torrents of a job that had changed, and the job that classifies them again.
///
/// That is no failure: it uses up no retry, and the other torrents of the job are
/// not run again. It ends once the torrents are left alone, because only a write
/// puts one back.
#[derive(Debug, PartialEq)]
#[must_use = "the job has to be queued"]
pub(crate) struct PutBack {
    pub(crate) torrents: usize,
    pub(crate) job: QueueJob,
}

impl PutBack {
    /// `None` if nothing has `changed`. The new job is `request` with only these
    /// torrents, in the same order.
    fn new(
        request: &ProcessTorrentParams,
        priority: i32,
        changed: &BTreeSet<InfoHash>,
    ) -> Result<Option<Self>, JobError> {
        if changed.is_empty() {
            return Ok(None);
        }
        let params = ProcessTorrentParams {
            info_hashes: (request.info_hashes.iter().copied())
                .filter(|id| changed.contains(&InfoHash::new(*id.as_bytes())))
                .collect(),
            ..request.clone()
        };
        let options = QueueJobOptions::default()
            .with_priority(priority)
            .with_delay(PUT_BACK_PAUSE);
        Ok(Some(Self {
            torrents: changed.len(),
            job: process_torrent_job(&params, options)?,
        }))
    }
}

trait WriterPlanPersister: Send + Sync {
    fn persist<'a>(
        &'a self,
        write_set: &'a WriteSet,
        persistence: &'a BTreeMap<String, TorrentContentPersistence>,
        content_persistence: &'a BTreeMap<ContentPersistenceKey, ContentPersistence>,
        versions: &'a BTreeMap<String, InputVersion>,
        empty_episode_objects: &'a BTreeSet<String>,
    ) -> BoxFuture<'a, Result<BTreeSet<InfoHash>, PersistError>>;
}

struct PgWriterPlanPersister<'a, B: ?Sized> {
    pool: &'a PgPool,
    blocking_manager: &'a B,
}

impl<B> WriterPlanPersister for PgWriterPlanPersister<'_, B>
where
    B: BlockingManager + ?Sized,
{
    fn persist<'a>(
        &'a self,
        write_set: &'a WriteSet,
        persistence: &'a BTreeMap<String, TorrentContentPersistence>,
        content_persistence: &'a BTreeMap<ContentPersistenceKey, ContentPersistence>,
        versions: &'a BTreeMap<String, InputVersion>,
        empty_episode_objects: &'a BTreeSet<String>,
    ) -> BoxFuture<'a, Result<BTreeSet<InfoHash>, PersistError>> {
        Box::pin(persist_write_set_with_episode_objects(
            self.pool,
            write_set,
            persistence,
            content_persistence,
            versions,
            empty_episode_objects,
            self.blocking_manager,
        ))
    }
}

async fn persist_writer_plan_with<R, P>(
    plan: &WriterPlan,
    retry_publisher: &R,
    persister: &P,
) -> Result<(PersistWriterPlanReceipt, BTreeSet<InfoHash>), PersistWriterPlanError>
where
    R: RetryPublisher + ?Sized,
    P: WriterPlanPersister + ?Sized,
{
    if !plan.write_set.has_work() {
        return if plan.retry_info_hashes().is_empty() {
            let receipt = PersistWriterPlanReceipt {
                retry: None,
                persisted: false,
            };
            Ok((receipt, BTreeSet::new()))
        } else {
            Err(PersistWriterPlanError::AllFailed {
                failures: plan.failures.clone(),
            })
        };
    }

    let retry = if !plan.retry_info_hashes().is_empty() {
        let retry_job =
            plan.retry_job()
                .ok_or_else(|| PersistWriterPlanError::RetryJobMissing {
                    failures: plan.failures.clone(),
                })?;
        Some(
            retry_publisher
                .publish_retry(retry_job)
                .await
                .map_err(|source| PersistWriterPlanError::RetryPublish {
                    failures: plan.failures.clone(),
                    source,
                })?,
        )
    } else {
        None
    };

    let changed = persister
        .persist(
            &plan.write_set,
            &plan.persistence,
            &plan.content_persistence,
            &plan.versions,
            &plan.empty_episode_objects,
        )
        .await;
    match changed {
        Ok(changed) => {
            let receipt = PersistWriterPlanReceipt {
                retry,
                persisted: true,
            };
            Ok((receipt, changed))
        }
        Err(source) => Err(PersistWriterPlanError::Persist { retry, source }),
    }
}

/// Fail-closed errors from retry-before-persist coordination.
#[derive(Debug, thiserror::Error)]
pub enum PersistWriterPlanError {
    #[error("{failures}")]
    AllFailed { failures: WriterFailures },
    #[error("{failures}\npartial-failure writer plan is missing its canonical retry job")]
    RetryJobMissing { failures: WriterFailures },
    #[error("{failures}\n{source}")]
    RetryPublish {
        failures: WriterFailures,
        #[source]
        source: BoxError,
    },
    #[error("{source}")]
    Persist {
        /// Durable retry side effect that preceded the failed persistence.
        retry: Option<RetryPublishReceipt>,
        #[source]
        source: PersistError,
    },
    /// The other torrents are written.
    #[error("no job could be queued for {torrents} torrents that changed meanwhile: {source}")]
    PutBack {
        torrents: usize,
        #[source]
        source: BoxError,
    },
}

/// Read one stable source image and compose its non-persisting writer intent.
///
/// The database work is limited to [`load_writer_torrents`]' read-only,
/// repeatable-read transaction. The returned plan is not persisted.
///
/// A live materializer (see [`Materializer::from_core_with_resolver`]) must
/// compose off the runtime's threads, which this cannot do with a borrowed
/// materializer, so it is refused.
pub async fn load_writer_plan(
    pool: &PgPool,
    materializer: &Materializer,
    params: &ProcessTorrentParams,
) -> Result<WriterPlan, WriterPlanError> {
    if materializer.is_live() {
        return Err(WriterPlanError::LiveCompositionOnRuntimeThread);
    }
    validate_supported_params(params, ProcessTorrentAdmission::FlagsOff)?;
    let loaded = load_writer_torrents(pool, params).await?;
    compose_writer_plan(materializer, params, &loaded)
}

/// [`load_writer_plan`] for a live materializer: the same read, then the
/// composition on tokio's blocking pool, where the classifications may drive
/// the resolver's futures. `admission` is the claim the job came from; a
/// non-live materializer is held to [`ProcessTorrentAdmission::FlagsOff`].
///
/// If this future is dropped (a job timeout or shutdown), the detached
/// composition's remaining resolver calls fail at once; it is read-only, and
/// its plan is discarded.
pub(crate) async fn load_live_writer_plan(
    pool: &PgPool,
    materializer: &Arc<Materializer>,
    params: &ProcessTorrentParams,
    admission: ProcessTorrentAdmission,
) -> Result<WriterPlan, WriterPlanError> {
    let admission = served_admission(materializer, admission);
    validate_supported_params(params, admission)?;
    let loaded = load_writer_torrents(pool, params).await?;
    let scope = Arc::new(match admission {
        ProcessTorrentAdmission::Sole => ResolveScope::sole(),
        _ => ResolveScope::default(),
    });
    let _stop = StopOnDrop(Arc::clone(&scope));
    let materializer = Arc::clone(materializer);
    let params = params.clone();
    match tokio::task::spawn_blocking(move || {
        compose_writer_plan_in(&materializer, &params, &loaded, &scope, admission)
    })
    .await
    {
        Ok(plan) => plan,
        // A panic is a failure, never an abstention, as on the runtime thread.
        Err(error) if error.is_panic() => std::panic::resume_unwind(error.into_panic()),
        Err(_) => Err(WriterPlanError::CompositionCancelled),
    }
}

struct StopOnDrop(Arc<ResolveScope>);

impl Drop for StopOnDrop {
    fn drop(&mut self) {
        self.0.stop();
    }
}

/// Compose the classifier write-set and its volatile persistence projection.
///
/// Hydrated classifier inputs are borrowed rather than cloned. This matters
/// because the loader permits bounded but potentially large decompressed file
/// lists. Complete attached content is carried in a separate persistence image.
/// The writer loader admits only the selected existing source-backed
/// association after bounded association hydration; all attachment flags remain
/// explicitly off and the classifier still uses its `NullContentResolver`.
/// Direct callers must supply
/// values already admitted by the bounded loader; this pure composer does not
/// reconstruct compressed-size or source-scan evidence from in-memory values.
///
/// With a live materializer the explicit flags-on subset is accepted too, and
/// this must run off the runtime's threads (see
/// [`Materializer::from_core_with_resolver`]).
pub fn compose_writer_plan(
    materializer: &Materializer,
    params: &ProcessTorrentParams,
    loaded: &[WriterLoadedTorrent],
) -> Result<WriterPlan, WriterPlanError> {
    compose_writer_plan_in(
        materializer,
        params,
        loaded,
        &Arc::default(),
        ProcessTorrentAdmission::FlagsOffOrOn,
    )
}

fn compose_writer_plan_in(
    materializer: &Materializer,
    params: &ProcessTorrentParams,
    loaded: &[WriterLoadedTorrent],
    scope: &Arc<ResolveScope>,
    admission: ProcessTorrentAdmission,
) -> Result<WriterPlan, WriterPlanError> {
    let admission = served_admission(materializer, admission);
    validate_supported_params(params, admission)?;
    // The queue's only consumer carves a torrent it cannot reproduce out of
    // the job, as Go fails a single torrent, rather than refuse the job.
    let carve = matches!(admission, ProcessTorrentAdmission::Sole);
    let (indexed, carved) = index_or_carve_loaded_torrents(loaded, materializer.is_live(), carve)?;
    reject_unrequested_loaded_torrents(params, indexed.keys().chain(carved.keys()))?;
    let uncarved;
    let classified_params = if carved.is_empty() {
        params
    } else {
        uncarved = ProcessTorrentParams {
            info_hashes: params
                .info_hashes
                .iter()
                .filter(|info_hash| !carved.contains_key(info_hash.to_hex().as_str()))
                .copied()
                .collect(),
            ..params.clone()
        };
        &uncarved
    };
    let materialized = materializer.materialize_scoped(
        classified_params,
        loaded
            .iter()
            .filter(|torrent| !carved.contains_key(torrent.loaded.info_hash.as_str()))
            .map(|torrent| &torrent.loaded),
        scope,
    )?;
    let mut write_set = materialized.write_set;
    let content_persistence = materialized.content_persistence;
    let empty_episode_objects = materialized.empty_episode_objects;
    let persistence = project_persistence(&write_set, &indexed, &content_persistence)?;
    // The validation refuses a write that has no version here.
    let versions = (write_set.torrent_contents.iter())
        .map(|row| &row.info_hash)
        .chain(&write_set.delete_info_hashes)
        .filter_map(|info_hash| {
            let torrent = indexed.get(info_hash.as_str())?;
            Some((info_hash.clone(), torrent.input_version.clone()))
        })
        .collect();
    validate_persistence_input(&write_set, &persistence, &content_persistence, &versions)?;
    let carved = carved_causes(params, carved);
    if !carved.is_empty() {
        write_set
            .failed_info_hashes
            .extend(carved.iter().filter_map(|cause| match cause {
                WriterFailureCause::Carved { info_hash, .. } => Some(info_hash.clone()),
                _ => None,
            }));
        write_set.canonicalize();
    }
    let failures =
        compose_writer_failures(params, &indexed, carved, materialized.classifier_failures);
    let retry_info_hashes = failures
        .retry_info_hashes()
        .into_iter()
        .map(str::to_owned)
        .collect::<Vec<_>>();
    let retry_set = retry_info_hashes
        .iter()
        .map(String::as_str)
        .collect::<std::collections::BTreeSet<_>>();
    let canonical_failed_set = write_set
        .failed_info_hashes
        .iter()
        .map(String::as_str)
        .collect::<std::collections::BTreeSet<_>>();
    if retry_set != canonical_failed_set {
        return Err(WriterPlanError::FailureLedgerMismatch);
    }
    let retry_job = compose_retry_job(params, &retry_info_hashes, write_set.has_work())?;
    Ok(WriterPlan {
        write_set,
        persistence,
        content_persistence,
        versions,
        retry_info_hashes,
        retry_job,
        failures,
        empty_episode_objects,
    })
}

/// Go's failure ledger: the missing hashes, then the `carved` torrents (in
/// request order; see [`carved_causes`]), then the classifier failures.
fn compose_writer_failures(
    params: &ProcessTorrentParams,
    indexed: &BTreeMap<&str, &WriterLoadedTorrent>,
    carved: Vec<WriterFailureCause>,
    classifier_failures: Vec<crate::ClassifierFailure>,
) -> WriterFailures {
    let carved_info_hashes = carved
        .iter()
        .filter_map(|cause| match cause {
            WriterFailureCause::Carved { info_hash, .. } => Some(info_hash.as_str()),
            _ => None,
        })
        .collect::<BTreeSet<_>>();
    let missing = params
        .info_hashes
        .iter()
        .map(|info_hash| (*info_hash).to_hex())
        .filter(|info_hash| {
            !indexed.contains_key(info_hash.as_str())
                && !carved_info_hashes.contains(info_hash.as_str())
        })
        .collect::<Vec<_>>();
    let mut causes = Vec::with_capacity(
        carved.len() + classifier_failures.len() + usize::from(!missing.is_empty()),
    );
    if !missing.is_empty() {
        causes.push(WriterFailureCause::MissingHashes {
            info_hashes: missing,
        });
    }
    causes.extend(carved);
    causes.extend(
        classifier_failures
            .into_iter()
            .map(|failure| WriterFailureCause::Classifier {
                info_hash: failure.info_hash,
                rendered_error: failure.rendered_error,
            }),
    );
    WriterFailures { causes }
}

/// The carved torrents' failures, in request order. Each refusal is
/// rendered in full: a hint's also names its column.
fn carved_causes(
    params: &ProcessTorrentParams,
    mut carved: BTreeMap<&str, (CarveReason, WriterPlanError)>,
) -> Vec<WriterFailureCause> {
    params
        .info_hashes
        .iter()
        .filter_map(|info_hash| {
            let info_hash = info_hash.to_hex();
            let (reason, error) = carved.remove(info_hash.as_str())?;
            let error = match &error {
                WriterPlanError::AttachHintUnsupported { detail, .. } => {
                    format!("{error} ({detail})")
                }
                _ => error.to_string(),
            };
            Some(WriterFailureCause::Carved {
                info_hash,
                reason,
                error,
            })
        })
        .collect()
}

fn compose_retry_job(
    params: &ProcessTorrentParams,
    retry_info_hashes: &[String],
    has_work: bool,
) -> Result<Option<QueueJob>, WriterPlanError> {
    if retry_info_hashes.is_empty() || !has_work {
        return Ok(None);
    }

    let info_hashes = retry_info_hashes
        .iter()
        .map(|info_hash| {
            ProtocolId::from_hex(info_hash).map_err(|source| {
                WriterPlanError::InvalidRetryInfoHash {
                    info_hash: info_hash.clone(),
                    source,
                }
            })
        })
        .collect::<Result<Vec<_>, _>>()?;
    Ok(Some(republish_job(params, info_hashes)?))
}

/// Go's republished `process_torrent` job for `info_hashes`. Go rebuilds
/// the message from these four fields, with the workflow it resolved rather
/// than the one the job named (`processor.go`'s
/// `NewQueueJob(MessageParams{...})`): `max_retries` 2, priority 0, due now.
fn republish_job(
    params: &ProcessTorrentParams,
    info_hashes: Vec<ProtocolId>,
) -> Result<QueueJob, bitmagnet_queue::JobError> {
    let republished = ProcessTorrentParams {
        classify_mode: params.classify_mode,
        classifier_workflow: resolved_workflow(params).to_owned(),
        classifier_flags: params.classifier_flags.clone(),
        info_hashes,
    };
    process_torrent_job(&republished, QueueJobOptions::default())
}

/// One job per distinct requested torrent, in request order, each Go's
/// republished job ([`republish_job`]): how the queue's only consumer splits
/// a job it cannot process whole.
pub(crate) fn split_jobs(
    params: &ProcessTorrentParams,
) -> Result<Vec<QueueJob>, bitmagnet_queue::JobError> {
    let mut seen = BTreeSet::new();
    params
        .info_hashes
        .iter()
        .filter(|info_hash| seen.insert(**info_hash))
        .map(|info_hash| republish_job(params, vec![*info_hash]))
        .collect()
}

fn reject_unrequested_loaded_torrents<'a>(
    params: &ProcessTorrentParams,
    loaded: impl IntoIterator<Item = &'a &'a str>,
) -> Result<(), WriterPlanError> {
    let requested = params
        .info_hashes
        .iter()
        .map(|info_hash| info_hash.to_hex())
        .collect::<std::collections::BTreeSet<_>>();
    if let Some(info_hash) = loaded
        .into_iter()
        .find(|info_hash| !requested.contains(**info_hash))
    {
        Err(WriterPlanError::UnrequestedLoadedTorrent {
            info_hash: (*info_hash).to_owned(),
        })
    } else {
        Ok(())
    }
}

/// The admission a materializer can serve: only a live one resolves the
/// flags-on and organic payloads.
fn served_admission(
    materializer: &Materializer,
    admission: ProcessTorrentAdmission,
) -> ProcessTorrentAdmission {
    if materializer.is_live() {
        admission
    } else {
        ProcessTorrentAdmission::FlagsOff
    }
}

/// Whether decoded `params` are a payload `admission` claims.
///
/// - [`ProcessTorrentAdmission::FlagsOff`]: the explicit `default` workflow
///   with all three attach flags JSON `false`.
/// - [`ProcessTorrentAdmission::FlagsOffOrOn`]: that, or all three JSON
///   `true`.
/// - [`ProcessTorrentAdmission::Organic`]: a workflow that resolves to
///   `default` (empty or `default`), and no flag but the attach flags, each
///   a boolean; an absent one takes the core default. The claim's SQL is
///   stricter (it bounds the hashes, and rejects a JSON `null`, which decodes
///   like an absent key), so this is its backstop.
/// - [`ProcessTorrentAdmission::Sole`]: as organic. Its claim takes any
///   payload, and the worker checks the organic predicate itself first
///   ([`crate::check_organic_payload`]).
///
/// # Errors
///
/// The workflow or flags error for a payload the admission does not claim.
pub fn validate_supported_params(
    params: &ProcessTorrentParams,
    admission: ProcessTorrentAdmission,
) -> Result<(), WriterPlanError> {
    let live = match admission {
        ProcessTorrentAdmission::Organic { .. } | ProcessTorrentAdmission::Sole => {
            return if !has_organic_workflow(params) {
                Err(WriterPlanError::OrganicWorkflowUnsupported)
            } else if has_only_boolean_attach_flags(params) {
                Ok(())
            } else {
                Err(WriterPlanError::OrganicFlagsUnsupported)
            };
        }
        ProcessTorrentAdmission::FlagsOff => false,
        ProcessTorrentAdmission::FlagsOffOrOn => true,
    };
    if !has_explicit_default_workflow(params) {
        return Err(WriterPlanError::ClassifierWorkflowUnsupported);
    }
    if has_explicit_attach_flags_off(params) || (live && has_explicit_attach_flags_on(params)) {
        Ok(())
    } else if live {
        Err(WriterPlanError::AttachFlagsNotExplicitlyUniform)
    } else {
        Err(WriterPlanError::AttachFlagsNotExplicitlyDisabled)
    }
}

/// Index the loaded torrents, refusing any the plan cannot reproduce: an
/// explicit hint the loader refused, a sourced one without a `live` resolver,
/// or associations Go picks among by row order.
#[cfg(test)]
fn index_loaded_torrents(
    loaded: &[WriterLoadedTorrent],
    live: bool,
) -> Result<BTreeMap<&str, &WriterLoadedTorrent>, WriterPlanError> {
    let (indexed, _) = index_or_carve_loaded_torrents(loaded, live, false)?;
    Ok(indexed)
}

/// The torrents carved out of a job, each with its reason and refusal.
type Carved<'a> = BTreeMap<&'a str, (CarveReason, WriterPlanError)>;

/// [`index_loaded_torrents`], or with `carve`, the torrents it admits and
/// the ones it would refuse for their hint or associations, carved out
/// rather than refusing the job. Every other refusal still refuses it.
fn index_or_carve_loaded_torrents(
    loaded: &[WriterLoadedTorrent],
    live: bool,
    carve: bool,
) -> Result<(BTreeMap<&str, &WriterLoadedTorrent>, Carved<'_>), WriterPlanError> {
    let mut indexed = BTreeMap::new();
    let mut carved = BTreeMap::new();
    for torrent in loaded {
        let info_hash = torrent.loaded.info_hash.as_str();
        let duplicate = || WriterPlanError::DuplicateLoadedTorrent {
            info_hash: info_hash.to_owned(),
        };
        if let Some(refusal) = torrent_refusal(torrent, live) {
            if !carve {
                return Err(refusal.1);
            }
            if indexed.contains_key(info_hash) || carved.insert(info_hash, refusal).is_some() {
                return Err(duplicate());
            }
            continue;
        }
        validate_reusable_content_hydration(torrent)?;
        if torrent.loaded.info_hash != torrent.loaded.classifier_input.id {
            return Err(WriterPlanError::LoadedInfoHashMismatch {
                loaded_info_hash: torrent.loaded.info_hash.clone(),
                classifier_info_hash: torrent.loaded.classifier_input.id.clone(),
            });
        }
        if carved.contains_key(info_hash) || indexed.insert(info_hash, torrent).is_some() {
            return Err(duplicate());
        }
    }
    Ok((indexed, carved))
}

/// Why the plan cannot reproduce Go for `torrent`, judged on its hint first:
/// an explicit hint the loader refused, a sourced one without a `live`
/// resolver, or associations Go picks among by row order.
fn torrent_refusal(
    torrent: &WriterLoadedTorrent,
    live: bool,
) -> Option<(CarveReason, WriterPlanError)> {
    let info_hash = || torrent.loaded.info_hash.clone();
    let hint_detail = match torrent.loaded.hint_admission {
        HintAdmission::Supported => None,
        HintAdmission::NeedsLiveResolver if live => None,
        HintAdmission::NeedsLiveResolver => Some("sourced hint without a live resolver"),
        HintAdmission::Unsupported { detail } => Some(detail),
    };
    if let Some(detail) = hint_detail {
        return Some((
            CarveReason::Hint,
            WriterPlanError::AttachHintUnsupported {
                info_hash: info_hash(),
                detail,
            },
        ));
    }
    let ambiguity = match torrent.loaded.content_ambiguity? {
        ContentAmbiguity::Reuse => WriterPlanError::AmbiguousContentReuse {
            info_hash: info_hash(),
        },
        ContentAmbiguity::PreservedType => WriterPlanError::AmbiguousPreservedContentType {
            info_hash: info_hash(),
        },
    };
    Some((CarveReason::Ambiguous, ambiguity))
}

fn validate_reusable_content_hydration(
    torrent: &WriterLoadedTorrent,
) -> Result<(), WriterPlanError> {
    let info_hash = &torrent.loaded.info_hash;
    if !torrent.loaded.source_backed_content_present {
        return if torrent.reusable_content_fully_hydrated {
            Err(WriterPlanError::UnexpectedReusableContentHydration {
                info_hash: info_hash.clone(),
            })
        } else {
            Ok(())
        };
    }
    if !torrent.reusable_content_fully_hydrated {
        return Err(WriterPlanError::ReusableContentNotFullyHydrated {
            info_hash: info_hash.clone(),
        });
    }
    let hint = torrent
        .loaded
        .classifier_input
        .hint
        .as_ref()
        .filter(|hint| !hint.content_source.is_empty())
        .ok_or_else(|| WriterPlanError::ReusableContentNotFullyHydrated {
            info_hash: info_hash.clone(),
        })?;
    let content = torrent
        .loaded
        .classifier_input
        .contents
        .iter()
        .find(|association| {
            association.content_type == hint.content_type
                && association.content_source == hint.content_source
                && association.content_id == hint.content_id
        })
        .and_then(|association| association.content.as_ref())
        .filter(|content| {
            content.content_type.as_str() == hint.content_type
                && content.source == hint.content_source
                && content.id == hint.content_id
                && content.created_at.is_some()
        })
        .ok_or_else(|| WriterPlanError::ReusableContentNotFullyHydrated {
            info_hash: info_hash.clone(),
        })?;
    if content.attributes.iter().any(|attribute| {
        attribute.content_type != content.content_type
            || attribute.content_source != content.source
            || attribute.content_id != content.id
    }) {
        return Err(WriterPlanError::ReusableContentNotFullyHydrated {
            info_hash: info_hash.clone(),
        });
    }
    Ok(())
}

fn project_persistence(
    write_set: &WriteSet,
    indexed: &BTreeMap<&str, &WriterLoadedTorrent>,
    content_persistence: &BTreeMap<ContentPersistenceKey, ContentPersistence>,
) -> Result<BTreeMap<String, TorrentContentPersistence>, WriterPlanError> {
    let mut persistence = BTreeMap::new();
    for row in &write_set.torrent_contents {
        let source = indexed.get(row.info_hash.as_str()).ok_or_else(|| {
            WriterPlanError::ProjectionSourceMissing {
                info_hash: row.info_hash.clone(),
            }
        })?;
        let content_tsv = match (&row.content_type, &row.content_source, &row.content_id) {
            (Some(content_type), Some(source), Some(id)) => content_persistence
                .get(&ContentPersistenceKey {
                    content_type: content_type.clone(),
                    source: source.clone(),
                    id: id.clone(),
                })
                .map(ContentPersistence::base_tsv),
            _ => None,
        };
        let projected = project_torrent_persistence(
            row,
            &source.loaded.classifier_input,
            source.torrent_snapshot,
            &source.source_snapshots,
            content_tsv,
        )
        .map_err(|source| WriterPlanError::Projection {
            info_hash: row.info_hash.clone(),
            source,
        })?;
        if persistence.insert(row.id.clone(), projected).is_some() {
            return Err(WriterPlanError::DuplicatePersistenceId { id: row.id.clone() });
        }
    }
    Ok(persistence)
}

/// Fail-closed errors from writer-plan composition.
#[derive(Debug, thiserror::Error)]
pub enum WriterPlanError {
    #[error(transparent)]
    Load(#[from] WriterLoadError),
    #[error(transparent)]
    Materialize(#[from] MaterializeError),
    #[error(transparent)]
    Persistence(#[from] PersistError),
    #[error("invalid retry info hash '{info_hash}' in a validated writer plan")]
    InvalidRetryInfoHash {
        info_hash: String,
        #[source]
        source: hex::FromHexError,
    },
    #[error(transparent)]
    RetryJob(#[from] bitmagnet_queue::JobError),
    #[error("writer plan requires ClassifierWorkflow to be explicitly 'default'")]
    ClassifierWorkflowUnsupported,
    #[error(
        "writer plan requires local_search_enabled, apis_enabled, and tmdb_enabled to be explicitly false"
    )]
    AttachFlagsNotExplicitlyDisabled,
    #[error(
        "writer plan requires local_search_enabled, apis_enabled, and tmdb_enabled to be explicitly all false or all true"
    )]
    AttachFlagsNotExplicitlyUniform,
    #[error("organic admission requires ClassifierWorkflow to be empty or 'default'")]
    OrganicWorkflowUnsupported,
    #[error(
        "organic admission requires ClassifierFlags to hold only local_search_enabled, apis_enabled, and tmdb_enabled, as booleans"
    )]
    OrganicFlagsUnsupported,
    #[error("a live-resolver writer plan must be composed off the runtime threads")]
    LiveCompositionOnRuntimeThread,
    #[error("the writer plan composition was cancelled before it ran")]
    CompositionCancelled,
    /// `detail` is for the abstain log; the text stays as the harness matches
    /// it.
    #[error("writer plan cannot reproduce the complete Go hint/enrichment path for {info_hash}")]
    AttachHintUnsupported {
        info_hash: String,
        detail: &'static str,
    },
    #[error(
        "writer plan cannot reproduce Go's reused association for {info_hash}: more than one is eligible, and Go takes the first in row order"
    )]
    AmbiguousContentReuse { info_hash: String },
    #[error(
        "writer plan cannot reproduce Go's preserved content type for {info_hash}: its source-less associations disagree, and Go takes the first in row order"
    )]
    AmbiguousPreservedContentType { info_hash: String },
    #[error("writer plan reusable content is not fully hydrated for {info_hash}")]
    ReusableContentNotFullyHydrated { info_hash: String },
    #[error("writer plan has reusable-content hydration without reuse for {info_hash}")]
    UnexpectedReusableContentHydration { info_hash: String },
    #[error(
        "loaded torrent key {loaded_info_hash} does not match classifier key {classifier_info_hash}"
    )]
    LoadedInfoHashMismatch {
        loaded_info_hash: String,
        classifier_info_hash: String,
    },
    #[error("writer plan contains duplicate loaded torrent {info_hash}")]
    DuplicateLoadedTorrent { info_hash: String },
    #[error("writer plan contains unrequested loaded torrent {info_hash}")]
    UnrequestedLoadedTorrent { info_hash: String },
    #[error("writer plan has no projection source for materialized torrent {info_hash}")]
    ProjectionSourceMissing { info_hash: String },
    #[error("writer projection failed for {info_hash}")]
    Projection {
        info_hash: String,
        #[source]
        source: WriterProjectionError,
    },
    #[error("writer plan produced duplicate persistence metadata ID {id}")]
    DuplicatePersistenceId { id: String },
    #[error("writer plan failure ledger does not match its ordered retry hashes")]
    FailureLedgerMismatch,
}

impl WriterPlanError {
    /// What an abstain log names beyond the error text: the column or
    /// condition behind an [`Self::AttachHintUnsupported`], empty otherwise.
    #[must_use]
    pub fn abstain_detail(&self) -> &'static str {
        match self {
            Self::AttachHintUnsupported { detail, .. } => detail,
            _ => "",
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};
    use std::fmt;
    use std::sync::{Arc, Mutex};

    use bitmagnet_classifier::ClassifierInput;
    use bitmagnet_model::InfoHash;
    use bitmagnet_queue::{
        ProcessTorrentAdmission, ProcessTorrentParams, ProtocolId, QueueJob, QueueJobStatus,
    };
    use futures::future::BoxFuture;
    use serde_json::Value;
    use sqlx::postgres::PgPoolOptions;

    use super::{
        compose_retry_job, compose_writer_failures, compose_writer_plan, compose_writer_plan_in,
        index_loaded_torrents, index_or_carve_loaded_torrents, persist_writer_plan,
        persist_writer_plan_with, project_persistence, split_jobs, validate_supported_params,
        CarveReason, PersistWriterPlanError, RetryPublishReceipt, RetryPublisher,
        WriterFailureCause, WriterFailures, WriterPlan, WriterPlanError, WriterPlanPersister,
    };
    use crate::load::{ContentAmbiguity, HintAdmission};
    use crate::{
        BlockingManager, BoxError, ClassifierFailure, ContentPersistence, ContentPersistenceKey,
        DeleteTarget, InputVersion, LoadedTorrent, PersistError, TorrentContentPersistence,
        TorrentContentWrite, TorrentSnapshot, WriteSet, WriterLoadedTorrent, WriterProjectionError,
    };

    const HASH_A: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    const HASH_B: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
    const HASH_C: &str = "cccccccccccccccccccccccccccccccccccccccc";
    const HASH_D: &str = "dddddddddddddddddddddddddddddddddddddddd";

    fn loaded(info_hash: &str) -> WriterLoadedTorrent {
        WriterLoadedTorrent {
            reusable_content_fully_hydrated: false,
            input_version: InputVersion::default(),
            loaded: LoadedTorrent {
                info_hash: info_hash.to_owned(),
                classifier_input: ClassifierInput {
                    id: info_hash.to_owned(),
                    name: "writer plan fixture".to_owned(),
                    size: 1,
                    files_status: "no_info".to_owned(),
                    extension: None,
                    files_count: None,
                    files: Vec::new(),
                    hint: None,
                    contents: Vec::new(),
                },
                existing_content_ids: Vec::new(),
                hint_admission: crate::load::HintAdmission::Supported,
                content_ambiguity: None,
                source_backed_content_present: false,
            },
            torrent_snapshot: TorrentSnapshot {
                created_at_micros: 1,
            },
            source_snapshots: Vec::new(),
        }
    }

    fn row(info_hash: &str) -> TorrentContentWrite {
        TorrentContentWrite {
            id: format!("{info_hash}:movie:?:?"),
            info_hash: info_hash.to_owned(),
            content_type: Some("movie".to_owned()),
            content_source: None,
            content_id: None,
            languages: Vec::new(),
            episodes: String::new(),
            video_resolution: None,
            video_source: None,
            video_codec: None,
            video_3d: None,
            video_modifier: None,
            release_group: None,
            size: 1,
            files_count: None,
        }
    }

    fn supported_params() -> ProcessTorrentParams {
        ProcessTorrentParams {
            classifier_workflow: "default".to_owned(),
            classifier_flags: Some(BTreeMap::from([
                ("apis_enabled".to_owned(), Value::Bool(false)),
                ("local_search_enabled".to_owned(), Value::Bool(false)),
                ("tmdb_enabled".to_owned(), Value::Bool(false)),
            ])),
            ..ProcessTorrentParams::default()
        }
    }

    fn plan(params: &ProcessTorrentParams, write_set: WriteSet) -> WriterPlan {
        let persistence = write_set
            .torrent_contents
            .iter()
            .map(|row| {
                (
                    row.id.clone(),
                    TorrentContentPersistence {
                        seeders: None,
                        leechers: None,
                        published_at_micros: 1,
                        tsv: String::new(),
                    },
                )
            })
            .collect();
        let retry_info_hashes = write_set.failed_info_hashes.clone();
        let retry_job = compose_retry_job(params, &retry_info_hashes, write_set.has_work())
            .expect("compose retry fixture");
        let versions = (write_set.torrent_contents.iter())
            .map(|row| &row.info_hash)
            .chain(&write_set.delete_info_hashes)
            .map(|info_hash| (info_hash.clone(), InputVersion::default()))
            .collect();
        let failures = if retry_info_hashes.is_empty() {
            WriterFailures::default()
        } else {
            WriterFailures {
                causes: vec![WriterFailureCause::MissingHashes {
                    info_hashes: retry_info_hashes.clone(),
                }],
            }
        };
        WriterPlan {
            write_set,
            persistence,
            content_persistence: BTreeMap::new(),
            versions,
            retry_info_hashes,
            retry_job,
            failures,
            empty_episode_objects: BTreeSet::new(),
        }
    }

    fn partial_failure_plan() -> WriterPlan {
        let mut params = supported_params();
        params.classify_mode = 1;
        params.info_hashes = [HASH_A, HASH_B, HASH_C]
            .into_iter()
            .map(|hash| ProtocolId::from_hex(hash).expect("fixture hash"))
            .collect();
        plan(
            &params,
            WriteSet {
                torrent_contents: vec![row(HASH_A)],
                failed_info_hashes: vec![HASH_B.to_owned(), HASH_C.to_owned()],
                ..WriteSet::default()
            },
        )
    }

    #[derive(Debug)]
    struct RetryFixtureError;

    impl fmt::Display for RetryFixtureError {
        fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            formatter.write_str("retry fixture failure")
        }
    }

    impl std::error::Error for RetryFixtureError {}

    struct FakeRetryPublisher {
        events: Arc<Mutex<Vec<&'static str>>>,
        jobs: Mutex<Vec<QueueJob>>,
        fail: bool,
        receipt: RetryPublishReceipt,
    }

    impl FakeRetryPublisher {
        fn new(events: Arc<Mutex<Vec<&'static str>>>, fail: bool) -> Self {
            Self {
                events,
                jobs: Mutex::new(Vec::new()),
                fail,
                receipt: RetryPublishReceipt::Inserted {
                    id: "fake-retry-id".to_owned(),
                },
            }
        }

        fn with_receipt(
            events: Arc<Mutex<Vec<&'static str>>>,
            receipt: RetryPublishReceipt,
        ) -> Self {
            Self {
                events,
                jobs: Mutex::new(Vec::new()),
                fail: false,
                receipt,
            }
        }
    }

    impl RetryPublisher for FakeRetryPublisher {
        fn publish_retry<'a>(
            &'a self,
            job: &'a QueueJob,
        ) -> BoxFuture<'a, Result<RetryPublishReceipt, BoxError>> {
            Box::pin(async move {
                self.events.lock().expect("events mutex").push("publish");
                self.jobs.lock().expect("jobs mutex").push(job.clone());
                if self.fail {
                    Err(Box::new(RetryFixtureError) as BoxError)
                } else {
                    Ok(self.receipt.clone())
                }
            })
        }
    }

    struct FakePersister {
        events: Arc<Mutex<Vec<&'static str>>>,
        fail: bool,
    }

    impl WriterPlanPersister for FakePersister {
        fn persist<'a>(
            &'a self,
            _write_set: &'a WriteSet,
            _persistence: &'a BTreeMap<String, TorrentContentPersistence>,
            _content_persistence: &'a BTreeMap<ContentPersistenceKey, ContentPersistence>,
            _versions: &'a BTreeMap<String, InputVersion>,
            _empty_episode_objects: &'a BTreeSet<String>,
        ) -> BoxFuture<'a, Result<BTreeSet<InfoHash>, PersistError>> {
            Box::pin(async move {
                self.events.lock().expect("events mutex").push("persist");
                if self.fail {
                    Err(PersistError::Database(sqlx::Error::PoolClosed))
                } else {
                    Ok(BTreeSet::new())
                }
            })
        }
    }

    struct PanicBlocker;

    impl BlockingManager for PanicBlocker {
        fn block<'a>(
            &'a self,
            _targets: &'a [DeleteTarget],
        ) -> BoxFuture<'a, Result<(), BoxError>> {
            panic!("empty public coordinator fixture must not call the blocker")
        }
    }

    #[tokio::test]
    async fn partial_failure_publishes_canonical_retry_before_persistence() {
        let plan = partial_failure_plan();
        let events = Arc::new(Mutex::new(Vec::new()));
        let publisher = FakeRetryPublisher::new(Arc::clone(&events), false);
        let persister = FakePersister {
            events: Arc::clone(&events),
            fail: false,
        };

        let (receipt, _) = persist_writer_plan_with(&plan, &publisher, &persister)
            .await
            .expect("partial failure publishes then persists");

        assert_eq!(
            events.lock().expect("events mutex").as_slice(),
            ["publish", "persist"]
        );
        assert_eq!(
            receipt.retry,
            Some(RetryPublishReceipt::Inserted {
                id: "fake-retry-id".to_owned()
            })
        );
        assert!(receipt.persisted);
        let jobs = publisher.jobs.lock().expect("jobs mutex");
        assert_eq!(jobs.len(), 1);
        let job = &jobs[0];
        assert_eq!(job.queue, bitmagnet_queue::PROCESS_TORRENT);
        assert_eq!(job.status, QueueJobStatus::Pending);
        assert_eq!(job.max_retries, 2);
        assert_eq!(job.priority, 0);
        let retry: ProcessTorrentParams =
            serde_json::from_str(&job.payload).expect("decode retry payload");
        assert_eq!(retry.classify_mode, 1);
        assert_eq!(retry.classifier_workflow, "default");
        assert_eq!(retry.classifier_flags, supported_params().classifier_flags);
        assert_eq!(
            retry
                .info_hashes
                .iter()
                .map(|info_hash| info_hash.to_hex())
                .collect::<Vec<_>>(),
            [HASH_B, HASH_C]
        );
    }

    #[tokio::test]
    async fn active_fingerprint_receipt_proceeds_to_persistence_and_is_exposed() {
        let plan = partial_failure_plan();
        let events = Arc::new(Mutex::new(Vec::new()));
        let publisher = FakeRetryPublisher::with_receipt(
            Arc::clone(&events),
            RetryPublishReceipt::ExistingActiveFingerprint,
        );
        let persister = FakePersister {
            events: Arc::clone(&events),
            fail: false,
        };

        let (receipt, _) = persist_writer_plan_with(&plan, &publisher, &persister)
            .await
            .expect("active retry fingerprint is Go-compatible success");

        assert_eq!(
            events.lock().expect("events mutex").as_slice(),
            ["publish", "persist"]
        );
        assert_eq!(
            receipt.retry,
            Some(RetryPublishReceipt::ExistingActiveFingerprint)
        );
        assert!(receipt.persisted);
    }

    #[test]
    fn retry_job_preserves_distinct_missing_order_duplicates_and_exact_fingerprint() {
        let materializer = crate::Materializer::from_core().expect("compile core classifier");
        let mut params = supported_params();
        params.info_hashes = [HASH_C, HASH_B, HASH_A, HASH_C]
            .into_iter()
            .map(|hash| ProtocolId::from_hex(hash).expect("fixture hash"))
            .collect();

        let plan = compose_writer_plan(&materializer, &params, &[loaded(HASH_A)])
            .expect("one classified row plus ordered distinct and duplicate missing hashes");

        assert_eq!(plan.write_set.failed_info_hashes, [HASH_B, HASH_C]);
        assert_eq!(plan.retry_info_hashes(), [HASH_C, HASH_B, HASH_C]);
        assert_eq!(
            plan.failures().causes(),
            [WriterFailureCause::MissingHashes {
                info_hashes: vec![HASH_C.to_owned(), HASH_B.to_owned(), HASH_C.to_owned()]
            }]
        );
        assert_eq!(plan.failures().to_string(), "missing 3 info hashes");
        assert_eq!(plan.write_set.torrent_contents.len(), 1);
        let retry_job = plan.retry_job().expect("partial failure retry job");
        assert_eq!(
            retry_job.payload,
            concat!(
                "{\"ClassifierWorkflow\":\"default\",\"ClassifierFlags\":{",
                "\"apis_enabled\":false,\"local_search_enabled\":false,",
                "\"tmdb_enabled\":false},\"InfoHashes\":[",
                "\"cccccccccccccccccccccccccccccccccccccccc\",",
                "\"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb\",",
                "\"cccccccccccccccccccccccccccccccccccccccc\"]}"
            )
        );
        assert_eq!(
            retry_job.fingerprint,
            "b9d935513d1349daf6bcddff79e3c79184ff818e2a564cdb1fb4956aca28dd31"
        );
    }

    /// Go's retry message names the workflow the job RESOLVED, so a job that
    /// named none is retried under the default by name.
    #[test]
    fn the_retry_job_names_the_resolved_workflow() {
        let mut params = supported_params();
        params.classifier_workflow = String::new();
        params.classify_mode = 1;
        let retry_job = compose_retry_job(&params, &[HASH_B.to_owned()], true)
            .expect("compose")
            .expect("a partial failure has a retry job");
        assert_eq!(
            retry_job.payload,
            concat!(
                "{\"ClassifyMode\":1,\"ClassifierWorkflow\":\"default\",\"ClassifierFlags\":{",
                "\"apis_enabled\":false,\"local_search_enabled\":false,",
                "\"tmdb_enabled\":false},\"InfoHashes\":[",
                "\"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb\"]}"
            )
        );

        params.classifier_workflow = "custom".to_owned();
        let retry_job = compose_retry_job(&params, &[HASH_B.to_owned()], true)
            .expect("compose")
            .expect("a partial failure has a retry job");
        assert!(
            retry_job
                .payload
                .contains("\"ClassifierWorkflow\":\"custom\""),
            "{}",
            retry_job.payload
        );
    }

    #[test]
    fn retry_order_prefixes_duplicate_missing_then_loaded_failures_in_processing_order() {
        let loaded = [loaded(HASH_A), loaded(HASH_B)];
        let indexed = index_loaded_torrents(&loaded, false).expect("index loaded retry fixtures");
        let mut params = supported_params();
        params.info_hashes = [HASH_C, HASH_B, HASH_A, HASH_C, HASH_B]
            .into_iter()
            .map(|hash| ProtocolId::from_hex(hash).expect("fixture hash"))
            .collect();
        let failures = compose_writer_failures(
            &params,
            &indexed,
            Vec::new(),
            vec![
                ClassifierFailure {
                    info_hash: HASH_B.to_owned(),
                    rendered_error: "classifier B failed".to_owned(),
                },
                ClassifierFailure {
                    info_hash: HASH_A.to_owned(),
                    rendered_error: "classifier A failed".to_owned(),
                },
            ],
        );
        assert_eq!(
            failures.causes(),
            [
                WriterFailureCause::MissingHashes {
                    info_hashes: vec![HASH_C.to_owned(), HASH_C.to_owned()]
                },
                WriterFailureCause::Classifier {
                    info_hash: HASH_B.to_owned(),
                    rendered_error: "classifier B failed".to_owned()
                },
                WriterFailureCause::Classifier {
                    info_hash: HASH_A.to_owned(),
                    rendered_error: "classifier A failed".to_owned()
                }
            ]
        );
        assert_eq!(
            failures.to_string(),
            "missing 2 info hashes\nclassifier B failed\nclassifier A failed"
        );
        assert_eq!(
            failures.retry_info_hashes(),
            [HASH_C, HASH_C, HASH_B, HASH_A]
        );
    }

    #[tokio::test]
    async fn retry_publish_failure_prevents_persistence() {
        let plan = partial_failure_plan();
        let events = Arc::new(Mutex::new(Vec::new()));
        let publisher = FakeRetryPublisher::new(Arc::clone(&events), true);
        let persister = FakePersister {
            events: Arc::clone(&events),
            fail: false,
        };

        let error = persist_writer_plan_with(&plan, &publisher, &persister)
            .await
            .expect_err("retry publication failure aborts before persistence");

        assert!(matches!(
            &error,
            PersistWriterPlanError::RetryPublish { .. }
        ));
        assert_eq!(
            error.to_string(),
            "missing 2 info hashes\nretry fixture failure"
        );
        assert_eq!(events.lock().expect("events mutex").as_slice(), ["publish"]);
    }

    #[tokio::test]
    async fn persistence_failure_does_not_retract_published_retry() {
        let plan = partial_failure_plan();
        let events = Arc::new(Mutex::new(Vec::new()));
        let publisher = FakeRetryPublisher::new(Arc::clone(&events), false);
        let persister = FakePersister {
            events: Arc::clone(&events),
            fail: true,
        };

        let error = persist_writer_plan_with(&plan, &publisher, &persister)
            .await
            .expect_err("late persistence failure is returned");

        assert_eq!(error.to_string(), sqlx::Error::PoolClosed.to_string());
        assert!(matches!(
            error,
            PersistWriterPlanError::Persist {
                retry: Some(RetryPublishReceipt::Inserted { ref id }),
                source: PersistError::Database(sqlx::Error::PoolClosed),
            } if id == "fake-retry-id"
        ));
        assert_eq!(
            events.lock().expect("events mutex").as_slice(),
            ["publish", "persist"]
        );
        assert_eq!(publisher.jobs.lock().expect("jobs mutex").len(), 1);
    }

    #[tokio::test]
    async fn persistence_failure_retains_active_fingerprint_receipt() {
        let plan = partial_failure_plan();
        let events = Arc::new(Mutex::new(Vec::new()));
        let publisher = FakeRetryPublisher::with_receipt(
            Arc::clone(&events),
            RetryPublishReceipt::ExistingActiveFingerprint,
        );
        let persister = FakePersister {
            events: Arc::clone(&events),
            fail: true,
        };

        let error = persist_writer_plan_with(&plan, &publisher, &persister)
            .await
            .expect_err("late persistence failure retains conflict receipt");

        assert!(matches!(
            error,
            PersistWriterPlanError::Persist {
                retry: Some(RetryPublishReceipt::ExistingActiveFingerprint),
                source: PersistError::Database(sqlx::Error::PoolClosed),
            }
        ));
        assert_eq!(
            events.lock().expect("events mutex").as_slice(),
            ["publish", "persist"]
        );
    }

    #[tokio::test]
    async fn all_success_persists_without_publishing_retry() {
        let params = supported_params();
        let plan = plan(
            &params,
            WriteSet {
                torrent_contents: vec![row(HASH_A)],
                ..WriteSet::default()
            },
        );
        let events = Arc::new(Mutex::new(Vec::new()));
        let publisher = FakeRetryPublisher::new(Arc::clone(&events), false);
        let persister = FakePersister {
            events: Arc::clone(&events),
            fail: false,
        };

        let (receipt, _) = persist_writer_plan_with(&plan, &publisher, &persister)
            .await
            .expect("all-success plan persists without retry");

        assert_eq!(receipt.retry, None);
        assert!(receipt.persisted);
        assert_eq!(events.lock().expect("events mutex").as_slice(), ["persist"]);
        assert!(publisher.jobs.lock().expect("jobs mutex").is_empty());
    }

    #[tokio::test]
    async fn all_failed_returns_source_job_error_without_publish_or_persist() {
        let params = supported_params();
        let plan = plan(
            &params,
            WriteSet {
                failed_info_hashes: vec![HASH_A.to_owned(), HASH_B.to_owned()],
                ..WriteSet::default()
            },
        );
        let events = Arc::new(Mutex::new(Vec::new()));
        let publisher = FakeRetryPublisher::new(Arc::clone(&events), false);
        let persister = FakePersister {
            events: Arc::clone(&events),
            fail: false,
        };

        let error = persist_writer_plan_with(&plan, &publisher, &persister)
            .await
            .expect_err("all-failed source job must own retry handling");

        assert_eq!(error.to_string(), "missing 2 info hashes");
        let PersistWriterPlanError::AllFailed { failures } = error else {
            panic!("expected structured all-failed error")
        };
        assert_eq!(
            failures.causes(),
            [WriterFailureCause::MissingHashes {
                info_hashes: vec![HASH_A.to_owned(), HASH_B.to_owned()]
            }]
        );
        assert!(events.lock().expect("events mutex").is_empty());
        assert!(publisher.jobs.lock().expect("jobs mutex").is_empty());
    }

    #[tokio::test]
    async fn a_deletion_is_work_and_neither_a_failure_nor_an_empty_job_is() {
        struct Case {
            name: &'static str,
            deleted: &'static [&'static str],
            failed: &'static [&'static str],
            /// What happens, in order, and whether the job reports success.
            events: &'static [&'static str],
            ok: bool,
        }
        let cases = [
            Case {
                name: "only deletions",
                deleted: &[HASH_A, HASH_B],
                failed: &[],
                events: &["persist"],
                ok: true,
            },
            Case {
                name: "a deletion beside a failure",
                deleted: &[HASH_A],
                failed: &[HASH_B],
                events: &["publish", "persist"],
                ok: true,
            },
            Case {
                name: "only failures",
                deleted: &[],
                failed: &[HASH_B],
                events: &[],
                ok: false,
            },
            Case {
                name: "nothing",
                deleted: &[],
                failed: &[],
                events: &[],
                ok: true,
            },
        ];
        let owned = |hashes: &[&str]| hashes.iter().map(|&hash| hash.to_owned()).collect();
        for case in cases {
            let plan = plan(
                &supported_params(),
                WriteSet {
                    delete_info_hashes: owned(case.deleted),
                    failed_info_hashes: owned(case.failed),
                    ..WriteSet::default()
                },
            );
            let events = Arc::new(Mutex::new(Vec::new()));
            let publisher = FakeRetryPublisher::new(Arc::clone(&events), false);
            let persister = FakePersister {
                events: Arc::clone(&events),
                fail: false,
            };

            let outcome = persist_writer_plan_with(&plan, &publisher, &persister).await;

            let name = case.name;
            assert_eq!(outcome.is_ok(), case.ok, "{name}");
            assert_eq!(
                outcome.is_ok_and(|(receipt, _)| receipt.persisted),
                case.events.contains(&"persist"),
                "{name}"
            );
            assert_eq!(
                events.lock().expect("events mutex").as_slice(),
                case.events,
                "{name}"
            );
            let retried: Vec<Value> = (publisher.jobs.lock().expect("jobs mutex").iter())
                .map(|job| serde_json::from_str(&job.payload).expect("payload"))
                .map(|payload: Value| payload["InfoHashes"].clone())
                .collect();
            let publishes = case.events.contains(&"publish");
            let expected: Vec<Value> =
                (publishes.then(|| case.failed.into()).into_iter()).collect();
            assert_eq!(retried, expected, "{name}");
        }
    }

    #[tokio::test]
    async fn public_publish_failure_does_not_touch_blocker_or_database() {
        let params = supported_params();
        let plan = plan(
            &params,
            WriteSet {
                torrent_contents: vec![row(HASH_A)],
                failed_info_hashes: vec![HASH_B.to_owned()],
                delete_info_hashes: vec![HASH_C.to_owned()],
                ..WriteSet::default()
            },
        );
        let events = Arc::new(Mutex::new(Vec::new()));
        let publisher = FakeRetryPublisher::new(Arc::clone(&events), true);
        let pool = PgPoolOptions::new()
            .connect_lazy("postgresql://localhost/bitmagnet_writer_plan_closed")
            .expect("parse lazy test pool URL");
        pool.close().await;

        let error = persist_writer_plan(&pool, &params, &plan, &publisher, &PanicBlocker)
            .await
            .expect_err("publish failure must precede blocker and closed pool access");

        assert!(matches!(error, PersistWriterPlanError::RetryPublish { .. }));
        assert_eq!(events.lock().expect("events mutex").as_slice(), ["publish"]);
    }

    #[test]
    fn supported_params_require_explicit_default_and_uniform_attach_flags() {
        fn with_flags(flags: &[(&str, Value)]) -> ProcessTorrentParams {
            let mut params = supported_params();
            params.classifier_flags = Some(
                flags
                    .iter()
                    .map(|(name, value)| ((*name).to_owned(), value.clone()))
                    .collect(),
            );
            params
        }
        let all = |value: Value| {
            with_flags(&[
                ("local_search_enabled", value.clone()),
                ("apis_enabled", value.clone()),
                ("tmdb_enabled", value),
            ])
        };
        let flags_off = supported_params();
        let flags_on = all(Value::Bool(true));
        let mut flags_on_extra = flags_on.clone();
        flags_on_extra
            .classifier_flags
            .as_mut()
            .expect("fixture flags")
            .insert("other_flag".to_owned(), Value::Bool(false));
        let mut implicit_workflow = flags_on.clone();
        implicit_workflow.classifier_workflow.clear();
        let mut other_workflow = flags_on.clone();
        "custom".clone_into(&mut other_workflow.classifier_workflow);
        let mut inherited_flags = supported_params();
        inherited_flags.classifier_flags = None;
        let partly_true = with_flags(&[
            ("local_search_enabled", Value::Bool(true)),
            ("apis_enabled", Value::Bool(true)),
            ("tmdb_enabled", Value::Bool(false)),
        ]);
        let partly_omitted = with_flags(&[
            ("local_search_enabled", Value::Bool(true)),
            ("apis_enabled", Value::Bool(true)),
        ]);
        let string_true = all(Value::String("true".to_owned()));
        let numeric_true = all(Value::from(1));

        for live in [false, true] {
            let admission = if live {
                ProcessTorrentAdmission::FlagsOffOrOn
            } else {
                ProcessTorrentAdmission::FlagsOff
            };
            let accepted = |params: &ProcessTorrentParams| {
                validate_supported_params(params, admission).expect("supported subset");
            };
            accepted(&flags_off);
            for params in [&implicit_workflow, &other_workflow] {
                assert!(
                    matches!(
                        validate_supported_params(params, admission),
                        Err(WriterPlanError::ClassifierWorkflowUnsupported)
                    ),
                    "live={live}"
                );
            }
            let rejected = [
                &inherited_flags,
                &partly_true,
                &partly_omitted,
                &string_true,
                &numeric_true,
            ];
            if live {
                accepted(&flags_on);
                // Other flags are the materializer's business (a non-bool one
                // fails there), as with the flags off.
                accepted(&flags_on_extra);
                for params in rejected {
                    assert!(matches!(
                        validate_supported_params(params, admission),
                        Err(WriterPlanError::AttachFlagsNotExplicitlyUniform)
                    ));
                }
            } else {
                for params in rejected.into_iter().chain([&flags_on, &flags_on_extra]) {
                    assert!(matches!(
                        validate_supported_params(params, admission),
                        Err(WriterPlanError::AttachFlagsNotExplicitlyDisabled)
                    ));
                }
            }
        }
    }

    #[test]
    fn organic_params_resolve_to_default_and_carry_only_boolean_attach_flags() {
        let organic = ProcessTorrentAdmission::Organic { max_priority: 0 };
        let params = |workflow: &str, flags: Option<Value>| ProcessTorrentParams {
            classifier_workflow: workflow.to_owned(),
            classifier_flags: flags
                .map(|flags| serde_json::from_value(flags).expect("fixture flags are an object")),
            ..ProcessTorrentParams::default()
        };
        for accepted in [
            // DHT, importer, and retry jobs, and an explicit empty workflow.
            params("", None),
            params("default", None),
            params("", Some(serde_json::json!({}))),
            // Batch and CLI shapes: any subset of the attach flags.
            params(
                "default",
                Some(serde_json::json!({
                    "local_search_enabled": true,
                    "apis_enabled": false,
                    "tmdb_enabled": true
                })),
            ),
            params("", Some(serde_json::json!({"tmdb_enabled": false}))),
            params(
                "default",
                Some(serde_json::json!({
                    "local_search_enabled": false,
                    "apis_enabled": false,
                    "tmdb_enabled": false
                })),
            ),
        ] {
            validate_supported_params(&accepted, organic)
                .unwrap_or_else(|error| panic!("{accepted:?}: {error}"));
        }
        for workflow in ["custom", "Default", " default"] {
            assert!(matches!(
                validate_supported_params(&params(workflow, None), organic),
                Err(WriterPlanError::OrganicWorkflowUnsupported)
            ));
        }
        for flags in [
            // delete_xxx is a boolean too: only the key-set check rejects it.
            serde_json::json!({"delete_xxx": true}),
            serde_json::json!({"delete_xxx": false, "tmdb_enabled": true}),
            serde_json::json!({"delete_content_types": ["movie"]}),
            serde_json::json!({"other_flag": true}),
            serde_json::json!({"TMDB_enabled": true}),
            serde_json::json!({"tmdb_enabled": "true"}),
            serde_json::json!({"tmdb_enabled": 1}),
            serde_json::json!({"tmdb_enabled": null}),
        ] {
            assert!(
                matches!(
                    validate_supported_params(&params("default", Some(flags.clone())), organic),
                    Err(WriterPlanError::OrganicFlagsUnsupported)
                ),
                "{flags}"
            );
        }
    }

    #[test]
    fn loaded_index_requires_unique_matching_keys() {
        let valid = loaded(HASH_A);
        assert_eq!(index_loaded_torrents(&[valid], false).unwrap().len(), 1);

        let duplicate_a = loaded(HASH_A);
        let duplicate_b = loaded(HASH_A);
        assert!(matches!(
            index_loaded_torrents(&[duplicate_a, duplicate_b], false),
            Err(WriterPlanError::DuplicateLoadedTorrent { info_hash })
                if info_hash == HASH_A
        ));

        let mut mismatched = loaded(HASH_A);
        mismatched.loaded.classifier_input.id = HASH_B.to_owned();
        assert!(matches!(
            index_loaded_torrents(&[mismatched], false),
            Err(WriterPlanError::LoadedInfoHashMismatch {
                loaded_info_hash,
                classifier_info_hash,
            }) if loaded_info_hash == HASH_A && classifier_info_hash == HASH_B
        ));

        let mut unsupported = loaded(HASH_A);
        unsupported.loaded.hint_admission = HintAdmission::Unsupported {
            detail: "languages",
        };
        for live in [false, true] {
            assert!(matches!(
                index_loaded_torrents(std::slice::from_ref(&unsupported), live),
                Err(WriterPlanError::AttachHintUnsupported { info_hash, detail: "languages" })
                    if info_hash == HASH_A
            ));
        }

        // A sourced hint needs the live resolver, and nothing else.
        let mut sourced = loaded(HASH_A);
        sourced.loaded.hint_admission = HintAdmission::NeedsLiveResolver;
        assert!(matches!(
            index_loaded_torrents(std::slice::from_ref(&sourced), false),
            Err(WriterPlanError::AttachHintUnsupported { info_hash, .. })
                if info_hash == HASH_A
        ));
        assert!(index_loaded_torrents(std::slice::from_ref(&sourced), true).is_ok());

        let mut reuse = loaded(HASH_A);
        reuse.loaded.content_ambiguity = Some(ContentAmbiguity::Reuse);
        let mut preserved = loaded(HASH_A);
        preserved.loaded.content_ambiguity = Some(ContentAmbiguity::PreservedType);
        for live in [false, true] {
            assert!(matches!(
                index_loaded_torrents(std::slice::from_ref(&reuse), live),
                Err(WriterPlanError::AmbiguousContentReuse { info_hash }) if info_hash == HASH_A
            ));
            assert!(matches!(
                index_loaded_torrents(std::slice::from_ref(&preserved), live),
                Err(WriterPlanError::AmbiguousPreservedContentType { info_hash })
                    if info_hash == HASH_A
            ));
        }
        // The hint is judged first, so its reason wins.
        unsupported.loaded.content_ambiguity = Some(ContentAmbiguity::Reuse);
        assert!(matches!(
            index_loaded_torrents(std::slice::from_ref(&unsupported), true),
            Err(WriterPlanError::AttachHintUnsupported { .. })
        ));

        let mut incomplete_reuse = loaded(HASH_A);
        incomplete_reuse.loaded.source_backed_content_present = true;
        assert!(matches!(
            index_loaded_torrents(&[incomplete_reuse], false),
            Err(WriterPlanError::ReusableContentNotFullyHydrated { info_hash })
                if info_hash == HASH_A
        ));

        let mut stray_hydration = loaded(HASH_A);
        stray_hydration.reusable_content_fully_hydrated = true;
        assert!(matches!(
            index_loaded_torrents(&[stray_hydration], false),
            Err(WriterPlanError::UnexpectedReusableContentHydration { info_hash })
                if info_hash == HASH_A
        ));
    }

    fn hinted(info_hash: &str) -> WriterLoadedTorrent {
        let mut torrent = loaded(info_hash);
        torrent.loaded.hint_admission = HintAdmission::Unsupported { detail: "episodes" };
        torrent
    }

    fn ambiguous(info_hash: &str) -> WriterLoadedTorrent {
        let mut torrent = loaded(info_hash);
        torrent.loaded.content_ambiguity = Some(ContentAmbiguity::Reuse);
        torrent
    }

    /// With `carve`, a torrent refused for its hint or associations is set
    /// aside with its reason and refusal rather than refusing the job. Every
    /// other refusal still refuses it, and a hash loaded twice is a
    /// duplicate whichever way each copy went.
    #[test]
    fn carving_sets_aside_only_hint_and_association_refusals() {
        let mut preserved = loaded(HASH_B);
        preserved.loaded.content_ambiguity = Some(ContentAmbiguity::PreservedType);
        let all = [hinted(HASH_A), preserved, loaded(HASH_C)];
        let (indexed, carved) = index_or_carve_loaded_torrents(&all, true, true).expect("carve");
        assert_eq!(indexed.keys().copied().collect::<Vec<_>>(), [HASH_C]);
        assert_eq!(
            carved
                .iter()
                .map(|(info_hash, (reason, error))| (*info_hash, *reason, error.to_string()))
                .collect::<Vec<_>>(),
            [
                (
                    HASH_A,
                    CarveReason::Hint,
                    WriterPlanError::AttachHintUnsupported {
                        info_hash: HASH_A.to_owned(),
                        detail: "episodes",
                    }
                    .to_string()
                ),
                (
                    HASH_B,
                    CarveReason::Ambiguous,
                    WriterPlanError::AmbiguousPreservedContentType {
                        info_hash: HASH_B.to_owned(),
                    }
                    .to_string()
                ),
            ]
        );
        // Without carving the first refusal refuses the job, as before.
        assert!(matches!(
            index_or_carve_loaded_torrents(&all, true, false),
            Err(WriterPlanError::AttachHintUnsupported { info_hash, .. }) if info_hash == HASH_A
        ));
        for pair in [
            [hinted(HASH_A), loaded(HASH_A)],
            [loaded(HASH_A), ambiguous(HASH_A)],
            [hinted(HASH_A), ambiguous(HASH_A)],
        ] {
            assert!(matches!(
                index_or_carve_loaded_torrents(&pair, true, true),
                Err(WriterPlanError::DuplicateLoadedTorrent { info_hash }) if info_hash == HASH_A
            ));
        }
        let mut incomplete_reuse = loaded(HASH_A);
        incomplete_reuse.loaded.source_backed_content_present = true;
        assert!(matches!(
            index_or_carve_loaded_torrents(&[incomplete_reuse, hinted(HASH_B)], true, true),
            Err(WriterPlanError::ReusableContentNotFullyHydrated { .. })
        ));
    }

    /// The queue's only consumer composes the rest of a job around the
    /// torrents it carves out. They join Go's ledger after the missing hashes
    /// and before any classifier failure, in request order, and so its retry
    /// job; each names its reason and its refusal. Any other admission
    /// refuses the job at its first such torrent.
    #[test]
    fn a_sole_composition_persists_the_rest_and_retries_the_carved_torrents() {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .expect("runtime");
        let materializer = crate::Materializer::from_core_with_resolver(
            Arc::new(bitmagnet_classifier::NullContentResolver),
            runtime.handle().clone(),
        )
        .expect("compile core classifier");
        let sole = ProcessTorrentAdmission::Sole;
        let compose = |hashes: &[&str], loaded: &[WriterLoadedTorrent], admission| {
            let mut params = supported_params();
            params.info_hashes = hashes
                .iter()
                .map(|hash| ProtocolId::from_hex(hash).expect("fixture hash"))
                .collect();
            compose_writer_plan_in(&materializer, &params, loaded, &Arc::default(), admission)
        };
        let torrents = [hinted(HASH_A), ambiguous(HASH_B), loaded(HASH_C)];
        let hashes = [HASH_B, HASH_D, HASH_C, HASH_A, HASH_B];

        let plan = compose(&hashes, &torrents, sole).expect("a partial plan");
        assert_eq!(
            plan.write_set
                .torrent_contents
                .iter()
                .map(|row| row.info_hash.as_str())
                .collect::<Vec<_>>(),
            [HASH_C]
        );
        assert_eq!(plan.write_set.failed_info_hashes, [HASH_A, HASH_B, HASH_D]);
        let hint = format!(
            "{} (episodes)",
            WriterPlanError::AttachHintUnsupported {
                info_hash: HASH_A.to_owned(),
                detail: "episodes",
            }
        );
        let reuse = WriterPlanError::AmbiguousContentReuse {
            info_hash: HASH_B.to_owned(),
        }
        .to_string();
        assert_eq!(
            plan.failures().causes(),
            [
                WriterFailureCause::MissingHashes {
                    info_hashes: vec![HASH_D.to_owned()]
                },
                WriterFailureCause::Carved {
                    info_hash: HASH_B.to_owned(),
                    reason: CarveReason::Ambiguous,
                    error: reuse.clone(),
                },
                WriterFailureCause::Carved {
                    info_hash: HASH_A.to_owned(),
                    reason: CarveReason::Hint,
                    error: hint.clone(),
                },
            ]
        );
        assert_eq!(
            plan.failures().to_string(),
            format!("missing 1 info hashes\nambiguous: {reuse}\nhint: {hint}")
        );
        assert_eq!(
            plan.failures().carved_reasons(),
            [CarveReason::Ambiguous, CarveReason::Hint]
        );
        assert!(!plan.failures().all_carved());
        assert_eq!(plan.retry_info_hashes(), [HASH_D, HASH_B, HASH_A]);
        assert_eq!(
            plan.retry_job().expect("a retry job").payload,
            format!(
                concat!(
                    "{{\"ClassifierWorkflow\":\"default\",\"ClassifierFlags\":{{",
                    "\"apis_enabled\":false,\"local_search_enabled\":false,",
                    "\"tmdb_enabled\":false}},\"InfoHashes\":[\"{}\",\"{}\",\"{}\"]}}"
                ),
                HASH_D, HASH_B, HASH_A
            )
        );

        // Every failure carved: nothing to persist, no retry job.
        let plan = compose(&[HASH_A, HASH_B], &torrents[..2], sole).expect("an all-carved plan");
        assert!(plan.write_set.torrent_contents.is_empty());
        assert!(plan.failures().all_carved());
        assert_eq!(plan.retry_info_hashes(), [HASH_A, HASH_B]);
        assert!(plan.retry_job().is_none());
        // A missing hash is not carved.
        let plan = compose(&[HASH_A, HASH_D], &torrents[..1], sole).expect("a failed plan");
        assert!(!plan.failures().all_carved());
        // A carved torrent must have been requested, as any other.
        assert!(matches!(
            compose(&[HASH_C], &torrents, sole),
            Err(WriterPlanError::UnrequestedLoadedTorrent { info_hash }) if info_hash == HASH_A
        ));

        for admission in [
            ProcessTorrentAdmission::Organic { max_priority: 0 },
            ProcessTorrentAdmission::FlagsOffOrOn,
        ] {
            assert!(matches!(
                compose(&hashes, &torrents, admission),
                Err(WriterPlanError::AttachHintUnsupported { info_hash, .. }) if info_hash == HASH_A
            ));
        }
        // A materializer that cannot serve the sole admission does not carve.
        let flags_off = crate::Materializer::from_core().expect("compile core classifier");
        let mut params = supported_params();
        params.info_hashes = vec![ProtocolId::from_hex(HASH_A).expect("fixture hash")];
        assert!(matches!(
            compose_writer_plan_in(&flags_off, &params, &torrents[..1], &Arc::default(), sole),
            Err(WriterPlanError::AttachHintUnsupported { .. })
        ));
    }

    /// A split replaces a job with Go's retry job for each distinct torrent,
    /// in request order.
    #[test]
    fn a_split_is_one_retry_job_per_distinct_torrent() {
        let mut params = supported_params();
        params.classifier_workflow = String::new();
        params.classify_mode = 1;
        params.info_hashes = [HASH_B, HASH_A, HASH_B]
            .into_iter()
            .map(|hash| ProtocolId::from_hex(hash).expect("fixture hash"))
            .collect();
        let jobs = split_jobs(&params).expect("split");
        let retry_jobs = [HASH_B, HASH_A]
            .into_iter()
            .map(|hash| {
                compose_retry_job(&params, &[hash.to_owned()], true)
                    .expect("compose")
                    .expect("a retry job")
            })
            .collect::<Vec<_>>();
        assert_eq!(jobs, retry_jobs);
        for job in &jobs {
            assert_eq!(
                (
                    job.queue.as_str(),
                    job.max_retries,
                    job.priority,
                    job.delay,
                    job.status
                ),
                (
                    bitmagnet_queue::PROCESS_TORRENT,
                    2,
                    0,
                    std::time::Duration::ZERO,
                    QueueJobStatus::Pending
                )
            );
            assert!(job.payload.contains("\"ClassifierWorkflow\":\"default\""));
        }
    }

    #[test]
    fn composition_rejects_loaded_torrents_outside_the_request() {
        let materializer = crate::Materializer::from_core().expect("compile core classifier");
        let mut params = supported_params();
        params.info_hashes =
            vec![bitmagnet_queue::ProtocolId::from_hex(HASH_A).expect("fixture hash A")];
        let error = compose_writer_plan(&materializer, &params, &[loaded(HASH_A), loaded(HASH_B)])
            .expect_err("unrequested loaded torrent fails closed");
        assert!(matches!(
            error,
            WriterPlanError::UnrequestedLoadedTorrent { info_hash }
                if info_hash == HASH_B
        ));
    }

    #[test]
    fn composition_is_independent_of_loaded_torrent_order() {
        let materializer = crate::Materializer::from_core().expect("compile core classifier");
        let mut params = supported_params();
        params.info_hashes = vec![
            bitmagnet_queue::ProtocolId::from_hex(HASH_B).expect("fixture hash B"),
            bitmagnet_queue::ProtocolId::from_hex(HASH_A).expect("fixture hash A"),
            bitmagnet_queue::ProtocolId::from_hex(HASH_B).expect("duplicate fixture hash B"),
        ];

        let forward =
            compose_writer_plan(&materializer, &params, &[loaded(HASH_A), loaded(HASH_B)])
                .expect("compose forward loaded order");
        let reverse =
            compose_writer_plan(&materializer, &params, &[loaded(HASH_B), loaded(HASH_A)])
                .expect("compose reverse loaded order");

        assert_eq!(forward, reverse);
    }

    #[test]
    fn persistence_projection_requires_an_exact_unique_supported_keyset() {
        let loaded = [loaded(HASH_A)];
        let indexed = index_loaded_torrents(&loaded, false).expect("index valid source");
        let write_set = WriteSet {
            torrent_contents: vec![row(HASH_A)],
            ..WriteSet::default()
        };
        let projected =
            project_persistence(&write_set, &indexed, &BTreeMap::new()).expect("project valid row");
        assert_eq!(projected.len(), 1);
        assert!(projected.contains_key(&write_set.torrent_contents[0].id));

        let missing = WriteSet {
            torrent_contents: vec![row(HASH_B)],
            ..WriteSet::default()
        };
        assert!(matches!(
            project_persistence(&missing, &indexed, &BTreeMap::new()),
            Err(WriterPlanError::ProjectionSourceMissing { info_hash })
                if info_hash == HASH_B
        ));

        let mut attached_row = row(HASH_A);
        attached_row.content_source = Some("tmdb".to_owned());
        attached_row.content_id = Some("42".to_owned());
        let attached = WriteSet {
            torrent_contents: vec![attached_row],
            ..WriteSet::default()
        };
        assert!(matches!(
            project_persistence(&attached, &indexed, &BTreeMap::new()),
            Err(WriterPlanError::Projection {
                source: WriterProjectionError::AttachedContentUnsupported,
                ..
            })
        ));

        let duplicated_row = row(HASH_A);
        let duplicate = WriteSet {
            torrent_contents: vec![duplicated_row.clone(), duplicated_row],
            ..WriteSet::default()
        };
        assert!(matches!(
            project_persistence(&duplicate, &indexed, &BTreeMap::new()),
            Err(WriterPlanError::DuplicatePersistenceId { .. })
        ));
    }
}
