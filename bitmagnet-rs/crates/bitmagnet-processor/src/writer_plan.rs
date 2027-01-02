//! Composition of the supported processor writer intent.
//!
//! The loader, classifier materializer, volatile-field projection, and
//! transaction kernel deliberately landed as separate parity gates. This
//! module joins the first three into the exact input image expected by
//! [`crate::persist_write_set`]. [`persist_writer_plan`] writes it with that
//! transaction kernel, and makes the jobs for the torrents that it leaves.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use bitmagnet_blocking::Written;
use bitmagnet_job_plan::{Child, Consumer, Hash, Job, Plan, Seen, Verdict, Why, Workflow};
use bitmagnet_model::InfoHash;
use bitmagnet_queue::{
    process_torrent_job, JobError, ProcessTorrentAdmission, ProcessTorrentParams, ProtocolId,
    QueueJob, QueueJobOptions, QueuePgError, QueueStore,
};
use sqlx::PgPool;

use crate::live::ResolveScope;
use crate::load::{ContentAmbiguity, HintAdmission};
use crate::persist::{persist_write_set_with_episode_objects, validate_persistence_input};
use crate::supported_subset::{
    has_explicit_attach_flags_off, has_explicit_attach_flags_on, has_explicit_default_workflow,
    has_only_boolean_attach_flags, has_organic_workflow,
};
use crate::writer_projection::project_torrent_persistence;
use crate::{
    load_writer_torrents, resolved_workflow, ContentPersistence, ContentPersistenceKey,
    InputVersion, MaterializeError, Materializer, PersistError, TorrentContentPersistence,
    WriteSet, WriterLoadError, WriterLoadedTorrent, WriterProjectionError,
};

/// One structured member of Go's ordered processor `errors.Join` ledger.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum WriterFailureCause {
    /// One aggregate error for every requested torrent absent from the load,
    /// in request order.
    MissingHashes { info_hashes: Vec<String> },
    /// One raw classifier error for a loaded torrent.
    Classifier {
        info_hash: String,
        rendered_error: String,
    },
}

impl fmt::Display for WriterFailureCause {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::MissingHashes { info_hashes } => {
                write!(formatter, "missing {} info hashes", info_hashes.len())
            }
            Self::Classifier { rendered_error, .. } => formatter.write_str(rendered_error),
        }
    }
}

/// Ordered failure image used by all-failed and retry-publication errors.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct WriterFailures {
    causes: Vec<WriterFailureCause>,
}

impl WriterFailures {
    #[cfg(test)]
    pub(crate) fn causes(&self) -> &[WriterFailureCause] {
        &self.causes
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.causes.is_empty()
    }

    /// The torrents that failed, and how each did.
    fn seen(&self) -> impl Iterator<Item = (&str, Seen)> {
        self.causes.iter().flat_map(|cause| {
            let (info_hashes, seen) = match cause {
                WriterFailureCause::MissingHashes { info_hashes } => {
                    (info_hashes.as_slice(), Seen::Missing)
                }
                WriterFailureCause::Classifier { info_hash, .. } => {
                    (std::slice::from_ref(info_hash), Seen::Failed)
                }
            };
            (info_hashes.iter()).map(move |info_hash| (info_hash.as_str(), seen))
        })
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
/// Failed hashes remain canonical in the write-set for comparison. How each failed is
/// in [`Self::failures`].
#[derive(Debug, PartialEq)]
pub struct WriterPlan {
    write_set: WriteSet,
    persistence: BTreeMap<String, TorrentContentPersistence>,
    content_persistence: BTreeMap<ContentPersistenceKey, ContentPersistence>,
    versions: BTreeMap<String, InputVersion>,
    failures: WriterFailures,
    /// Info hashes whose empty episodes Go stores as `{}` rather than `NULL`.
    empty_episode_objects: BTreeSet<String>,
    /// These were deleted and blocked before the job began.
    done: BTreeSet<InfoHash>,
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

    /// The requested torrents that were not there.
    pub(crate) fn missing(&self) -> Vec<InfoHash> {
        (self.failures.causes.iter())
            .filter_map(|cause| match cause {
                WriterFailureCause::MissingHashes { info_hashes } => Some(info_hashes),
                WriterFailureCause::Classifier { .. } => None,
            })
            .flatten()
            .map(|info_hash| info_hash.parse().expect("the hex of a requested hash"))
            .collect()
    }

    /// Takes these of the [missing](Self::missing) torrents for done. The others stay
    /// failures.
    ///
    /// This run then leaves what the run that did them would have left: if others
    /// fail, a job for those alone.
    pub(crate) fn are_done(&mut self, info_hashes: &BTreeSet<InfoHash>) {
        self.done.extend(info_hashes);
        let done: BTreeSet<String> = info_hashes.iter().map(ToString::to_string).collect();
        for cause in &mut self.failures.causes {
            if let WriterFailureCause::MissingHashes { info_hashes } = cause {
                info_hashes.retain(|info_hash| !done.contains(info_hash));
            }
        }
        (self.failures.causes).retain(|cause| match cause {
            WriterFailureCause::MissingHashes { info_hashes } => !info_hashes.is_empty(),
            WriterFailureCause::Classifier { .. } => true,
        });
        (self.write_set.failed_info_hashes).retain(|info_hash| !done.contains(info_hash));
    }

    /// Borrow Go's ordered missing/classifier failure ledger.
    #[must_use]
    pub fn failures(&self) -> &WriterFailures {
        &self.failures
    }

    /// What became of the torrents of the job, once `written` is committed. A torrent of which
    /// neither says anything is not in here either, and then it counts as failed. Two answers about
    /// one torrent are an error: the job would end by the first of them.
    fn seen(&self, written: &Written) -> Result<Vec<(Hash, Seen)>, PersistError> {
        let parsed = |info_hash: &str| -> InfoHash {
            info_hash.parse().expect("the hex of a requested hash")
        };
        let failed = (self.failures.seen()).map(|(info_hash, seen)| (parsed(info_hash), seen));
        let written = [
            (&written.saved, Seen::Saved),
            (&written.deleted, Seen::Deleted),
            (&written.changed, Seen::Changed),
            (&written.gone, Seen::Gone),
        ];
        let written = (written.into_iter())
            .flat_map(|(torrents, seen)| torrents.iter().map(move |torrent| (*torrent, seen)));
        // Missing and blocked, so nobody is to bring them back.
        let blocked = self.done.iter().map(|torrent| (*torrent, Seen::Gone));
        let mut all = BTreeMap::new();
        for (torrent, seen) in failed.chain(written).chain(blocked) {
            if all.insert(*torrent.as_bytes(), seen).is_some() {
                return Err(PersistError::TwoAnswers(torrent));
            }
        }
        Ok(all.into_iter().collect())
    }
}

/// Durable side-effect receipt from successful writer-plan coordination.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PersistWriterPlanReceipt {
    /// Whether there is a job for the torrents that failed.
    pub retry: bool,
    /// False only for a plan with nothing to classify, delete or retry.
    pub persisted: bool,
}

/// Persist one validated writer plan, and queue jobs for the torrents that it leaves.
///
/// If every torrent failed, this returns [`PersistWriterPlanError::AllFailed`] and
/// writes nothing: what becomes of the request is up to its caller, as in Go. If only
/// some did, they go into a job of their own, as `request` asks. This function
/// queues the job after the write commits. Go inserts it in the transaction
/// that saves the other torrents.
///
/// A deletion is work like a classification: it does not wait for another torrent
/// of the job to succeed. Go differs. It ignores the deletions of a job in which
/// no torrent is classified, and acknowledges or fails that job without them.
///
/// A torrent is written only if it is still what was classified. If it is not, or
/// if someone is writing it, a new job classifies it again, as `request` asks.
/// Go rolls back the batch if a target is busy, gone or changed. Its queue
/// leaves the original job waiting after a clean rollback.
///
/// This is for a caller that is not a job itself. The worker queues the new jobs in
/// the transaction that settles the old one.
pub async fn persist_writer_plan(
    pool: &PgPool,
    request: &ProcessTorrentParams,
    plan: &WriterPlan,
) -> Result<PersistWriterPlanReceipt, PersistWriterPlanError> {
    let (ended, _) = persist_for_job(pool, job_plan(request, 0), plan).await?;
    let Verdict::Done(children) = ended.verdict() else {
        return Err(PersistWriterPlanError::AllFailed {
            failures: plan.failures.clone(),
        });
    };
    let jobs = (children.iter())
        .map(|child| job_of(child, ended.options()))
        .collect::<Result<Vec<_>, _>>()?;
    if !jobs.is_empty() {
        QueueStore::new(pool.clone()).ensure_jobs(&jobs).await?;
    }
    Ok(PersistWriterPlanReceipt {
        retry: children.iter().any(|child| child.why() == Why::Failed),
        persisted: plan.write_set.has_work(),
    })
}

/// The job that asks for this, before anything is known of its torrents.
pub(crate) fn job_plan(
    request: &ProcessTorrentParams,
    priority: i32,
) -> Job<&ProcessTorrentParams> {
    let named: Vec<_> = (request.info_hashes.iter())
        .map(|id| *id.as_bytes())
        .collect();
    Job::new(&named, priority, request)
}

/// The job that does what `child` says, and asks for it as `request` does.
pub(crate) fn job_of(child: &Child, request: &&ProcessTorrentParams) -> Result<QueueJob, JobError> {
    let params = ProcessTorrentParams {
        classify_mode: request.classify_mode,
        classifier_workflow: match child.workflow() {
            Workflow::AsNamed => request.classifier_workflow.clone(),
            Workflow::Resolved => resolved_workflow(request).to_owned(),
        },
        classifier_flags: request.classifier_flags.clone(),
        info_hashes: (child.torrents().iter())
            .map(|hash| ProtocolId::from_bytes(*hash))
            .collect(),
    };
    let options = QueueJobOptions::default()
        .with_priority(child.priority())
        .with_delay(Duration::from_secs(child.pause()));
    process_torrent_job(&params, options)
}

/// [`persist_writer_plan`] for a `job`, which has to queue what the returned plan
/// asks for when it settles. If the settle fails, the job runs again as a whole.
/// Also says how many of the torrents that had changed were only being [scraped](Written::scraped).
pub(crate) async fn persist_for_job<O>(
    pool: &PgPool,
    job: Job<O>,
    plan: &WriterPlan,
) -> Result<(Plan<O>, usize), PersistError> {
    let written = if plan.write_set.has_work() {
        persist_write_set_with_episode_objects(
            pool,
            &plan.write_set,
            &plan.persistence,
            &plan.content_persistence,
            &plan.versions,
            &plan.empty_episode_objects,
        )
        .await?
    } else {
        Written::default()
    };
    Ok((job.after_write(&plan.seen(&written)?), written.scraped))
}

/// Why a writer plan was not persisted, or not all of it.
#[derive(Debug, thiserror::Error)]
pub enum PersistWriterPlanError {
    #[error("{failures}")]
    AllFailed { failures: WriterFailures },
    #[error(transparent)]
    Persist(#[from] PersistError),
    /// A job for the rest could not be put together.
    #[error(transparent)]
    Job(#[from] JobError),
    /// What the plan had is written.
    #[error("no job could be queued for the other torrents: {0}")]
    Queue(#[from] QueuePgError),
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
    let scope = Arc::new(match admission.consumer() {
        Consumer::Sole => ResolveScope::sole(),
        Consumer::Shared => ResolveScope::default(),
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
    // The queue's only consumer names every torrent that it can't take, so that it
    // can go on with the others. Any other worker leaves the whole job to Go.
    if admission.consumer() == Consumer::Sole {
        let refused = refused_torrents(params, loaded, materializer.is_live());
        if !refused.is_empty() {
            return Err(WriterPlanError::TorrentsRefused(refused));
        }
    }
    let indexed = index_loaded_torrents(loaded, materializer.is_live())?;
    reject_unrequested_loaded_torrents(params, indexed.keys())?;
    let materialized = materializer.materialize_scoped(
        params,
        loaded.iter().map(|torrent| &torrent.loaded),
        scope,
    )?;
    let write_set = materialized.write_set;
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
    let failures = compose_writer_failures(params, &indexed, materialized.classifier_failures);
    let failed_set = (failures.seen())
        .map(|(info_hash, _)| info_hash)
        .collect::<BTreeSet<_>>();
    let canonical_failed_set = write_set
        .failed_info_hashes
        .iter()
        .map(String::as_str)
        .collect::<BTreeSet<_>>();
    if failed_set != canonical_failed_set {
        return Err(WriterPlanError::FailureLedgerMismatch);
    }
    Ok(WriterPlan {
        write_set,
        persistence,
        content_persistence,
        versions,
        failures,
        empty_episode_objects,
        done: BTreeSet::new(),
    })
}

/// Go's failure ledger: the missing hashes, then the classifier failures.
fn compose_writer_failures(
    params: &ProcessTorrentParams,
    indexed: &BTreeMap<&str, &WriterLoadedTorrent>,
    classifier_failures: Vec<crate::ClassifierFailure>,
) -> WriterFailures {
    let missing = params
        .info_hashes
        .iter()
        .map(|info_hash| (*info_hash).to_hex())
        .filter(|info_hash| !indexed.contains_key(info_hash.as_str()))
        .collect::<Vec<_>>();
    let mut causes =
        Vec::with_capacity(classifier_failures.len() + usize::from(!missing.is_empty()));
    if !missing.is_empty() {
        causes.push(WriterFailureCause::MissingHashes {
            info_hashes: missing,
        });
    }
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
fn index_loaded_torrents(
    loaded: &[WriterLoadedTorrent],
    live: bool,
) -> Result<BTreeMap<&str, &WriterLoadedTorrent>, WriterPlanError> {
    let mut indexed = BTreeMap::new();
    for torrent in loaded {
        let info_hash = torrent.loaded.info_hash.as_str();
        if let Some(refusal) = torrent_refusal(torrent, live) {
            return Err(refusal);
        }
        validate_reusable_content_hydration(torrent)?;
        if torrent.loaded.info_hash != torrent.loaded.classifier_input.id {
            return Err(WriterPlanError::LoadedInfoHashMismatch {
                loaded_info_hash: torrent.loaded.info_hash.clone(),
                classifier_info_hash: torrent.loaded.classifier_input.id.clone(),
            });
        }
        if indexed.insert(info_hash, torrent).is_some() {
            return Err(WriterPlanError::DuplicateLoadedTorrent {
                info_hash: info_hash.to_owned(),
            });
        }
    }
    Ok(indexed)
}

/// Each requested torrent that the plan cannot reproduce Go for, and why, in the order of
/// the request.
fn refused_torrents(
    params: &ProcessTorrentParams,
    loaded: &[WriterLoadedTorrent],
    live: bool,
) -> Vec<(ProtocolId, WriterPlanError)> {
    let mut refused = (loaded.iter())
        .filter_map(|torrent| {
            let refusal = torrent_refusal(torrent, live)?;
            Some((torrent.loaded.info_hash.as_str(), refusal))
        })
        .collect::<BTreeMap<_, _>>();
    (params.info_hashes.iter())
        .filter_map(|id| Some((*id, refused.remove(id.to_hex().as_str())?)))
        .collect()
}

/// Why the plan cannot reproduce Go for `torrent`, judged on its hint first:
/// an explicit hint the loader refused, a sourced one without a `live`
/// resolver, or associations Go picks among by row order.
fn torrent_refusal(torrent: &WriterLoadedTorrent, live: bool) -> Option<WriterPlanError> {
    let info_hash = || torrent.loaded.info_hash.clone();
    let hint_detail = match torrent.loaded.hint_admission {
        HintAdmission::Supported => None,
        HintAdmission::NeedsLiveResolver if live => None,
        HintAdmission::NeedsLiveResolver => Some("sourced hint without a live resolver"),
        HintAdmission::Unsupported { detail } => Some(detail),
    };
    if let Some(detail) = hint_detail {
        return Some(WriterPlanError::AttachHintUnsupported {
            info_hash: info_hash(),
            detail,
        });
    }
    Some(match torrent.loaded.content_ambiguity? {
        ContentAmbiguity::Reuse => WriterPlanError::AmbiguousContentReuse {
            info_hash: info_hash(),
        },
        ContentAmbiguity::PreservedType => WriterPlanError::AmbiguousPreservedContentType {
            info_hash: info_hash(),
        },
    })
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
    /// Only as the queue's only consumer. Every torrent of the job that has such a
    /// refusal of its own, in the order of the request.
    #[error("writer plan cannot reproduce Go for {} torrents", .0.len())]
    TorrentsRefused(Vec<(ProtocolId, WriterPlanError)>),
    #[error("writer plan failure ledger does not match its failed hashes")]
    FailureLedgerMismatch,
}

impl WriterPlanError {
    /// What an abstain log names beyond the error text: the column or
    /// condition behind an [`Self::AttachHintUnsupported`], empty otherwise.
    #[must_use]
    pub(crate) fn abstain_detail(&self) -> &'static str {
        match self {
            Self::AttachHintUnsupported { detail, .. } => detail,
            _ => "",
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};
    use std::sync::Arc;
    use std::time::Duration;

    use bitmagnet_blocking::{BlockError, Written};
    use bitmagnet_classifier::ClassifierInput;
    use bitmagnet_job_plan::{Consumer, Plan, Refusal, Seen, Stop, Verdict};
    use bitmagnet_model::InfoHash;
    use bitmagnet_queue::{
        ProcessTorrentAdmission, ProcessTorrentParams, ProtocolId, QueueJob, QueueJobStatus,
    };
    use serde_json::Value;
    use sqlx::postgres::PgPoolOptions;

    use super::{
        compose_writer_failures, compose_writer_plan, compose_writer_plan_in,
        index_loaded_torrents, job_of, job_plan, persist_for_job, project_persistence,
        validate_supported_params, WriterFailureCause, WriterFailures, WriterPlan, WriterPlanError,
    };
    use crate::load::{ContentAmbiguity, HintAdmission};
    use crate::{
        ClassifierFailure, InputVersion, LoadedTorrent, PersistError, TorrentContentPersistence,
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

    fn plan(write_set: WriteSet) -> WriterPlan {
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
        let missing = write_set.failed_info_hashes.clone();
        let versions = (write_set.torrent_contents.iter())
            .map(|row| &row.info_hash)
            .chain(&write_set.delete_info_hashes)
            .map(|info_hash| (info_hash.clone(), InputVersion::default()))
            .collect();
        let failures = if missing.is_empty() {
            WriterFailures::default()
        } else {
            WriterFailures {
                causes: vec![WriterFailureCause::MissingHashes {
                    info_hashes: missing,
                }],
            }
        };
        WriterPlan {
            write_set,
            persistence,
            content_persistence: BTreeMap::new(),
            versions,
            failures,
            empty_episode_objects: BTreeSet::new(),
            done: BTreeSet::new(),
        }
    }

    fn ids<S: AsRef<str>>(info_hashes: &[S]) -> Vec<ProtocolId> {
        (info_hashes.iter())
            .map(|hash| ProtocolId::from_hex(hash.as_ref()).expect("fixture hash"))
            .collect()
    }

    fn jobs_of(plan: &Plan<&ProcessTorrentParams>) -> Vec<QueueJob> {
        let Verdict::Done(children) = plan.verdict() else {
            panic!("the job is not done: {:?}", plan.verdict());
        };
        (children.iter())
            .map(|child| job_of(child, plan.options()).expect("compose"))
            .collect()
    }

    fn jobs_after(
        params: &ProcessTorrentParams,
        priority: i32,
        plan: &WriterPlan,
        written: &Written,
    ) -> Vec<QueueJob> {
        let seen = plan.seen(written).expect("one answer for each torrent");
        jobs_of(&job_plan(params, priority).after_write(&seen))
    }

    /// The first torrent of the job is saved, and the second is missing.
    fn jobs_after_a_miss(params: &ProcessTorrentParams) -> Vec<QueueJob> {
        let job = job_plan(params, 7);
        let seen = [Seen::Saved, Seen::Missing];
        let seen: Vec<_> = job.torrents().iter().copied().zip(seen).collect();
        jobs_of(&job.after_write(&seen))
    }

    #[test]
    fn the_retry_job_has_the_missing_torrents_in_order_and_once() {
        let materializer = crate::Materializer::from_core().expect("compile core classifier");
        let mut params = supported_params();
        params.info_hashes = [HASH_C, HASH_B, HASH_A, HASH_C]
            .into_iter()
            .map(|hash| ProtocolId::from_hex(hash).expect("fixture hash"))
            .collect();

        let plan = compose_writer_plan(&materializer, &params, &[loaded(HASH_A)])
            .expect("one classified row and two missing hashes");

        assert_eq!(plan.write_set.failed_info_hashes, [HASH_B, HASH_C]);
        assert_eq!(
            plan.failures().causes(),
            [WriterFailureCause::MissingHashes {
                info_hashes: vec![HASH_C.to_owned(), HASH_B.to_owned()]
            }]
        );
        assert_eq!(plan.failures().to_string(), "missing 2 info hashes");
        assert_eq!(plan.write_set.torrent_contents.len(), 1);
        let saved = Written {
            saved: vec![HASH_A.parse().expect("fixture hash")],
            ..Written::default()
        };
        let retry_job = &jobs_after(&params, 7, &plan, &saved)[0];
        assert_eq!(
            retry_job.payload,
            concat!(
                "{\"ClassifierWorkflow\":\"default\",\"ClassifierFlags\":{",
                "\"apis_enabled\":false,\"local_search_enabled\":false,",
                "\"tmdb_enabled\":false},\"InfoHashes\":[",
                "\"cccccccccccccccccccccccccccccccccccccccc\",",
                "\"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb\"]}"
            )
        );
        assert_eq!(
            retry_job.fingerprint,
            "7a2217530245c5019f69d7189df486e1824315354918a7be1ca0bf166d8708d5"
        );
    }

    /// Go's retry message names the workflow the job RESOLVED, so a job that
    /// named none is retried under the default by name.
    #[test]
    fn the_retry_job_names_the_resolved_workflow() {
        let mut params = supported_params();
        params.classifier_workflow = String::new();
        params.classify_mode = 1;
        params.info_hashes = ids(&[HASH_A, HASH_B]).into();
        let retry_job = &jobs_after_a_miss(&params)[0];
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
        let retry_job = &jobs_after_a_miss(&params)[0];
        assert!(
            retry_job
                .payload
                .contains("\"ClassifierWorkflow\":\"custom\""),
            "{}",
            retry_job.payload
        );
    }

    #[test]
    fn a_missing_torrent_that_is_blocked_is_done_and_the_others_still_fail() {
        let failure = |info_hash: &str| ClassifierFailure {
            info_hash: info_hash.to_owned(),
            rendered_error: "classifier failed".to_owned(),
        };
        let params = ProcessTorrentParams {
            info_hashes: ids(&[HASH_A, HASH_B, HASH_A, HASH_C]).into(),
            ..supported_params()
        };
        let present = loaded(HASH_C);
        let failures = compose_writer_failures(
            &params,
            &BTreeMap::from([(HASH_C, &present)]),
            vec![failure(HASH_C)],
        );
        let mut plan = plan(WriteSet {
            failed_info_hashes: vec![HASH_A.to_owned(), HASH_B.to_owned(), HASH_C.to_owned()],
            ..WriteSet::default()
        });
        plan.failures = failures;
        let hash = |hash: &str| hash.parse::<InfoHash>().expect("fixture hash");
        assert_eq!(plan.missing(), [hash(HASH_A), hash(HASH_B)]);

        plan.are_done(&BTreeSet::from([hash(HASH_A)]));
        assert_eq!(plan.missing(), [hash(HASH_B)]);
        assert_eq!(plan.write_set().failed_info_hashes, [HASH_B, HASH_C]);
        assert_eq!(
            plan.failures().to_string(),
            "missing 1 info hashes\nclassifier failed"
        );

        // It is about missing ones only: this one was there, and failed.
        plan.are_done(&BTreeSet::from([hash(HASH_B)]));
        assert_eq!(plan.failures().to_string(), "classifier failed");
        assert_eq!(plan.missing(), []);
    }

    /// Otherwise the job would be done with a torrent that failed, or the other way round.
    #[test]
    fn a_torrent_with_two_answers_is_an_error() {
        let hash = |hash: &str| hash.parse::<InfoHash>().expect("fixture hash");
        let mut failed = plan(WriteSet::default());
        failed.failures = WriterFailures {
            causes: vec![WriterFailureCause::MissingHashes {
                info_hashes: vec![HASH_B.to_owned()],
            }],
        };
        failed.done = BTreeSet::from([hash(HASH_C)]);
        let only_a = Written {
            saved: vec![hash(HASH_A)],
            ..Written::default()
        };
        assert_eq!(failed.seen(&only_a).expect("one answer each").len(), 3);

        let and = |more: Written| Written {
            saved: [&only_a.saved[..], &more.saved].concat(),
            ..more
        };
        for (twice, written) in [
            (HASH_A, and(only_a.clone())),
            (
                HASH_A,
                and(Written {
                    changed: vec![hash(HASH_A)],
                    ..Written::default()
                }),
            ),
            (
                HASH_B,
                and(Written {
                    saved: vec![hash(HASH_B)],
                    ..Written::default()
                }),
            ),
            (
                HASH_C,
                and(Written {
                    deleted: vec![hash(HASH_C)],
                    ..Written::default()
                }),
            ),
        ] {
            match failed.seen(&written) {
                Err(PersistError::TwoAnswers(torrent)) => assert_eq!(torrent, hash(twice)),
                other => panic!("{written:?}: {other:?}"),
            }
        }
    }

    #[test]
    fn missing_torrents_come_before_failed_ones_in_the_retry_job() {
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
                    info_hashes: vec![HASH_C.to_owned()]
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
            "missing 1 info hashes\nclassifier B failed\nclassifier A failed"
        );
        let mut failed = plan(WriteSet::default());
        failed.failures = failures;
        // Another torrent is done, so the job is.
        params.info_hashes = ids(&[HASH_C, HASH_D, HASH_B, HASH_A]).into();
        failed.done = BTreeSet::from([HASH_D.parse().expect("fixture hash")]);
        let jobs = jobs_after(&params, 7, &failed, &Written::default());
        let asked: Value = serde_json::from_str(&jobs[0].payload).expect("a payload");
        assert_eq!(
            asked["InfoHashes"],
            serde_json::json!([HASH_C, HASH_B, HASH_A])
        );
        assert_eq!((jobs.len(), jobs[0].priority), (1, 0));
    }

    /// The database can't be reached here, so a plan with work fails, and one without
    /// must not try.
    #[tokio::test]
    async fn a_deletion_is_work_and_neither_a_failure_nor_an_empty_job_is() {
        let pool = PgPoolOptions::new()
            .connect_lazy("postgresql://localhost/bitmagnet_writer_plan_closed")
            .expect("parse lazy test pool URL");
        pool.close().await;
        let owned = |hashes: &[&str]| hashes.iter().map(|&hash| hash.to_owned()).collect();
        let persist = async |deleted: &[&str], failed: &[&str]| {
            let plan = plan(WriteSet {
                delete_info_hashes: owned(deleted),
                failed_info_hashes: owned(failed),
                ..WriteSet::default()
            });
            let mut params = supported_params();
            params.info_hashes = ids(&[deleted, failed].concat()).into();
            let (ended, _) = persist_for_job(&pool, job_plan(&params, 0), &plan).await?;
            Ok::<_, PersistError>(format!("{:?}", ended.verdict()))
        };
        for (deleted, failed) in [
            (&[HASH_A, HASH_B][..], &[][..]),
            (&[HASH_A][..], &[HASH_B][..]),
        ] {
            let error = persist(deleted, failed).await.expect_err("no database");
            assert!(
                matches!(
                    error,
                    PersistError::Blocking(BlockError::Begin(sqlx::Error::PoolClosed))
                ),
                "{error:?}"
            );
        }
        assert_eq!(persist(&[], &[HASH_B]).await.expect("no write"), "Again");
        assert_eq!(persist(&[], &[]).await.expect("no write"), "Done([])");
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

    /// The queue's only consumer learns of every torrent that has a refusal of its own,
    /// in the order of the request. Any other admission stops at the first, and what
    /// refuses the whole job still does.
    #[test]
    fn a_sole_composition_names_every_torrent_it_refuses() {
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
            let params = ProcessTorrentParams {
                info_hashes: ids(hashes).into(),
                ..supported_params()
            };
            compose_writer_plan_in(&materializer, &params, loaded, &Arc::default(), admission)
        };
        let mut preserved = loaded(HASH_D);
        preserved.loaded.content_ambiguity = Some(ContentAmbiguity::PreservedType);
        let torrents = [hinted(HASH_A), ambiguous(HASH_B), loaded(HASH_C), preserved];
        let hashes = [HASH_B, HASH_D, HASH_C, HASH_A, HASH_B];

        let Err(WriterPlanError::TorrentsRefused(refused)) = compose(&hashes, &torrents, sole)
        else {
            panic!("the torrents are refused");
        };
        assert_eq!(
            refused.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
            ids(&[HASH_B, HASH_D, HASH_A])
        );
        assert!(matches!(
            &refused[..],
            [
                (_, WriterPlanError::AmbiguousContentReuse { info_hash: b }),
                (_, WriterPlanError::AmbiguousPreservedContentType { info_hash: d }),
                (_, WriterPlanError::AttachHintUnsupported { info_hash: a, detail: "episodes" }),
            ] if (b.as_str(), d.as_str(), a.as_str()) == (HASH_B, HASH_D, HASH_A)
        ));

        // The others alone are classified, and a missing one is a failure like any other.
        let missing = "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee";
        let plan = compose(&[missing, HASH_C], &torrents[2..3], sole).expect("a plan");
        assert_eq!(plan.write_set.torrent_contents.len(), 1);
        assert_eq!(plan.write_set.failed_info_hashes, [missing]);

        for admission in [
            ProcessTorrentAdmission::Organic { max_priority: 0 },
            ProcessTorrentAdmission::FlagsOffOrOn,
        ] {
            assert!(matches!(
                compose(&hashes, &torrents, admission),
                Err(WriterPlanError::AttachHintUnsupported { info_hash, .. }) if info_hash == HASH_A
            ));
        }
        // A materializer that cannot serve the sole admission stops at the first too.
        let flags_off = crate::Materializer::from_core().expect("compile core classifier");
        let params = ProcessTorrentParams {
            info_hashes: ids(&[HASH_A]).into(),
            ..supported_params()
        };
        assert!(matches!(
            compose_writer_plan_in(&flags_off, &params, &torrents[..1], &Arc::default(), sole),
            Err(WriterPlanError::AttachHintUnsupported { .. })
        ));
    }

    /// The jobs of a split ask for the same as the old one, have its priority, and are
    /// otherwise Go's retry jobs. So does the job for torrents that had changed, but it
    /// names the workflow as the old one did, and waits.
    #[test]
    fn the_jobs_that_follow_ask_for_the_same() {
        let params = ProcessTorrentParams {
            classifier_workflow: String::new(),
            classify_mode: 1,
            info_hashes: ids(&[HASH_B, HASH_C, HASH_A]).into(),
            ..supported_params()
        };
        let hash = |hash: &str| *ids(&[hash])[0].as_bytes();
        let refused = Refusal::Torrents(vec![hash(HASH_A), hash(HASH_B)]);
        let refused = Stop::Refused(refused);
        let split = job_plan(&params, 7).stopped(refused, Consumer::Sole);
        let changed = job_plan(&params, 7).after_write(&[
            (hash(HASH_C), Seen::Saved),
            (hash(HASH_B), Seen::Changed),
            (hash(HASH_A), Seen::Gone),
        ]);
        let jobs = [jobs_of(&split), jobs_of(&changed)].concat();
        let expected = [
            (&[HASH_B, HASH_A][..], "default", 0),
            (&[HASH_C][..], "default", 0),
            (&[HASH_B][..], "", 5),
        ];
        assert_eq!(jobs.len(), expected.len());
        for (job, (hashes, workflow, pause)) in jobs.iter().zip(expected) {
            let asked = ProcessTorrentParams {
                classifier_workflow: workflow.to_owned(),
                info_hashes: ids(hashes).into(),
                ..params.clone()
            };
            assert_eq!(
                job.payload,
                serde_json::to_string(&asked).expect("encode the request")
            );
            assert_eq!(
                (job.queue.as_str(), job.max_retries, job.priority, job.delay),
                (
                    bitmagnet_queue::PROCESS_TORRENT,
                    2,
                    7,
                    Duration::from_secs(pause)
                )
            );
            assert_eq!(job.status, QueueJobStatus::Pending);
        }
    }

    /// A torrent about which nobody has said anything is not done, and runs again.
    #[test]
    fn a_torrent_that_the_plan_forgot_is_not_done() {
        let params = ProcessTorrentParams {
            info_hashes: ids(&[HASH_A, HASH_B]).into(),
            ..supported_params()
        };
        let plan = plan(WriteSet {
            torrent_contents: vec![row(HASH_A)],
            ..WriteSet::default()
        });
        let written = Written {
            saved: vec![HASH_A.parse().expect("fixture hash")],
            ..Written::default()
        };
        let jobs = jobs_after(&params, 0, &plan, &written);
        let asked: Value = serde_json::from_str(&jobs[0].payload).expect("a payload");
        assert_eq!(
            (jobs.len(), &asked["InfoHashes"]),
            (1, &serde_json::json!([HASH_B]))
        );
    }

    #[test]
    fn composition_rejects_loaded_torrents_outside_the_request() {
        let materializer = crate::Materializer::from_core().expect("compile core classifier");
        let mut params = supported_params();
        params.info_hashes = ids(&[HASH_A]).into();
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
        params.info_hashes = ids(&[HASH_B, HASH_A]).into();

        let forward =
            compose_writer_plan(&materializer, &params, &[loaded(HASH_A), loaded(HASH_B)])
                .expect("compose forward loaded order");
        let reverse =
            compose_writer_plan(&materializer, &params, &[loaded(HASH_B), loaded(HASH_A)])
                .expect("compose reverse loaded order");

        assert_eq!(forward, reverse);
    }

    /// A mixed parent where A is saved, B fails, C changed after it was read, D is intentionally
    /// deleted, and E is already blocked (with duplicate occurrences of A and C) produces exact
    /// per-occurrence fates, child identities, and child options; all-success and standalone
    /// deletion controls settle `Complete` with zero follow-up jobs.
    #[test]
    fn mixed_outcome_accounts_for_saved_failed_changed_deleted_and_all_success_control() {
        const HASH_E: &str = "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee";
        let hash = |hex: &str| hex.parse::<InfoHash>().expect("fixture hash");
        let params = ProcessTorrentParams {
            classify_mode: 1,
            classifier_workflow: String::new(),
            info_hashes: ids(&[HASH_A, HASH_B, HASH_C, HASH_D, HASH_E, HASH_A, HASH_C]).into(),
            ..supported_params()
        };
        let mut mixed_plan = plan(WriteSet::default());
        mixed_plan.failures = WriterFailures {
            causes: vec![WriterFailureCause::Classifier {
                info_hash: HASH_B.to_owned(),
                rendered_error: "classifier B failed".to_owned(),
            }],
        };
        mixed_plan.done = BTreeSet::from([hash(HASH_E)]);
        let written = Written {
            saved: vec![hash(HASH_A)],
            deleted: vec![hash(HASH_D)],
            changed: vec![hash(HASH_C)],
            gone: Vec::new(),
            scraped: 0,
        };

        let seen = mixed_plan.seen(&written).expect("one answer per torrent");
        // `ProcessTorrentParams.info_hashes` coalesces duplicate hashes via `ProtocolIdSet`,
        // while `Job::new` also tracks raw duplicate occurrences without duplicating children.
        let raw_with_duplicates: Vec<bitmagnet_job_plan::Hash> =
            [HASH_A, HASH_B, HASH_C, HASH_D, HASH_E, HASH_A, HASH_C]
                .into_iter()
                .map(|hex| *hash(hex).as_bytes())
                .collect();
        let raw_ended =
            bitmagnet_job_plan::Job::new(&raw_with_duplicates, 7, &params).after_write(&seen);
        assert_eq!(
            raw_ended.fates(),
            [
                bitmagnet_job_plan::Fate::Saved,
                bitmagnet_job_plan::Fate::InChild(0),
                bitmagnet_job_plan::Fate::InChild(1),
                bitmagnet_job_plan::Fate::Deleted,
                bitmagnet_job_plan::Fate::Gone,
                bitmagnet_job_plan::Fate::Saved,
                bitmagnet_job_plan::Fate::InChild(1),
            ]
        );
        let ended = job_plan(&params, 7).after_write(&seen);
        assert_eq!(
            ended.fates(),
            [
                bitmagnet_job_plan::Fate::Saved,
                bitmagnet_job_plan::Fate::InChild(0),
                bitmagnet_job_plan::Fate::InChild(1),
                bitmagnet_job_plan::Fate::Deleted,
                bitmagnet_job_plan::Fate::Gone,
            ]
        );
        let verdict = bitmagnet_queue::verdict_of(&ended, String::new(), job_of);
        let bitmagnet_queue::JobVerdict::Split(children) = verdict else {
            panic!("mixed outcome must split into retry and changed children, got {verdict:?}");
        };
        assert_eq!(children.len(), 2, "expected failed child and changed child");

        let expected_failed = ProcessTorrentParams {
            classifier_workflow: "default".to_owned(),
            info_hashes: ids(&[HASH_B]).into(),
            ..params.clone()
        };
        let expected_changed = ProcessTorrentParams {
            classifier_workflow: String::new(),
            info_hashes: ids(&[HASH_C]).into(),
            ..params.clone()
        };
        assert_eq!(
            children[0].payload,
            serde_json::to_string(&expected_failed).expect("encode failed child")
        );
        assert_eq!(
            (children[0].priority, children[0].delay),
            (0, Duration::ZERO)
        );
        assert_eq!(
            children[1].payload,
            serde_json::to_string(&expected_changed).expect("encode changed child")
        );
        assert_eq!(
            (children[1].priority, children[1].delay),
            (7, Duration::from_secs(5))
        );

        // All-success control: saved + intentionally deleted + already blocked settles Complete.
        let control_params = ProcessTorrentParams {
            info_hashes: ids(&[HASH_A, HASH_D, HASH_E, HASH_A]).into(),
            ..params.clone()
        };
        let mut control_plan = plan(WriteSet::default());
        control_plan.done = BTreeSet::from([hash(HASH_E)]);
        let control_written = Written {
            saved: vec![hash(HASH_A)],
            deleted: vec![hash(HASH_D)],
            changed: Vec::new(),
            gone: Vec::new(),
            scraped: 0,
        };
        let control_seen = control_plan
            .seen(&control_written)
            .expect("one answer per control torrent");
        let control_ended = job_plan(&control_params, 7).after_write(&control_seen);
        assert_eq!(
            control_ended.fates(),
            [
                bitmagnet_job_plan::Fate::Saved,
                bitmagnet_job_plan::Fate::Deleted,
                bitmagnet_job_plan::Fate::Gone,
            ]
        );
        assert_eq!(
            bitmagnet_queue::verdict_of(&control_ended, String::new(), job_of),
            bitmagnet_queue::JobVerdict::Complete
        );

        // Standalone intentional deletion settles Complete with no follow-up jobs.
        let delete_params = ProcessTorrentParams {
            info_hashes: ids(&[HASH_D]).into(),
            ..params
        };
        let delete_plan = plan(WriteSet::default());
        let delete_written = Written {
            deleted: vec![hash(HASH_D)],
            ..Written::default()
        };
        let delete_ended = job_plan(&delete_params, 7)
            .after_write(&delete_plan.seen(&delete_written).expect("deleted seen"));
        assert_eq!(delete_ended.fates(), [bitmagnet_job_plan::Fate::Deleted]);
        assert_eq!(
            bitmagnet_queue::verdict_of(&delete_ended, String::new(), job_of),
            bitmagnet_queue::JobVerdict::Complete
        );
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

    #[test]
    fn ephyra_deterministic_splits_preserve_work_flags_and_progress() {
        use bitmagnet_campaign::prelude::*;
        use bitmagnet_campaign::{
            assert_seen, run, Refusal as CampaignRefusal, Seen as CampaignSeen,
        };
        use bitmagnet_queue::{verdict_of, JobVerdict};

        #[derive(Clone, Debug)]
        struct SplitCase {
            hashes: Vec<&'static str>,
            priority: i32,
            classify_mode: i32,
            workflow: &'static str,
            flags: Option<BTreeMap<String, Value>>,
            kind: u8,
            refused_mask: u8,
        }

        let pool = [HASH_A, HASH_B, HASH_C, HASH_D];
        let gen_case = move |g: &mut Source| -> SplitCase {
            let len = g.int(0..=6);
            let mut hashes = Vec::with_capacity(len);
            for _ in 0..len {
                hashes.push(*g.pick(&pool));
            }
            let priority = *g.pick(&[0, 4, 7, 10, 20]);
            let classify_mode = *g.pick(&[0, 1]);
            let workflow = *g.pick(&["", "default", "custom"]);
            let flags = if g.bool() {
                Some(BTreeMap::from([
                    ("apis_enabled".to_owned(), Value::Bool(g.bool())),
                    ("local_search_enabled".to_owned(), Value::Bool(g.bool())),
                    ("tmdb_enabled".to_owned(), Value::Bool(g.bool())),
                ]))
            } else {
                None
            };
            let kind = g.int(0..=5);
            let refused_mask = g.int(0..=15);
            SplitCase {
                hashes,
                priority,
                classify_mode,
                workflow,
                flags,
                kind,
                refused_mask,
            }
        };

        let check_split_verdict = |parent: &ProcessTorrentParams,
                                   priority: i32,
                                   verdict: &JobVerdict|
         -> Result<(), CampaignRefusal> {
            let mut parent_distinct = Vec::new();
            for h in parent.info_hashes.iter() {
                if !parent_distinct.contains(h) {
                    parent_distinct.push(*h);
                }
            }
            let expected_wf = if parent.classifier_workflow.is_empty() {
                "default"
            } else {
                parent.classifier_workflow.as_str()
            };
            let JobVerdict::Split(children) = verdict else {
                return Ok(());
            };
            if children.len() < 2 {
                return Err(CampaignRefusal::new(
                    "split produced fewer than two children",
                    format!("children={}", children.len()),
                ));
            }
            let mut covered = BTreeSet::new();
            for child in children {
                let decoded: ProcessTorrentParams = serde_json::from_str(&child.payload)
                    .map_err(|err| CampaignRefusal::new("invalid child payload", err))?;
                if decoded.info_hashes.is_empty()
                    || decoded.info_hashes.len() >= parent_distinct.len()
                {
                    return Err(CampaignRefusal::new(
                        "self-reproducing or empty child split",
                        format!(
                            "child_len={} parent_distinct={}",
                            decoded.info_hashes.len(),
                            parent_distinct.len()
                        ),
                    ));
                }
                if decoded.classifier_flags != parent.classifier_flags {
                    return Err(CampaignRefusal::new(
                        "child changed classifier_flags",
                        format!(
                            "got={:?} want={:?}",
                            decoded.classifier_flags, parent.classifier_flags
                        ),
                    ));
                }
                if decoded.classify_mode != parent.classify_mode
                    || decoded.classifier_workflow != expected_wf
                    || child.priority != priority
                    || child.delay != Duration::ZERO
                {
                    return Err(CampaignRefusal::new(
                        "child changed execution options",
                        format!(
                            "child={decoded:?} prio={} delay={:?}",
                            child.priority, child.delay
                        ),
                    ));
                }
                // Verify strict order preservation relative to parent_distinct.
                let mut last_pos = None;
                for h in decoded.info_hashes.iter() {
                    let Some(pos) = parent_distinct.iter().position(|p| p == h) else {
                        return Err(CampaignRefusal::new(
                            "child fabricated unrequested torrent",
                            format!("{h:?}"),
                        ));
                    };
                    if let Some(prev) = last_pos {
                        if pos <= prev {
                            return Err(CampaignRefusal::new(
                                "child violated first-occurrence order or duplicated hash",
                                format!("pos={pos} prev={prev}"),
                            ));
                        }
                    }
                    last_pos = Some(pos);
                    if !covered.insert(*h) {
                        return Err(CampaignRefusal::new(
                            "torrent appeared in multiple split children",
                            format!("{h:?}"),
                        ));
                    }
                }
            }
            let want: BTreeSet<_> = parent_distinct.iter().copied().collect();
            if covered != want {
                return Err(CampaignRefusal::new(
                    "omitted group or missing torrent in split",
                    format!("covered={} want={}", covered.len(), want.len()),
                ));
            }
            Ok(())
        };

        let config = Config::default()
            .name("queue_splits_248")
            .seed(20_270_248)
            .tests(200)
            .no_regressions();
        let report = run(&config, gen_case, |case| {
            let mut seen = CampaignSeen::nothing();
            let params = ProcessTorrentParams {
                classifier_workflow: case.workflow.to_owned(),
                classify_mode: case.classify_mode,
                classifier_flags: case.flags.clone(),
                info_hashes: ids(&case.hashes).into(),
            };
            let refused_hashes: Vec<[u8; 20]> = pool
                .iter()
                .enumerate()
                .filter(|(idx, _)| (case.refused_mask & (1u8 << idx)) != 0)
                .map(|(_, h)| *ids(&[*h])[0].as_bytes())
                .collect();
            let (stop, consumer) = match case.kind {
                0 => (
                    Stop::Refused(Refusal::Torrents(refused_hashes)),
                    Consumer::Sole,
                ),
                1 => (Stop::Refused(Refusal::Unnamed), Consumer::Sole),
                2 => (Stop::Refused(Refusal::Payload), Consumer::Sole),
                3 => (Stop::Transient, Consumer::Sole),
                4 => (Stop::Unknown, Consumer::Sole),
                _ => (Stop::Refused(Refusal::Unnamed), Consumer::Shared),
            };
            let plan = job_plan(&params, case.priority).stopped(stop, consumer);
            let verdict = verdict_of(&plan, "stopped".to_owned(), job_of);
            check_split_verdict(&params, case.priority, &verdict)?;
            seen.mark(matches!(verdict, JobVerdict::Split(_)), "split");
            seen.mark(matches!(verdict, JobVerdict::FailNow(_)), "failed_for_good");
            seen.mark(matches!(verdict, JobVerdict::Fail(_)), "whole_job_retry");
            seen.mark(matches!(verdict, JobVerdict::Abstain(_)), "shared_abstain");
            let distinct = job_plan(&params, case.priority).torrents().len();
            seen.mark(
                distinct < case.hashes.len() && matches!(verdict, JobVerdict::Split(_)),
                "split_with_duplicates",
            );
            Ok(seen)
        });
        assert_seen(
            &report,
            [
                ("split", 1),
                ("failed_for_good", 1),
                ("whole_job_retry", 1),
                ("shared_abstain", 1),
                ("split_with_duplicates", 1),
            ],
        );

        // Negative controls: self-reproducing split, omitted group, and changed child flag must fail.
        let parent = ProcessTorrentParams {
            classifier_workflow: String::new(),
            classify_mode: 1,
            info_hashes: ids(&[HASH_A, HASH_B, HASH_C]).into(),
            ..supported_params()
        };
        let valid_plan = job_plan(&parent, 7).stopped(
            Stop::Refused(Refusal::Torrents(vec![*ids(&[HASH_A])[0].as_bytes()])),
            Consumer::Sole,
        );
        let valid_verdict = verdict_of(&valid_plan, "stopped".to_owned(), job_of);
        check_split_verdict(&parent, 7, &valid_verdict).expect("valid split passes");

        let JobVerdict::Split(valid_children) = valid_verdict else {
            panic!("expected split");
        };

        // 1. Omitted group fails.
        let omitted = JobVerdict::Split(vec![valid_children[0].clone()]);
        assert!(check_split_verdict(&parent, 7, &omitted).is_err());

        // 2. Self-reproducing split (child has all parent hashes) fails.
        let mut self_repro_params = parent.clone();
        self_repro_params.classifier_workflow = "default".to_owned();
        let self_repro_job = bitmagnet_queue::process_torrent_job(
            &self_repro_params,
            bitmagnet_queue::QueueJobOptions::default().with_priority(7),
        )
        .expect("job");
        let self_repro = JobVerdict::Split(vec![self_repro_job, valid_children[0].clone()]);
        let err = check_split_verdict(&parent, 7, &self_repro).unwrap_err();
        assert_eq!(err.reason(), "self-reproducing or empty child split");

        // 3. Changed child flag fails.
        let mut bad_flag_children = valid_children;
        let mut bad_params: ProcessTorrentParams =
            serde_json::from_str(&bad_flag_children[0].payload).expect("payload");
        bad_params.classifier_flags = None;
        bad_flag_children[0].payload = serde_json::to_string(&bad_params).expect("encode");
        let err =
            check_split_verdict(&parent, 7, &JobVerdict::Split(bad_flag_children)).unwrap_err();
        assert_eq!(err.reason(), "child changed classifier_flags");
    }
}
