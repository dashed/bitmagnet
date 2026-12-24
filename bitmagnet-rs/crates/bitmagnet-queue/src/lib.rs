//! Phase-3 Lane Q — PG job-queue substrate. Contract:
//! `docs/dev/rust-rewrite/phase3-contracts.md` §1.
//!
//! This milestone ports the pure-logic pieces of the queue substrate whose
//! output must be byte/bound-identical to the Go oracle:
//!
//! - **Fingerprint** ([`job`] + [`message`]): `hex(sha256(queue || json(payload)))`
//!   over the three job payload types, reproducing Go's `encoding/json` exactly
//!   (per-type casing, `omitempty` on struct/array fields, sorted map keys).
//! - **Backoff** ([`backoff`]): the deterministic base + bounded jitter of
//!   `queue.CalculateBackoff`.
//! - **Batch planning** ([`batch`]): ordered database pages to child jobs,
//!   priorities, keyset continuation, and the deliberately page-granular chunk
//!   boundary.
//!
//! The PostgreSQL runtime still owns candidate selection, the frozen
//! dequeue/settlement transaction, the poll-only consumer, the admitted
//! `process_torrent` claim used by the persisting Rust worker, and the bounded
//! processed-row shadow mirror.

pub mod backoff;
pub mod batch;
mod batch_handler;
mod batch_pg;
mod claim;
mod gc_pg;
pub mod id;
pub mod job;
pub mod message;
pub mod pg;
mod process_torrent_pg;
mod producer_pg;
mod status_pg;
pub mod worker;

pub use batch::{BatchPlan, BatchPlanError, BatchPlanner, BatchSelection};
pub use batch_handler::{BatchHandleError, BatchHandleReport};
pub use claim::Claim;
pub use gc_pg::DEFAULT_GC_INTERVAL;
pub use id::ProtocolId;
pub use job::{
    fingerprint, new_queue_job, JobError, QueueJob, QueueJobOptions, QueueJobStatus,
    DEFAULT_ARCHIVAL_DURATION,
};
pub use message::{
    blob_migration_job, process_torrent_batch_job, process_torrent_job, BlobMigrationParams,
    GoTime, ProcessTorrentBatchParams, ProcessTorrentParams, BLOB_MIGRATION,
    BLOB_MIGRATION_DEFAULT_CHUNK_SIZE, CLASSIFY_MODE_DEFAULT, CLASSIFY_MODE_REMATCH,
    PROCESS_TORRENT, PROCESS_TORRENT_BATCH,
};
pub use pg::{
    ConsumeOutcome, Consumer, ConsumerConfig, DequeuedJob, MirrorBootstrap, MirrorConfig,
    MirrorCursor, MirrorIneligibleReason, MirrorReport, QueuePgError, QueueStore,
    ShadowJobEnvelopeV1, PROCESS_TORRENT_SHADOW, SHADOW_JOB_ENVELOPE_VERSION,
};
pub use process_torrent_pg::{
    AdmittedConsumeOutcome, JobVerdict, ProcessTorrentAdmission,
    ADMITTED_FLAGS_ON_PROCESS_TORRENT_CLAIM_SQL, ADMITTED_PROCESS_TORRENT_CLAIM_SQL,
    ORGANIC_PAYLOAD_PREDICATE, ORGANIC_PROCESS_TORRENT_CLAIM_SQL, SOLE_PROCESS_TORRENT_CLAIM_SQL,
};
pub use producer_pg::{
    ensure_jobs_after_commit, insert_job_idempotent_with_executor,
    insert_jobs_strict_with_executor, prepare_pg_queue_job_values, ActiveJobInsertReceipt,
    PgQueueJobValues, PreparedQueueJob,
};
pub use status_pg::{
    IngestShadowStatusSnapshot, ProcessTorrentBatchStatusCount,
    INGEST_SHADOW_GOOSE_VERSION_METRIC_NAME, INGEST_SHADOW_SCRATCH_JOBS_METRIC_NAME,
    QUEUE_JOBS_METRIC_HELP, QUEUE_JOBS_METRIC_NAME,
};
