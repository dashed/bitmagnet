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
//! The PostgreSQL runtime owns candidate selection, the frozen
//! dequeue/settlement transaction, the poll-only worker loop ([`worker`]), and
//! the admitted `process_torrent` claim used by the persisting Rust worker.

mod admission;
pub mod backoff;
mod batch;
mod batch_effects;
mod batch_handler;
mod batch_pg;
mod claim;
mod cleanup;
mod cover;
mod error_text;
mod id;
mod job;
mod message;
mod pause;
mod pg;
mod plan_verdict;
mod process_torrent_pg;
mod producer_pg;
mod purge;
mod settlement;
mod started;
mod status_pg;
pub mod worker;

pub use admission::{Abilities, ProcessTorrentAdmission};
pub use batch::{BatchPlan, BatchPlanError, BatchPlanner, BatchSelection};
pub use batch_handler::{BatchHandleError, BatchReport, PlannedBatch};
pub use claim::{
    Claim, ADMITTED_FLAGS_ON_PROCESS_TORRENT_CLAIM_SQL, ADMITTED_PROCESS_TORRENT_CLAIM_SQL,
    ORGANIC_PAYLOAD_PREDICATE, ORGANIC_PROCESS_TORRENT_CLAIM_SQL, SOLE_PROCESS_TORRENT_CLAIM_SQL,
};
pub use cleanup::Cleanup;
pub use cover::{AfterCommit, NotCovered};
pub use error_text::without_url_queries;
pub use id::ProtocolId;
pub use job::{
    fingerprint, new_queue_job, JobError, QueueJob, QueueJobOptions, QueueJobStatus,
    DEFAULT_ARCHIVAL_DURATION,
};
pub use message::{
    blob_migration_job, process_torrent_batch_job, process_torrent_job, BlobMigrationParams,
    GoTime, JobTorrents, ProcessTorrentBatchParams, ProcessTorrentParams, CLASSIFY_MODE_DEFAULT,
    CLASSIFY_MODE_REMATCH, PROCESS_TORRENT, PROCESS_TORRENT_BATCH,
};
pub use pg::{ConsumeOutcome, DequeuedJob, QueuePgError, QueueStore, PROCESS_TORRENT_SHADOW};
pub use plan_verdict::verdict_of;
pub use process_torrent_pg::{AdmittedConsumeOutcome, JobVerdict};
pub use producer_pg::{
    ensure_jobs_after_commit, ensure_jobs_due_now, ensure_jobs_statement,
    insert_job_idempotent_with_executor, insert_job_once, insert_jobs_strict_with_executor,
    ActiveJobInsertReceipt, PreparedQueueJob,
};
pub use purge::JobScope;
pub use status_pg::ProcessTorrentBatchStatusCount;
