//! SQLx-based PostgreSQL access layer for bitmagnet, mirroring the relevant
//! parts of Go's `internal/database/`.
//!
//! * [`DbConfig`] — connection settings, from `BITMAGNET_POSTGRES_*` env vars
//!   or explicit fields (mirrors `internal/database/postgres.Config`).
//! * [`BoundedPool`] / [`connect`] / [`ping`] — build a bounded pool (or [`PgPool`])
//!   and health-check it within an in-process deadline.
//! * [`stream_torrents_with_files`] + [`TorrentWithBlob`] — keyset-paginated
//!   read of torrents together with their compressed `files_data` blob.
//! * [`stream_torrents_for_index`] + [`TorrentForIndexPage`] — keyset-paginated
//!   read of `torrent_contents` joined with torrents + content (one row per
//!   search document), for the Phase 3 search backfill.
//! * [`batch_torrent_files_ext_agg`] + [`FileExtAgg`] — the per-(torrent,
//!   extension) `torrent_files` aggregate, the actual side of the L2 `verify`
//!   parity checker (Job A).
//! * [`read_deleted_torrents`] / [`prune_deleted_torrents`] — the deletion-audit
//!   window read and merge-base-gated retention prune.
//! * [`read_changed_torrent_keys`] — which torrents changed in a window of time,
//!   for the followers of the search indexes. [`stream_torrents_for_index_info_hashes`]
//!   and [`read_torrents_with_files`] then read what they are now.
//! * [`check_rights`] — whether the program's role may do what the program needs.
//! * [`Reader`] and [`BoundedTransaction`] — reads and writes with a time limit that
//!   PostgreSQL keeps too.
//! * [`Racer`] — reads with a second statement, for when the first one takes long.
//! * [`SavesInParts`] — saves a batch so that one bad item costs no other, and a database that
//!   can't save for a while costs nothing. [`SaveError`] says what an error means for that.
//! * [`Pauses`] — how long to wait before the same is asked again.
//!
//! All queries use the runtime [`sqlx::query()`] API (not the compile-time
//! `query!` macros), so the crate builds and tests green without a live
//! database or `DATABASE_URL`.
//!
//! See `docs/rust-rewrite-plan.md`.

mod agg;
mod bounded;
mod changed;
mod changes;
mod compatibility;
mod config;
mod connection;
mod deleted;
mod error;
mod goose;
mod pauses;
mod pool;
mod racer;
mod reader;
mod rights;
mod save_error;
mod save_in_parts;
mod stream;
mod write;

pub use agg::{batch_torrent_files_ext_agg, FileExtAgg};
pub use bounded::{
    save_nothing, BoundedError, BoundedTransaction, CommitError, OpenTransaction, Resting,
    Savepoint, Working,
};
pub use changed::Changed;
pub use changes::{read_changed_torrent_keys, ChangeSource, ChangedTorrentKey};
pub use compatibility::{
    admit_compatibility_generation, check_binary_compatibility, check_mutation_compatibility,
    check_stage_transition, read_observed_database_state, resolve_effective_state,
    write_compatibility_record, BinaryCompatibility, CompatibilityError, CompatibilityRecord,
    ObservedDatabaseState, RetirementStage, TransitionPrereqs, COMPATIBILITY_GENERATION_KV_KEY,
    COMPATIBILITY_RECORD_VERSION, GENERATION_BLOB_ONLY_FENCE, GENERATION_LEGACY_DUAL_WRITE,
    GENERATION_RETIRED,
};
pub use config::DbConfig;
pub use deleted::{deletions_after, prune_deleted_torrents, read_deleted_torrents, DeletionsAfter};
pub use error::{DbError, Result};
pub use goose::{
    admit_pg, assert_goose_applied_head, read_goose_applied_head, GooseAppliedHead,
    GooseHeadMismatch, PgAdmissionError, NEWEST_MIGRATION,
};
pub use pauses::Pauses;
pub use pool::{connect, ping, BoundedPool};
pub use racer::{Racer, Second, SecondEnds, Statement};
pub use reader::{Reader, Snapshot};
pub use rights::{check_rights, RightsError};
pub use save_error::{Means, SaveError};
pub use save_in_parts::{CanSave, Ended, InTheWay, SaveInParts, SavesInParts};
pub use stream::{
    read_torrents_with_files, stream_changed_torrents, stream_torrents_for_index,
    stream_torrents_for_index_info_hashes, stream_torrents_with_files, TorrentForIndex,
    TorrentForIndexPage, TorrentWithBlob,
};

pub use write::{debt, place, Commit, Cover, RestingWrite, Write};

/// Re-exported so callers can name the pool type without depending on `sqlx`
/// directly.
pub use sqlx::PgPool;
