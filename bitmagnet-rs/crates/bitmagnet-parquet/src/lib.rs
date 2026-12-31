//! `bitmagnet-parquet` — the L2 export/refresh library.
//!
//! Productionizes the throwaway `bench/blob_export`: it streams
//! `torrents.files_data` blobs and writes the immutable Parquet **generations**
//! the DuckDB file-search sidecar serves from.
//!
//! Pipeline (one blob stream, fanned out by [`export::Sinks`]):
//! 1. **decode** (`decode`) — blob → one `FileRow` a file, G1 path-derived
//!    extension, decode errors counted (V3).
//! 2. **fact** (`fact`) — sorted-by-`(extension, size)` slim Parquet, ZSTD,
//!    1 M row groups, bloom OFF (zone-map pruning).
//! 3. **rollups** (`rollup`) — `agg_ext` + `agg_torrent_ext` Parquet (the
//!    `<3 ms` facet/collapse lever; serving Parquet beats a native DuckDB table
//!    100–1000× per the CB campaign).
//! 4. **generation** ([`generation`]) — where the files lie, and what the names lead to.
//!    [`publish`] is the only code that writes a name or deletes a file.
//! 5. **delta** (`delta`) — minute refresh with a tombstone key set
//!    (FB-B1a supersession incl. deletes); read-time anti-join is the sidecar's job.
//!
//! Jobs: [`export::run_compaction`], [`export::run_delta`], [`seal::run_seal`],
//! [`seal::run_fold`], [`seal::run_merge_base`].
//!
//! The DROP-gate parity checker (Job A, blob ⟺ `torrent_files`) lives in
//! [`verify`] and runs as the `verify` CLI subcommand.

mod decode;
mod delta;
#[cfg_attr(not(feature = "duckdb-sort"), allow(dead_code))]
mod duck;
pub mod export;
mod fact;
pub mod generation;
mod layers;
mod manifest;
pub mod publish;
mod rollup;
mod schema;
pub mod seal;
mod sinks;
#[cfg(not(feature = "duckdb-sort"))]
mod small_fold;
pub mod verify;

pub use decode::is_padding_path;
pub use duck::SortLimits;
pub use fact::SortMode;
