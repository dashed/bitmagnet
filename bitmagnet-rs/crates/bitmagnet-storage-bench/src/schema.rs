//! Machine-readable schemas and constants for storage footprint inventories and
//! repeatable disposable-restore benchmarks (#795).
//!
//! All maps use [`BTreeMap`] so serialized JSON keys are deterministic across
//! runs, platforms, and Rust versions.

use std::collections::BTreeMap;
use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Serialize};

/// Schema version embedded in every emitted inventory and benchmark JSON document.
pub(crate) const SCHEMA_VERSION: &str = "bitmagnet.storage-bench/v1";

/// Standard caution note attached to index inventory records and reports.
pub(crate) const ZERO_SCAN_DELETION_CAUTION: &str = "Zero idx_scan during the observed stats window alone NEVER justifies index deletion; verify stats_reset_at, replica/standby readers, periodic jobs, and query callers first.";

/// Core Bitmagnet tables explicitly inventoried by Command 1 (#795).
pub(crate) const CORE_INVENTORY_TABLES: &[&str] = &[
    "torrents",
    "torrent_contents",
    "torrents_torrent_sources",
    "torrent_files",
    "torrent_file_summary",
    "torrent_pieces",
    "queue_jobs",
    "reprocess_batch_requests",
];

/// PostgreSQL GUC settings recorded in [`EnvironmentMetadata`].
pub(crate) const TRACKED_PG_SETTINGS: &[&str] = &[
    "shared_buffers",
    "work_mem",
    "effective_cache_size",
    "maintenance_work_mem",
    "random_page_cost",
    "max_parallel_workers_per_gather",
    "lc_collate",
    "lc_ctype",
];

/// Label describing cache state during a measurement phase.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum CacheState {
    Unknown,
    Cold,
    Warm,
    Mixed,
}

/// Whether legacy `torrent_files` and `files_data` blobs are concurrently written.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum DualWriteStatus {
    /// Both `torrent_files` rows and non-null `torrents.files_data` exist for overlapping torrents.
    Detected {
        overlapping_torrents: u64,
        recent_overlapping_torrents: u64,
    },
    /// `torrent_files` exists, but no overlap with `files_data` was observed.
    NotDetected {
        torrents_with_blob: u64,
        torrents_with_legacy_files: u64,
    },
    /// Legacy `torrent_files` table is absent from the schema.
    LegacyTableAbsent,
    /// Table exists but corpus has zero multi-file/blob torrents to classify.
    InsufficientData,
}

/// Hardware summary captured on the host running the inventory or benchmark.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct HardwareSummary {
    pub(crate) os: String,
    pub(crate) arch: String,
    pub(crate) logical_cpus: usize,
    pub(crate) total_memory_bytes: Option<u64>,
}

/// Complete environment metadata recorded alongside every report.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(crate) struct EnvironmentMetadata {
    pub(crate) git_revision: String,
    pub(crate) applied_goose_migration_head: Option<i64>,
    pub(crate) expected_newest_migration: i64,
    pub(crate) postgres_version: String,
    pub(crate) postgres_settings: BTreeMap<String, String>,
    pub(crate) enabled_search_backends: Vec<String>,
    pub(crate) hardware: HardwareSummary,
    pub(crate) stats_reset_at: Option<String>,
    pub(crate) stats_observation_seconds: Option<f64>,
    pub(crate) cache_state: CacheState,
    pub(crate) seed: Option<u64>,
    pub(crate) torrent_files_exists: bool,
    pub(crate) dual_write_detected: DualWriteStatus,
}

/// Per-index size, usage counters, and caller metadata.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(crate) struct IndexInventory {
    pub(crate) index_name: String,
    pub(crate) size_bytes: u64,
    pub(crate) idx_scan: u64,
    pub(crate) idx_tup_read: u64,
    pub(crate) idx_tup_fetch: u64,
    pub(crate) is_unique: bool,
    pub(crate) is_primary: bool,
    pub(crate) is_valid: bool,
    pub(crate) definition: String,
    pub(crate) observation_period_seconds: Option<f64>,
    pub(crate) known_callers: Vec<String>,
    pub(crate) deletion_caution_note: String,
}

/// Exact non-overlapping storage breakdown for a single PostgreSQL table.
///
/// Reconciliation identities:
/// - `heap_bytes == heap_main_bytes + heap_aux_forks_bytes`
/// - `toast_bytes == toast_heap_bytes + toast_index_bytes`
/// - `indexes_bytes == sum(idx.size_bytes for idx in indexes)`
/// - `table_total_bytes == heap_bytes + toast_bytes + indexes_bytes`
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(crate) struct TableInventory {
    pub(crate) table_name: String,
    pub(crate) present: bool,
    pub(crate) live_tuples: u64,
    pub(crate) dead_tuples: u64,
    pub(crate) estimated_dead_bytes: u64,
    pub(crate) heap_main_bytes: u64,
    pub(crate) heap_aux_forks_bytes: u64,
    pub(crate) heap_bytes: u64,
    pub(crate) toast_heap_bytes: u64,
    pub(crate) toast_index_bytes: u64,
    pub(crate) toast_bytes: u64,
    pub(crate) indexes_bytes: u64,
    pub(crate) table_total_bytes: u64,
    pub(crate) indexes: Vec<IndexInventory>,
}

/// Distribution of BitTorrent v1/v2 identity keys across `torrents`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct IdentityKeyDistribution {
    pub(crate) info_hash_v1_null: u64,
    pub(crate) info_hash_v1_equals_pk: u64,
    pub(crate) info_hash_v1_alias: u64,
    pub(crate) info_hash_v2_non_null: u64,
    pub(crate) info_hash_v2_null: u64,
    pub(crate) hybrid_both_v1_and_v2: u64,
    pub(crate) pure_v2_only: u64,
}

/// Summary distribution of byte lengths (e.g. `octet_length(files_data)`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(crate) struct ByteDistribution {
    pub(crate) count: u64,
    pub(crate) total_bytes: u64,
    pub(crate) min_bytes: u64,
    pub(crate) p50_bytes: u64,
    pub(crate) p95_bytes: u64,
    pub(crate) p99_bytes: u64,
    pub(crate) max_bytes: u64,
    pub(crate) mean_bytes: f64,
}

/// Drift counters comparing `torrents`, `files_data`, `file_extensions`,
/// `torrent_file_summary`, and (when present) `torrent_files`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct SummaryDrift {
    pub(crate) torrents_with_blob_missing_summary: u64,
    pub(crate) summaries_without_blob: u64,
    pub(crate) file_count_mismatch_vs_torrents_files_count: u64,
    pub(crate) extensions_mismatch_jsonb_vs_summary: u64,
    pub(crate) multi_status_without_blob_or_legacy_files: u64,
    pub(crate) legacy_torrent_files_torrents_missing_blob: Option<u64>,
}

/// Corpus-level counts and distributions captured from the snapshot.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(crate) struct CorpusDistribution {
    pub(crate) total_torrents: u64,
    pub(crate) total_files_estimated: u64,
    pub(crate) identity_keys: IdentityKeyDistribution,
    pub(crate) files_status_counts: BTreeMap<String, u64>,
    pub(crate) files_data_not_null: u64,
    pub(crate) files_data_null: u64,
    pub(crate) blob_compressed_bytes: ByteDistribution,
    pub(crate) summary_drift: SummaryDrift,
}

/// Sidecar artifact classification.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum SidecarKind {
    Tantivy,
    Parquet,
    Pathsearch,
    Other,
}

impl FromStr for SidecarKind {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_ascii_lowercase().as_str() {
            "tantivy" => Ok(Self::Tantivy),
            "parquet" => Ok(Self::Parquet),
            "pathsearch" => Ok(Self::Pathsearch),
            "other" => Ok(Self::Other),
            other => Err(format!(
                "unknown sidecar kind {other:?}; expected tantivy, parquet, pathsearch, or other"
            )),
        }
    }
}

/// Disk footprint for a single sidecar directory (read-only traversal).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct SidecarArtifact {
    pub(crate) kind: SidecarKind,
    pub(crate) path: String,
    pub(crate) exists: bool,
    pub(crate) file_count: u64,
    pub(crate) total_bytes: u64,
    pub(crate) peak_rebuild_estimate_bytes: u64,
}

/// Aggregate sidecar disk footprint.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct SidecarInventory {
    pub(crate) entries: Vec<SidecarArtifact>,
    pub(crate) total_sidecar_bytes: u64,
}

/// WAL, temporary file, and rebuild-headroom metrics from PostgreSQL statistics.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct WalAndTempMetrics {
    pub(crate) pg_stat_database_temp_files: u64,
    pub(crate) pg_stat_database_temp_bytes: u64,
    pub(crate) pg_stat_wal_bytes: Option<u64>,
    pub(crate) estimated_peak_rebuild_bytes: u64,
    pub(crate) peak_rebuild_formula: String,
}

/// Per-torrent and per-file footprint density figures.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(crate) struct DensityMetrics {
    pub(crate) torrent_count: u64,
    pub(crate) file_count: u64,
    pub(crate) pg_bytes_per_torrent: Option<f64>,
    pub(crate) pg_bytes_per_file: Option<f64>,
    pub(crate) total_bytes_per_torrent: Option<f64>,
    pub(crate) total_bytes_per_file: Option<f64>,
}

/// Single reconciliation invariant check record.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct ReconciliationCheck {
    pub(crate) name: String,
    pub(crate) passed: bool,
    pub(crate) expected_bytes: u64,
    pub(crate) actual_bytes: u64,
    pub(crate) message: String,
}

/// Complete reconciliation summary verifying zero double-counting of TOAST or blobs.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct ReconciliationResult {
    pub(crate) passed: bool,
    pub(crate) tables_reconciled: usize,
    pub(crate) postgres_inventoried_bytes: u64,
    pub(crate) postgres_heap_bytes: u64,
    pub(crate) postgres_toast_bytes: u64,
    pub(crate) postgres_indexes_bytes: u64,
    /// Informational subset of `torrents.heap_bytes + torrents.toast_bytes`;
    /// NEVER added to `postgres_inventoried_bytes` or `grand_total_bytes`.
    pub(crate) blob_bytes_included_in_torrents_storage: u64,
    pub(crate) sidecar_bytes: u64,
    pub(crate) grand_total_bytes: u64,
    pub(crate) checks: Vec<ReconciliationCheck>,
    pub(crate) errors: Vec<String>,
}

/// Top-level output of Command 1 (`inventory`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(crate) struct InventoryReport {
    pub(crate) schema_version: String,
    pub(crate) generated_at: String,
    pub(crate) synthetic: bool,
    pub(crate) read_only_verified: bool,
    pub(crate) zero_scan_caution: String,
    pub(crate) environment: EnvironmentMetadata,
    pub(crate) tables: Vec<TableInventory>,
    pub(crate) other_tables: Vec<TableInventory>,
    pub(crate) database_total_bytes: u64,
    pub(crate) corpus: CorpusDistribution,
    pub(crate) sidecars: SidecarInventory,
    pub(crate) wal_and_temp: WalAndTempMetrics,
    pub(crate) density: DensityMetrics,
    pub(crate) reconciliation: ReconciliationResult,
}

/// The 12 required workload query classes from `#795`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum QueryClass {
    ExactIdLookup,
    BroadTerm,
    RareTerm,
    CjkSearch,
    ExtensionOnly,
    SameFileSizeRange,
    PathRefinement,
    CommonTermZeroPassingCategory,
    DeepTies,
    ExactAndEstimatedCounts,
    FallbackQuery,
    TorznabNewest,
}

impl QueryClass {
    /// Complete ordered list of all 12 required query classes.
    pub(crate) const ALL: [Self; 12] = [
        Self::ExactIdLookup,
        Self::BroadTerm,
        Self::RareTerm,
        Self::CjkSearch,
        Self::ExtensionOnly,
        Self::SameFileSizeRange,
        Self::PathRefinement,
        Self::CommonTermZeroPassingCategory,
        Self::DeepTies,
        Self::ExactAndEstimatedCounts,
        Self::FallbackQuery,
        Self::TorznabNewest,
    ];

    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::ExactIdLookup => "exact_id_lookup",
            Self::BroadTerm => "broad_term",
            Self::RareTerm => "rare_term",
            Self::CjkSearch => "cjk_search",
            Self::ExtensionOnly => "extension_only",
            Self::SameFileSizeRange => "same_file_size_range",
            Self::PathRefinement => "path_refinement",
            Self::CommonTermZeroPassingCategory => "common_term_zero_passing_category",
            Self::DeepTies => "deep_ties",
            Self::ExactAndEstimatedCounts => "exact_and_estimated_counts",
            Self::FallbackQuery => "fallback_query",
            Self::TorznabNewest => "torznab_newest",
        }
    }
}

impl fmt::Display for QueryClass {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Extracted PostgreSQL `EXPLAIN (ANALYZE, BUFFERS, WAL, FORMAT JSON)` metrics.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(crate) struct ExplainSummary {
    pub(crate) planning_time_ms: f64,
    pub(crate) execution_time_ms: f64,
    pub(crate) shared_hit_blocks: u64,
    pub(crate) shared_read_blocks: u64,
    pub(crate) shared_dirtied_blocks: u64,
    pub(crate) shared_written_blocks: u64,
    pub(crate) local_hit_blocks: u64,
    pub(crate) local_read_blocks: u64,
    pub(crate) temp_read_blocks: u64,
    pub(crate) temp_written_blocks: u64,
    pub(crate) wal_records: u64,
    pub(crate) wal_fpi: u64,
    pub(crate) wal_bytes: u64,
    pub(crate) plan_rows: u64,
    pub(crate) actual_rows: u64,
    pub(crate) root_node_type: String,
    pub(crate) explain_file: Option<String>,
}

/// Per-class latency, reliability, I/O, and blob-fallback metrics.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(crate) struct QueryClassMetrics {
    pub(crate) query_class: QueryClass,
    pub(crate) cache_state: CacheState,
    pub(crate) concurrent_writes_active: bool,
    pub(crate) sample_count: usize,
    pub(crate) skipped_count: usize,
    pub(crate) timeout_count: usize,
    pub(crate) error_count: usize,
    pub(crate) timeout_fraction: f64,
    pub(crate) error_fraction: f64,
    pub(crate) p50_ms: f64,
    pub(crate) p95_ms: f64,
    pub(crate) p99_ms: f64,
    pub(crate) min_ms: f64,
    pub(crate) max_ms: f64,
    pub(crate) mean_ms: f64,
    /// Per-repeat-run medians used to quantify repeated-run uncertainty.
    pub(crate) run_medians_ms: Vec<f64>,
    pub(crate) repeated_run_stddev_ms: f64,
    pub(crate) repeated_run_iqr_ms: f64,
    pub(crate) repeated_run_min_p50_ms: f64,
    pub(crate) repeated_run_max_p50_ms: f64,
    pub(crate) rows_returned_total: u64,
    pub(crate) full_blob_fetches: u64,
    pub(crate) bytes_decoded: u64,
    pub(crate) rejected_candidates: u64,
    pub(crate) explain: Option<ExplainSummary>,
}

/// Process resource usage observed during a benchmark phase.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(crate) struct ResourceUsageSummary {
    pub(crate) cpu_user_ms: f64,
    pub(crate) cpu_system_ms: f64,
    pub(crate) max_rss_bytes: Option<u64>,
}

/// Metrics from the optional concurrent ingestion/delete/catchup workload.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(crate) struct ConcurrentIngestionMetrics {
    pub(crate) duration_seconds: f64,
    pub(crate) committed_saves: u64,
    pub(crate) committed_deletes: u64,
    pub(crate) committed_saves_per_hour: f64,
    pub(crate) catchup_checks: u64,
    pub(crate) freshness_lag_p50_ms: f64,
    pub(crate) freshness_lag_p95_ms: f64,
    pub(crate) write_errors: u64,
}

/// One benchmark phase (e.g. cold without writes, warm without writes, warm with concurrent writes).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(crate) struct BenchmarkPhase {
    pub(crate) label: String,
    pub(crate) cache_state: CacheState,
    pub(crate) concurrent_writes_active: bool,
    pub(crate) repeat_runs: usize,
    pub(crate) classes: BTreeMap<String, QueryClassMetrics>,
    pub(crate) resources: ResourceUsageSummary,
    pub(crate) ingestion: Option<ConcurrentIngestionMetrics>,
}

/// Validation result attached to a [`BenchmarkReport`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct BenchmarkValidationSummary {
    pub(crate) passed: bool,
    pub(crate) missing_classes: Vec<String>,
    pub(crate) zero_sample_classes: Vec<String>,
    pub(crate) skipped_classes: Vec<String>,
    pub(crate) errors: Vec<String>,
}

/// Top-level output of Command 2 (`benchmark` / `smoke`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(crate) struct BenchmarkReport {
    pub(crate) schema_version: String,
    pub(crate) generated_at: String,
    pub(crate) mode: String,
    pub(crate) synthetic: bool,
    pub(crate) seed: u64,
    pub(crate) disposable_guard_passed: bool,
    pub(crate) target_database: String,
    pub(crate) environment: EnvironmentMetadata,
    pub(crate) phases: Vec<BenchmarkPhase>,
    pub(crate) post_run_inventory: Option<InventoryReport>,
    pub(crate) validation: BenchmarkValidationSummary,
}
