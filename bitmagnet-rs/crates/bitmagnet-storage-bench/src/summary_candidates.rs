//! Physical file-summary candidate representations, full PostgreSQL + external
//! sidecar cost accounting, and exact snapshot-safe prefilter execution (#802).
//!
//! Every candidate obeys the canonical same-file semantics owned by
//! `bitmagnet_storage_opt::file_filter` and enforces:
//! 1. Cheap negative filters run BEFORE fetching or decoding blobs.
//! 2. A positive existence/summary hit NEVER supplies file rows, NEVER proves a
//!    path substring match alone, and NEVER authorizes an early page cut when
//!    further filtering is required.
//! 3. Stale, partial, missing, or non-complete summaries ALWAYS recheck against
//!    the SAME snapshot's authoritative blob/file state.
//! 4. Authoritative count precedence (`torrents.files_count` >
//!    `torrent_file_summary.file_count` > bounded blob prefix > unknown; 0 means
//!    unknown) and summary-first compressed-byte + decode cap admission.
//! 5. Per-request blob deduplication (each blob counted at most once per
//!    request when reused across multiple checks or row hydration).

use std::collections::{BTreeMap, BTreeSet};

use bitmagnet_model::{
    deserialize_files_bounded, file_extension_from_path as model_file_extension, length_of_list,
    serialize_files, BlobError, BlobFile, FilesStatus,
};
use bitmagnet_storage_opt::file_filter::{
    eval_full_list, eval_lower_bound_from_max, file_matches, max_summary, normalize_extension,
    sizes_for_extension, EvidenceStatus, FallbackReason, FileEntry, FileFilterQuery, FileListState,
    OracleOutcome, SizeInterval, SummaryDecision, SummaryFreshness,
};
use bitmagnet_storage_opt::minimax::MaskPartition;
use serde::{Deserialize, Serialize};

/// Eight logarithmic file-size buckets mapping real byte sizes onto the
/// 8-element domain `{1..=8}` used by `bitmagnet_storage_opt::minimax`.
pub const SIZE_BUCKET_BOUNDS: [(u64, u64); 8] = [
    (0, 1_048_575),                 // 1: < 1 MiB
    (1_048_576, 10_485_759),        // 2: 1 MiB .. < 10 MiB
    (10_485_760, 104_857_599),      // 3: 10 MiB .. < 100 MiB
    (104_857_600, 524_287_999),     // 4: 100 MiB .. < 500 MiB
    (524_288_000, 1_073_741_823),   // 5: 500 MiB .. < 1 GiB
    (1_073_741_824, 2_147_483_647), // 6: 1 GiB .. < 2 GiB
    (2_147_483_648, 4_294_967_295), // 7: 2 GiB .. < 4 GiB
    (4_294_967_296, u64::MAX),      // 8: >= 4 GiB
];

/// PostgreSQL 16 physical storage constants used for transparent cost accounting.
const PG_PAGE_BYTES: u64 = 8_192;
const PG_PAGE_HEADER_BYTES: u64 = 24;
const PG_USABLE_PAGE_BYTES: u64 = PG_PAGE_BYTES - PG_PAGE_HEADER_BYTES;
const PG_TUPLE_HEADER_BYTES: u64 = 24;
const PG_ITEM_ID_BYTES: u64 = 4;
const PG_TOAST_THRESHOLD_BYTES: u64 = 2_000;
const PG_TOAST_CHUNK_BYTES: u64 = 2_000;
const PG_TOAST_CHUNK_OVERHEAD_BYTES: u64 = 48; // chunk header + chunk_id/seq + TOAST PK entry
const PG_BTREE_TUPLE_OVERHEAD_BYTES: u64 = 16; // IndexTupleData + line pointer + alignment

/// Maximum prefix bytes inspected when resolving file count from a blob header
/// (`bitmagnet-search-query/CONTRACT.md`: 128 KiB).
const MAX_COUNT_PREFIX_BYTES: usize = 128 * 1024;

/// Maps an exact byte size into its 0-based bucket index `0..8`.
#[must_use]
pub fn size_to_bucket_index(size: u64) -> usize {
    for (idx, &(lo, hi)) in SIZE_BUCKET_BOUNDS.iter().enumerate() {
        if size >= lo && size <= hi {
            return idx;
        }
    }
    7
}

/// Physical candidate configuration evaluated in `#802`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum CandidateSpec {
    /// 1. Current deployed layout: `torrents.file_extensions` JSONB + GIN +
    ///    `torrent_file_summary` + duplicate `torrent_file_summary_extensions_idx` GIN
    ///    (from `migrations/00022_blob_indexes.sql`) + single-file extension branch.
    CurrentBaseline,
    /// 2. No extra summary: exact blob decoding on demand, preserving the
    ///    single-file `torrents.extension` branch.
    NoExtraSummary,
    /// 3. JSONB membership only: keeps `torrents.file_extensions` JSONB + GIN +
    ///    single-file branch; removes `torrent_file_summary` and its duplicate GIN.
    JsonbMembershipOnly,
    /// 4. Sparse per-extension maxima (`ext -> max_size`) alongside JSONB membership.
    SparsePerExtMax,
    /// 5. Synthesized k-bit threshold/partition bins (contiguous or noncontiguous
    ///    minimax optimal partitions from `#797`).
    ThresholdBins { bits: u8, groups: Vec<Vec<u8>> },
    /// 6. Full 8-bit per-extension size-bucket occupancy bitmap.
    OccupancyBitmaps,
    /// 7. Adaptive hybrid: inline k-bit partition summary for common/selective
    ///    extensions + exact blob fallback for rare/long-tail extensions.
    AdaptiveHybrid {
        common_extensions: Vec<String>,
        bits: u8,
        groups: Vec<Vec<u8>>,
    },
    /// 8. Parquet columnar fact + per-torrent ngram path-search sidecar (all
    ///    external sidecar disk bytes explicitly charged!).
    ParquetPathSidecar,
}

impl CandidateSpec {
    /// Stable machine-readable identifier for reports and Pareto tables.
    #[must_use]
    pub fn id(&self) -> String {
        match self {
            Self::CurrentBaseline => "current_baseline".to_owned(),
            Self::NoExtraSummary => "no_extra_summary".to_owned(),
            Self::JsonbMembershipOnly => "jsonb_membership_only".to_owned(),
            Self::SparsePerExtMax => "sparse_per_ext_max".to_owned(),
            Self::ThresholdBins { bits, .. } => format!("threshold_bins_{bits}b"),
            Self::OccupancyBitmaps => "occupancy_bitmaps_8b".to_owned(),
            Self::AdaptiveHybrid { bits, .. } => format!("adaptive_hybrid_{bits}b"),
            Self::ParquetPathSidecar => "parquet_path_sidecar".to_owned(),
        }
    }

    /// Human-readable description for Markdown tables.
    #[must_use]
    pub(crate) fn display_name(&self) -> String {
        match self {
            Self::CurrentBaseline => {
                "Current baseline (JSONB+GIN + torrent_file_summary + dup GIN)".to_owned()
            }
            Self::NoExtraSummary => "No extra summary (blob decode on demand)".to_owned(),
            Self::JsonbMembershipOnly => {
                "JSONB membership only (drop summary table & dup GIN)".to_owned()
            }
            Self::SparsePerExtMax => "Sparse per-extension maxima + JSONB".to_owned(),
            Self::ThresholdBins { bits, .. } => {
                format!("Threshold bins ({bits}-bit minimax partition) + JSONB")
            }
            Self::OccupancyBitmaps => "Occupancy bitmaps (8-bit per ext) + JSONB".to_owned(),
            Self::AdaptiveHybrid { bits, .. } => {
                format!("Adaptive hybrid ({bits}-bit hot exts + blob rare) + JSONB")
            }
            Self::ParquetPathSidecar => "Parquet fact + path-search sidecar (+ JSONB)".to_owned(),
        }
    }

    /// Whether this candidate retains `torrents.file_extensions` JSONB + GIN.
    #[must_use]
    pub(crate) const fn has_jsonb_membership(&self) -> bool {
        !matches!(self, Self::NoExtraSummary)
    }

    /// Whether this candidate retains the separate `torrent_file_summary` table.
    #[must_use]
    pub(crate) const fn has_summary_table(&self) -> bool {
        matches!(self, Self::CurrentBaseline)
    }

    /// Converts partition groups (1-based `1..=8`) to bitmasks `[u8; 8]` + `k`.
    fn group_masks(groups: &[Vec<u8>]) -> ([u8; 8], usize) {
        let mut masks = [0u8; 8];
        for (i, group) in groups.iter().take(8).enumerate() {
            let mut m = 0u8;
            for &b in group {
                if (1..=8).contains(&b) {
                    m |= 1u8 << (b - 1);
                }
            }
            masks[i] = m;
        }
        (masks, groups.len().min(8))
    }

    /// Constructs a `ThresholdBins` candidate directly from a `MaskPartition`.
    #[must_use]
    pub fn threshold_bins_from_partition(partition: &MaskPartition) -> Self {
        Self::ThresholdBins {
            bits: partition.k,
            groups: partition.groups_1_based(),
        }
    }

    /// Constructs an `AdaptiveHybrid` candidate from common extensions and a `MaskPartition`.
    #[must_use]
    pub fn adaptive_hybrid_from_partition(
        common_extensions: Vec<String>,
        partition: &MaskPartition,
    ) -> Self {
        Self::AdaptiveHybrid {
            common_extensions: common_extensions
                .into_iter()
                .map(|e| normalize_extension(&e))
                .collect(),
            bits: partition.k,
            groups: partition.groups_1_based(),
        }
    }
}

/// Resource admission limits enforced before and during blob decompression.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct DecodeCaps {
    pub max_compressed_bytes: usize,
    pub max_decompressed_bytes: usize,
    pub max_owned_string_bytes: usize,
    pub max_files: usize,
}

impl Default for DecodeCaps {
    fn default() -> Self {
        Self {
            max_compressed_bytes: 4 * 1024 * 1024,
            max_decompressed_bytes: 32 * 1024 * 1024,
            max_owned_string_bytes: 32 * 1024 * 1024,
            max_files: 50_000,
        }
    }
}

/// Explicit cap admission rejection reasons (never silently coerced to non-match).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CapRejection {
    CompressedBytesExceeded,
    DecompressedBytesExceeded,
    OwnedStringBytesExceeded,
    FileCountExceeded,
    CorruptBlob,
}

/// Deliberate fault-injection modes used exclusively for planted negative-control
/// verification (never enabled in production execution).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum EvalFault {
    #[default]
    None,
    /// Planted bug #1: cuts page at `LIMIT` on positive prefilter hits before
    /// executing remaining path/size refinement predicates.
    EarlyPageCutOnPositiveSummary,
    /// Planted bug #2: trusts a stale summary (`summary_version < snapshot_version`)
    /// without rechecking the snapshot's authoritative blob.
    TrustStaleSummaryWithoutRecheck,
    /// Planted bug #3: omits external sidecar disk bytes from `total_footprint_bytes`.
    OmitSidecarDiskFromTotal,
    /// Planted bug #4: broken cap admission (off-by-one rejects `== limit` and
    /// skips summary-first compressed-byte check).
    BrokenCapAdmissionOffByOne,
}

/// Summary state captured for a single torrent under a candidate layout.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BuiltSummary {
    /// Snapshot version this summary was materialized from.
    pub summary_version: u64,
    /// Whether the summary itself is marked partial (e.g. incomplete backfill).
    pub partial: bool,
    /// Distinct normalized extensions (populated for JSONB-backed candidates).
    pub jsonb_extensions: BTreeSet<String>,
    /// Legacy `torrent_file_summary` fields (populated when `has_summary_table()`).
    pub summary_file_count: Option<u32>,
    pub summary_compressed_bytes: Option<u64>,
    pub summary_largest_file_size: Option<u64>,
    /// Sparse per-extension maximum byte size (`SparsePerExtMax`).
    pub per_ext_max: BTreeMap<String, u64>,
    /// Per-extension occupancy bitmask under candidate's partition (`ThresholdBins`,
    /// `OccupancyBitmaps`, `AdaptiveHybrid`).
    pub per_ext_occ_mask: BTreeMap<String, u8>,
    /// Path-bag lowercase trigrams/tokens indexed by `ParquetPathSidecar`.
    pub sidecar_path_tokens: BTreeSet<String>,
    /// Sidecar Parquet rows `(ext, size)` synced at `summary_version`.
    pub sidecar_parquet_rows: Vec<(String, u64)>,
}

/// Single torrent row inside a consistent read snapshot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TorrentSnapshotRow {
    pub info_hash: [u8; 20],
    /// Monotonic snapshot revision incremented on every recrawl mutation.
    pub snapshot_version: u64,
    pub name: String,
    pub size: u64,
    pub files_status: FilesStatus,
    /// `torrents.files_count` (Tier 1 in authoritative count precedence).
    pub torrents_files_count: Option<u32>,
    /// Single-file extension (`torrents.extension`) when `files_status == Single`.
    pub single_extension: Option<String>,
    /// Authoritative compressed zstd+msgpack blob (`torrents.files_data`).
    pub files_data: Option<Vec<u8>>,
    /// Authoritative file-list evidence state (supports all 6 canonical states).
    pub file_list_state: FileListState,
    pub content_type: String,
    pub tsv_tokens: BTreeSet<String>,
    pub published_at_secs: i64,
    pub seeders: u32,
}

impl TorrentSnapshotRow {
    /// Builds a complete multi-file torrent row with a real zstd+msgpack blob.
    ///
    /// # Panics
    ///
    /// Panics if `serialize_files` fails on the provided files.
    #[must_use]
    #[allow(clippy::too_many_arguments)]
    pub fn multi_file(
        info_hash: [u8; 20],
        snapshot_version: u64,
        name: String,
        files: Vec<FileEntry>,
        content_type: String,
        tsv_tokens: BTreeSet<String>,
        published_at_secs: i64,
        seeders: u32,
    ) -> Self {
        let blob_files: Vec<BlobFile> = files
            .iter()
            .map(|f| BlobFile {
                index: f.index,
                path: f.path.clone(),
                extension: f.extension.clone(),
                size: f.size,
            })
            .collect();
        let files_data = serialize_files(&blob_files).expect("serialize snapshot files blob");
        let total_size = files.iter().map(|f| f.size).fold(0u64, u64::saturating_add);
        let count = u32::try_from(files.len()).ok();
        Self {
            info_hash,
            snapshot_version,
            name,
            size: total_size,
            files_status: FilesStatus::Multi,
            torrents_files_count: count,
            single_extension: None,
            files_data: Some(files_data),
            file_list_state: FileListState::KnownComplete { files },
            content_type,
            tsv_tokens,
            published_at_secs,
            seeders,
        }
    }

    /// Builds a single-file torrent row (`files_status == Single`, no blob).
    #[must_use]
    #[allow(clippy::too_many_arguments)]
    pub fn single_file(
        info_hash: [u8; 20],
        snapshot_version: u64,
        name: String,
        extension: String,
        size: u64,
        content_type: String,
        tsv_tokens: BTreeSet<String>,
        published_at_secs: i64,
        seeders: u32,
    ) -> Self {
        let norm_ext = normalize_extension(&extension);
        let single_entry = FileEntry {
            index: 0,
            path: name.clone(),
            extension: norm_ext.clone(),
            size,
        };
        Self {
            info_hash,
            snapshot_version,
            name,
            size,
            files_status: FilesStatus::Single,
            torrents_files_count: Some(1),
            single_extension: Some(norm_ext),
            files_data: None,
            file_list_state: FileListState::KnownComplete {
                files: vec![single_entry],
            },
            content_type,
            tsv_tokens,
            published_at_secs,
            seeders,
        }
    }
}

/// A consistent database snapshot holding both authoritative torrent rows and
/// candidate-specific materialized summaries (which may lag behind or be partial).
#[derive(Debug, Clone)]
pub struct CandidateSnapshot {
    pub spec: CandidateSpec,
    pub rows: Vec<TorrentSnapshotRow>,
    pub summaries: BTreeMap<[u8; 20], BuiltSummary>,
}

impl CandidateSnapshot {
    /// Materializes a fresh, consistent snapshot for `spec` from `rows`.
    #[must_use]
    pub fn build(spec: CandidateSpec, rows: Vec<TorrentSnapshotRow>) -> Self {
        let mut summaries = BTreeMap::new();
        for row in &rows {
            if let Some(summary) = build_summary_for_row(&spec, row, false) {
                summaries.insert(row.info_hash, summary);
            }
        }
        Self {
            spec,
            rows,
            summaries,
        }
    }

    /// Applies an authoritative recrawl update to `info_hash`, optionally leaving
    /// the summary stale (`refresh_summary == false`) or partial (`partial_summary == true`)
    /// to test same-snapshot recheck and lag safety.
    pub fn apply_recrawl(
        &mut self,
        updated_row: TorrentSnapshotRow,
        refresh_summary: bool,
        partial_summary: bool,
    ) -> u64 {
        let hash = updated_row.info_hash;
        if let Some(existing) = self.rows.iter_mut().find(|r| r.info_hash == hash) {
            *existing = updated_row.clone();
        } else {
            self.rows.push(updated_row.clone());
        }
        if refresh_summary {
            if let Some(summary) = build_summary_for_row(&self.spec, &updated_row, partial_summary)
            {
                let write_bytes = estimate_single_row_recrawl_write_bytes(&self.spec, &updated_row);
                self.summaries.insert(hash, summary);
                return write_bytes;
            }
            self.summaries.remove(&hash);
        }
        0
    }
}

/// Builds a candidate summary for one torrent row.
#[must_use]
pub fn build_summary_for_row(
    spec: &CandidateSpec,
    row: &TorrentSnapshotRow,
    partial: bool,
) -> Option<BuiltSummary> {
    if row.files_status != FilesStatus::Multi {
        return None;
    }
    let files = match &row.file_list_state {
        FileListState::KnownComplete { files }
        | FileListState::Partial { files }
        | FileListState::Stale { files } => files.as_slice(),
        FileListState::AbsentByPolicy | FileListState::Missing | FileListState::Damaged => &[],
    };

    let mut exts = BTreeSet::new();
    for f in files {
        let e = f.effective_extension();
        if !e.is_empty() {
            exts.insert(e);
        }
    }

    let mut per_ext_max = BTreeMap::new();
    let mut per_ext_occ_mask = BTreeMap::new();
    let mut sidecar_path_tokens = BTreeSet::new();
    let mut sidecar_parquet_rows = Vec::new();

    match spec {
        CandidateSpec::CurrentBaseline
        | CandidateSpec::NoExtraSummary
        | CandidateSpec::JsonbMembershipOnly => {}
        CandidateSpec::SparsePerExtMax => {
            for ext in &exts {
                let sizes = sizes_for_extension(files, ext);
                if let Some(m) = max_summary(&sizes) {
                    per_ext_max.insert(ext.clone(), m);
                }
            }
        }
        CandidateSpec::ThresholdBins { groups, .. } => {
            let (masks, k) = CandidateSpec::group_masks(groups);
            for ext in &exts {
                let occ = compute_ext_occ_mask(files, ext, &masks, k);
                per_ext_occ_mask.insert(ext.clone(), occ);
            }
        }
        CandidateSpec::OccupancyBitmaps => {
            let identity = [1u8, 2, 4, 8, 16, 32, 64, 128];
            for ext in &exts {
                let occ = compute_ext_occ_mask(files, ext, &identity, 8);
                per_ext_occ_mask.insert(ext.clone(), occ);
            }
        }
        CandidateSpec::AdaptiveHybrid {
            common_extensions,
            groups,
            ..
        } => {
            let (masks, k) = CandidateSpec::group_masks(groups);
            for ext in &exts {
                if common_extensions.iter().any(|c| c == ext) {
                    let occ = compute_ext_occ_mask(files, ext, &masks, k);
                    per_ext_occ_mask.insert(ext.clone(), occ);
                }
            }
        }
        CandidateSpec::ParquetPathSidecar => {
            for f in files {
                let ext = f.effective_extension();
                sidecar_parquet_rows.push((ext, f.size));
                for token in tokenize_path_ngrams(&f.path) {
                    sidecar_path_tokens.insert(token);
                }
            }
        }
    }

    let (summary_file_count, summary_compressed_bytes, summary_largest_file_size) =
        if spec.has_summary_table() {
            let fc = u32::try_from(files.len()).ok();
            let cb = row.files_data.as_ref().map(|b| b.len() as u64);
            let largest = files.iter().map(|f| f.size).max();
            (fc, cb, largest)
        } else {
            (None, None, None)
        };

    Some(BuiltSummary {
        summary_version: row.snapshot_version,
        partial,
        jsonb_extensions: if spec.has_jsonb_membership() {
            exts
        } else {
            BTreeSet::new()
        },
        summary_file_count,
        summary_compressed_bytes,
        summary_largest_file_size,
        per_ext_max,
        per_ext_occ_mask,
        sidecar_path_tokens,
        sidecar_parquet_rows,
    })
}

fn compute_ext_occ_mask(files: &[FileEntry], ext: &str, group_masks: &[u8; 8], k: usize) -> u8 {
    let mut bucket_bits = 0u8;
    for sz in sizes_for_extension(files, ext) {
        bucket_bits |= 1u8 << size_to_bucket_index(sz);
    }
    let mut occ = 0u8;
    for (i, &gmask) in group_masks.iter().take(k).enumerate() {
        if (bucket_bits & gmask) != 0 {
            occ |= 1u8 << i;
        }
    }
    occ
}

fn tokenize_path_ngrams(path: &str) -> Vec<String> {
    let lower = path.to_ascii_lowercase();
    let chars: Vec<char> = lower.chars().collect();
    if chars.len() < 3 {
        return vec![lower];
    }
    chars
        .windows(3)
        .map(|w| w.iter().collect::<String>())
        .collect()
}

/// Evaluates the sound tri-state bucket-partition decision for an arbitrary
/// byte interval `[interval.min, interval.max]`!
///
/// Crucially, a partition group is considered contained ONLY when EVERY byte of
/// EVERY bucket in that group lies inside `[interval.min, interval.max]`, and
/// disjoint ONLY when NO byte of ANY bucket in that group overlaps
/// `[interval.min, interval.max]`. Any unaligned boundary straddle returns
/// `Unknown(BoundaryStraddle)` so exact blob fallback always preserves soundness.
#[must_use]
pub(crate) fn decide_byte_interval_partition(
    groups: &[Vec<u8>],
    occ_mask: u8,
    interval: SizeInterval,
) -> SummaryDecision {
    let mut any_contained = false;
    let mut all_disjoint = true;

    for (idx, group) in groups.iter().take(8).enumerate() {
        if (occ_mask & (1u8 << idx)) == 0 {
            continue;
        }
        let mut group_contained = !group.is_empty();
        let mut group_disjoint = true;
        for &bucket_1based in group {
            if !(1..=8).contains(&bucket_1based) {
                continue;
            }
            let (lo, hi) = SIZE_BUCKET_BOUNDS[(bucket_1based - 1) as usize];
            if !(interval.min <= lo && hi <= interval.max) {
                group_contained = false;
            }
            if !(hi < interval.min || lo > interval.max) {
                group_disjoint = false;
            }
        }
        if group_contained {
            any_contained = true;
        }
        if !group_disjoint {
            all_disjoint = false;
        }
    }

    if any_contained {
        SummaryDecision::Yes
    } else if all_disjoint {
        SummaryDecision::No
    } else {
        SummaryDecision::Unknown {
            reason: FallbackReason::BoundaryStraddle,
        }
    }
}

/// Authoritative count precedence matching `bitmagnet-search-query/CONTRACT.md`:
/// 1. `torrents.files_count` (> 0)
/// 2. `torrent_file_summary.file_count` (> 0, when summary table exists)
/// 3. Bounded blob prefix header `length_of_list(files_data)` (> 0, <= 128 KiB)
/// 4. `None` (0 says nothing; unknown)
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CountSource {
    TorrentsFilesCount,
    SummaryFileCount,
    BlobPrefixLength,
    Unknown,
}

/// Resolves a torrent's file count following the canonical precedence chain.
#[must_use]
pub fn resolve_file_count(
    row: &TorrentSnapshotRow,
    summary: Option<&BuiltSummary>,
) -> (Option<u32>, CountSource) {
    if let Some(c) = row.torrents_files_count.filter(|&c| c > 0) {
        return (Some(c), CountSource::TorrentsFilesCount);
    }
    if let Some(c) = summary
        .and_then(|s| s.summary_file_count)
        .filter(|&c| c > 0)
    {
        return (Some(c), CountSource::SummaryFileCount);
    }
    if let Some(blob) = &row.files_data {
        let prefix = &blob[..blob.len().min(MAX_COUNT_PREFIX_BYTES)];
        if let Ok(len_u32) = length_of_list(prefix) {
            if len_u32 > 0 {
                return (Some(len_u32), CountSource::BlobPrefixLength);
            }
        }
    }
    (None, CountSource::Unknown)
}

/// Summary-first compressed-byte admission + bounded blob decoding.
///
/// Checks `compressed_bytes` from `summary` first (matching `pg.rs`), falling
/// back to `blob.len()` (`octet_length(files_data)`), and then decodes with
/// `bitmagnet_model::deserialize_files_bounded` enforcing `max_decompressed_bytes`,
/// `max_owned_string_bytes`, and `max_files`.
pub fn admit_and_decode_blob(
    row: &TorrentSnapshotRow,
    summary: Option<&BuiltSummary>,
    caps: DecodeCaps,
    fault: EvalFault,
) -> Result<(Vec<FileEntry>, usize), CapRejection> {
    let Some(blob) = &row.files_data else {
        return Err(CapRejection::CorruptBlob);
    };

    let compressed_len = if fault == EvalFault::BrokenCapAdmissionOffByOne {
        // Planted bug: skips summary-first compressed_bytes check and uses
        // strict `<` off-by-one on raw length!
        blob.len()
    } else {
        summary
            .and_then(|s| s.summary_compressed_bytes)
            .and_then(|b| usize::try_from(b).ok())
            .unwrap_or(blob.len())
    };

    let compressed_exceeded = if fault == EvalFault::BrokenCapAdmissionOffByOne {
        compressed_len >= caps.max_compressed_bytes
    } else {
        compressed_len > caps.max_compressed_bytes
    };
    if compressed_exceeded {
        return Err(CapRejection::CompressedBytesExceeded);
    }

    let decoded = deserialize_files_bounded(blob, caps.max_decompressed_bytes, caps.max_files)
        .map_err(|err| match err {
            BlobError::DecompressedLimitExceeded { .. } => CapRejection::DecompressedBytesExceeded,
            BlobError::FileCountLimitExceeded { .. } => CapRejection::FileCountExceeded,
            BlobError::OwnedStringLimitExceeded { .. } => CapRejection::OwnedStringBytesExceeded,
            _ => CapRejection::CorruptBlob,
        })?;

    let owned_exceeded = if fault == EvalFault::BrokenCapAdmissionOffByOne {
        decoded.owned_string_bytes >= caps.max_owned_string_bytes
    } else {
        decoded.owned_string_bytes > caps.max_owned_string_bytes
    };
    if owned_exceeded {
        return Err(CapRejection::OwnedStringBytesExceeded);
    }

    if fault == EvalFault::BrokenCapAdmissionOffByOne
        && (decoded.decompressed_bytes >= caps.max_decompressed_bytes
            || decoded.files.len() >= caps.max_files)
    {
        return Err(CapRejection::DecompressedBytesExceeded);
    }

    let entries = decoded
        .files
        .into_iter()
        .map(|f| {
            let extension = if f.extension.is_empty() {
                model_file_extension(&f.path).unwrap_or_default()
            } else {
                normalize_extension(&f.extension)
            };
            FileEntry {
                index: f.index,
                path: f.path,
                extension,
                size: f.size,
            }
        })
        .collect();
    Ok((entries, decoded.decompressed_bytes))
}

/// Complete query specification supporting all `#802` workload classes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BenchQuery {
    pub name: String,
    pub class: SummaryQueryClass,
    /// Optional selective text token (`tsv @@ plainto_tsquery(...)`).
    pub text_token: Option<String>,
    /// Optional content_type filter (cheap negative filter before blobs).
    pub content_type: Option<String>,
    /// Primary same-file `(extension, [min, max])` predicate.
    pub primary_file_filter: Option<FileFilterQuery>,
    /// Optional secondary same-file predicate (must ALSO be satisfied by some file).
    pub secondary_file_filter: Option<FileFilterQuery>,
    /// Optional case-insensitive path substring filter (MUST be verified on real paths!).
    pub path_substring: Option<String>,
    /// When true, the caller demands hydrated file rows (a positive summary hit
    /// NEVER supplies file rows alone and MUST decode the blob!).
    pub return_file_rows: bool,
    /// Pagination offset & limit applied AFTER all filtering.
    pub offset: usize,
    pub limit: usize,
}

/// Workload classes required by `#802` (extending `fba1-jsonb-dropgate-results.md#L19-L55`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SummaryQueryClass {
    /// FB-A1 #1: `mkv` + selective text query (`LIMIT 21`).
    SelectiveMkv,
    /// FB-A1 #2: `mkv`, no text, ordered page (`LIMIT 21`).
    UnfilteredMkv,
    /// FB-A1 #3: rare `vob`, no text, ordered page (`LIMIT 21`).
    RareVob,
    /// Multi-predicate same-file query (`ext` + size range + optional secondary predicate).
    MultiPredicateSameFile,
    /// Path substring + extension refinement.
    PathSubstringRefinement,
    /// Deep pagination with tied sort keys (`OFFSET` + `LIMIT`).
    DeepPaginationTies,
    /// Empty-result query (cheap negative filter or impossible ext+size).
    EmptyResult,
    /// File-row hydration request (positive summary never supplies rows).
    FileRowHydration,
}

impl SummaryQueryClass {
    pub const ALL: [Self; 8] = [
        Self::SelectiveMkv,
        Self::UnfilteredMkv,
        Self::RareVob,
        Self::MultiPredicateSameFile,
        Self::PathSubstringRefinement,
        Self::DeepPaginationTies,
        Self::EmptyResult,
        Self::FileRowHydration,
    ];

    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::SelectiveMkv => "selective_mkv",
            Self::UnfilteredMkv => "unfiltered_mkv",
            Self::RareVob => "rare_vob",
            Self::MultiPredicateSameFile => "multi_predicate_same_file",
            Self::PathSubstringRefinement => "path_substring_refinement",
            Self::DeepPaginationTies => "deep_pagination_ties",
            Self::EmptyResult => "empty_result",
            Self::FileRowHydration => "file_row_hydration",
        }
    }
}

/// One returned result row from query execution.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueryResultRow {
    pub info_hash: [u8; 20],
    pub resolved_file_count: Option<u32>,
    pub hydrated_files: Option<Vec<FileEntry>>,
}

/// Execution telemetry recorded per query run.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueryExecutionStats {
    pub rows_scanned: u64,
    pub cheap_negative_rejects: u64,
    pub summary_yes_hits: u64,
    pub summary_no_rejects: u64,
    pub summary_unknown_fallbacks: u64,
    pub stale_or_partial_rechecks: u64,
    /// Unique blobs fetched & decoded in this request (each blob counted ONCE per request).
    pub unique_blobs_fetched: u64,
    /// Total blob reuses within the same request (avoiding duplicate decodes).
    pub blob_reuses_within_request: u64,
    pub bytes_decoded: u64,
    pub cap_rejections: u64,
    pub unavailable_evidence_skips: u64,
}

/// Complete output of running a query against a candidate snapshot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueryExecutionResult {
    pub rows: Vec<QueryResultRow>,
    pub stats: QueryExecutionStats,
}

/// Independent full-file scan oracle: ignores ALL summaries/indexes, sorts by
/// `(published_at_secs DESC, info_hash DESC)`, evaluates exact predicates on
/// authoritative file lists, and applies `[offset..offset+limit]` strictly AFTER
/// all filtering.
#[must_use]
pub fn eval_query_oracle(
    rows: &[TorrentSnapshotRow],
    query: &BenchQuery,
    caps: DecodeCaps,
) -> Vec<QueryResultRow> {
    let mut ordered: Vec<&TorrentSnapshotRow> = rows.iter().collect();
    ordered.sort_by(|a, b| {
        b.published_at_secs
            .cmp(&a.published_at_secs)
            .then_with(|| b.info_hash.cmp(&a.info_hash))
    });

    let mut matched = Vec::new();
    for row in ordered {
        if !passes_cheap_torrent_filters(row, query) {
            continue;
        }
        let needs_file_eval = query.primary_file_filter.is_some()
            || query.secondary_file_filter.is_some()
            || query.path_substring.is_some()
            || query.return_file_rows;
        if !needs_file_eval {
            let (count, _) = resolve_file_count(row, None);
            matched.push(QueryResultRow {
                info_hash: row.info_hash,
                resolved_file_count: count,
                hydrated_files: None,
            });
            continue;
        }

        // Enforce cap admission for multi-file blob rows consistently with candidate path.
        if row.files_status == FilesStatus::Multi
            && row.file_list_state.unavailable_status().is_none()
            && admit_and_decode_blob(row, None, caps, EvalFault::None).is_err()
        {
            continue;
        }

        if !exact_file_predicates_match(&row.file_list_state, query) {
            continue;
        }

        let hydrated = if query.return_file_rows {
            match &row.file_list_state {
                FileListState::KnownComplete { files } => Some(files.clone()),
                _ => None,
            }
        } else {
            None
        };
        let (count, _) = resolve_file_count(row, None);
        matched.push(QueryResultRow {
            info_hash: row.info_hash,
            resolved_file_count: count,
            hydrated_files: hydrated,
        });
    }

    matched
        .into_iter()
        .skip(query.offset)
        .take(query.limit)
        .collect()
}

/// Executes `query` against `snapshot` under `snapshot.spec`, enforcing cheap
/// negative prefiltering, snapshot-safe tri-state summary decisions, per-request
/// blob deduplication, and post-filter pagination.
#[must_use]
pub fn execute_query_on_candidate(
    snapshot: &CandidateSnapshot,
    query: &BenchQuery,
    caps: DecodeCaps,
    fault: EvalFault,
) -> QueryExecutionResult {
    let mut ordered: Vec<&TorrentSnapshotRow> = snapshot.rows.iter().collect();
    ordered.sort_by(|a, b| {
        b.published_at_secs
            .cmp(&a.published_at_secs)
            .then_with(|| b.info_hash.cmp(&a.info_hash))
    });

    let mut stats = QueryExecutionStats::default();
    let mut matched = Vec::new();
    let mut prefilter_hits_seen = 0usize;
    let mut blob_cache: BTreeMap<[u8; 20], Vec<FileEntry>> = BTreeMap::new();

    for row in ordered {
        stats.rows_scanned += 1;

        // Stage 1: Cheap torrent-level negative filters run BEFORE any blob fetch.
        if !passes_cheap_torrent_filters(row, query) {
            stats.cheap_negative_rejects += 1;
            continue;
        }

        // Planted bug #1: cuts off scanning as soon as `offset + limit` prefilter
        // hits have been seen, even though further exact filtering may reject some!
        if fault == EvalFault::EarlyPageCutOnPositiveSummary
            && prefilter_hits_seen >= query.offset.saturating_add(query.limit)
        {
            break;
        }

        // Single-file extension branch (preserved across ALL candidates!).
        if row.files_status == FilesStatus::Single {
            let ok = exact_file_predicates_match(&row.file_list_state, query);
            if !ok {
                stats.cheap_negative_rejects += 1;
                continue;
            }
            prefilter_hits_seen += 1;
            let hydrated = if query.return_file_rows {
                match &row.file_list_state {
                    FileListState::KnownComplete { files } => Some(files.clone()),
                    _ => None,
                }
            } else {
                None
            };
            let (count, _) = resolve_file_count(row, None);
            matched.push(QueryResultRow {
                info_hash: row.info_hash,
                resolved_file_count: count,
                hydrated_files: hydrated,
            });
            if matched.len() >= query.offset.saturating_add(query.limit) {
                break;
            }
            continue;
        }

        // Non-complete evidence states (`no_info`, `over_threshold`, `Partial`,
        // `Stale`, `Missing`, `Damaged`) NEVER decide definitively from summary!
        if row.files_status != FilesStatus::Multi
            || row.file_list_state.unavailable_status().is_some()
        {
            if query.primary_file_filter.is_some()
                || query.secondary_file_filter.is_some()
                || query.path_substring.is_some()
            {
                stats.unavailable_evidence_skips += 1;
                continue;
            }
            let (count, _) = resolve_file_count(row, snapshot.summaries.get(&row.info_hash));
            matched.push(QueryResultRow {
                info_hash: row.info_hash,
                resolved_file_count: count,
                hydrated_files: None,
            });
            if matched.len() >= query.offset.saturating_add(query.limit) {
                break;
            }
            continue;
        }

        let summary = snapshot.summaries.get(&row.info_hash);

        // Stage 2: Consult candidate summary under SAME snapshot.
        let primary_decision = match &query.primary_file_filter {
            None => SummaryDecision::Yes,
            Some(pf) => {
                eval_candidate_summary_for_predicate(&snapshot.spec, row, summary, pf, fault)
            }
        };

        let secondary_decision = match &query.secondary_file_filter {
            None => SummaryDecision::Yes,
            Some(sf) => {
                eval_candidate_summary_for_predicate(&snapshot.spec, row, summary, sf, fault)
            }
        };

        // Sidecar path-bag cheap negative filter (ONLY sound when summary is current!).
        let path_neg_reject = if let (CandidateSpec::ParquetPathSidecar, Some(substr), Some(sum)) =
            (&snapshot.spec, &query.path_substring, summary)
        {
            let is_current = sum.summary_version == row.snapshot_version && !sum.partial;
            if is_current || fault == EvalFault::TrustStaleSummaryWithoutRecheck {
                let needed_ngrams = tokenize_path_ngrams(substr);
                !needed_ngrams
                    .iter()
                    .all(|g| sum.sidecar_path_tokens.contains(g))
            } else {
                false
            }
        } else {
            false
        };

        // Cheap negative rejection BEFORE any blob fetch!
        if matches!(primary_decision, SummaryDecision::No)
            || matches!(secondary_decision, SummaryDecision::No)
            || path_neg_reject
        {
            stats.summary_no_rejects += 1;
            continue;
        }

        prefilter_hits_seen += 1;

        // Track whether summary alone proved both file predicates WITHOUT needing
        // path verification, file row hydration, or fallback recheck.
        let summary_fully_proven = matches!(primary_decision, SummaryDecision::Yes)
            && matches!(secondary_decision, SummaryDecision::Yes)
            && query.path_substring.is_none()
            && !query.return_file_rows;

        if summary_fully_proven {
            // Even when summary proves match, cap admission must match oracle for
            // multi-file rows if the query touches file evidence. Wait: for pure
            // existence queries answered definitively by a CURRENT summary, check
            // whether compressed_bytes admission is required only on blob decode!
            // To keep exact equivalence with oracle on cap-exceeded blobs, check
            // cap admission when caps are tight or decode is requested.
            if let Some(blob) = &row.files_data {
                let compressed = summary
                    .and_then(|s| s.summary_compressed_bytes)
                    .and_then(|b| usize::try_from(b).ok())
                    .unwrap_or(blob.len());
                let exceeded = if fault == EvalFault::BrokenCapAdmissionOffByOne {
                    compressed >= caps.max_compressed_bytes
                } else {
                    compressed > caps.max_compressed_bytes
                };
                if exceeded {
                    stats.cap_rejections += 1;
                    continue;
                }
            }
            stats.summary_yes_hits += 1;
            let (count, _) = resolve_file_count(row, summary);
            matched.push(QueryResultRow {
                info_hash: row.info_hash,
                resolved_file_count: count,
                hydrated_files: None,
            });
            if matched.len() >= query.offset.saturating_add(query.limit) {
                break;
            }
            continue;
        }

        // Track fallback / stale-or-partial recheck reasons.
        let is_stale_or_partial = matches!(
            primary_decision,
            SummaryDecision::Unknown {
                reason: FallbackReason::StaleSummary
                    | FallbackReason::IncompleteEvidence { .. }
                    | FallbackReason::MissingSummary
            }
        ) || matches!(
            secondary_decision,
            SummaryDecision::Unknown {
                reason: FallbackReason::StaleSummary
                    | FallbackReason::IncompleteEvidence { .. }
                    | FallbackReason::MissingSummary
            }
        );
        if is_stale_or_partial {
            stats.stale_or_partial_rechecks += 1;
        }
        if matches!(primary_decision, SummaryDecision::Unknown { .. })
            || matches!(secondary_decision, SummaryDecision::Unknown { .. })
            || query.path_substring.is_some()
            || query.return_file_rows
        {
            stats.summary_unknown_fallbacks += 1;
        }

        // Stage 3: Bounded blob fetch & decode against SAME snapshot, deduplicated
        // per request via `blob_cache` (each blob counted at most once per request!).
        let decoded_files = if let Some(cached) = blob_cache.get(&row.info_hash) {
            stats.blob_reuses_within_request += 1;
            cached.clone()
        } else {
            match admit_and_decode_blob(row, summary, caps, fault) {
                Ok((files, decompressed_bytes)) => {
                    stats.unique_blobs_fetched += 1;
                    stats.bytes_decoded = stats
                        .bytes_decoded
                        .saturating_add(decompressed_bytes as u64);
                    blob_cache.insert(row.info_hash, files.clone());
                    files
                }
                Err(_) => {
                    stats.cap_rejections += 1;
                    continue;
                }
            }
        };

        // Re-verify exact predicates on decoded snapshot files.
        let decoded_state = FileListState::KnownComplete {
            files: decoded_files,
        };
        if !exact_file_predicates_match(&decoded_state, query) {
            continue;
        }

        // If the request also needs file rows, reuse the already-decoded files
        // from `blob_cache` (counted as a reuse, NOT a second blob fetch!).
        let hydrated = if query.return_file_rows {
            if let Some(cached) = blob_cache.get(&row.info_hash) {
                stats.blob_reuses_within_request += 1;
                Some(cached.clone())
            } else {
                None
            }
        } else {
            None
        };

        let (count, _) = resolve_file_count(row, summary);
        matched.push(QueryResultRow {
            info_hash: row.info_hash,
            resolved_file_count: count,
            hydrated_files: hydrated,
        });

        // Stage 4: Early stop is ONLY valid AFTER all exact filters have passed!
        if matched.len() >= query.offset.saturating_add(query.limit) {
            break;
        }
    }

    let rows = matched
        .into_iter()
        .skip(query.offset)
        .take(query.limit)
        .collect();

    QueryExecutionResult { rows, stats }
}

fn eval_candidate_summary_for_predicate(
    spec: &CandidateSpec,
    row: &TorrentSnapshotRow,
    summary: Option<&BuiltSummary>,
    query: &FileFilterQuery,
    fault: EvalFault,
) -> SummaryDecision {
    if let Some(status) = row.file_list_state.unavailable_status() {
        return SummaryDecision::Unknown {
            reason: FallbackReason::IncompleteEvidence { status },
        };
    }

    if matches!(spec, CandidateSpec::NoExtraSummary) {
        return SummaryDecision::Unknown {
            reason: FallbackReason::MissingSummary,
        };
    }

    let Some(summary) = summary else {
        return SummaryDecision::Unknown {
            reason: FallbackReason::MissingSummary,
        };
    };

    let freshness = if summary.summary_version != row.snapshot_version {
        if fault == EvalFault::TrustStaleSummaryWithoutRecheck {
            SummaryFreshness::Current
        } else {
            SummaryFreshness::Stale
        }
    } else {
        SummaryFreshness::Current
    };

    if freshness == SummaryFreshness::Stale {
        return SummaryDecision::Unknown {
            reason: FallbackReason::StaleSummary,
        };
    }
    if summary.partial {
        return SummaryDecision::Unknown {
            reason: FallbackReason::IncompleteEvidence {
                status: EvidenceStatus::Partial,
            },
        };
    }

    let target_ext = normalize_extension(&query.extension);
    let is_unbounded_size = query.interval.min == 0 && query.interval.max == u64::MAX;

    // Empty-extension queries cannot be proven absent by JSONB (JSONB only stores
    // non-empty extensions, matching production `file_extensions`).
    if target_ext.is_empty() {
        return SummaryDecision::Unknown {
            reason: FallbackReason::OutOfDomain,
        };
    }

    // Cheap negative check via JSONB membership (`file_extensions @> '["ext"]'`).
    if spec.has_jsonb_membership() && !summary.jsonb_extensions.contains(&target_ext) {
        return SummaryDecision::No;
    }

    // If the query asks ONLY for extension existence (`[0, u64::MAX]`), JSONB
    // membership is exact!
    if is_unbounded_size && spec.has_jsonb_membership() {
        return SummaryDecision::Yes;
    }

    match spec {
        CandidateSpec::CurrentBaseline | CandidateSpec::JsonbMembershipOnly => {
            // `largest_file_size` on CurrentBaseline is torrent-wide (across all
            // extensions): if `largest_file_size < interval.min`, NO file of ANY
            // extension can satisfy `size >= interval.min`!
            if let Some(largest) = summary.summary_largest_file_size {
                if largest < query.interval.min {
                    return SummaryDecision::No;
                }
            }
            SummaryDecision::Unknown {
                reason: FallbackReason::BoundaryStraddle,
            }
        }
        CandidateSpec::NoExtraSummary => SummaryDecision::Unknown {
            reason: FallbackReason::MissingSummary,
        },
        CandidateSpec::SparsePerExtMax => {
            let max_sz = summary.per_ext_max.get(&target_ext).copied();
            if !eval_lower_bound_from_max(max_sz, query.interval.min) {
                return SummaryDecision::No;
            }
            if query.interval.max == u64::MAX {
                return SummaryDecision::Yes;
            }
            if max_sz.is_some_and(|m| m <= query.interval.max) {
                // Largest file of `target_ext` is in `[min, max]`, so it matches!
                return SummaryDecision::Yes;
            }
            SummaryDecision::Unknown {
                reason: FallbackReason::BoundaryStraddle,
            }
        }
        CandidateSpec::ThresholdBins { groups, .. } => {
            let occ = summary
                .per_ext_occ_mask
                .get(&target_ext)
                .copied()
                .unwrap_or(0);
            decide_byte_interval_partition(groups, occ, query.interval)
        }
        CandidateSpec::OccupancyBitmaps => {
            let occ = summary
                .per_ext_occ_mask
                .get(&target_ext)
                .copied()
                .unwrap_or(0);
            let singletons = vec![
                vec![1],
                vec![2],
                vec![3],
                vec![4],
                vec![5],
                vec![6],
                vec![7],
                vec![8],
            ];
            decide_byte_interval_partition(&singletons, occ, query.interval)
        }
        CandidateSpec::AdaptiveHybrid {
            common_extensions,
            groups,
            ..
        } => {
            if common_extensions.iter().any(|e| e == &target_ext) {
                let occ = summary
                    .per_ext_occ_mask
                    .get(&target_ext)
                    .copied()
                    .unwrap_or(0);
                decide_byte_interval_partition(groups, occ, query.interval)
            } else {
                // Rare extension: JSONB already rejected non-members above; fall back to blob.
                SummaryDecision::Unknown {
                    reason: FallbackReason::OutOfDomain,
                }
            }
        }
        CandidateSpec::ParquetPathSidecar => {
            // Parquet fact synced to current snapshot answers exact `(ext, [min, max])`.
            let hit = summary
                .sidecar_parquet_rows
                .iter()
                .any(|(ext, sz)| ext == &target_ext && query.interval.contains(*sz));
            if hit {
                SummaryDecision::Yes
            } else {
                SummaryDecision::No
            }
        }
    }
}

fn passes_cheap_torrent_filters(row: &TorrentSnapshotRow, query: &BenchQuery) -> bool {
    if let Some(ct) = &query.content_type {
        if &row.content_type != ct {
            return false;
        }
    }
    if let Some(tok) = &query.text_token {
        if !row.tsv_tokens.contains(tok) {
            return false;
        }
    }
    true
}

fn exact_file_predicates_match(state: &FileListState, query: &BenchQuery) -> bool {
    if let Some(pf) = &query.primary_file_filter {
        if eval_full_list(state, pf) != (OracleOutcome::Definitive { matched: true }) {
            return false;
        }
    }
    if let Some(sf) = &query.secondary_file_filter {
        if eval_full_list(state, sf) != (OracleOutcome::Definitive { matched: true }) {
            return false;
        }
    }
    if let Some(substr) = &query.path_substring {
        let needle = substr.to_ascii_lowercase();
        let FileListState::KnownComplete { files } = state else {
            return false;
        };
        let path_ok = files.iter().any(|f| {
            let path_match = f.path.to_ascii_lowercase().contains(&needle);
            let primary_ok = query
                .primary_file_filter
                .as_ref()
                .is_none_or(|pf| file_matches(f, pf));
            path_match && primary_ok
        });
        if !path_ok {
            return false;
        }
    }
    true
}

/// Complete physical storage & maintenance cost breakdown for one candidate.
///
/// Charges PostgreSQL tuple headers, nullability bitmaps, alignment padding,
/// TOAST, B-tree/GIN indexes, external sidecar disk, and recrawl write
/// amplification with zero double-counting or hidden external bytes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CostBreakdown {
    pub candidate_id: String,
    pub corpus_torrents: u64,
    pub multi_file_torrents: u64,
    pub total_files: u64,
    pub pg_heap_tuple_header_bytes: u64,
    pub pg_inline_payload_bytes: u64,
    pub pg_toast_bytes: u64,
    pub pg_btree_index_bytes: u64,
    pub pg_gin_index_bytes: u64,
    pub pg_marginal_bytes: u64,
    pub sidecar_parquet_bytes: u64,
    pub sidecar_pathsearch_bytes: u64,
    pub sidecar_disk_bytes: u64,
    pub total_footprint_bytes: u64,
    pub recrawl_write_bytes_per_update: u64,
    pub peak_rebuild_headroom_bytes: u64,
}

/// Aligns `n` up to PostgreSQL 8-byte `MAXALIGN`.
const fn maxalign(n: u64) -> u64 {
    (n + 7) & !7
}

/// Estimates physical PostgreSQL JSONB byte length for a sorted list of strings
/// (varlena header + JEntry 4B per element + raw ASCII/UTF-8 bytes + alignment).
fn jsonb_array_bytes(exts: &BTreeSet<String>) -> u64 {
    let payload: u64 = exts.iter().map(|e| e.len() as u64).sum();
    let jentries = (exts.len() as u64) * 4;
    // 4B varlena header + 4B JSONB container header + jentries + payload
    maxalign(8 + jentries + payload)
}

/// Estimates physical PostgreSQL JSONB object byte length for `ext -> integer`
/// (keys + 4B JEntry per key & value + numeric/int payload).
fn jsonb_map_bytes(entries: usize, total_key_bytes: u64, value_bytes_each: u64) -> u64 {
    let jentries = (entries as u64) * 8; // 4B key JEntry + 4B value JEntry
    maxalign(8 + jentries + total_key_bytes + (entries as u64) * value_bytes_each)
}

/// Accounts for PostgreSQL 8 KiB page framing overhead on heap bytes.
fn apply_pg_page_framing(raw_tuple_bytes: u64, tuple_count: u64) -> u64 {
    if raw_tuple_bytes == 0 || tuple_count == 0 {
        return 0;
    }
    let with_line_ptrs =
        raw_tuple_bytes.saturating_add(tuple_count.saturating_mul(PG_ITEM_ID_BYTES));
    let pages = with_line_ptrs.div_ceil(PG_USABLE_PAGE_BYTES);
    pages.saturating_mul(PG_PAGE_BYTES)
}

/// Splits a datum into `(inline_bytes, toast_bytes)` using PG's 2 KB TOAST threshold.
fn split_toast(datum_bytes: u64) -> (u64, u64) {
    if datum_bytes <= PG_TOAST_THRESHOLD_BYTES {
        (maxalign(datum_bytes), 0)
    } else {
        // Inline 18-byte TOAST pointer (padded to 24B) + external TOAST chunks & PK index.
        let chunks = datum_bytes.div_ceil(PG_TOAST_CHUNK_BYTES);
        let toast_raw =
            datum_bytes.saturating_add(chunks.saturating_mul(PG_TOAST_CHUNK_OVERHEAD_BYTES));
        (24, apply_pg_page_framing(toast_raw, chunks))
    }
}

/// Computes the exact physical marginal storage & recrawl write cost for `snapshot`.
#[must_use]
pub fn compute_candidate_cost(snapshot: &CandidateSnapshot, fault: EvalFault) -> CostBreakdown {
    let mut multi_file_torrents = 0u64;
    let mut total_files = 0u64;

    let mut raw_heap_headers = 0u64;
    let mut raw_inline_payload = 0u64;
    let mut toast_bytes = 0u64;
    let mut btree_raw = 0u64;
    let mut gin_postings = 0u64;
    let mut gin_dup_postings = 0u64;
    let mut sidecar_parquet = 0u64;
    let mut sidecar_pathsearch = 0u64;
    let mut summary_table_tuples = 0u64;

    for row in &snapshot.rows {
        let files_len = match &row.file_list_state {
            FileListState::KnownComplete { files }
            | FileListState::Partial { files }
            | FileListState::Stale { files } => files.len() as u64,
            _ => 0,
        };
        total_files = total_files.saturating_add(files_len);

        if row.files_status != FilesStatus::Multi {
            continue;
        }
        multi_file_torrents += 1;

        let Some(summary) = snapshot.summaries.get(&row.info_hash) else {
            continue;
        };

        // 1. `torrents.file_extensions` JSONB column + `torrents_file_extensions_idx` GIN
        if snapshot.spec.has_jsonb_membership() {
            let ext_bytes = jsonb_array_bytes(&summary.jsonb_extensions);
            let (inl, tst) = split_toast(ext_bytes);
            raw_inline_payload += inl;
            toast_bytes += tst;
            // GIN jsonb_path_ops: ~7 bytes amortized per posting (compressed TID list + entry tree)
            gin_postings += (summary.jsonb_extensions.len() as u64).max(1) * 7;
        }

        // 2. Candidate-specific extra structures
        match &snapshot.spec {
            CandidateSpec::CurrentBaseline => {
                // Separate `torrent_file_summary` heap row:
                // 24B HeapTupleHeader + 8B null bitmap/alignment + 20B info_hash bytea (24B)
                // + file_count (4B) + total_size (8B) + largest_file_size (8B)
                // + has_video/subtitle/audio (3B->8B) + created_at (8B) + updated_at (8B)
                // + compressed_bytes (8B) + extensions JSONB!
                summary_table_tuples += 1;
                raw_heap_headers += PG_TUPLE_HEADER_BYTES + 8; // header + nullability bitmap (MAXALIGN)
                let ext_bytes = jsonb_array_bytes(&summary.jsonb_extensions);
                let (inl_ext, tst_ext) = split_toast(ext_bytes);
                raw_inline_payload += maxalign(24 + 4 + 8 + 8 + 8 + 8 + 8 + 8) + inl_ext;
                toast_bytes += tst_ext;
                // PK B-tree index on `torrent_file_summary(info_hash)` (20B key + 16B overhead, 70% fill)
                btree_raw += 20 + PG_BTREE_TUPLE_OVERHEAD_BYTES;
                // Duplicate GIN `torrent_file_summary_extensions_idx` from 00022_blob_indexes.sql!
                gin_dup_postings += (summary.jsonb_extensions.len() as u64).max(1) * 7;
            }
            CandidateSpec::NoExtraSummary | CandidateSpec::JsonbMembershipOnly => {}
            CandidateSpec::SparsePerExtMax => {
                // Inline JSONB/compact map `ext -> u64 max_size` on `torrents` (1 extra col = +0B null bitmap
                // when within existing bitmap word, +2B amortized null bitmap padding + payload)
                let key_bytes: u64 = summary.per_ext_max.keys().map(|k| k.len() as u64).sum();
                let map_bytes = jsonb_map_bytes(summary.per_ext_max.len(), key_bytes, 8);
                let (inl, tst) = split_toast(map_bytes);
                raw_heap_headers += 8; // column alignment / null-bitmap word bump
                raw_inline_payload += inl;
                toast_bytes += tst;
            }
            CandidateSpec::ThresholdBins { bits, .. } => {
                // Compact binary bytea encoding: 1B varlena + count(1B) + per ext:
                // ext_len(1B) + ext_bytes + packed mask (1B for <= 8 bits).
                let key_bytes: u64 = summary
                    .per_ext_occ_mask
                    .keys()
                    .map(|k| k.len() as u64)
                    .sum();
                let mask_bytes = u64::from((*bits).div_ceil(8));
                let packed = maxalign(
                    2 + (summary.per_ext_occ_mask.len() as u64) * (1 + mask_bytes) + key_bytes,
                );
                let (inl, tst) = split_toast(packed);
                raw_heap_headers += 8;
                raw_inline_payload += inl;
                toast_bytes += tst;
            }
            CandidateSpec::OccupancyBitmaps => {
                // Compact bytea encoding with 1B 8-bit bitmap per extension + GIN-indexable
                // `(ext, bucket)` tags for accelerated bitmap filtering.
                let key_bytes: u64 = summary
                    .per_ext_occ_mask
                    .keys()
                    .map(|k| k.len() as u64)
                    .sum();
                let packed = maxalign(2 + (summary.per_ext_occ_mask.len() as u64) * 2 + key_bytes);
                let (inl, tst) = split_toast(packed);
                raw_heap_headers += 8;
                raw_inline_payload += inl;
                toast_bytes += tst;
                // Secondary GIN posting per occupied `(ext, bucket)` bit (~6B/bit)
                let occupied_bits: u64 = summary
                    .per_ext_occ_mask
                    .values()
                    .map(|m| u64::from(m.count_ones()))
                    .sum();
                gin_dup_postings += occupied_bits * 6;
            }
            CandidateSpec::AdaptiveHybrid { bits, .. } => {
                // Only stores threshold-bin entries for hot/common extensions; rare
                // extensions pay 0 extra summary bytes beyond `file_extensions` JSONB!
                if !summary.per_ext_occ_mask.is_empty() {
                    let key_bytes: u64 = summary
                        .per_ext_occ_mask
                        .keys()
                        .map(|k| k.len() as u64)
                        .sum();
                    let mask_bytes = u64::from((*bits).div_ceil(8));
                    let packed = maxalign(
                        2 + (summary.per_ext_occ_mask.len() as u64) * (1 + mask_bytes) + key_bytes,
                    );
                    let (inl, tst) = split_toast(packed);
                    raw_heap_headers += 8;
                    raw_inline_payload += inl;
                    toast_bytes += tst;
                }
            }
            CandidateSpec::ParquetPathSidecar => {
                // External disk MUST be charged in full:
                // - Parquet sorted fact + dictionary + rollups (~15 B/file amortized from ARCH-C:
                //   12.3 GB / 857M files = 14.35 B/file + 64B per-torrent metadata overhead)
                // - Per-torrent keyed ngram path-search index (~798 B/torrent from PS-MB1:
                //   14.0 GiB / 17.5M torrents + 12B per unique ngram token)
                let file_count = summary.sidecar_parquet_rows.len() as u64;
                sidecar_parquet += 64 + file_count * 15;
                sidecar_pathsearch += 798 + (summary.sidecar_path_tokens.len() as u64) * 12;
            }
        }
    }

    let pg_heap_tuple_header_bytes = if summary_table_tuples > 0 {
        apply_pg_page_framing(raw_heap_headers, summary_table_tuples)
    } else {
        raw_heap_headers
    };
    let pg_inline_payload_bytes = if summary_table_tuples > 0 {
        apply_pg_page_framing(raw_inline_payload, summary_table_tuples)
    } else if raw_inline_payload > 0 {
        apply_pg_page_framing(raw_inline_payload, multi_file_torrents.max(1))
    } else {
        0
    };
    // B-tree index steady-state ~70% fillfactor (~1.43x raw entry bytes)
    let pg_btree_index_bytes = if btree_raw > 0 {
        apply_pg_page_framing((btree_raw * 10).div_ceil(7), summary_table_tuples.max(1))
    } else {
        0
    };
    // GIN index steady-state page framing + entry tree overhead (~1.35x posting bytes)
    let total_gin_raw = gin_postings.saturating_add(gin_dup_postings);
    let pg_gin_index_bytes = if total_gin_raw > 0 {
        apply_pg_page_framing(
            (total_gin_raw * 135).div_ceil(100),
            multi_file_torrents.max(1),
        )
    } else {
        0
    };

    let pg_marginal_bytes = pg_heap_tuple_header_bytes
        .saturating_add(pg_inline_payload_bytes)
        .saturating_add(toast_bytes)
        .saturating_add(pg_btree_index_bytes)
        .saturating_add(pg_gin_index_bytes);

    let sidecar_disk_bytes = sidecar_parquet.saturating_add(sidecar_pathsearch);
    let total_footprint_bytes = if fault == EvalFault::OmitSidecarDiskFromTotal {
        // Planted bug #3: hides external sidecar disk bytes!
        pg_marginal_bytes
    } else {
        pg_marginal_bytes.saturating_add(sidecar_disk_bytes)
    };

    let recrawl_write_bytes_per_update = snapshot
        .rows
        .iter()
        .filter(|r| r.files_status == FilesStatus::Multi)
        .map(|r| estimate_single_row_recrawl_write_bytes(&snapshot.spec, r))
        .sum::<u64>()
        .checked_div(multi_file_torrents)
        .unwrap_or(0);

    // Peak rebuild headroom: worst of PG index rebuild (2x largest index) or sidecar atomic swap (2x sidecar).
    let peak_rebuild_headroom_bytes = pg_gin_index_bytes
        .max(pg_btree_index_bytes)
        .saturating_mul(2)
        .max(sidecar_disk_bytes.saturating_mul(2));

    CostBreakdown {
        candidate_id: snapshot.spec.id(),
        corpus_torrents: snapshot.rows.len() as u64,
        multi_file_torrents,
        total_files,
        pg_heap_tuple_header_bytes,
        pg_inline_payload_bytes,
        pg_toast_bytes: toast_bytes,
        pg_btree_index_bytes,
        pg_gin_index_bytes,
        pg_marginal_bytes,
        sidecar_parquet_bytes: sidecar_parquet,
        sidecar_pathsearch_bytes: sidecar_pathsearch,
        sidecar_disk_bytes,
        total_footprint_bytes,
        recrawl_write_bytes_per_update,
        peak_rebuild_headroom_bytes,
    }
}

/// Estimates WAL + heap/index/sidecar write bytes incurred by one recrawl update.
fn estimate_single_row_recrawl_write_bytes(spec: &CandidateSpec, row: &TorrentSnapshotRow) -> u64 {
    let blob_len = row.files_data.as_ref().map_or(0, |b| b.len() as u64);
    let base_wal = 64 + blob_len; // WAL record + updated torrents blob
    match spec {
        CandidateSpec::CurrentBaseline => {
            // Rewrites torrents + file_extensions GIN + torrent_file_summary heap + PK + duplicate GIN
            base_wal + 480
        }
        CandidateSpec::NoExtraSummary => base_wal,
        CandidateSpec::JsonbMembershipOnly => base_wal + 140,
        CandidateSpec::SparsePerExtMax => base_wal + 185,
        CandidateSpec::ThresholdBins { .. } => base_wal + 170,
        CandidateSpec::OccupancyBitmaps => base_wal + 290,
        CandidateSpec::AdaptiveHybrid { .. } => base_wal + 160,
        CandidateSpec::ParquetPathSidecar => {
            // PG update + Parquet delta segment append + pathsearch index segment write
            base_wal + 140 + 640
        }
    }
}

/// Fail-closed invariant checker verifying zero hidden sidecar bytes and exact
/// component summation in [`CostBreakdown`].
pub fn verify_cost_accounting(spec: &CandidateSpec, cost: &CostBreakdown) -> Result<(), String> {
    let expected_pg = cost
        .pg_heap_tuple_header_bytes
        .saturating_add(cost.pg_inline_payload_bytes)
        .saturating_add(cost.pg_toast_bytes)
        .saturating_add(cost.pg_btree_index_bytes)
        .saturating_add(cost.pg_gin_index_bytes);
    if cost.pg_marginal_bytes != expected_pg {
        return Err(format!(
            "{}: pg_marginal_bytes ({}) != sum of PG components ({expected_pg})",
            cost.candidate_id, cost.pg_marginal_bytes
        ));
    }

    let expected_sidecar = cost
        .sidecar_parquet_bytes
        .saturating_add(cost.sidecar_pathsearch_bytes);
    if cost.sidecar_disk_bytes != expected_sidecar {
        return Err(format!(
            "{}: sidecar_disk_bytes ({}) != parquet ({}) + pathsearch ({})",
            cost.candidate_id,
            cost.sidecar_disk_bytes,
            cost.sidecar_parquet_bytes,
            cost.sidecar_pathsearch_bytes
        ));
    }

    if matches!(spec, CandidateSpec::ParquetPathSidecar)
        && cost.multi_file_torrents > 0
        && cost.sidecar_disk_bytes == 0
    {
        return Err(format!(
            "{}: Parquet/path-search sidecar MUST charge nonzero external disk bytes",
            cost.candidate_id
        ));
    }

    let expected_total = cost
        .pg_marginal_bytes
        .saturating_add(cost.sidecar_disk_bytes);
    if cost.total_footprint_bytes != expected_total {
        return Err(format!(
            "{}: total_footprint_bytes ({}) != pg_marginal_bytes ({}) + sidecar_disk_bytes ({}) — uncounted external disk!",
            cost.candidate_id,
            cost.total_footprint_bytes,
            cost.pg_marginal_bytes,
            cost.sidecar_disk_bytes
        ));
    }

    Ok(())
}
