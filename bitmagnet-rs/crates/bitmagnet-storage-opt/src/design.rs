//! Offline storage-design candidate grammar, admissibility rules, explicit
//! unit/uncertainty cost accounting, and `#795` benchmark calibration adapter
//! (`dashed/bitmagnet#796`).

use std::collections::BTreeMap;
use std::fmt;

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Inclusive uncertainty interval `[lo, hi]` over non-negative integer units
/// (`lo <= hi`). Using exact integer units keeps all dominance, constraint,
/// and branch-and-bound comparisons 100% deterministic across platforms.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct MetricInterval {
    pub lo: u64,
    pub hi: u64,
}

impl MetricInterval {
    /// Constructs a validated interval `[lo, hi]`, returning `None` if `lo > hi`.
    #[must_use]
    pub(crate) const fn new(lo: u64, hi: u64) -> Option<Self> {
        if lo <= hi {
            Some(Self { lo, hi })
        } else {
            None
        }
    }

    /// Constructs a zero-width interval `[v, v]`.
    #[must_use]
    pub const fn point(v: u64) -> Self {
        Self { lo: v, hi: v }
    }

    /// Constructs an interval from a central value and symmetric uncertainty
    /// basis points (e.g. `500` bps = +/- 5%). Guarantees `lo <= hi`.
    #[must_use]
    pub(crate) const fn with_bps_spread(center: u64, spread_bps: u64) -> Self {
        let delta = ((center as u128) * (spread_bps as u128) / 10_000) as u64;
        let lo = center.saturating_sub(delta);
        let hi = center.saturating_add(delta);
        Self { lo, hi }
    }

    /// Saturating interval addition `[a.lo + b.lo, a.hi + b.hi]`.
    #[must_use]
    pub const fn saturating_add(self, other: Self) -> Self {
        Self {
            lo: self.lo.saturating_add(other.lo),
            hi: self.hi.saturating_add(other.hi),
        }
    }
}

/// Grammar axis 1: file-metadata summary representation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum MetadataRepresentation {
    /// Current BitMagnet layout (`torrents.files_data` ZSTD blob +
    /// `torrent_file_summary` + `file_extensions` JSONB).
    CurrentLayoutBaseline,
    /// Authoritative `files_data` blob only; zero auxiliary summary columns.
    NoExtraSummary,
    /// Extension-only JSONB membership without file-size information.
    JsonbExtensionSet,
    /// Per-extension maximum file size (`Option<u64>`), exact for lower-bound
    /// queries (`size >= t`), requires fallback for bounded intervals.
    SparsePerExtensionMax,
    /// Contiguous size-threshold bins (`bin_count` in `2..=4`).
    ThresholdBins { bin_count: u8 },
    /// Partition occupancy bitmap over the 8-bucket domain from `#797`
    /// (`bits` in `3, 4, 8`; `noncontiguous = true` uses the 3-bit minimax
    /// optimum `{1,2,7,8}, {3,4}, {5,6}`).
    PartitionOccupancyBitmap { bits: u8, noncontiguous: bool },
    /// Hybrid adaptive layout: compact occupancy bitmap for hot extensions plus
    /// sparse per-extension max for long-tail extensions.
    HybridAdaptive {
        hot_ext_bits: u8,
        cold_ext_max: bool,
    },
}

/// Grammar axis 2: physical encoding of the summary or file payload.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EncodingChoice {
    RawUncompressed,
    BitpackedFixedWidth,
    Jsonb,
    ZstdCompactBlob,
}

/// Grammar axis 3: query lookup and fallback execution strategy.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LookupMethod {
    /// Authoritative full-list scan directly against the current snapshot.
    ExactFallbackScan,
    /// Guarded tri-state summary prefilter (`#794`) falling back to exact scan
    /// on `Unknown` (boundary straddle, stale, absent, incomplete, out-of-domain).
    TriStatePrefilterWithFallback,
    /// Consults the summary without falling back to the full list on ambiguity.
    /// Unsound whenever the summary does not uniquely determine the query.
    SummaryOnlyNoFallback,
    /// Consults the summary without checking completeness or freshness guards.
    /// Unsound on stale, absent, or incomplete file-list evidence.
    UnguardedSummaryPrefilter,
    /// Probes a secondary index directly without re-checking same-file coupling.
    /// Unsound when paired with decoupled extension and size indexes.
    DirectIndexProbe,
}

/// Grammar axis 4: secondary index structure.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum IndexChoice {
    None,
    Gin,
    BTree,
    PartialBTree,
    ExpressionBitmap,
    /// Separate extension GIN + torrent-level size B-tree (fast & small, but
    /// fails same-file coupling if probed directly without fallback).
    DecoupledExtAndSizeIndexes,
}

/// Grammar axis 5: physical storage placement of summary/search artifacts.
/// Every persistent byte — including external sidecars — is charged to total
/// persistent disk and peak migration disk.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DataPlacement {
    InlineHeap,
    ToastCompressedBlob,
    SidecarParquet,
    SidecarPathsearch,
}

/// Grammar axis 6: summary maintenance / refresh policy.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RefreshPolicy {
    /// Updated atomically inside the torrent write transaction (`Current`).
    SynchronousTransaction,
    /// Updated asynchronously by a background follower (can observe `Stale`).
    DeferredAsyncFollower,
    /// Computed lazily on read/backfill (can observe `Absent`).
    OnDemandLazy,
}

/// Complete typed storage-design candidate from the 6-axis grammar.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct StorageDesign {
    pub id: String,
    pub is_baseline: bool,
    pub metadata: MetadataRepresentation,
    pub encoding: EncodingChoice,
    pub lookup_method: LookupMethod,
    pub index: IndexChoice,
    pub data_placement: DataPlacement,
    pub refresh_policy: RefreshPolicy,
}

impl StorageDesign {
    /// Returns the canonical current-layout baseline design.
    #[must_use]
    pub fn current_layout_baseline() -> Self {
        Self {
            id: "baseline:current_layout".to_owned(),
            is_baseline: true,
            metadata: MetadataRepresentation::CurrentLayoutBaseline,
            encoding: EncodingChoice::ZstdCompactBlob,
            lookup_method: LookupMethod::TriStatePrefilterWithFallback,
            index: IndexChoice::Gin,
            data_placement: DataPlacement::ToastCompressedBlob,
            refresh_policy: RefreshPolicy::SynchronousTransaction,
        }
    }

    /// Returns the canonical exact-fallback-only design (no auxiliary summary).
    #[must_use]
    pub fn exact_fallback_no_summary() -> Self {
        Self {
            id: "exact:no_extra_summary".to_owned(),
            is_baseline: false,
            metadata: MetadataRepresentation::NoExtraSummary,
            encoding: EncodingChoice::ZstdCompactBlob,
            lookup_method: LookupMethod::ExactFallbackScan,
            index: IndexChoice::None,
            data_placement: DataPlacement::ToastCompressedBlob,
            refresh_policy: RefreshPolicy::SynchronousTransaction,
        }
    }

    /// Returns a deterministic canonical identifier for a 6-axis tuple.
    #[must_use]
    pub(crate) fn canonical_id(
        metadata: MetadataRepresentation,
        encoding: EncodingChoice,
        lookup_method: LookupMethod,
        index: IndexChoice,
        data_placement: DataPlacement,
        refresh_policy: RefreshPolicy,
    ) -> String {
        if metadata == MetadataRepresentation::CurrentLayoutBaseline {
            return "baseline:current_layout".to_owned();
        }
        if metadata == MetadataRepresentation::NoExtraSummary
            && encoding == EncodingChoice::ZstdCompactBlob
            && lookup_method == LookupMethod::ExactFallbackScan
            && index == IndexChoice::None
            && data_placement == DataPlacement::ToastCompressedBlob
            && refresh_policy == RefreshPolicy::SynchronousTransaction
        {
            return "exact:no_extra_summary".to_owned();
        }
        let m = match metadata {
            MetadataRepresentation::CurrentLayoutBaseline => "baseline".to_owned(),
            MetadataRepresentation::NoExtraSummary => "no_sum".to_owned(),
            MetadataRepresentation::JsonbExtensionSet => "jsonb_ext".to_owned(),
            MetadataRepresentation::SparsePerExtensionMax => "sparse_max".to_owned(),
            MetadataRepresentation::ThresholdBins { bin_count } => format!("bins_{bin_count}"),
            MetadataRepresentation::PartitionOccupancyBitmap {
                bits,
                noncontiguous,
            } => {
                if noncontiguous {
                    format!("part_{bits}b_nc")
                } else {
                    format!("part_{bits}b_c")
                }
            }
            MetadataRepresentation::HybridAdaptive {
                hot_ext_bits,
                cold_ext_max,
            } => {
                if cold_ext_max {
                    format!("hybrid_{hot_ext_bits}b_max")
                } else {
                    format!("hybrid_{hot_ext_bits}b")
                }
            }
        };
        let e = match encoding {
            EncodingChoice::RawUncompressed => "raw",
            EncodingChoice::BitpackedFixedWidth => "bitpack",
            EncodingChoice::Jsonb => "jsonb",
            EncodingChoice::ZstdCompactBlob => "zstd",
        };
        let l = match lookup_method {
            LookupMethod::ExactFallbackScan => "exact",
            LookupMethod::TriStatePrefilterWithFallback => "tristate_fb",
            LookupMethod::SummaryOnlyNoFallback => "sum_only",
            LookupMethod::UnguardedSummaryPrefilter => "unguarded",
            LookupMethod::DirectIndexProbe => "direct_idx",
        };
        let idx = match index {
            IndexChoice::None => "noidx",
            IndexChoice::Gin => "gin",
            IndexChoice::BTree => "btree",
            IndexChoice::PartialBTree => "pbtree",
            IndexChoice::ExpressionBitmap => "exprbm",
            IndexChoice::DecoupledExtAndSizeIndexes => "decoupled",
        };
        let p = match data_placement {
            DataPlacement::InlineHeap => "heap",
            DataPlacement::ToastCompressedBlob => "toast",
            DataPlacement::SidecarParquet => "parquet",
            DataPlacement::SidecarPathsearch => "pathsearch",
        };
        let r = match refresh_policy {
            RefreshPolicy::SynchronousTransaction => "sync",
            RefreshPolicy::DeferredAsyncFollower => "async",
            RefreshPolicy::OnDemandLazy => "lazy",
        };
        format!("{m}__{e}__{l}__{idx}__{p}__{r}")
    }
}

/// Auditable reason a grammar combination was excluded prior to CEGIS.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DesignExclusion {
    pub design_id: String,
    pub reason: String,
}

/// Explicit bounds of the enumerated candidate grammar.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SearchSpaceBounds {
    pub raw_combinations_inspected: usize,
    pub admissible_candidates: usize,
    pub structurally_excluded: usize,
    pub size_domain_buckets: u8,
    pub includes_current_baseline: bool,
    pub includes_exact_fallback: bool,
    pub scope_statement: String,
}

/// Result of enumerating and filtering the bounded design grammar.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EnumeratedDesignSpace {
    pub bounds: SearchSpaceBounds,
    pub admissible: Vec<StorageDesign>,
    pub exclusions: Vec<DesignExclusion>,
}

/// Validates structural admissibility of a 6-axis grammar combination.
/// Returns `Ok(())` when physically coherent, or `Err(reason)` when the
/// combination is structurally meaningless (e.g., querying a non-existent
/// summary or pairing JSONB encoding with a fixed-width bitmap).
pub(crate) fn check_admissibility(
    metadata: MetadataRepresentation,
    encoding: EncodingChoice,
    lookup_method: LookupMethod,
    index: IndexChoice,
    data_placement: DataPlacement,
    refresh_policy: RefreshPolicy,
) -> Result<(), String> {
    if metadata == MetadataRepresentation::CurrentLayoutBaseline {
        if encoding == EncodingChoice::ZstdCompactBlob
            && lookup_method == LookupMethod::TriStatePrefilterWithFallback
            && index == IndexChoice::Gin
            && data_placement == DataPlacement::ToastCompressedBlob
            && refresh_policy == RefreshPolicy::SynchronousTransaction
        {
            return Ok(());
        }
        return Err(
            "current_layout_baseline is fixed to its observed production layout tuple".to_owned(),
        );
    }

    if metadata == MetadataRepresentation::NoExtraSummary {
        if lookup_method != LookupMethod::ExactFallbackScan {
            return Err("no_extra_summary has no summary structure to prefilter".to_owned());
        }
        if index != IndexChoice::None {
            return Err("no_extra_summary forbids auxiliary summary indexes".to_owned());
        }
        if encoding != EncodingChoice::ZstdCompactBlob
            && encoding != EncodingChoice::RawUncompressed
        {
            return Err(
                "no_extra_summary only applies to authoritative blob or raw file payloads"
                    .to_owned(),
            );
        }
        if refresh_policy != RefreshPolicy::SynchronousTransaction {
            return Err("no_extra_summary has no derived summary to refresh lazily".to_owned());
        }
        return Ok(());
    }

    if lookup_method == LookupMethod::ExactFallbackScan {
        return Err(
            "exact_fallback_scan ignores any auxiliary summary; represented by no_extra_summary"
                .to_owned(),
        );
    }

    if lookup_method == LookupMethod::DirectIndexProbe && index == IndexChoice::None {
        return Err("direct_index_probe requires a secondary index".to_owned());
    }

    if index == IndexChoice::DecoupledExtAndSizeIndexes
        && lookup_method != LookupMethod::DirectIndexProbe
    {
        return Err(
            "decoupled_ext_and_size_indexes is only modeled for direct_index_probe".to_owned(),
        );
    }

    if matches!(
        metadata,
        MetadataRepresentation::PartitionOccupancyBitmap { .. }
            | MetadataRepresentation::HybridAdaptive { .. }
    ) && encoding == EncodingChoice::Jsonb
    {
        return Err("occupancy bitmaps are not encoded as JSONB objects".to_owned());
    }

    if metadata == MetadataRepresentation::JsonbExtensionSet && encoding != EncodingChoice::Jsonb {
        return Err("jsonb_extension_set requires jsonb encoding".to_owned());
    }

    if matches!(
        data_placement,
        DataPlacement::SidecarParquet | DataPlacement::SidecarPathsearch
    ) && index == IndexChoice::Gin
    {
        return Err("PostgreSQL GIN index cannot index an external sidecar directly".to_owned());
    }

    if matches!(
        data_placement,
        DataPlacement::SidecarParquet | DataPlacement::SidecarPathsearch
    ) && refresh_policy == RefreshPolicy::SynchronousTransaction
    {
        return Err("external sidecars are published asynchronously, not inside PG txn".to_owned());
    }

    if index == IndexChoice::ExpressionBitmap
        && !matches!(
            metadata,
            MetadataRepresentation::PartitionOccupancyBitmap { .. }
                | MetadataRepresentation::HybridAdaptive { .. }
        )
    {
        return Err("expression_bitmap index requires a bitmap metadata representation".to_owned());
    }

    Ok(())
}

/// Enumerates the bounded pilot candidate grammar, recording both admissible
/// designs and explicit structural exclusions.
#[must_use]
pub fn enumerate_design_space() -> EnumeratedDesignSpace {
    let metadatas = [
        MetadataRepresentation::CurrentLayoutBaseline,
        MetadataRepresentation::NoExtraSummary,
        MetadataRepresentation::JsonbExtensionSet,
        MetadataRepresentation::SparsePerExtensionMax,
        MetadataRepresentation::ThresholdBins { bin_count: 3 },
        MetadataRepresentation::PartitionOccupancyBitmap {
            bits: 3,
            noncontiguous: true,
        },
        MetadataRepresentation::PartitionOccupancyBitmap {
            bits: 3,
            noncontiguous: false,
        },
        MetadataRepresentation::PartitionOccupancyBitmap {
            bits: 8,
            noncontiguous: false,
        },
        MetadataRepresentation::HybridAdaptive {
            hot_ext_bits: 3,
            cold_ext_max: true,
        },
    ];
    let encodings = [
        EncodingChoice::RawUncompressed,
        EncodingChoice::BitpackedFixedWidth,
        EncodingChoice::Jsonb,
        EncodingChoice::ZstdCompactBlob,
    ];
    let lookups = [
        LookupMethod::ExactFallbackScan,
        LookupMethod::TriStatePrefilterWithFallback,
        LookupMethod::SummaryOnlyNoFallback,
        LookupMethod::UnguardedSummaryPrefilter,
        LookupMethod::DirectIndexProbe,
    ];
    let indexes = [
        IndexChoice::None,
        IndexChoice::Gin,
        IndexChoice::BTree,
        IndexChoice::PartialBTree,
        IndexChoice::ExpressionBitmap,
        IndexChoice::DecoupledExtAndSizeIndexes,
    ];
    let placements = [
        DataPlacement::InlineHeap,
        DataPlacement::ToastCompressedBlob,
        DataPlacement::SidecarParquet,
        DataPlacement::SidecarPathsearch,
    ];
    let refreshes = [
        RefreshPolicy::SynchronousTransaction,
        RefreshPolicy::DeferredAsyncFollower,
        RefreshPolicy::OnDemandLazy,
    ];

    let mut admissible = Vec::new();
    let mut exclusions = Vec::new();
    let mut raw_count = 0usize;

    for &metadata in &metadatas {
        // Keep the enumerated space bounded and focused on distinct, realistic
        // combinations across all 6 grammar axes while still including
        // intentionally unsound proposals for CEGIS to refute.
        let allowed_encodings: &[EncodingChoice] = match metadata {
            MetadataRepresentation::CurrentLayoutBaseline => &[EncodingChoice::ZstdCompactBlob],
            MetadataRepresentation::NoExtraSummary => &[
                EncodingChoice::ZstdCompactBlob,
                EncodingChoice::RawUncompressed,
            ],
            MetadataRepresentation::JsonbExtensionSet => &[EncodingChoice::Jsonb],
            MetadataRepresentation::SparsePerExtensionMax => &[
                EncodingChoice::BitpackedFixedWidth,
                EncodingChoice::ZstdCompactBlob,
            ],
            MetadataRepresentation::ThresholdBins { .. } => &[EncodingChoice::BitpackedFixedWidth],
            MetadataRepresentation::PartitionOccupancyBitmap { .. } => &[
                EncodingChoice::BitpackedFixedWidth,
                EncodingChoice::ZstdCompactBlob,
            ],
            MetadataRepresentation::HybridAdaptive { .. } => &[
                EncodingChoice::BitpackedFixedWidth,
                EncodingChoice::ZstdCompactBlob,
            ],
        };
        let allowed_indexes: &[IndexChoice] = match metadata {
            MetadataRepresentation::CurrentLayoutBaseline => &[IndexChoice::Gin],
            MetadataRepresentation::NoExtraSummary => &[IndexChoice::None],
            MetadataRepresentation::JsonbExtensionSet => {
                &[IndexChoice::Gin, IndexChoice::DecoupledExtAndSizeIndexes]
            }
            MetadataRepresentation::SparsePerExtensionMax => &[
                IndexChoice::BTree,
                IndexChoice::PartialBTree,
                IndexChoice::DecoupledExtAndSizeIndexes,
            ],
            MetadataRepresentation::ThresholdBins { .. } => &[
                IndexChoice::PartialBTree,
                IndexChoice::DecoupledExtAndSizeIndexes,
            ],
            MetadataRepresentation::PartitionOccupancyBitmap { .. } => {
                &[IndexChoice::ExpressionBitmap, IndexChoice::PartialBTree]
            }
            MetadataRepresentation::HybridAdaptive { .. } => {
                &[IndexChoice::ExpressionBitmap, IndexChoice::PartialBTree]
            }
        };
        let allowed_placements: &[DataPlacement] = match metadata {
            MetadataRepresentation::CurrentLayoutBaseline => &[DataPlacement::ToastCompressedBlob],
            MetadataRepresentation::NoExtraSummary => &[
                DataPlacement::ToastCompressedBlob,
                DataPlacement::InlineHeap,
            ],
            MetadataRepresentation::JsonbExtensionSet => &[
                DataPlacement::InlineHeap,
                DataPlacement::ToastCompressedBlob,
            ],
            MetadataRepresentation::SparsePerExtensionMax => {
                &[DataPlacement::InlineHeap, DataPlacement::SidecarParquet]
            }
            MetadataRepresentation::ThresholdBins { .. } => &[DataPlacement::InlineHeap],
            MetadataRepresentation::PartitionOccupancyBitmap { .. } => &[
                DataPlacement::InlineHeap,
                DataPlacement::ToastCompressedBlob,
                DataPlacement::SidecarParquet,
                DataPlacement::SidecarPathsearch,
            ],
            MetadataRepresentation::HybridAdaptive { .. } => {
                &[DataPlacement::InlineHeap, DataPlacement::SidecarPathsearch]
            }
        };

        for &encoding in &encodings {
            if !allowed_encodings.contains(&encoding) {
                continue;
            }
            for &lookup_method in &lookups {
                for &index in &indexes {
                    if !allowed_indexes.contains(&index) {
                        continue;
                    }
                    for &data_placement in &placements {
                        if !allowed_placements.contains(&data_placement) {
                            continue;
                        }
                        for &refresh_policy in &refreshes {
                            raw_count += 1;
                            let id = StorageDesign::canonical_id(
                                metadata,
                                encoding,
                                lookup_method,
                                index,
                                data_placement,
                                refresh_policy,
                            );
                            match check_admissibility(
                                metadata,
                                encoding,
                                lookup_method,
                                index,
                                data_placement,
                                refresh_policy,
                            ) {
                                Ok(()) => {
                                    admissible.push(StorageDesign {
                                        id,
                                        is_baseline: metadata
                                            == MetadataRepresentation::CurrentLayoutBaseline,
                                        metadata,
                                        encoding,
                                        lookup_method,
                                        index,
                                        data_placement,
                                        refresh_policy,
                                    });
                                }
                                Err(reason) => {
                                    exclusions.push(DesignExclusion {
                                        design_id: id,
                                        reason,
                                    });
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    admissible.sort_by(|a, b| a.id.cmp(&b.id));
    admissible.dedup_by(|a, b| a.id == b.id);
    exclusions.sort_by(|a, b| a.design_id.cmp(&b.design_id));

    let includes_current_baseline = admissible.iter().any(|d| d.is_baseline);
    let includes_exact_fallback = admissible
        .iter()
        .any(|d| d.metadata == MetadataRepresentation::NoExtraSummary);

    EnumeratedDesignSpace {
        bounds: SearchSpaceBounds {
            raw_combinations_inspected: raw_count,
            admissible_candidates: admissible.len(),
            structurally_excluded: exclusions.len(),
            size_domain_buckets: 8,
            includes_current_baseline,
            includes_exact_fallback,
            scope_statement: "Bounded offline file-summary candidate grammar over 6 axes and 8-bucket size domain; optimality claims hold strictly within this enumerated space and calibration model, never globally beyond it.".to_owned(),
        },
        admissible,
        exclusions,
    }
}

/// Complete persistent and peak-migration disk accounting with explicit
/// separation of PostgreSQL heap, TOAST, indexes, and external sidecars.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DiskBreakdown {
    pub pg_heap_bytes: MetricInterval,
    pub pg_toast_bytes: MetricInterval,
    pub pg_index_bytes: MetricInterval,
    pub sidecar_bytes: MetricInterval,
    pub peak_migration_disk_bytes: MetricInterval,
}

impl DiskBreakdown {
    /// Total persistent disk footprint across PostgreSQL heap, TOAST, indexes,
    /// AND all external sidecars (Parquet / Pathsearch / Tantivy).
    ///
    /// Single authoritative total-disk owner so sidecar bytes are never omitted.
    #[must_use]
    pub const fn total_persistent_bytes(&self) -> MetricInterval {
        self.pg_heap_bytes
            .saturating_add(self.pg_toast_bytes)
            .saturating_add(self.pg_index_bytes)
            .saturating_add(self.sidecar_bytes)
    }
}

/// Per-query-class p95 and p99 latency intervals in microseconds (`us`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClassLatency {
    pub p95_us: MetricInterval,
    pub p99_us: MetricInterval,
}

/// Canonical query classes tracked by the offline cost model (aligned with `#795`).
pub(crate) const TRACKED_QUERY_CLASSES: &[&str] = &[
    "exact_id_lookup",
    "extension_only",
    "same_file_size_range",
    "path_refinement",
    "fallback_query",
];

/// Complete multi-objective resource and performance metrics for a single
/// verified-sound storage design candidate.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CandidateMetrics {
    pub disk: DiskBreakdown,
    /// Per-query-class p95 and p99 latencies in microseconds (`us`).
    pub latencies_us: BTreeMap<String, ClassLatency>,
    /// Working memory footprint in MiB.
    pub memory_mib: MetricInterval,
    /// Write-ahead log amplification in bytes per committed torrent mutation.
    pub wal_bytes_per_commit: MetricInterval,
    /// Sustained ingestion throughput in committed saves/sec (MAXIMIZE, > 0).
    pub ingest_throughput_ops_per_sec: MetricInterval,
    /// Sustained query throughput in queries/sec (MAXIMIZE, > 0).
    pub query_throughput_ops_per_sec: MetricInterval,
    /// Freshness lag from commit to visibility in milliseconds (MINIMIZE).
    pub freshness_lag_ms: MetricInterval,
}

impl CandidateMetrics {
    /// Returns the worst (maximum) p95 latency across all tracked query classes.
    #[must_use]
    pub(crate) fn worst_p95_us(&self) -> MetricInterval {
        let mut lo = 0u64;
        let mut hi = 0u64;
        for lat in self.latencies_us.values() {
            if lat.p95_us.lo > lo {
                lo = lat.p95_us.lo;
            }
            if lat.p95_us.hi > hi {
                hi = lat.p95_us.hi;
            }
        }
        MetricInterval { lo, hi }
    }

    /// Returns the worst (maximum) p99 latency across all tracked query classes.
    #[must_use]
    pub(crate) fn worst_p99_us(&self) -> MetricInterval {
        let mut lo = 0u64;
        let mut hi = 0u64;
        for lat in self.latencies_us.values() {
            if lat.p99_us.lo > lo {
                lo = lat.p99_us.lo;
            }
            if lat.p99_us.hi > hi {
                hi = lat.p99_us.hi;
            }
        }
        MetricInterval { lo, hi }
    }
}

/// Calibration parameters grounded either in `#795` (`bitmagnet-storage-bench`)
/// inventory + benchmark JSON artifacts or in deterministic synthetic profiles.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CalibrationProfile {
    pub name: String,
    pub source_kind: String,
    pub torrent_count: u64,
    pub total_files_estimated: u64,
    pub baseline_pg_heap_bytes: u64,
    pub baseline_pg_toast_bytes: u64,
    pub baseline_pg_index_bytes: u64,
    pub baseline_sidecar_bytes: u64,
    pub baseline_peak_rebuild_bytes: u64,
    pub baseline_latencies_us: BTreeMap<String, ClassLatency>,
    pub baseline_memory_mib: u64,
    pub baseline_wal_bytes_per_commit: u64,
    pub baseline_ingest_ops_per_sec: u64,
    pub baseline_query_ops_per_sec: u64,
    /// Relative measurement uncertainty in basis points (e.g. `400` = +/- 4%).
    pub uncertainty_bps: u64,
    /// Multiplier (in basis points, 10_000 = 1.0x) on summary/migration overhead
    /// for non-baseline designs (allows modeling environments where the current
    /// baseline is already optimal).
    pub non_baseline_overhead_bps: u64,
}

impl CalibrationProfile {
    /// Deterministic default pilot calibration profile modeled on a 5M-torrent
    /// BitMagnet corpus with high-frequency same-file size-range queries.
    #[must_use]
    pub fn default_pilot() -> Self {
        let mut lat = BTreeMap::new();
        lat.insert(
            "exact_id_lookup".to_owned(),
            ClassLatency {
                p95_us: MetricInterval::with_bps_spread(4_500, 400),
                p99_us: MetricInterval::with_bps_spread(8_000, 500),
            },
        );
        lat.insert(
            "extension_only".to_owned(),
            ClassLatency {
                p95_us: MetricInterval::with_bps_spread(28_000, 500),
                p99_us: MetricInterval::with_bps_spread(52_000, 600),
            },
        );
        lat.insert(
            "same_file_size_range".to_owned(),
            ClassLatency {
                p95_us: MetricInterval::with_bps_spread(180_000, 600),
                p99_us: MetricInterval::with_bps_spread(340_000, 700),
            },
        );
        lat.insert(
            "path_refinement".to_owned(),
            ClassLatency {
                p95_us: MetricInterval::with_bps_spread(65_000, 500),
                p99_us: MetricInterval::with_bps_spread(120_000, 600),
            },
        );
        lat.insert(
            "fallback_query".to_owned(),
            ClassLatency {
                p95_us: MetricInterval::with_bps_spread(240_000, 600),
                p99_us: MetricInterval::with_bps_spread(420_000, 700),
            },
        );

        Self {
            name: "default_pilot_5m".to_owned(),
            source_kind: "synthetic_deterministic".to_owned(),
            torrent_count: 5_000_000,
            total_files_estimated: 120_000_000,
            baseline_pg_heap_bytes: 18_000_000_000,
            baseline_pg_toast_bytes: 24_000_000_000,
            baseline_pg_index_bytes: 16_000_000_000,
            baseline_sidecar_bytes: 6_000_000_000,
            baseline_peak_rebuild_bytes: 82_000_000_000,
            baseline_latencies_us: lat,
            baseline_memory_mib: 4_096,
            baseline_wal_bytes_per_commit: 8_192,
            baseline_ingest_ops_per_sec: 420,
            baseline_query_ops_per_sec: 160,
            uncertainty_bps: 400,
            non_baseline_overhead_bps: 10_000,
        }
    }

    /// Tight-disk pilot profile emphasizing storage-footprint compression.
    #[must_use]
    pub fn tight_disk_pilot() -> Self {
        let mut p = Self::default_pilot();
        p.name = "tight_disk_pilot_5m".to_owned();
        p.baseline_pg_index_bytes = 22_000_000_000;
        p.baseline_sidecar_bytes = 8_000_000_000;
        p.baseline_peak_rebuild_bytes = 96_000_000_000;
        p
    }

    /// Calibration profile where the current layout baseline is already tightly
    /// tuned, synchronous, and low-overhead so it genuinely wins under balanced
    /// minimax and disk-budget policies.
    #[must_use]
    pub fn baseline_favorable_pilot() -> Self {
        let mut lat = BTreeMap::new();
        lat.insert(
            "exact_id_lookup".to_owned(),
            ClassLatency {
                p95_us: MetricInterval::with_bps_spread(2_000, 200),
                p99_us: MetricInterval::with_bps_spread(3_500, 200),
            },
        );
        lat.insert(
            "extension_only".to_owned(),
            ClassLatency {
                p95_us: MetricInterval::with_bps_spread(10_000, 200),
                p99_us: MetricInterval::with_bps_spread(18_000, 200),
            },
        );
        lat.insert(
            "same_file_size_range".to_owned(),
            ClassLatency {
                p95_us: MetricInterval::with_bps_spread(15_000, 200),
                p99_us: MetricInterval::with_bps_spread(25_000, 200),
            },
        );
        lat.insert(
            "path_refinement".to_owned(),
            ClassLatency {
                p95_us: MetricInterval::with_bps_spread(12_000, 200),
                p99_us: MetricInterval::with_bps_spread(22_000, 200),
            },
        );
        lat.insert(
            "fallback_query".to_owned(),
            ClassLatency {
                p95_us: MetricInterval::with_bps_spread(20_000, 200),
                p99_us: MetricInterval::with_bps_spread(35_000, 200),
            },
        );

        Self {
            name: "baseline_favorable_pilot".to_owned(),
            source_kind: "synthetic_deterministic".to_owned(),
            torrent_count: 500_000,
            total_files_estimated: 3_000_000,
            baseline_pg_heap_bytes: 1_200_000_000,
            baseline_pg_toast_bytes: 1_400_000_000,
            baseline_pg_index_bytes: 400_000_000,
            baseline_sidecar_bytes: 0,
            baseline_peak_rebuild_bytes: 3_800_000_000,
            baseline_latencies_us: lat,
            baseline_memory_mib: 1_024,
            baseline_wal_bytes_per_commit: 2_048,
            baseline_ingest_ops_per_sec: 1_200,
            baseline_query_ops_per_sec: 950,
            uncertainty_bps: 200,
            non_baseline_overhead_bps: 16_000,
        }
    }

    /// Calibrates directly from `#795` (`bitmagnet-storage-bench`) JSON outputs
    /// (`InventoryReport` and `BenchmarkReport`). Validates schema version and
    /// reconciliation integrity before extracting measured costs.
    pub fn from_bench_json(inventory_json: &str, benchmark_json: &str) -> Result<Self, String> {
        let inv: Value = serde_json::from_str(inventory_json)
            .map_err(|err| format!("invalid inventory JSON: {err}"))?;
        let bench: Value = serde_json::from_str(benchmark_json)
            .map_err(|err| format!("invalid benchmark JSON: {err}"))?;

        let inv_schema = inv
            .get("schema_version")
            .and_then(Value::as_str)
            .unwrap_or_default();
        if inv_schema != "bitmagnet.storage-bench/v1" {
            return Err(format!(
                "unsupported inventory schema_version {inv_schema:?}; expected \"bitmagnet.storage-bench/v1\""
            ));
        }
        let bench_schema = bench
            .get("schema_version")
            .and_then(Value::as_str)
            .unwrap_or_default();
        if bench_schema != "bitmagnet.storage-bench/v1" {
            return Err(format!(
                "unsupported benchmark schema_version {bench_schema:?}; expected \"bitmagnet.storage-bench/v1\""
            ));
        }

        let recon = inv
            .get("reconciliation")
            .ok_or_else(|| "inventory JSON missing 'reconciliation' object".to_owned())?;
        if recon.get("passed").and_then(Value::as_bool) != Some(true) {
            return Err(
                "refusing un-reconciled inventory report (reconciliation.passed != true)"
                    .to_owned(),
            );
        }

        let heap = recon
            .get("postgres_heap_bytes")
            .and_then(Value::as_u64)
            .ok_or_else(|| "missing reconciliation.postgres_heap_bytes".to_owned())?
            .max(1);
        let toast = recon
            .get("postgres_toast_bytes")
            .and_then(Value::as_u64)
            .ok_or_else(|| "missing reconciliation.postgres_toast_bytes".to_owned())?;
        let indexes = recon
            .get("postgres_indexes_bytes")
            .and_then(Value::as_u64)
            .ok_or_else(|| "missing reconciliation.postgres_indexes_bytes".to_owned())?;
        let sidecars = recon
            .get("sidecar_bytes")
            .and_then(Value::as_u64)
            .ok_or_else(|| "missing reconciliation.sidecar_bytes".to_owned())?;
        let grand_total = recon
            .get("grand_total_bytes")
            .and_then(Value::as_u64)
            .ok_or_else(|| "missing reconciliation.grand_total_bytes".to_owned())?;

        // Cross-check reconciliation identity: no double counting, no dropped sidecars.
        let recomputed_total = heap
            .saturating_add(toast)
            .saturating_add(indexes)
            .saturating_add(sidecars);
        if recomputed_total != grand_total {
            return Err(format!(
                "inventory reconciliation mismatch: heap+toast+indexes+sidecars ({recomputed_total}) != grand_total_bytes ({grand_total})"
            ));
        }

        let peak_rebuild = inv
            .pointer("/wal_and_temp/estimated_peak_rebuild_bytes")
            .and_then(Value::as_u64)
            .unwrap_or(grand_total.saturating_add(indexes));
        let torrent_count = inv
            .pointer("/corpus/total_torrents")
            .and_then(Value::as_u64)
            .unwrap_or(1)
            .max(1);
        let total_files = inv
            .pointer("/corpus/total_files_estimated")
            .and_then(Value::as_u64)
            .unwrap_or(torrent_count)
            .max(1);

        let phases = bench
            .get("phases")
            .and_then(Value::as_array)
            .ok_or_else(|| "benchmark JSON missing 'phases' array".to_owned())?;
        if phases.is_empty() {
            return Err("benchmark JSON contains zero phases".to_owned());
        }
        // Prefer the last phase (typically warm or warm-with-writes), falling back to first.
        let phase = phases.last().expect("non-empty phases");
        let classes = phase
            .get("classes")
            .and_then(Value::as_object)
            .ok_or_else(|| "benchmark phase missing 'classes' object".to_owned())?;

        let mut baseline_latencies_us = BTreeMap::new();
        let mut total_wal_bytes = 0u64;
        let mut wal_classes = 0u64;
        let mut sum_p50_ms = 0.0f64;
        let mut measured_classes = 0usize;

        for &class_name in TRACKED_QUERY_CLASSES {
            if let Some(m) = classes.get(class_name) {
                let p95_ms = m
                    .get("p95_ms")
                    .and_then(Value::as_f64)
                    .unwrap_or(10.0)
                    .max(0.01);
                let p99_ms = m
                    .get("p99_ms")
                    .and_then(Value::as_f64)
                    .unwrap_or(p95_ms)
                    .max(p95_ms);
                let p50_ms = m
                    .get("p50_ms")
                    .and_then(Value::as_f64)
                    .unwrap_or(p95_ms)
                    .max(0.01);
                let spread_ms = m
                    .get("repeated_run_stddev_ms")
                    .and_then(Value::as_f64)
                    .unwrap_or(0.0)
                    .max(0.0);
                let p95_us = (p95_ms * 1_000.0).round() as u64;
                let p99_us = (p99_ms * 1_000.0).round() as u64;
                let delta_us = (spread_ms * 1_000.0).round() as u64;
                baseline_latencies_us.insert(
                    class_name.to_owned(),
                    ClassLatency {
                        p95_us: MetricInterval {
                            lo: p95_us.saturating_sub(delta_us).max(1),
                            hi: p95_us.saturating_add(delta_us).max(1),
                        },
                        p99_us: MetricInterval {
                            lo: p99_us.saturating_sub(delta_us).max(1),
                            hi: p99_us.saturating_add(delta_us).max(1),
                        },
                    },
                );
                if let Some(wb) = m.pointer("/explain/wal_bytes").and_then(Value::as_u64) {
                    total_wal_bytes = total_wal_bytes.saturating_add(wb);
                    wal_classes += 1;
                }
                sum_p50_ms += p50_ms;
                measured_classes += 1;
            } else {
                baseline_latencies_us.insert(
                    class_name.to_owned(),
                    ClassLatency {
                        p95_us: MetricInterval::with_bps_spread(25_000, 500),
                        p99_us: MetricInterval::with_bps_spread(50_000, 500),
                    },
                );
            }
        }

        let memory_mib = phase
            .pointer("/resources/max_rss_bytes")
            .and_then(Value::as_u64)
            .map_or(1_024, |b| (b / (1024 * 1024)).max(64));

        let ingest_ops_per_sec = phase
            .pointer("/ingestion/committed_saves_per_hour")
            .and_then(Value::as_f64)
            .map_or(200, |per_hr| ((per_hr / 3600.0).round() as u64).max(1));

        let avg_p50_ms = if measured_classes > 0 {
            sum_p50_ms / measured_classes as f64
        } else {
            10.0
        };
        let query_ops_per_sec = ((1_000.0 / avg_p50_ms).round() as u64).max(1);

        let wal_per_commit = total_wal_bytes
            .checked_div(wal_classes)
            .map_or(4_096, |avg| avg.max(512));

        Ok(Self {
            name: format!(
                "bench_calibrated_{}",
                bench
                    .get("target_database")
                    .and_then(Value::as_str)
                    .unwrap_or("snapshot")
            ),
            source_kind: "storage_bench_v1".to_owned(),
            torrent_count,
            total_files_estimated: total_files,
            baseline_pg_heap_bytes: heap,
            baseline_pg_toast_bytes: toast,
            baseline_pg_index_bytes: indexes,
            baseline_sidecar_bytes: sidecars,
            baseline_peak_rebuild_bytes: peak_rebuild.max(grand_total),
            baseline_latencies_us,
            baseline_memory_mib: memory_mib,
            baseline_wal_bytes_per_commit: wal_per_commit,
            baseline_ingest_ops_per_sec: ingest_ops_per_sec,
            baseline_query_ops_per_sec: query_ops_per_sec,
            uncertainty_bps: 400,
            non_baseline_overhead_bps: 10_000,
        })
    }

    /// Evaluates deterministic cost and performance metrics with uncertainty
    /// intervals for a verified-sound candidate design.
    #[must_use]
    pub fn evaluate_design(&self, design: &StorageDesign) -> CandidateMetrics {
        let spread = self.uncertainty_bps;
        if design.is_baseline {
            let disk = DiskBreakdown {
                pg_heap_bytes: MetricInterval::with_bps_spread(self.baseline_pg_heap_bytes, spread),
                pg_toast_bytes: MetricInterval::with_bps_spread(
                    self.baseline_pg_toast_bytes,
                    spread,
                ),
                pg_index_bytes: MetricInterval::with_bps_spread(
                    self.baseline_pg_index_bytes,
                    spread,
                ),
                sidecar_bytes: MetricInterval::with_bps_spread(self.baseline_sidecar_bytes, spread),
                peak_migration_disk_bytes: MetricInterval::with_bps_spread(
                    self.baseline_peak_rebuild_bytes,
                    spread,
                ),
            };
            return CandidateMetrics {
                disk,
                latencies_us: self.baseline_latencies_us.clone(),
                memory_mib: MetricInterval::with_bps_spread(self.baseline_memory_mib, spread),
                wal_bytes_per_commit: MetricInterval::with_bps_spread(
                    self.baseline_wal_bytes_per_commit,
                    spread,
                ),
                ingest_throughput_ops_per_sec: MetricInterval::with_bps_spread(
                    self.baseline_ingest_ops_per_sec.max(1),
                    spread,
                ),
                query_throughput_ops_per_sec: MetricInterval::with_bps_spread(
                    self.baseline_query_ops_per_sec.max(1),
                    spread,
                ),
                freshness_lag_ms: MetricInterval::point(0),
            };
        }

        // Compute deterministic per-axis cost factors relative to the calibrated baseline.
        let scale =
            |base: u64, bps: u64| -> u64 { ((base as u128) * (bps as u128) / 10_000) as u64 };
        let ovh = self.non_baseline_overhead_bps;

        // Per-torrent summary payload size (bytes) by metadata + encoding.
        let summary_bytes_per_torrent: u64 = match (design.metadata, design.encoding) {
            (MetadataRepresentation::NoExtraSummary, _) => 0,
            (MetadataRepresentation::JsonbExtensionSet, _) => 140,
            (
                MetadataRepresentation::SparsePerExtensionMax,
                EncodingChoice::BitpackedFixedWidth,
            ) => 36,
            (MetadataRepresentation::SparsePerExtensionMax, _) => 28,
            (MetadataRepresentation::ThresholdBins { bin_count }, _) => {
                12 + u64::from(bin_count) * 4
            }
            (
                MetadataRepresentation::PartitionOccupancyBitmap { bits, .. },
                EncodingChoice::BitpackedFixedWidth,
            ) => 8 + u64::from(bits) * 2,
            (MetadataRepresentation::PartitionOccupancyBitmap { bits, .. }, _) => {
                6 + u64::from(bits) * 2
            }
            (MetadataRepresentation::HybridAdaptive { hot_ext_bits, .. }, _) => {
                14 + u64::from(hot_ext_bits) * 2
            }
            (MetadataRepresentation::CurrentLayoutBaseline, _) => 120,
        };
        let summary_total_bytes = scale(
            self.torrent_count.saturating_mul(summary_bytes_per_torrent),
            ovh,
        );

        // Heap / TOAST / Index / Sidecar placement splits — every byte accounted!
        let (heap_center, toast_center, sidecar_extra) = match design.data_placement {
            DataPlacement::InlineHeap => (
                scale(self.baseline_pg_heap_bytes, 9_200).saturating_add(summary_total_bytes),
                scale(self.baseline_pg_toast_bytes, 8_200),
                0u64,
            ),
            DataPlacement::ToastCompressedBlob => (
                scale(self.baseline_pg_heap_bytes, 8_600),
                scale(self.baseline_pg_toast_bytes, 7_600).saturating_add(summary_total_bytes),
                0u64,
            ),
            DataPlacement::SidecarParquet => (
                scale(self.baseline_pg_heap_bytes, 8_400),
                scale(self.baseline_pg_toast_bytes, 7_200),
                summary_total_bytes
                    .saturating_mul(14)
                    .saturating_div(10)
                    .saturating_add(scale(self.baseline_pg_toast_bytes, 1_500)),
            ),
            DataPlacement::SidecarPathsearch => (
                scale(self.baseline_pg_heap_bytes, 8_400),
                scale(self.baseline_pg_toast_bytes, 7_200),
                summary_total_bytes
                    .saturating_mul(18)
                    .saturating_div(10)
                    .saturating_add(scale(self.baseline_pg_toast_bytes, 2_000)),
            ),
        };

        let index_bps: u64 = match design.index {
            IndexChoice::None => 2_500, // PK + non-file indexes remain
            IndexChoice::PartialBTree => 4_200,
            IndexChoice::ExpressionBitmap => 3_600,
            IndexChoice::BTree => 5_500,
            IndexChoice::Gin => 8_800,
            IndexChoice::DecoupledExtAndSizeIndexes => 4_800,
        };
        let index_center = scale(scale(self.baseline_pg_index_bytes, index_bps), ovh);
        let sidecar_center =
            scale(self.baseline_sidecar_bytes, 5_000).saturating_add(sidecar_extra);

        let persistent_center = heap_center
            .saturating_add(toast_center)
            .saturating_add(index_center)
            .saturating_add(sidecar_center);

        // Peak migration disk includes temporary index build / sidecar shadow copy.
        let rebuild_overhead_bps: u64 = match design.data_placement {
            DataPlacement::SidecarParquet | DataPlacement::SidecarPathsearch => 2_800,
            DataPlacement::InlineHeap => 2_200,
            DataPlacement::ToastCompressedBlob => 2_000,
        };
        let peak_center =
            persistent_center.saturating_add(scale(persistent_center, rebuild_overhead_bps));

        // Fallback rate factor (lower = fewer full blob decodes on same-file size-range queries).
        // Grounded directly in `#797` findings: 3-bit noncontiguous beats 3-bit contiguous!
        let same_file_lat_bps: u64 = match design.metadata {
            MetadataRepresentation::NoExtraSummary => 14_500,
            MetadataRepresentation::JsonbExtensionSet => 10_500,
            MetadataRepresentation::SparsePerExtensionMax => 6_200,
            MetadataRepresentation::ThresholdBins { .. } => 5_200,
            MetadataRepresentation::PartitionOccupancyBitmap {
                bits: 3,
                noncontiguous: true,
            } => 3_800,
            MetadataRepresentation::PartitionOccupancyBitmap {
                bits: 3,
                noncontiguous: false,
            } => 4_600,
            MetadataRepresentation::PartitionOccupancyBitmap { bits: 8, .. } => 2_400,
            MetadataRepresentation::PartitionOccupancyBitmap { .. } => 3_600,
            MetadataRepresentation::HybridAdaptive { .. } => 3_500,
            MetadataRepresentation::CurrentLayoutBaseline => 10_000,
        };
        let idx_lat_bps: u64 = match design.index {
            IndexChoice::None => 15_000,
            IndexChoice::PartialBTree => 8_800,
            IndexChoice::ExpressionBitmap => 7_800,
            IndexChoice::BTree => 9_200,
            IndexChoice::Gin => 9_500,
            IndexChoice::DecoupledExtAndSizeIndexes => 7_200,
        };
        let refresh_lat_bps: u64 = match design.refresh_policy {
            RefreshPolicy::SynchronousTransaction => 10_000,
            RefreshPolicy::DeferredAsyncFollower => 10_400, // occasional stale fallback
            RefreshPolicy::OnDemandLazy => 11_200,          // occasional absent fallback
        };

        let mut latencies_us = BTreeMap::new();
        for (class_name, base_lat) in &self.baseline_latencies_us {
            let class_bps: u64 = match class_name.as_str() {
                "same_file_size_range" => {
                    scale(scale(same_file_lat_bps, idx_lat_bps), refresh_lat_bps)
                }
                "extension_only" => scale(idx_lat_bps, 9_500),
                "fallback_query" => match design.encoding {
                    EncodingChoice::RawUncompressed => 8_500,
                    EncodingChoice::ZstdCompactBlob => 9_600,
                    _ => 9_200,
                },
                "path_refinement" => match design.data_placement {
                    DataPlacement::SidecarPathsearch => 4_500,
                    DataPlacement::SidecarParquet => 6_500,
                    _ => 9_800,
                },
                _ => 9_800,
            };
            let adjusted_bps = scale(class_bps, ovh).max(1_000);
            let p95_mid = scale(base_lat.p95_us.hi, adjusted_bps).max(100);
            let p99_mid = scale(base_lat.p99_us.hi, adjusted_bps).max(p95_mid);
            latencies_us.insert(
                class_name.clone(),
                ClassLatency {
                    p95_us: MetricInterval::with_bps_spread(p95_mid, spread),
                    p99_us: MetricInterval::with_bps_spread(p99_mid, spread),
                },
            );
        }

        // WAL bytes per commit (sync writes more PG WAL; async/lazy/no-summary write less).
        let wal_bps: u64 = match (design.refresh_policy, design.index) {
            (RefreshPolicy::SynchronousTransaction, IndexChoice::None) => 5_500,
            (RefreshPolicy::SynchronousTransaction, IndexChoice::ExpressionBitmap) => 7_200,
            (RefreshPolicy::SynchronousTransaction, IndexChoice::PartialBTree) => 7_600,
            (RefreshPolicy::SynchronousTransaction, IndexChoice::BTree) => 8_400,
            (RefreshPolicy::SynchronousTransaction, _) => 9_800,
            (RefreshPolicy::DeferredAsyncFollower, _) => 6_200,
            (RefreshPolicy::OnDemandLazy, _) => 5_800,
        };
        let wal_center = scale(scale(self.baseline_wal_bytes_per_commit, wal_bps), ovh).max(256);

        // Memory footprint in MiB (sidecars + expression bitmaps use extra cache).
        let mem_bps: u64 = match design.data_placement {
            DataPlacement::SidecarParquet => 11_500,
            DataPlacement::SidecarPathsearch => 12_200,
            DataPlacement::InlineHeap => 9_200,
            DataPlacement::ToastCompressedBlob => 8_800,
        };
        let mem_center = scale(scale(self.baseline_memory_mib, mem_bps), ovh).max(64);

        // Ingest throughput (ops/sec, MAXIMIZE): lower WAL & async refresh increase ingest rate.
        let ingest_bps: u64 = match (design.refresh_policy, design.index) {
            (RefreshPolicy::SynchronousTransaction, IndexChoice::None) => 13_500,
            (RefreshPolicy::SynchronousTransaction, IndexChoice::ExpressionBitmap) => 11_800,
            (RefreshPolicy::SynchronousTransaction, IndexChoice::PartialBTree) => 11_400,
            (RefreshPolicy::SynchronousTransaction, _) => 10_200,
            (RefreshPolicy::DeferredAsyncFollower, _) => 13_000,
            (RefreshPolicy::OnDemandLazy, _) => 13_800,
        };
        let ingest_center = (self.baseline_ingest_ops_per_sec as u128 * ingest_bps as u128
            / ovh.max(1) as u128)
            .max(1) as u64;

        // Query throughput (ops/sec, MAXIMIZE): inversely related to same-file query latency.
        let query_center = (self.baseline_query_ops_per_sec as u128 * 10_000u128 * 10_000u128
            / (scale(same_file_lat_bps, idx_lat_bps).max(1_500) as u128 * ovh.max(1) as u128))
            .max(1) as u64;

        // Freshness lag (ms, MINIMIZE): 0 for synchronous txn, positive for async/lazy.
        let freshness_lag_ms = match design.refresh_policy {
            RefreshPolicy::SynchronousTransaction => MetricInterval::point(0),
            RefreshPolicy::DeferredAsyncFollower => {
                MetricInterval::new(150, 1_500).expect("lo<=hi")
            }
            RefreshPolicy::OnDemandLazy => MetricInterval::new(500, 5_000).expect("lo<=hi"),
        };

        CandidateMetrics {
            disk: DiskBreakdown {
                pg_heap_bytes: MetricInterval::with_bps_spread(heap_center, spread),
                pg_toast_bytes: MetricInterval::with_bps_spread(toast_center, spread),
                pg_index_bytes: MetricInterval::with_bps_spread(index_center, spread),
                sidecar_bytes: MetricInterval::with_bps_spread(sidecar_center, spread),
                peak_migration_disk_bytes: MetricInterval::with_bps_spread(peak_center, spread),
            },
            latencies_us,
            memory_mib: MetricInterval::with_bps_spread(mem_center, spread),
            wal_bytes_per_commit: MetricInterval::with_bps_spread(wal_center, spread),
            ingest_throughput_ops_per_sec: MetricInterval {
                lo: MetricInterval::with_bps_spread(ingest_center, spread)
                    .lo
                    .max(1),
                hi: MetricInterval::with_bps_spread(ingest_center, spread)
                    .hi
                    .max(1),
            },
            query_throughput_ops_per_sec: MetricInterval {
                lo: MetricInterval::with_bps_spread(query_center, spread)
                    .lo
                    .max(1),
                hi: MetricInterval::with_bps_spread(query_center, spread)
                    .hi
                    .max(1),
            },
            freshness_lag_ms,
        }
    }
}

/// Deterministic FIPS 180-4 SHA-256 hex digest (zero external dependencies)
/// used for reproducible manifest input and workload fingerprints.
#[must_use]
pub(crate) fn sha256_hex(data: &[u8]) -> String {
    const K: [u32; 64] = [
        0x428a_2f98,
        0x7137_4491,
        0xb5c0_fbcf,
        0xe9b5_dba5,
        0x3956_c25b,
        0x59f1_11f1,
        0x923f_82a4,
        0xab1c_5ed5,
        0xd807_aa98,
        0x1283_5b01,
        0x2431_85be,
        0x550c_7dc3,
        0x72be_5d74,
        0x80de_b1fe,
        0x9bdc_06a7,
        0xc19b_f174,
        0xe49b_69c1,
        0xefbe_4786,
        0x0fc1_9dc6,
        0x240c_a1cc,
        0x2de9_2c6f,
        0x4a74_84aa,
        0x5cb0_a9dc,
        0x76f9_88da,
        0x983e_5152,
        0xa831_c66d,
        0xb003_27c8,
        0xbf59_7fc7,
        0xc6e0_0bf3,
        0xd5a7_9147,
        0x06ca_6351,
        0x1429_2967,
        0x27b7_0a85,
        0x2e1b_2138,
        0x4d2c_6dfc,
        0x5338_0d13,
        0x650a_7354,
        0x766a_0abb,
        0x81c2_c92e,
        0x9272_2c85,
        0xa2bf_e8a1,
        0xa81a_664b,
        0xc24b_8b70,
        0xc76c_51a3,
        0xd192_e819,
        0xd699_0624,
        0xf40e_3585,
        0x106a_a070,
        0x19a4_c116,
        0x1e37_6c08,
        0x2748_774c,
        0x34b0_bcb5,
        0x391c_0cb3,
        0x4ed8_aa4a,
        0x5b9c_ca4f,
        0x682e_6ff3,
        0x748f_82ee,
        0x78a5_636f,
        0x84c8_7814,
        0x8cc7_0208,
        0x90be_fffa,
        0xa450_6ceb,
        0xbef9_a3f7,
        0xc671_78f2,
    ];
    let mut h: [u32; 8] = [
        0x6a09_e667,
        0xbb67_ae85,
        0x3c6e_f372,
        0xa54f_f53a,
        0x510e_527f,
        0x9b05_688c,
        0x1f83_d9ab,
        0x5be0_cd19,
    ];

    let bit_len = (data.len() as u64).wrapping_mul(8);
    let mut padded = data.to_vec();
    padded.push(0x80);
    while (padded.len() % 64) != 56 {
        padded.push(0);
    }
    padded.extend_from_slice(&bit_len.to_be_bytes());

    for chunk in padded.as_chunks::<64>().0 {
        let mut w = [0u32; 64];
        for i in 0..16 {
            w[i] = u32::from_be_bytes([
                chunk[i * 4],
                chunk[i * 4 + 1],
                chunk[i * 4 + 2],
                chunk[i * 4 + 3],
            ]);
        }
        for i in 16..64 {
            let s0 = w[i - 15].rotate_right(7) ^ w[i - 15].rotate_right(18) ^ (w[i - 15] >> 3);
            let s1 = w[i - 2].rotate_right(17) ^ w[i - 2].rotate_right(19) ^ (w[i - 2] >> 10);
            w[i] = w[i - 16]
                .wrapping_add(s0)
                .wrapping_add(w[i - 7])
                .wrapping_add(s1);
        }
        let [mut a, mut b, mut c, mut d, mut e, mut f, mut g, mut hh] = h;
        for i in 0..64 {
            let s1 = e.rotate_right(6) ^ e.rotate_right(11) ^ e.rotate_right(25);
            let ch = (e & f) ^ ((!e) & g);
            let temp1 = hh
                .wrapping_add(s1)
                .wrapping_add(ch)
                .wrapping_add(K[i])
                .wrapping_add(w[i]);
            let s0 = a.rotate_right(2) ^ a.rotate_right(13) ^ a.rotate_right(22);
            let maj = (a & b) ^ (a & c) ^ (b & c);
            let temp2 = s0.wrapping_add(maj);

            hh = g;
            g = f;
            f = e;
            e = d.wrapping_add(temp1);
            d = c;
            c = b;
            b = a;
            a = temp1.wrapping_add(temp2);
        }
        h[0] = h[0].wrapping_add(a);
        h[1] = h[1].wrapping_add(b);
        h[2] = h[2].wrapping_add(c);
        h[3] = h[3].wrapping_add(d);
        h[4] = h[4].wrapping_add(e);
        h[5] = h[5].wrapping_add(f);
        h[6] = h[6].wrapping_add(g);
        h[7] = h[7].wrapping_add(hh);
    }

    let mut out = String::with_capacity(64);
    for word in h {
        use fmt::Write as _;
        let _ = write!(&mut out, "{word:08x}");
    }
    out
}
