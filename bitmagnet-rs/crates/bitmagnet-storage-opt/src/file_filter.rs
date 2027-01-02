//! Independent canonical same-file `(extension, [min_size, max_size])`
//! existence semantics and tri-state partition occupancy summary decisions (#794).
//!
//! Mirrors the executable Lean 4 specification in
//! `bitmagnet-lean/Bitmagnet/StorageOpt/FileFilter.lean`.

use serde::{Deserialize, Serialize};

/// Maximum permitted byte length of a single file path in the canonical
/// file-filter contract.
pub const MAX_PATH_BYTES: usize = 4096;

/// Inclusive size interval `[min, max]` evaluated on a single file.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct SizeInterval {
    pub min: u64,
    pub max: u64,
}

impl SizeInterval {
    /// Constructs an inclusive interval `[min, max]`, returning `None` when
    /// `min > max`.
    #[must_use]
    pub const fn new(min: u64, max: u64) -> Option<Self> {
        if min <= max {
            Some(Self { min, max })
        } else {
            None
        }
    }

    /// Constructs the singleton interval `[size, size]`.
    #[must_use]
    pub const fn singleton(size: u64) -> Self {
        Self {
            min: size,
            max: size,
        }
    }

    /// Constructs an inclusive lower-bound interval `[min, u64::MAX]`.
    #[must_use]
    pub const fn at_least(min: u64) -> Self {
        Self { min, max: u64::MAX }
    }

    /// Reports whether `size` lies within `[self.min, self.max]`.
    #[must_use]
    pub const fn contains(self, size: u64) -> bool {
        self.min <= size && size <= self.max
    }
}

/// Normalizes a single extension character matching BitMagnet's one-to-one
/// PostgreSQL/Go lowercasing rule (`İ -> i`, `K -> k`, `ſ -> s`, ASCII lowercase).
#[must_use]
fn normalize_ext_char(c: char) -> char {
    match c {
        'İ' => 'i',
        'K' => 'k',
        'ſ' => 's',
        other => other.to_ascii_lowercase(),
    }
}

/// Canonical lowercase extension normalization matching Lean's `normalizeExtension`.
#[must_use]
pub fn normalize_extension(ext: &str) -> String {
    ext.chars().map(normalize_ext_char).collect()
}

/// Extracts the lowercase extension (without dot) from a file path, mirroring
/// `bitmagnet_model::file_extension_from_path` (`[^/.]\.([a-z0-9]+)$` after
/// one-to-one lowercasing). Returns `""` when there is no valid extension.
#[must_use]
pub fn file_extension_from_path(path: &str) -> String {
    let normalized: Vec<char> = path.chars().map(normalize_ext_char).collect();
    let Some(dot_idx) = normalized.iter().rposition(|&c| c == '.') else {
        return String::new();
    };
    if dot_idx == 0 {
        return String::new();
    }
    let before = normalized[dot_idx - 1];
    if before == '/' || before == '.' {
        return String::new();
    }
    let ext = &normalized[dot_idx + 1..];
    if ext.is_empty()
        || !ext
            .iter()
            .all(|&c| c.is_ascii_lowercase() || c.is_ascii_digit())
    {
        return String::new();
    }
    ext.iter().collect()
}

/// A single torrent file entry. Duplicate paths, duplicate indices, empty
/// extensions, and Unicode paths are preserved verbatim.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct FileEntry {
    pub index: u32,
    pub path: String,
    pub extension: String,
    pub size: u64,
}

impl FileEntry {
    /// Returns the effective normalized extension: uses the stored extension
    /// when non-empty, otherwise derives it from `path`.
    #[must_use]
    pub fn effective_extension(&self) -> String {
        if self.extension.is_empty() {
            file_extension_from_path(&self.path)
        } else {
            normalize_extension(&self.extension)
        }
    }

    /// Reports whether the entry respects [`MAX_PATH_BYTES`].
    #[must_use]
    pub fn within_byte_limit(&self) -> bool {
        self.path.len() <= MAX_PATH_BYTES && self.extension.len() <= MAX_PATH_BYTES
    }
}

/// Non-complete evidence states where a definitive domain answer cannot be
/// produced from the file list or summary alone.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EvidenceStatus {
    AbsentByPolicy,
    Partial,
    Stale,
    Missing,
    Damaged,
}

/// Explicit state of a torrent's file list, cleanly separating domain absence
/// (`KnownComplete(vec![])`) from unavailable, stale, partial, or damaged
/// evidence.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum FileListState {
    KnownComplete { files: Vec<FileEntry> },
    AbsentByPolicy,
    Partial { files: Vec<FileEntry> },
    Stale { files: Vec<FileEntry> },
    Missing,
    Damaged,
}

impl FileListState {
    /// Returns `None` iff the file list is `KnownComplete`, otherwise returns
    /// the explicit unavailable evidence status.
    #[must_use]
    pub const fn unavailable_status(&self) -> Option<EvidenceStatus> {
        match self {
            Self::KnownComplete { .. } => None,
            Self::AbsentByPolicy => Some(EvidenceStatus::AbsentByPolicy),
            Self::Partial { .. } => Some(EvidenceStatus::Partial),
            Self::Stale { .. } => Some(EvidenceStatus::Stale),
            Self::Missing => Some(EvidenceStatus::Missing),
            Self::Damaged => Some(EvidenceStatus::Damaged),
        }
    }
}

/// Freshness of a compact summary relative to the authoritative file list.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SummaryFreshness {
    Current,
    Stale,
    Absent,
}

/// Same-file existence query: one extension and one inclusive size interval
/// evaluated on the same file.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct FileFilterQuery {
    pub extension: String,
    pub interval: SizeInterval,
}

/// Independent full-list oracle outcome.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum OracleOutcome {
    Definitive { matched: bool },
    Unavailable { status: EvidenceStatus },
}

/// Explicit reason a summary decision must fall back to the full list.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum FallbackReason {
    BoundaryStraddle,
    StaleSummary,
    MissingSummary,
    IncompleteEvidence { status: EvidenceStatus },
    OutOfDomain,
}

/// Tri-state summary decision.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum SummaryDecision {
    Yes,
    No,
    Unknown { reason: FallbackReason },
}

/// Same-file predicate: `file` matches both the normalized extension and the
/// inclusive size interval.
#[must_use]
pub fn file_matches(file: &FileEntry, query: &FileFilterQuery) -> bool {
    file.effective_extension() == normalize_extension(&query.extension)
        && query.interval.contains(file.size)
}

/// Independent full-list scan oracle.
#[must_use]
pub fn eval_full_list(state: &FileListState, query: &FileFilterQuery) -> OracleOutcome {
    match state {
        FileListState::KnownComplete { files } => OracleOutcome::Definitive {
            matched: files.iter().any(|file| file_matches(file, query)),
        },
        FileListState::AbsentByPolicy => OracleOutcome::Unavailable {
            status: EvidenceStatus::AbsentByPolicy,
        },
        FileListState::Partial { .. } => OracleOutcome::Unavailable {
            status: EvidenceStatus::Partial,
        },
        FileListState::Stale { .. } => OracleOutcome::Unavailable {
            status: EvidenceStatus::Stale,
        },
        FileListState::Missing => OracleOutcome::Unavailable {
            status: EvidenceStatus::Missing,
        },
        FileListState::Damaged => OracleOutcome::Unavailable {
            status: EvidenceStatus::Damaged,
        },
    }
}

/// Extracts sizes of all files matching `extension` (preserving duplicates).
#[must_use]
pub fn sizes_for_extension(files: &[FileEntry], extension: &str) -> Vec<u64> {
    let target = normalize_extension(extension);
    files
        .iter()
        .filter(|file| file.effective_extension() == target)
        .map(|file| file.size)
        .collect()
}

/// Finite partition of an admitted size domain into nonempty, pairwise-disjoint
/// groups (contiguous or noncontiguous).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Partition {
    groups: Vec<Vec<u64>>,
}

impl Partition {
    /// Validates and constructs a finite partition. Returns `None` if any group
    /// is empty or any size appears in two distinct groups.
    #[must_use]
    pub fn new(groups: Vec<Vec<u64>>) -> Option<Self> {
        for (i, group) in groups.iter().enumerate() {
            if group.is_empty() {
                return None;
            }
            for &sz in group {
                for other in &groups[i + 1..] {
                    if other.contains(&sz) {
                        return None;
                    }
                }
            }
        }
        Some(Self { groups })
    }

    /// Returns the partition's groups.
    #[must_use]
    pub fn groups(&self) -> &[Vec<u64>] {
        &self.groups
    }
}

/// One occupancy bit per partition group, plus whether every observed size lay
/// inside the partition's admitted domain.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OccupancySummary {
    pub occupied: Vec<bool>,
    pub all_in_domain: bool,
}

impl OccupancySummary {
    /// Computes the occupancy summary for a slice of sizes for one extension.
    #[must_use]
    pub fn from_sizes(partition: &Partition, sizes: &[u64]) -> Self {
        let occupied = partition
            .groups()
            .iter()
            .map(|group| sizes.iter().any(|sz| group.contains(sz)))
            .collect();
        let all_in_domain = sizes
            .iter()
            .all(|sz| partition.groups().iter().any(|group| group.contains(sz)));
        Self {
            occupied,
            all_in_domain,
        }
    }

    /// Computes the occupancy summary from a `FileListState` and queried
    /// extension. Non-complete states produce an empty occupancy vector (never
    /// consulted definitively because `eval_summary` guards on completeness).
    #[must_use]
    pub fn from_state(partition: &Partition, state: &FileListState, extension: &str) -> Self {
        match state {
            FileListState::KnownComplete { files } => {
                let sizes = sizes_for_extension(files, extension);
                Self::from_sizes(partition, &sizes)
            }
            _ => Self {
                occupied: vec![false; partition.groups().len()],
                all_in_domain: true,
            },
        }
    }
}

/// Core tri-state decision over aligned `(groups, occ)` pairs.
#[must_use]
pub fn decide_groups(
    groups: &[Vec<u64>],
    occ: &[bool],
    all_in_domain: bool,
    interval: SizeInterval,
) -> SummaryDecision {
    let any_occupied_contained = groups.iter().zip(occ.iter()).any(|(group, &is_occ)| {
        is_occ && !group.is_empty() && group.iter().all(|&sz| interval.contains(sz))
    });
    if any_occupied_contained {
        return SummaryDecision::Yes;
    }

    let all_occupied_disjoint = groups
        .iter()
        .zip(occ.iter())
        .all(|(group, &is_occ)| !is_occ || group.iter().all(|&sz| !interval.contains(sz)));
    if all_in_domain && all_occupied_disjoint {
        return SummaryDecision::No;
    }

    if !all_in_domain {
        SummaryDecision::Unknown {
            reason: FallbackReason::OutOfDomain,
        }
    } else {
        SummaryDecision::Unknown {
            reason: FallbackReason::BoundaryStraddle,
        }
    }
}

/// Full tri-state summary decision incorporating file-list evidence state and
/// summary freshness.
#[must_use]
pub fn eval_summary(
    status: Option<EvidenceStatus>,
    freshness: SummaryFreshness,
    partition: &Partition,
    summary: &OccupancySummary,
    interval: SizeInterval,
) -> SummaryDecision {
    if let Some(status) = status {
        return SummaryDecision::Unknown {
            reason: FallbackReason::IncompleteEvidence { status },
        };
    }
    match freshness {
        SummaryFreshness::Stale => SummaryDecision::Unknown {
            reason: FallbackReason::StaleSummary,
        },
        SummaryFreshness::Absent => SummaryDecision::Unknown {
            reason: FallbackReason::MissingSummary,
        },
        SummaryFreshness::Current => decide_groups(
            partition.groups(),
            &summary.occupied,
            summary.all_in_domain,
            interval,
        ),
    }
}

/// Evaluates the compact summary first and falls back to the authoritative full
/// list on `Unknown`.
#[must_use]
pub fn eval_with_fallback(
    state: &FileListState,
    freshness: SummaryFreshness,
    partition: &Partition,
    summary: &OccupancySummary,
    query: &FileFilterQuery,
) -> OracleOutcome {
    match eval_summary(
        state.unavailable_status(),
        freshness,
        partition,
        summary,
        query.interval,
    ) {
        SummaryDecision::Yes => OracleOutcome::Definitive { matched: true },
        SummaryDecision::No => OracleOutcome::Definitive { matched: false },
        SummaryDecision::Unknown { .. } => eval_full_list(state, query),
    }
}

/// Per-extension maximum size plus an absent state (`Option<u64>`), sufficient
/// and minimal for single lower-bound queries (`size >= t`).
#[must_use]
pub const fn max_summary(sizes: &[u64]) -> Option<u64> {
    if sizes.is_empty() {
        return None;
    }
    let mut best = sizes[0];
    let mut i = 1;
    while i < sizes.len() {
        if sizes[i] > best {
            best = sizes[i];
        }
        i += 1;
    }
    Some(best)
}

/// Answers a single lower-bound query `size >= threshold` solely from
/// [`max_summary`].
#[must_use]
pub const fn eval_lower_bound_from_max(max_size: Option<u64>, threshold: u64) -> bool {
    match max_size {
        None => false,
        Some(m) => threshold <= m,
    }
}

/// Compact bitmask tri-state decision used by the bounded 8-size minimax kernel
/// and directly verified by Kani proofs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum BitmaskDecision {
    Yes,
    No,
    Unknown,
}

/// Computes the `k`-bit occupancy mask for `subset_mask` under `groups[0..k]`.
#[must_use]
pub(crate) const fn bitmask_occupancy(groups: &[u8; 8], k: usize, subset_mask: u8) -> u8 {
    let mut occ = 0u8;
    let mut i = 0;
    while i < k {
        if (subset_mask & groups[i]) != 0 {
            occ |= 1u8 << i;
        }
        i += 1;
    }
    occ
}

/// Tri-state decision for a bounded bitmask partition `groups[0..k]`, occupancy
/// mask `occ_mask`, and query bitmask `query_mask`.
#[must_use]
pub(crate) const fn decide_bitmask(
    groups: &[u8; 8],
    k: usize,
    occ_mask: u8,
    query_mask: u8,
) -> BitmaskDecision {
    let mut i = 0;
    let mut any_contained = false;
    let mut all_disjoint = true;
    while i < k {
        if (occ_mask & (1u8 << i)) != 0 {
            let g = groups[i];
            if g != 0 && (g & !query_mask) == 0 {
                any_contained = true;
            }
            if (g & query_mask) != 0 {
                all_disjoint = false;
            }
        }
        i += 1;
    }
    if any_contained {
        BitmaskDecision::Yes
    } else if all_disjoint {
        BitmaskDecision::No
    } else {
        BitmaskDecision::Unknown
    }
}

/// Guarded bitmask summary decision enforcing completeness and freshness before
/// delegating to [`decide_bitmask`].
#[must_use]
pub const fn eval_guarded_bitmask(
    status: Option<EvidenceStatus>,
    freshness: SummaryFreshness,
    groups: &[u8; 8],
    k: usize,
    occ_mask: u8,
    query_mask: u8,
) -> SummaryDecision {
    if let Some(status) = status {
        return SummaryDecision::Unknown {
            reason: FallbackReason::IncompleteEvidence { status },
        };
    }
    match freshness {
        SummaryFreshness::Stale => SummaryDecision::Unknown {
            reason: FallbackReason::StaleSummary,
        },
        SummaryFreshness::Absent => SummaryDecision::Unknown {
            reason: FallbackReason::MissingSummary,
        },
        SummaryFreshness::Current => match decide_bitmask(groups, k, occ_mask, query_mask) {
            BitmaskDecision::Yes => SummaryDecision::Yes,
            BitmaskDecision::No => SummaryDecision::No,
            BitmaskDecision::Unknown => SummaryDecision::Unknown {
                reason: FallbackReason::BoundaryStraddle,
            },
        },
    }
}

/// Pure scalar two-file same-file matcher verified by Kani to reject cross-file
/// extension/size combinations.
#[must_use]
pub const fn eval_two_files_same_file(
    ext_a: u8,
    size_a: u64,
    ext_b: u8,
    size_b: u64,
    query_ext: u8,
    interval: SizeInterval,
) -> bool {
    let a_ok = ext_a == query_ext && interval.contains(size_a);
    let b_ok = ext_b == query_ext && interval.contains(size_b);
    a_ok || b_ok
}

#[cfg(kani)]
mod proofs {
    use super::{
        bitmask_occupancy, decide_bitmask, eval_guarded_bitmask, eval_lower_bound_from_max,
        eval_two_files_same_file, max_summary, BitmaskDecision, EvidenceStatus, FallbackReason,
        SizeInterval, SummaryDecision, SummaryFreshness,
    };

    fn any_evidence_status() -> EvidenceStatus {
        let tag: u8 = kani::any();
        kani::assume(tag < 5);
        match tag {
            0 => EvidenceStatus::AbsentByPolicy,
            1 => EvidenceStatus::Partial,
            2 => EvidenceStatus::Stale,
            3 => EvidenceStatus::Missing,
            _ => EvidenceStatus::Damaged,
        }
    }

    fn any_freshness() -> SummaryFreshness {
        let tag: u8 = kani::any();
        kani::assume(tag < 3);
        match tag {
            0 => SummaryFreshness::Current,
            1 => SummaryFreshness::Stale,
            _ => SummaryFreshness::Absent,
        }
    }

    /// Constructs an arbitrary valid partition of `{1..=8}` (8 bits) by
    /// assigning each element `0..8` to one of `k` groups (`1..=8`), keeping
    /// only nonempty groups.
    fn any_valid_partition_8() -> ([u8; 8], usize) {
        let mut raw = [0u8; 8];
        let mut elem = 0u8;
        while elem < 8 {
            let bucket = (kani::any::<u8>() & 7) as usize;
            raw[bucket] |= 1u8 << elem;
            elem += 1;
        }
        let mut groups = [0u8; 8];
        let mut k = 0usize;
        let mut b = 0usize;
        while b < 8 {
            if raw[b] != 0 {
                groups[k] = raw[b];
                k += 1;
            }
            b += 1;
        }
        (groups, k)
    }

    /// Generates an arbitrary nonempty inclusive interval `[lo, hi]` over
    /// `0..8` as a bitmask.
    fn any_interval_mask_8() -> u8 {
        let lo = kani::any::<u8>() & 7;
        let hi = kani::any::<u8>() & 7;
        kani::assume(lo <= hi);
        let mut mask = 0u8;
        let mut i = lo;
        while i <= hi {
            mask |= 1u8 << i;
            i += 1;
        }
        mask
    }

    #[kani::proof]
    #[kani::unwind(10)]
    fn bitmask_tri_state_is_sound_and_never_falls_back_unnecessarily() {
        let (groups, k) = any_valid_partition_8();
        let subset: u8 = kani::any();
        let query_mask = any_interval_mask_8();

        let occ = bitmask_occupancy(&groups, k, subset);
        let decision = decide_bitmask(&groups, k, occ, query_mask);
        let full_scan = (subset & query_mask) != 0;

        kani::cover!(decision == BitmaskDecision::Yes);
        kani::cover!(decision == BitmaskDecision::No);
        kani::cover!(decision == BitmaskDecision::Unknown);

        match decision {
            BitmaskDecision::Yes => {
                assert!(full_scan, "Yes must imply full scan is true");
            }
            BitmaskDecision::No => {
                assert!(!full_scan, "No must imply full scan is false");
            }
            BitmaskDecision::Unknown => {
                // Construct explicit witnesses `s_true` and `s_false` with the
                // exact same occupancy mask that disagree on `query_mask`.
                let mut s_true = 0u8;
                let mut s_false = 0u8;
                let mut i = 0usize;
                while i < k {
                    if (occ & (1u8 << i)) != 0 {
                        let g = groups[i];
                        let inside = g & query_mask;
                        let outside = g & !query_mask;
                        assert!(
                            outside != 0,
                            "every occupied group must have an element outside query on Unknown"
                        );
                        // Pick lowest bit outside `query_mask` for `s_false`.
                        let pick_out = outside & outside.wrapping_neg();
                        s_false |= pick_out;
                        if inside != 0 {
                            let pick_in = inside & inside.wrapping_neg();
                            s_true |= pick_in;
                        } else {
                            s_true |= pick_out;
                        }
                    }
                    i += 1;
                }
                assert_eq!(bitmask_occupancy(&groups, k, s_true), occ);
                assert_eq!(bitmask_occupancy(&groups, k, s_false), occ);
                assert!(
                    (s_true & query_mask) != 0,
                    "Unknown must admit a matching witness with the same summary"
                );
                assert!(
                    (s_false & query_mask) == 0,
                    "Unknown must admit a non-matching witness with the same summary"
                );
            }
        }
    }

    #[kani::proof]
    #[kani::unwind(10)]
    fn guarded_summary_never_decides_definitively_on_incomplete_or_non_current() {
        let is_complete: bool = kani::any();
        let status = if is_complete {
            None
        } else {
            Some(any_evidence_status())
        };
        let freshness = any_freshness();
        let (groups, k) = any_valid_partition_8();
        let subset: u8 = kani::any();
        let occ = bitmask_occupancy(&groups, k, subset);
        let query_mask = any_interval_mask_8();

        let decision = eval_guarded_bitmask(status, freshness, &groups, k, occ, query_mask);

        if let Some(st) = status {
            assert_eq!(
                decision,
                SummaryDecision::Unknown {
                    reason: FallbackReason::IncompleteEvidence { status: st },
                },
                "non-complete list must never decide definitively"
            );
            kani::cover!(true);
        } else if freshness == SummaryFreshness::Stale {
            assert_eq!(
                decision,
                SummaryDecision::Unknown {
                    reason: FallbackReason::StaleSummary,
                },
                "stale summary must never decide definitively"
            );
            kani::cover!(true);
        } else if freshness == SummaryFreshness::Absent {
            assert_eq!(
                decision,
                SummaryDecision::Unknown {
                    reason: FallbackReason::MissingSummary,
                },
                "absent summary must never decide definitively"
            );
            kani::cover!(true);
        } else {
            let full_scan = (subset & query_mask) != 0;
            match decision {
                SummaryDecision::Yes => assert!(full_scan),
                SummaryDecision::No => assert!(!full_scan),
                SummaryDecision::Unknown { reason } => {
                    assert_eq!(reason, FallbackReason::BoundaryStraddle);
                }
            }
            kani::cover!(decision == SummaryDecision::Yes);
            kani::cover!(decision == SummaryDecision::No);
        }
    }

    #[kani::proof]
    fn same_file_coupling_rejects_cross_file_extension_and_size_combination() {
        let ext_a: u8 = kani::any();
        let ext_b: u8 = kani::any();
        let size_a: u64 = kani::any();
        let size_b: u64 = kani::any();
        let query_ext: u8 = kani::any();
        let min: u64 = kani::any();
        let max: u64 = kani::any();
        kani::assume(min <= max);
        let iv = SizeInterval { min, max };

        let matched = eval_two_files_same_file(ext_a, size_a, ext_b, size_b, query_ext, iv);
        let a_exact = ext_a == query_ext && min <= size_a && size_a <= max;
        let b_exact = ext_b == query_ext && min <= size_b && size_b <= max;

        assert_eq!(
            matched,
            a_exact || b_exact,
            "same-file matcher must never combine extension from one file with size from another"
        );
        kani::cover!(!matched && ext_a == query_ext && iv.contains(size_b));
        kani::cover!(matched);
    }

    #[kani::proof]
    #[kani::unwind(6)]
    fn lower_bound_max_summary_matches_full_scan() {
        let len_u8: u8 = kani::any();
        kani::assume(len_u8 <= 4);
        let len = len_u8 as usize;
        let arr: [u64; 4] = kani::any();
        let slice = &arr[..len];
        let threshold: u64 = kani::any();

        let from_max = eval_lower_bound_from_max(max_summary(slice), threshold);
        let mut full_scan = false;
        let mut i = 0usize;
        while i < len {
            if threshold <= arr[i] {
                full_scan = true;
            }
            i += 1;
        }

        assert_eq!(
            from_max, full_scan,
            "max summary must answer every lower-bound query identically to full scan"
        );
        kani::cover!(len == 0 && !from_max);
        kani::cover!(len > 0 && from_max);
        kani::cover!(len > 0 && !from_max);
    }
}
