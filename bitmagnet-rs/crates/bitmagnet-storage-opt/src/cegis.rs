//! Counterexample-Guided Inductive Synthesis (CEGIS) loop, independent `#794`
//! correctness checker, deterministic counterexample shrinking, and sound
//! provenance-tracked pruning (`dashed/bitmagnet#796`).

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

use crate::design::{
    IndexChoice, LookupMethod, MetadataRepresentation, RefreshPolicy, StorageDesign,
};
use crate::file_filter::{
    eval_full_list, eval_lower_bound_from_max, eval_with_fallback, max_summary,
    normalize_extension, sizes_for_extension, FileEntry, FileFilterQuery, FileListState,
    OccupancySummary, OracleOutcome, Partition, SizeInterval, SummaryFreshness,
};

/// Explicit reason why the independent correctness checker could not establish
/// `ProvedSound` or produce a refuting counterexample.
///
/// `Unknown` is NEVER promoted to `ProvedSound`.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum UnknownReason {
    CheckerBudgetExhausted { steps_used: usize, max_steps: usize },
    SolverTimeout { timeout_ms: u64 },
    MissingProofBasis { detail: String },
}

/// Classification of the semantic contract violation witnessed by a
/// counterexample.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ViolationKind {
    CrossFileFalsePositive,
    BoundaryStraddleMismatch,
    StaleSummaryFalseAnswer,
    AbsentSummaryFalseAnswer,
    IncompleteEvidenceFalseAnswer,
    OutOfDomainMismatch,
    ExactAnswerMismatch,
}

/// A concrete, deterministically minimized input distinguishing a candidate
/// design from `#794`'s authoritative full-list oracle (`eval_full_list`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MinimizedCounterexample {
    pub id: usize,
    pub violation_kind: ViolationKind,
    pub state: FileListState,
    pub freshness: SummaryFreshness,
    pub query: FileFilterQuery,
    pub expected_oracle: OracleOutcome,
    pub candidate_actual: OracleOutcome,
    pub original_file_count: usize,
    pub minimized_file_count: usize,
}

/// Provenance explaining how a candidate was refuted, explicitly distinguishing
/// instance-specific counterexamples from mathematically justified family-wide
/// unsoundness proofs.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum PruningProvenance {
    /// Candidate was directly executed on a concrete counterexample witness and
    /// disagreed with the independent `#794` oracle.
    InstanceCounterexample {
        counterexample_id: usize,
        from_bank: bool,
    },
    /// Candidate belongs to a grammar family with an explicit family-wide
    /// unsoundness proof backed by a concrete witness in the counterexample bank.
    FamilyUnsoundnessProof {
        family_key: String,
        justification: String,
        witness_id: usize,
    },
}

/// Explicit tri-state verification verdict for a candidate design.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum VerificationStatus {
    ProvedSound {
        proof_basis: String,
    },
    Refuted {
        counterexample_id: usize,
        violation_kind: ViolationKind,
        provenance: PruningProvenance,
    },
    Unknown {
        reason: UnknownReason,
    },
}

impl VerificationStatus {
    /// Strict CEGIS soundness gate mirroring Lean's `admitStrict`: returns
    /// `true` ONLY for `ProvedSound`, NEVER for `Refuted` or `Unknown`.
    #[must_use]
    pub const fn is_admitted_sound(&self) -> bool {
        matches!(self, Self::ProvedSound { .. })
    }
}

/// Configuration for the independent correctness checker and CEGIS loop.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CegisConfig {
    /// Maximum oracle probe evaluations allowed per candidate before returning
    /// `VerificationStatus::Unknown(CheckerBudgetExhausted)`.
    pub max_checker_steps_per_candidate: usize,
    /// Optional design IDs forced to report `Unknown(SolverTimeout)` for
    /// negative-control testing.
    pub forced_timeout_ids: BTreeSet<String>,
    /// Whether to apply proven family-wide pruning rules (always sound).
    pub enable_sound_family_pruning: bool,
}

impl Default for CegisConfig {
    fn default() -> Self {
        Self {
            max_checker_steps_per_candidate: 256,
            forced_timeout_ids: BTreeSet::new(),
            enable_sound_family_pruning: true,
        }
    }
}

/// One candidate's CEGIS verification outcome.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CandidateVerificationRecord {
    pub design: StorageDesign,
    pub status: VerificationStatus,
    pub probes_executed: usize,
}

/// Summary of the entire CEGIS verification pass over the admissible grammar.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CegisReport {
    pub total_admissible: usize,
    pub proved_sound_count: usize,
    pub refuted_count: usize,
    pub unknown_count: usize,
    pub pruned_by_bank_count: usize,
    pub pruned_by_family_proof_count: usize,
    pub counterexample_bank: Vec<MinimizedCounterexample>,
    pub records: Vec<CandidateVerificationRecord>,
}

/// A concrete probe input `(state, freshness, query)`.
#[derive(Debug, Clone, PartialEq, Eq)]
struct ProbeInput {
    state: FileListState,
    freshness: SummaryFreshness,
    query: FileFilterQuery,
}

fn partition_for_metadata(metadata: MetadataRepresentation) -> Option<Partition> {
    match metadata {
        MetadataRepresentation::ThresholdBins { .. } => {
            Partition::new(vec![vec![1, 2, 3], vec![4, 5, 6], vec![7, 8]])
        }
        MetadataRepresentation::PartitionOccupancyBitmap {
            bits: 3,
            noncontiguous: true,
        }
        | MetadataRepresentation::HybridAdaptive { .. } => {
            Partition::new(vec![vec![1, 2, 7, 8], vec![3, 4], vec![5, 6]])
        }
        MetadataRepresentation::PartitionOccupancyBitmap {
            bits: 3,
            noncontiguous: false,
        } => Partition::new(vec![vec![1, 2], vec![3, 4, 5], vec![6, 7, 8]]),
        MetadataRepresentation::PartitionOccupancyBitmap { bits: 8, .. } => Partition::new(vec![
            vec![1],
            vec![2],
            vec![3],
            vec![4],
            vec![5],
            vec![6],
            vec![7],
            vec![8],
        ]),
        MetadataRepresentation::PartitionOccupancyBitmap { .. } => {
            Partition::new(vec![vec![1, 2], vec![3, 4], vec![5, 6], vec![7, 8]])
        }
        _ => None,
    }
}

fn eval_guarded_tristate_design(
    design: &StorageDesign,
    state: &FileListState,
    freshness: SummaryFreshness,
    query: &FileFilterQuery,
) -> OracleOutcome {
    if state.unavailable_status().is_some() || freshness != SummaryFreshness::Current {
        return eval_full_list(state, query);
    }

    match design.metadata {
        MetadataRepresentation::CurrentLayoutBaseline
        | MetadataRepresentation::JsonbExtensionSet => {
            // Extension membership summary: if extension is absent on a complete
            // current list, definitively false; otherwise fall back to full list.
            let FileListState::KnownComplete { files } = state else {
                return eval_full_list(state, query);
            };
            let sizes = sizes_for_extension(files, &query.extension);
            if sizes.is_empty() {
                OracleOutcome::Definitive { matched: false }
            } else {
                eval_full_list(state, query)
            }
        }
        MetadataRepresentation::SparsePerExtensionMax => {
            let FileListState::KnownComplete { files } = state else {
                return eval_full_list(state, query);
            };
            let sizes = sizes_for_extension(files, &query.extension);
            let max_sz = max_summary(&sizes);
            if !eval_lower_bound_from_max(max_sz, query.interval.min) {
                OracleOutcome::Definitive { matched: false }
            } else if query.interval.max == u64::MAX {
                OracleOutcome::Definitive { matched: true }
            } else {
                eval_full_list(state, query)
            }
        }
        MetadataRepresentation::HybridAdaptive { .. } => {
            let norm_ext = normalize_extension(&query.extension);
            let is_hot = matches!(norm_ext.as_str(), "mkv" | "mp4" | "avi");
            if is_hot {
                let partition =
                    partition_for_metadata(design.metadata).expect("valid hybrid partition");
                let summary = OccupancySummary::from_state(&partition, state, &query.extension);
                eval_with_fallback(state, freshness, &partition, &summary, query)
            } else {
                let FileListState::KnownComplete { files } = state else {
                    return eval_full_list(state, query);
                };
                let sizes = sizes_for_extension(files, &query.extension);
                if !eval_lower_bound_from_max(max_summary(&sizes), query.interval.min) {
                    OracleOutcome::Definitive { matched: false }
                } else {
                    eval_full_list(state, query)
                }
            }
        }
        MetadataRepresentation::ThresholdBins { .. }
        | MetadataRepresentation::PartitionOccupancyBitmap { .. } => {
            let partition = partition_for_metadata(design.metadata).expect("valid partition");
            let summary = OccupancySummary::from_state(&partition, state, &query.extension);
            eval_with_fallback(state, freshness, &partition, &summary, query)
        }
        MetadataRepresentation::NoExtraSummary => eval_full_list(state, query),
    }
}

/// Executes a candidate design's actual lookup semantics on `(state, freshness, query)`.
///
/// Sound designs (`ExactFallbackScan` and `TriStatePrefilterWithFallback`) are
/// backed by `#794`'s verified full-list and tri-state fallback semantics.
/// Unsound designs (`SummaryOnlyNoFallback`, `UnguardedSummaryPrefilter`,
/// `DirectIndexProbe`) execute their actual flawed lookup semantics so CEGIS
/// discovers concrete counterexamples rather than relying on hardcoded flags!
#[must_use]
pub fn evaluate_candidate_semantics(
    design: &StorageDesign,
    state: &FileListState,
    freshness: SummaryFreshness,
    query: &FileFilterQuery,
) -> OracleOutcome {
    match design.lookup_method {
        LookupMethod::ExactFallbackScan => eval_full_list(state, query),
        LookupMethod::TriStatePrefilterWithFallback => {
            eval_guarded_tristate_design(design, state, freshness, query)
        }
        LookupMethod::SummaryOnlyNoFallback => {
            // Answers solely from summary without falling back on Unknown,
            // incomplete evidence, or stale/absent summaries.
            let FileListState::KnownComplete { files } = state else {
                return OracleOutcome::Definitive { matched: false };
            };
            if freshness != SummaryFreshness::Current {
                return OracleOutcome::Definitive { matched: false };
            }
            let sizes = sizes_for_extension(files, &query.extension);
            if let Some(partition) = partition_for_metadata(design.metadata) {
                let summary = OccupancySummary::from_sizes(&partition, &sizes);
                // Optimistically answers true whenever ANY occupied group intersects interval!
                let optimistic_hit = partition
                    .groups()
                    .iter()
                    .zip(summary.occupied.iter())
                    .any(|(g, &occ)| occ && g.iter().any(|&s| query.interval.contains(s)));
                OracleOutcome::Definitive {
                    matched: optimistic_hit,
                }
            } else {
                // Extension-only or max-only summary without fallback:
                match design.metadata {
                    MetadataRepresentation::SparsePerExtensionMax => OracleOutcome::Definitive {
                        matched: eval_lower_bound_from_max(max_summary(&sizes), query.interval.min),
                    },
                    _ => OracleOutcome::Definitive {
                        matched: !sizes.is_empty(),
                    },
                }
            }
        }
        LookupMethod::UnguardedSummaryPrefilter => {
            // Omits completeness & freshness guards: treats non-complete or
            // stale/absent states as an empty current summary (`Definitive(false)`).
            let FileListState::KnownComplete { files } = state else {
                return OracleOutcome::Definitive { matched: false };
            };
            if freshness != SummaryFreshness::Current {
                return OracleOutcome::Definitive { matched: false };
            }
            let _ = files;
            eval_guarded_tristate_design(design, state, SummaryFreshness::Current, query)
        }
        LookupMethod::DirectIndexProbe => {
            let FileListState::KnownComplete { files } = state else {
                return OracleOutcome::Definitive { matched: false };
            };
            if design.index == IndexChoice::DecoupledExtAndSizeIndexes {
                // Classic cross-file coupling defect: separate extension index
                // AND separate torrent-wide file-size index!
                let ext_match = files
                    .iter()
                    .any(|f| f.effective_extension() == normalize_extension(&query.extension));
                let size_match = files.iter().any(|f| query.interval.contains(f.size));
                return OracleOutcome::Definitive {
                    matched: ext_match && size_match,
                };
            }
            // Direct probe without exact fallback on bounded ranges or non-complete lists.
            let sizes = sizes_for_extension(files, &query.extension);
            match design.metadata {
                MetadataRepresentation::JsonbExtensionSet => OracleOutcome::Definitive {
                    matched: !sizes.is_empty(),
                },
                MetadataRepresentation::SparsePerExtensionMax => OracleOutcome::Definitive {
                    matched: eval_lower_bound_from_max(max_summary(&sizes), query.interval.min),
                },
                _ => {
                    if let Some(partition) = partition_for_metadata(design.metadata) {
                        let summary = OccupancySummary::from_sizes(&partition, &sizes);
                        let any_overlap =
                            partition.groups().iter().zip(summary.occupied.iter()).any(
                                |(g, &occ)| occ && g.iter().any(|&s| query.interval.contains(s)),
                            );
                        OracleOutcome::Definitive {
                            matched: any_overlap,
                        }
                    } else {
                        eval_full_list(state, query)
                    }
                }
            }
        }
    }
}

fn classify_violation(
    state: &FileListState,
    freshness: SummaryFreshness,
    query: &FileFilterQuery,
    expected: OracleOutcome,
    actual: OracleOutcome,
) -> ViolationKind {
    if state.unavailable_status().is_some() {
        return ViolationKind::IncompleteEvidenceFalseAnswer;
    }
    match freshness {
        SummaryFreshness::Stale => return ViolationKind::StaleSummaryFalseAnswer,
        SummaryFreshness::Absent => return ViolationKind::AbsentSummaryFalseAnswer,
        SummaryFreshness::Current => {}
    }
    if let FileListState::KnownComplete { files } = state {
        if files.iter().any(|f| f.size == 0 || f.size > 8)
            && !files.iter().any(|f| {
                f.effective_extension() != normalize_extension(&query.extension)
                    && query.interval.contains(f.size)
            })
        {
            return ViolationKind::OutOfDomainMismatch;
        }
        let has_ext = files
            .iter()
            .any(|f| f.effective_extension() == normalize_extension(&query.extension));
        let has_other_size = files.iter().any(|f| {
            f.effective_extension() != normalize_extension(&query.extension)
                && query.interval.contains(f.size)
        });
        if has_ext
            && has_other_size
            && expected == (OracleOutcome::Definitive { matched: false })
            && actual == (OracleOutcome::Definitive { matched: true })
        {
            return ViolationKind::CrossFileFalsePositive;
        }
    }
    if expected != actual {
        ViolationKind::BoundaryStraddleMismatch
    } else {
        ViolationKind::ExactAnswerMismatch
    }
}

fn file_count_of(state: &FileListState) -> usize {
    match state {
        FileListState::KnownComplete { files }
        | FileListState::Partial { files }
        | FileListState::Stale { files } => files.len(),
        FileListState::AbsentByPolicy | FileListState::Missing | FileListState::Damaged => 0,
    }
}

/// Deterministically shrinks a failing probe input while preserving disagreement
/// between `evaluate_candidate_semantics(design, ...)` and `#794`'s `eval_full_list`.
fn shrink_counterexample(
    design: &StorageDesign,
    probe: &ProbeInput,
    counterexample_id: usize,
) -> MinimizedCounterexample {
    let original_file_count = file_count_of(&probe.state);
    let mut best = probe.clone();

    // 1. Simplify non-complete states with attached file lists to empty lists if still failing.
    match &best.state {
        FileListState::Partial { files } if !files.is_empty() => {
            let candidate_state = FileListState::Partial { files: Vec::new() };
            if evaluate_candidate_semantics(design, &candidate_state, best.freshness, &best.query)
                != eval_full_list(&candidate_state, &best.query)
            {
                best.state = candidate_state;
            }
        }
        FileListState::Stale { files } if !files.is_empty() => {
            let candidate_state = FileListState::Stale { files: Vec::new() };
            if evaluate_candidate_semantics(design, &candidate_state, best.freshness, &best.query)
                != eval_full_list(&candidate_state, &best.query)
            {
                best.state = candidate_state;
            }
        }
        _ => {}
    }

    // 2. Greedily remove files from `KnownComplete` while failure persists.
    if let FileListState::KnownComplete { files } = &best.state {
        let mut cur_files = files.clone();
        let mut i = 0;
        while i < cur_files.len() {
            let mut reduced = cur_files.clone();
            reduced.remove(i);
            let test_state = FileListState::KnownComplete {
                files: reduced.clone(),
            };
            if evaluate_candidate_semantics(design, &test_state, best.freshness, &best.query)
                != eval_full_list(&test_state, &best.query)
            {
                cur_files = reduced;
            } else {
                i += 1;
            }
        }
        // Normalize indices deterministically to 0..len.
        for idx in 0..cur_files.len() {
            let mut normalized = cur_files.clone();
            normalized[idx].index = idx as u32;
            let test_state = FileListState::KnownComplete {
                files: normalized.clone(),
            };
            if evaluate_candidate_semantics(design, &test_state, best.freshness, &best.query)
                != eval_full_list(&test_state, &best.query)
            {
                cur_files[idx].index = idx as u32;
            }
        }
        best.state = FileListState::KnownComplete { files: cur_files };
    }

    // 3. Shrink query interval width toward a singleton when possible.
    if best.query.interval.min < best.query.interval.max {
        let singleton = SizeInterval::singleton(best.query.interval.min);
        let test_q = FileFilterQuery {
            extension: best.query.extension.clone(),
            interval: singleton,
        };
        if evaluate_candidate_semantics(design, &best.state, best.freshness, &test_q)
            != eval_full_list(&best.state, &test_q)
        {
            best.query = test_q;
        }
    }

    let expected_oracle = eval_full_list(&best.state, &best.query);
    let candidate_actual =
        evaluate_candidate_semantics(design, &best.state, best.freshness, &best.query);
    debug_assert_ne!(
        expected_oracle, candidate_actual,
        "shrunk counterexample must still witness disagreement"
    );

    let violation_kind = classify_violation(
        &best.state,
        best.freshness,
        &best.query,
        expected_oracle,
        candidate_actual,
    );

    MinimizedCounterexample {
        id: counterexample_id,
        violation_kind,
        minimized_file_count: file_count_of(&best.state),
        original_file_count,
        state: best.state,
        freshness: best.freshness,
        query: best.query,
        expected_oracle,
        candidate_actual,
    }
}

/// Deterministic independent verification probe suite covering all `#794` and
/// `#797` semantic contracts.
fn build_independent_probe_suite(refresh_policy: RefreshPolicy) -> Vec<ProbeInput> {
    let mut probes = vec![
        // 1. Cross-file coupling trap (with extra distractor files so shrinking is exercised!).
        ProbeInput {
            state: FileListState::KnownComplete {
                files: vec![
                    FileEntry {
                        index: 0,
                        path: "notes/readme.txt".to_owned(),
                        extension: "txt".to_owned(),
                        size: 2,
                    },
                    FileEntry {
                        index: 1,
                        path: "sample/small.mkv".to_owned(),
                        extension: "mkv".to_owned(),
                        size: 1,
                    },
                    FileEntry {
                        index: 2,
                        path: "archive/big.zip".to_owned(),
                        extension: "zip".to_owned(),
                        size: 100,
                    },
                ],
            },
            freshness: SummaryFreshness::Current,
            query: FileFilterQuery {
                extension: "mkv".to_owned(),
                interval: SizeInterval::at_least(50),
            },
        },
        // 2. Bounded-interval trap defeating max-only and extension-only summaries.
        ProbeInput {
            state: FileListState::KnownComplete {
                files: vec![
                    FileEntry {
                        index: 0,
                        path: "a.mkv".to_owned(),
                        extension: "mkv".to_owned(),
                        size: 1,
                    },
                    FileEntry {
                        index: 1,
                        path: "b.mkv".to_owned(),
                        extension: "mkv".to_owned(),
                        size: 9,
                    },
                ],
            },
            freshness: SummaryFreshness::Current,
            query: FileFilterQuery {
                extension: "mkv".to_owned(),
                interval: SizeInterval::new(4, 6).expect("4 <= 6"),
            },
        },
        // 3. Boundary-straddle trap across 3-bit partitions (contiguous and noncontiguous).
        ProbeInput {
            state: FileListState::KnownComplete {
                files: vec![FileEntry {
                    index: 0,
                    path: "clip.mkv".to_owned(),
                    extension: "mkv".to_owned(),
                    size: 3,
                }],
            },
            freshness: SummaryFreshness::Current,
            query: FileFilterQuery {
                extension: "mkv".to_owned(),
                interval: SizeInterval::singleton(4),
            },
        },
        // 4. Out-of-domain size trap (`size = 99` outside `{1..=8}`).
        ProbeInput {
            state: FileListState::KnownComplete {
                files: vec![FileEntry {
                    index: 0,
                    path: "huge.mkv".to_owned(),
                    extension: "mkv".to_owned(),
                    size: 99,
                }],
            },
            freshness: SummaryFreshness::Current,
            query: FileFilterQuery {
                extension: "mkv".to_owned(),
                interval: SizeInterval::new(50, 120).expect("50 <= 120"),
            },
        },
        // 5. Empty KnownComplete list (domain absence).
        ProbeInput {
            state: FileListState::KnownComplete { files: Vec::new() },
            freshness: SummaryFreshness::Current,
            query: FileFilterQuery {
                extension: "mkv".to_owned(),
                interval: SizeInterval::new(1, 8).expect("1 <= 8"),
            },
        },
    ];

    // 6. All 5 non-complete file-list evidence states (must never decide definitively).
    let sample_file = FileEntry {
        index: 0,
        path: "movie.mkv".to_owned(),
        extension: "mkv".to_owned(),
        size: 4,
    };
    for non_complete in [
        FileListState::Missing,
        FileListState::AbsentByPolicy,
        FileListState::Partial {
            files: vec![sample_file.clone()],
        },
        FileListState::Stale {
            files: vec![sample_file.clone()],
        },
        FileListState::Damaged,
    ] {
        probes.push(ProbeInput {
            state: non_complete,
            freshness: SummaryFreshness::Current,
            query: FileFilterQuery {
                extension: "mkv".to_owned(),
                interval: SizeInterval::new(3, 5).expect("3 <= 5"),
            },
        });
    }

    // 7. Summary freshness traps (Stale for async followers, Absent for lazy/backfill).
    let freshness_states: &[SummaryFreshness] = match refresh_policy {
        RefreshPolicy::SynchronousTransaction => &[SummaryFreshness::Current],
        RefreshPolicy::DeferredAsyncFollower => {
            &[SummaryFreshness::Current, SummaryFreshness::Stale]
        }
        RefreshPolicy::OnDemandLazy => &[SummaryFreshness::Current, SummaryFreshness::Absent],
    };
    for &fresh in freshness_states {
        if fresh != SummaryFreshness::Current {
            probes.push(ProbeInput {
                state: FileListState::KnownComplete {
                    files: vec![sample_file.clone()],
                },
                freshness: fresh,
                query: FileFilterQuery {
                    extension: "mkv".to_owned(),
                    interval: SizeInterval::new(3, 5).expect("3 <= 5"),
                },
            });
        }
    }

    // 8. Unicode path, Turkish dotted I, empty extension, and duplicate path/index.
    probes.push(ProbeInput {
        state: FileListState::KnownComplete {
            files: vec![
                FileEntry {
                    index: 0,
                    path: "movies/日本語/README".to_owned(),
                    extension: String::new(),
                    size: 5,
                },
                FileEntry {
                    index: 0,
                    path: "video/clip.avİ".to_owned(),
                    extension: String::new(),
                    size: 6,
                },
            ],
        },
        freshness: SummaryFreshness::Current,
        query: FileFilterQuery {
            extension: "AVI".to_owned(),
            interval: SizeInterval::new(6, 6).expect("6 <= 6"),
        },
    });
    probes.push(ProbeInput {
        state: FileListState::KnownComplete {
            files: vec![FileEntry {
                index: 0,
                path: "dir/.gitignore".to_owned(),
                extension: String::new(),
                size: 5,
            }],
        },
        freshness: SummaryFreshness::Current,
        query: FileFilterQuery {
            extension: String::new(),
            interval: SizeInterval::new(5, 5).expect("5 <= 5"),
        },
    });

    probes
}

/// Identifies a mathematically proven unsound family key ONLY when the defect
/// is structurally invariant across the other grammar axes, together with the
/// exact universal violation kind that its family witness must exhibit.
fn proven_unsound_family(
    design: &StorageDesign,
) -> Option<(&'static str, &'static str, ViolationKind)> {
    if design.lookup_method == LookupMethod::DirectIndexProbe
        && design.index == IndexChoice::DecoupledExtAndSizeIndexes
    {
        return Some((
            "direct_probe_decoupled_ext_and_size",
            "DirectIndexProbe over DecoupledExtAndSizeIndexes evaluates extension and size on independent indexes, violating same-file coupling regardless of encoding, placement, or refresh policy (witnessed by #794 cross-file counterexample).",
            ViolationKind::CrossFileFalsePositive,
        ));
    }
    if design.lookup_method == LookupMethod::UnguardedSummaryPrefilter {
        return Some((
            "unguarded_summary_prefilter",
            "UnguardedSummaryPrefilter omits completeness/freshness guards, returning Definitive(false) on non-complete FileListState::Missing regardless of metadata, encoding, index, placement, or refresh policy (violating #794 nonComplete_or_nonCurrent_never_definitive).",
            ViolationKind::IncompleteEvidenceFalseAnswer,
        ));
    }
    if design.lookup_method == LookupMethod::SummaryOnlyNoFallback {
        return Some((
            "summary_only_no_fallback",
            "SummaryOnlyNoFallback never falls back to the authoritative list on non-complete evidence, returning Definitive(false) on FileListState::Missing regardless of metadata, encoding, index, placement, or refresh policy.",
            ViolationKind::IncompleteEvidenceFalseAnswer,
        ));
    }
    None
}

/// Structural soundness proof basis connecting a verified candidate back to
/// `#794`'s Lean-proved theorems (`triState_fallback_exact`,
/// `nonComplete_or_nonCurrent_never_definitive`, `lowerBound_max_sufficient`).
fn structural_proof_basis(design: &StorageDesign) -> Option<String> {
    match design.lookup_method {
        LookupMethod::ExactFallbackScan => Some(
            "Exact authoritative full-list evaluation (`eval_full_list`); trivially equivalent to #794 canonical oracle across all 6 file-list states.".to_owned(),
        ),
        LookupMethod::TriStatePrefilterWithFallback => Some(format!(
            "Guarded tri-state summary prefilter (`eval_with_fallback`) backed by Lean theorem `Bitmagnet.StorageOpt.FileFilter.triState_fallback_exact` and `nonComplete_or_nonCurrent_never_definitive` for {:?} with {:?} refresh.",
            design.metadata, design.refresh_policy
        )),
        _ => None,
    }
}

/// Runs the Counterexample-Guided Inductive Synthesis (CEGIS) verification loop
/// over all admissible candidate designs.
///
/// Guarantees:
/// - Unsound candidates are refuted with deterministically minimized
///   counterexamples BEFORE any cost evaluation or Pareto frontier inclusion.
/// - Sound family pruning is ONLY applied with an explicit family-wide
///   justification backed by a concrete witness in the counterexample bank.
/// - `Unknown` (budget exhaustion / solver timeout / missing proof basis) is
///   NEVER promoted to `ProvedSound`.
#[must_use]
pub fn run_cegis(designs: &[StorageDesign], config: &CegisConfig) -> CegisReport {
    let mut bank: Vec<MinimizedCounterexample> = Vec::new();
    // Map family_key -> witness counterexample id once first witnessed!
    let mut family_witnesses: BTreeMap<String, (usize, String, ViolationKind)> = BTreeMap::new();

    let mut records = Vec::with_capacity(designs.len());
    let mut proved_sound_count = 0usize;
    let mut refuted_count = 0usize;
    let mut unknown_count = 0usize;
    let mut pruned_by_bank_count = 0usize;
    let mut pruned_by_family_proof_count = 0usize;

    for design in designs {
        // Explicit timeout / inconclusive handling (e.g. negative-control testing).
        if config.forced_timeout_ids.contains(&design.id) {
            unknown_count += 1;
            records.push(CandidateVerificationRecord {
                design: design.clone(),
                status: VerificationStatus::Unknown {
                    reason: UnknownReason::SolverTimeout { timeout_ms: 5_000 },
                },
                probes_executed: 0,
            });
            continue;
        }

        // 1. Check proven family-wide unsoundness proofs first (ONLY after a
        //    concrete witness matching the family's universal violation kind
        //    has already been discovered!).
        if config.enable_sound_family_pruning {
            if let Some((fam_key, _, _)) = proven_unsound_family(design) {
                if let Some((witness_id, justification, violation_kind)) =
                    family_witnesses.get(fam_key)
                {
                    refuted_count += 1;
                    pruned_by_family_proof_count += 1;
                    records.push(CandidateVerificationRecord {
                        design: design.clone(),
                        status: VerificationStatus::Refuted {
                            counterexample_id: *witness_id,
                            violation_kind: *violation_kind,
                            provenance: PruningProvenance::FamilyUnsoundnessProof {
                                family_key: fam_key.to_owned(),
                                justification: justification.clone(),
                                witness_id: *witness_id,
                            },
                        },
                        probes_executed: 0,
                    });
                    continue;
                }
            }
        }

        // 2. Check concrete stored counterexamples from the bank (sound
        //    instance-level pruning: a candidate is pruned ONLY if executing it
        //    on the witness actually disagrees with `eval_full_list`!).
        let mut probes_executed = 0usize;
        let mut bank_hit: Option<(usize, ViolationKind)> = None;
        for ce in &bank {
            if probes_executed >= config.max_checker_steps_per_candidate {
                break;
            }
            probes_executed += 1;
            let actual = evaluate_candidate_semantics(design, &ce.state, ce.freshness, &ce.query);
            if actual != ce.expected_oracle {
                let kind = classify_violation(
                    &ce.state,
                    ce.freshness,
                    &ce.query,
                    ce.expected_oracle,
                    actual,
                );
                bank_hit = Some((ce.id, kind));
                break;
            }
        }

        if let Some((ce_id, violation_kind)) = bank_hit {
            refuted_count += 1;
            pruned_by_bank_count += 1;
            if config.enable_sound_family_pruning {
                if let Some((fam_key, justification, required_kind)) = proven_unsound_family(design)
                {
                    if violation_kind == required_kind {
                        family_witnesses.entry(fam_key.to_owned()).or_insert((
                            ce_id,
                            justification.to_owned(),
                            violation_kind,
                        ));
                    }
                }
            }
            records.push(CandidateVerificationRecord {
                design: design.clone(),
                status: VerificationStatus::Refuted {
                    counterexample_id: ce_id,
                    violation_kind,
                    provenance: PruningProvenance::InstanceCounterexample {
                        counterexample_id: ce_id,
                        from_bank: true,
                    },
                },
                probes_executed,
            });
            continue;
        }

        // 3. Query independent correctness checker across the full probe suite.
        let probes = build_independent_probe_suite(design.refresh_policy);
        let mut found_ce: Option<MinimizedCounterexample> = None;
        let mut exhausted = false;

        for probe in &probes {
            if probes_executed >= config.max_checker_steps_per_candidate {
                exhausted = true;
                break;
            }
            probes_executed += 1;
            let expected = eval_full_list(&probe.state, &probe.query);
            let actual =
                evaluate_candidate_semantics(design, &probe.state, probe.freshness, &probe.query);
            if actual != expected {
                let shrunk = shrink_counterexample(design, probe, bank.len());
                // Deduplicate identical minimized counterexamples in the bank.
                let ce_id = if let Some(existing) = bank.iter().find(|e| {
                    e.state == shrunk.state
                        && e.freshness == shrunk.freshness
                        && e.query == shrunk.query
                        && e.expected_oracle == shrunk.expected_oracle
                        && e.candidate_actual == shrunk.candidate_actual
                }) {
                    existing.id
                } else {
                    let id = bank.len();
                    let mut entry = shrunk.clone();
                    entry.id = id;
                    bank.push(entry);
                    id
                };
                let mut recorded = shrunk;
                recorded.id = ce_id;
                found_ce = Some(recorded);
                break;
            }
        }

        if let Some(ce) = found_ce {
            refuted_count += 1;
            if config.enable_sound_family_pruning {
                if let Some((fam_key, justification, required_kind)) = proven_unsound_family(design)
                {
                    if ce.violation_kind == required_kind {
                        family_witnesses.entry(fam_key.to_owned()).or_insert((
                            ce.id,
                            justification.to_owned(),
                            ce.violation_kind,
                        ));
                    }
                }
            }
            records.push(CandidateVerificationRecord {
                design: design.clone(),
                status: VerificationStatus::Refuted {
                    counterexample_id: ce.id,
                    violation_kind: ce.violation_kind,
                    provenance: PruningProvenance::InstanceCounterexample {
                        counterexample_id: ce.id,
                        from_bank: false,
                    },
                },
                probes_executed,
            });
            continue;
        }

        if exhausted {
            unknown_count += 1;
            records.push(CandidateVerificationRecord {
                design: design.clone(),
                status: VerificationStatus::Unknown {
                    reason: UnknownReason::CheckerBudgetExhausted {
                        steps_used: probes_executed,
                        max_steps: config.max_checker_steps_per_candidate,
                    },
                },
                probes_executed,
            });
            continue;
        }

        // 4. Require an explicit structural proof basis before certifying `ProvedSound`.
        if let Some(proof_basis) = structural_proof_basis(design) {
            proved_sound_count += 1;
            records.push(CandidateVerificationRecord {
                design: design.clone(),
                status: VerificationStatus::ProvedSound { proof_basis },
                probes_executed,
            });
        } else {
            unknown_count += 1;
            records.push(CandidateVerificationRecord {
                design: design.clone(),
                status: VerificationStatus::Unknown {
                    reason: UnknownReason::MissingProofBasis {
                        detail: format!(
                            "candidate {} passed bounded probes but lacks a structural soundness proof basis",
                            design.id
                        ),
                    },
                },
                probes_executed,
            });
        }
    }

    CegisReport {
        total_admissible: designs.len(),
        proved_sound_count,
        refuted_count,
        unknown_count,
        pruned_by_bank_count,
        pruned_by_family_proof_count,
        counterexample_bank: bank,
        records,
    }
}
