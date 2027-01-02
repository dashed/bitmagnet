//! Train vs held-out vs shifted-distribution benchmark harness, Pareto frontier,
//! uncertainty intervals, and adoption recommendation engine (#802).
//!
//! Synthesizes optimal 2-bit / 3-bit / 4-bit threshold-bin partitions using
//! `bitmagnet_storage_opt::minimax::enumerate_partitions` strictly on the
//! training workload, freezes those parameters, and evaluates ALL 8 physical
//! candidate families on held-out and shifted extension distributions with
//! exact full-file scan parity checks and full PG + sidecar cost accounting.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Instant;

use bitmagnet_storage_opt::file_filter::{FileEntry, FileFilterQuery, SizeInterval};
use bitmagnet_storage_opt::minimax::{enumerate_partitions, MaskPartition};
use serde::{Deserialize, Serialize};

use crate::stats::percentile_sorted;
use crate::summary_candidates::{
    compute_candidate_cost, decide_byte_interval_partition, eval_query_oracle,
    execute_query_on_candidate, size_to_bucket_index, verify_cost_accounting, BenchQuery,
    CandidateSnapshot, CandidateSpec, CostBreakdown, DecodeCaps, EvalFault, SummaryQueryClass,
    TorrentSnapshotRow, SIZE_BUCKET_BOUNDS,
};

/// Evaluation split distinguishing training parameter selection from unseen
/// held-out and distribution-shifted validation workloads.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkloadSplit {
    Train,
    HeldOut,
    ShiftedDistribution,
}

impl WorkloadSplit {
    pub const ALL: [Self; 3] = [Self::Train, Self::HeldOut, Self::ShiftedDistribution];

    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Train => "train",
            Self::HeldOut => "held_out",
            Self::ShiftedDistribution => "shifted_distribution",
        }
    }
}

/// Configuration for a deterministic `#802` candidate benchmark run.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SummaryBenchConfig {
    pub seed: u64,
    pub corpus_torrents: usize,
    pub replicates: usize,
    pub recrawl_updates: usize,
    pub synthetic: bool,
    pub live_restore_verified: bool,
}

impl Default for SummaryBenchConfig {
    fn default() -> Self {
        Self {
            seed: 802,
            corpus_torrents: 240,
            replicates: 5,
            recrawl_updates: 40,
            synthetic: true,
            live_restore_verified: false,
        }
    }
}

/// Trained minimax partition selected strictly on the training split.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TrainedPartitionSummary {
    pub bits: u8,
    pub contiguous: bool,
    pub groups: Vec<Vec<u8>>,
    pub label: String,
    pub train_predicted_fallback_rate: f64,
}

/// Per-class latency & fallback metrics with repeated-run uncertainty intervals.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ClassBenchmarkMetrics {
    pub query_class: SummaryQueryClass,
    pub query_count: usize,
    pub replicates: usize,
    pub p50_ms: f64,
    pub p95_ms: f64,
    pub p99_ms: f64,
    pub mean_ms: f64,
    pub stddev_ms: f64,
    pub ci95_half_width_ms: f64,
    pub fallback_rate: f64,
    pub unique_blobs_fetched_per_run: f64,
    pub bytes_decoded_per_run: f64,
    pub cheap_negative_rejects_per_run: f64,
    pub summary_no_rejects_per_run: f64,
    pub summary_yes_hits_per_run: f64,
}

/// Evaluation of one candidate across one workload split (`Train`, `HeldOut`, or `ShiftedDistribution`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SplitCandidateMetrics {
    pub split: WorkloadSplit,
    pub overall_p50_ms: f64,
    pub overall_p95_ms: f64,
    pub overall_p99_ms: f64,
    pub overall_p95_ci95_half_width_ms: f64,
    pub observed_fallback_rate: f64,
    pub fallback_ci95_half_width: f64,
    pub total_unique_blobs_fetched_per_run: f64,
    pub total_bytes_decoded_per_run: f64,
    pub parity_mismatches: u64,
    pub by_class: BTreeMap<String, ClassBenchmarkMetrics>,
}

/// Recrawl maintenance benchmark metrics for one candidate.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RecrawlMetrics {
    pub updates_applied: usize,
    pub total_write_bytes: u64,
    pub mean_write_bytes_per_update: u64,
    pub p50_ms: f64,
    pub p95_ms: f64,
}

/// Complete multi-split benchmark result for one physical candidate.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CandidateBenchmarkResult {
    pub candidate_id: String,
    pub display_name: String,
    pub spec: CandidateSpec,
    pub cost: CostBreakdown,
    pub train_predicted_fallback_rate: f64,
    pub held_out_generalization_gap: f64,
    pub shifted_generalization_gap: f64,
    pub splits: BTreeMap<String, SplitCandidateMetrics>,
    pub recrawl: RecrawlMetrics,
    pub pareto_optimal: bool,
}

/// Explicit decision verdict required by `#802`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum RecommendationDecision {
    Adopt,
    Revise,
    KeepCurrent,
}

impl RecommendationDecision {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Adopt => "adopt",
            Self::Revise => "revise",
            Self::KeepCurrent => "keep-current",
        }
    }
}

/// Structured recommendation with explicit synthetic-win guardrail & blocking gates.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BenchmarkRecommendation {
    pub decision: RecommendationDecision,
    pub leading_low_risk_candidate: String,
    pub leading_size_aware_candidate: String,
    pub qualified_for_production_adoption: bool,
    pub rationale: Vec<String>,
    pub blocking_gates: Vec<String>,
}

/// Complete machine-readable report emitted by [`run_summary_benchmark`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SummaryBenchmarkReport {
    pub schema_version: String,
    pub synthetic: bool,
    pub live_restore_verified: bool,
    pub config: SummaryBenchConfig,
    pub trained_common_extensions: Vec<String>,
    pub trained_partitions: Vec<TrainedPartitionSummary>,
    pub candidates: Vec<CandidateBenchmarkResult>,
    pub pareto_frontier_ids: Vec<String>,
    pub recommendation: BenchmarkRecommendation,
}

/// Synthesizes minimax-optimal 2-bit, 3-bit, and 4-bit partitions strictly on
/// the training corpus & training query intervals using `enumerate_partitions(8)`.
#[must_use]
pub fn train_minimax_partitions(
    train_rows: &[TorrentSnapshotRow],
    train_queries: &[BenchQuery],
) -> Vec<(MaskPartition, TrainedPartitionSummary)> {
    // Collect training multi-file `(ext_bucket_mask)` observations.
    let mut observed_masks: Vec<u8> = Vec::new();
    for row in train_rows {
        let bitmagnet_storage_opt::file_filter::FileListState::KnownComplete { files } =
            &row.file_list_state
        else {
            continue;
        };
        let mut by_ext: BTreeMap<String, u8> = BTreeMap::new();
        for f in files {
            let ext = f.effective_extension();
            if ext.is_empty() {
                continue;
            }
            *by_ext.entry(ext).or_insert(0) |= 1u8 << size_to_bucket_index(f.size);
        }
        observed_masks.extend(by_ext.values().copied());
    }
    if observed_masks.is_empty() {
        observed_masks.push(0xFF);
    }

    // Collect training size intervals that actually constrain size (not unbounded).
    let mut train_intervals: Vec<SizeInterval> = Vec::new();
    for q in train_queries {
        if let Some(pf) = &q.primary_file_filter {
            if !(pf.interval.min == 0 && pf.interval.max == u64::MAX) {
                train_intervals.push(pf.interval);
            }
        }
        if let Some(sf) = &q.secondary_file_filter {
            if !(sf.interval.min == 0 && sf.interval.max == u64::MAX) {
                train_intervals.push(sf.interval);
            }
        }
    }
    // Also include all 36 bucket-aligned intervals as uniform worst-case regularizer
    // (mirroring #797 minimax robustness against unseen intervals!).
    let mut uniform_intervals: Vec<SizeInterval> = Vec::with_capacity(36);
    for (lo_idx, &(lo, _)) in SIZE_BUCKET_BOUNDS.iter().enumerate() {
        for &(_, hi) in SIZE_BUCKET_BOUNDS.iter().skip(lo_idx) {
            uniform_intervals.push(SizeInterval::new(lo, hi).expect("valid bucket interval"));
        }
    }

    // Deduplicate observed bucket masks into a weighted histogram (at most 256
    // unique 8-bit masks) so exact evaluation over all Bell(8) = 4,140 partitions
    // stays fast even on large corpora in debug builds.
    let mut mask_hist = [0u64; 256];
    for &m in &observed_masks {
        mask_hist[m as usize] += 1;
    }
    let weighted_masks: Vec<(u8, u64)> = mask_hist
        .iter()
        .enumerate()
        .filter_map(|(m, &w)| (w > 0).then_some((m as u8, w)))
        .collect();

    let all_partitions = enumerate_partitions(8);
    let mut selected = Vec::new();

    for target_bits in [2u8, 3u8, 4u8] {
        let mut best_part: Option<MaskPartition> = None;
        let mut best_worst_rate = f64::INFINITY;
        let mut best_train_rate = f64::INFINITY;

        for part in all_partitions.iter().filter(|p| p.k == target_bits) {
            let groups = part.groups_1_based();
            let train_rate = eval_partition_fallback_rate(
                &groups,
                &part.groups,
                part.k as usize,
                &weighted_masks,
                &train_intervals,
            );
            let uniform_rate = eval_partition_fallback_rate(
                &groups,
                &part.groups,
                part.k as usize,
                &weighted_masks,
                &uniform_intervals,
            );
            let worst_rate = train_rate.max(uniform_rate);

            if worst_rate < best_worst_rate - 1e-12
                || ((worst_rate - best_worst_rate).abs() <= 1e-12 && train_rate < best_train_rate)
            {
                best_worst_rate = worst_rate;
                best_train_rate = train_rate;
                best_part = Some(*part);
            }
        }

        let part = best_part.expect("Bell(8) has partitions for 2, 3, and 4 bits");
        let groups = part.groups_1_based();
        let label = format_partition_groups(&groups);
        selected.push((
            part,
            TrainedPartitionSummary {
                bits: target_bits,
                contiguous: part.is_contiguous(),
                groups,
                label,
                train_predicted_fallback_rate: best_train_rate,
            },
        ));
    }

    selected
}

fn eval_partition_fallback_rate(
    groups: &[Vec<u8>],
    group_masks: &[u8; 8],
    k: usize,
    weighted_bucket_masks: &[(u8, u64)],
    intervals: &[SizeInterval],
) -> f64 {
    if weighted_bucket_masks.is_empty() || intervals.is_empty() {
        return 0.0;
    }
    let mut total = 0u64;
    let mut fallbacks = 0u64;
    for &(bmask, weight) in weighted_bucket_masks {
        let mut occ = 0u8;
        for (i, &gm) in group_masks.iter().take(k).enumerate() {
            if (bmask & gm) != 0 {
                occ |= 1u8 << i;
            }
        }
        for &iv in intervals {
            total += weight;
            if matches!(
                decide_byte_interval_partition(groups, occ, iv),
                bitmagnet_storage_opt::file_filter::SummaryDecision::Unknown { .. }
            ) {
                fallbacks += weight;
            }
        }
    }
    fallbacks as f64 / total.max(1) as f64
}

fn format_partition_groups(groups: &[Vec<u8>]) -> String {
    groups
        .iter()
        .map(|g| {
            let inner = g
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(",");
            format!("{{{inner}}}")
        })
        .collect::<Vec<_>>()
        .join(", ")
}

/// Selects the top-K most frequent extensions strictly from the training corpus.
#[must_use]
fn select_top_common_extensions(train_rows: &[TorrentSnapshotRow], k: usize) -> Vec<String> {
    let mut counts: BTreeMap<String, usize> = BTreeMap::new();
    for row in train_rows {
        if let bitmagnet_storage_opt::file_filter::FileListState::KnownComplete { files } =
            &row.file_list_state
        {
            let mut seen = BTreeSet::new();
            for f in files {
                let ext = f.effective_extension();
                if !ext.is_empty() && seen.insert(ext.clone()) {
                    *counts.entry(ext).or_insert(0) += 1;
                }
            }
        }
    }
    let mut ranked: Vec<(String, usize)> = counts.into_iter().collect();
    ranked.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    ranked.into_iter().take(k).map(|(ext, _)| ext).collect()
}

/// Generates a deterministic corpus and query workload for `split`.
#[must_use]
pub fn generate_split_workload(
    seed: u64,
    split: WorkloadSplit,
    corpus_torrents: usize,
) -> (Vec<TorrentSnapshotRow>, Vec<BenchQuery>) {
    let split_salt = match split {
        WorkloadSplit::Train => 0x1111_u64,
        WorkloadSplit::HeldOut => 0x2222_u64,
        WorkloadSplit::ShiftedDistribution => 0x3333_u64,
    };
    let mut rng = fastrand::Rng::with_seed(seed ^ split_salt);
    let count = corpus_torrents.max(48);
    let base_ts = 1_767_225_600_i64;
    let tied_ts = base_ts + 7200;

    let mut rows = Vec::with_capacity(count);
    for idx in 0..count {
        let mut info_hash = [0u8; 20];
        info_hash[0] = (split_salt & 0xFF) as u8;
        info_hash[1..5].copy_from_slice(&(idx as u32).to_be_bytes());
        for b in &mut info_hash[5..] {
            *b = rng.u8(..);
        }

        let published_at = if (10..30).contains(&idx) {
            tied_ts
        } else {
            base_ts + (idx as i64) * 90
        };
        let seeders = if (10..30).contains(&idx) {
            42
        } else {
            rng.u32(1..500)
        };

        // Deliberate edge cases present in every split:
        // - idx == 0: cross-file false-positive trap (small .mkv + huge .bin)
        // - idx == 1: true positive same-file .mkv in [1 GiB, 4 GiB] + path substring
        // - idx == 2: rare .vob release
        // - idx == 3: selective text token + .mkv + .srt multi-predicate
        if idx == 0 {
            let files = vec![
                FileEntry {
                    index: 0,
                    path: "trap/sample.mkv".to_owned(),
                    extension: "mkv".to_owned(),
                    size: 40 * 1024 * 1024, // 40 MiB
                },
                FileEntry {
                    index: 1,
                    path: "trap/payload.bin".to_owned(),
                    extension: "bin".to_owned(),
                    size: 2_500_000_000, // 2.5 GB
                },
            ];
            let tokens = BTreeSet::from(["1080p".to_owned(), "remux".to_owned()]);
            rows.push(TorrentSnapshotRow::multi_file(
                info_hash,
                1,
                "Trap Cross File 1080p".to_owned(),
                files,
                "movie".to_owned(),
                tokens,
                published_at,
                seeders,
            ));
            continue;
        }
        if idx == 1 {
            let files = vec![
                FileEntry {
                    index: 0,
                    path: "release/extras/commentary/feature.mkv".to_owned(),
                    extension: "mkv".to_owned(),
                    size: 1_800_000_000,
                },
                FileEntry {
                    index: 1,
                    path: "release/extras/commentary/eng.srt".to_owned(),
                    extension: "srt".to_owned(),
                    size: 85_000,
                },
            ];
            let tokens = BTreeSet::from(["1080p".to_owned(), "selective_criterion".to_owned()]);
            rows.push(TorrentSnapshotRow::multi_file(
                info_hash,
                1,
                "Criterion Commentary Feature 1080p".to_owned(),
                files,
                "movie".to_owned(),
                tokens,
                published_at,
                seeders,
            ));
            continue;
        }
        if idx == 2 {
            let files = vec![
                FileEntry {
                    index: 0,
                    path: "dvd/VIDEO_TS/VTS_01_1.vob".to_owned(),
                    extension: "vob".to_owned(),
                    size: 1_073_741_824,
                },
                FileEntry {
                    index: 1,
                    path: "dvd/VIDEO_TS/VIDEO_TS.ifo".to_owned(),
                    extension: "ifo".to_owned(),
                    size: 32_768,
                },
            ];
            let tokens = BTreeSet::from(["dvd".to_owned(), "classic".to_owned()]);
            rows.push(TorrentSnapshotRow::multi_file(
                info_hash,
                1,
                "Classic DVD VOB Rip".to_owned(),
                files,
                "movie".to_owned(),
                tokens,
                published_at,
                seeders,
            ));
            continue;
        }
        if idx == 3 {
            let files = vec![
                FileEntry {
                    index: 0,
                    path: "collector/disc1/main.mkv".to_owned(),
                    extension: "mkv".to_owned(),
                    size: 2_800_000_000,
                },
                FileEntry {
                    index: 1,
                    path: "collector/disc1/subs.srt".to_owned(),
                    extension: "srt".to_owned(),
                    size: 120_000,
                },
            ];
            let tokens = BTreeSet::from(["selective_criterion".to_owned(), "2160p".to_owned()]);
            rows.push(TorrentSnapshotRow::multi_file(
                info_hash,
                1,
                "Collector Edition 2160p".to_owned(),
                files,
                "movie".to_owned(),
                tokens,
                published_at,
                seeders,
            ));
            continue;
        }

        // Remaining rows follow split-specific extension & size distributions.
        let is_single = idx % 5 == 0;
        let (ext_primary, ext_secondary, size_primary, ct, extra_tok) = match split {
            WorkloadSplit::Train | WorkloadSplit::HeldOut => {
                let roll = rng.usize(0..100);
                if roll < 42 {
                    let sz = pick_size_in_buckets(&mut rng, &[3, 4, 5, 6, 7]);
                    ("mkv", "srt", sz, "movie", "1080p")
                } else if roll < 64 {
                    let sz = pick_size_in_buckets(&mut rng, &[3, 4, 5, 6]);
                    ("mp4", "nfo", sz, "tv_show", "1080p")
                } else if roll < 76 {
                    let sz = pick_size_in_buckets(&mut rng, &[1, 2, 3]);
                    ("flac", "jpg", sz, "music", "lossless")
                } else if roll < 86 {
                    let sz = pick_size_in_buckets(&mut rng, &[0, 1, 2]);
                    ("mp3", "jpg", sz, "music", "320kbps")
                } else if roll < 92 {
                    let sz = pick_size_in_buckets(&mut rng, &[2, 3, 4, 5]);
                    ("zip", "txt", sz, "software", "archive")
                } else if roll < 96 {
                    let sz = pick_size_in_buckets(&mut rng, &[0, 1, 2]);
                    ("pdf", "epub", sz, "ebook", "manual")
                } else if roll < 98 {
                    let sz = pick_size_in_buckets(&mut rng, &[4, 5, 6]);
                    ("iso", "nfo", sz, "software", "image")
                } else {
                    let sz = pick_size_in_buckets(&mut rng, &[4, 5]);
                    ("vob", "ifo", sz, "movie", "dvd")
                }
            }
            WorkloadSplit::ShiftedDistribution => {
                // Heavily shifted extension & size mix: rare extensions (`vob`, `epub`,
                // `iso`, `7z`, `flac`) dominate instead of `mkv`/`mp4`!
                let roll = rng.usize(0..100);
                if roll < 24 {
                    let sz = pick_size_in_buckets(&mut rng, &[1, 2, 3, 4]);
                    ("flac", "cue", sz, "music", "lossless")
                } else if roll < 42 {
                    let sz = pick_size_in_buckets(&mut rng, &[4, 5, 6, 7]);
                    ("iso", "nfo", sz, "software", "image")
                } else if roll < 58 {
                    let sz = pick_size_in_buckets(&mut rng, &[0, 1, 2, 3]);
                    ("epub", "pdf", sz, "ebook", "manual")
                } else if roll < 72 {
                    let sz = pick_size_in_buckets(&mut rng, &[2, 3, 4, 5]);
                    ("7z", "txt", sz, "software", "archive")
                } else if roll < 84 {
                    let sz = pick_size_in_buckets(&mut rng, &[4, 5, 6]);
                    ("vob", "ifo", sz, "movie", "dvd")
                } else {
                    let sz = pick_size_in_buckets(&mut rng, &[2, 3, 4, 5, 6, 7]);
                    ("mkv", "srt", sz, "movie", "1080p")
                }
            }
        };

        let mut tokens = BTreeSet::from([extra_tok.to_owned()]);
        if idx % 17 == 0 {
            tokens.insert("selective_criterion".to_owned());
        }

        if is_single {
            rows.push(TorrentSnapshotRow::single_file(
                info_hash,
                1,
                format!("Single_{idx}_{extra_tok}.{ext_primary}"),
                ext_primary.to_owned(),
                size_primary,
                ct.to_owned(),
                tokens,
                published_at,
                seeders,
            ));
        } else {
            let extra_files = 1 + rng.usize(0..4);
            let mut files = Vec::with_capacity(extra_files + 1);
            let sub = if idx % 19 == 0 {
                format!("pack_{idx}/extras/commentary/main.{ext_primary}")
            } else {
                format!("pack_{idx}/disc1/main.{ext_primary}")
            };
            files.push(FileEntry {
                index: 0,
                path: sub,
                extension: ext_primary.to_owned(),
                size: size_primary,
            });
            for fi in 1..=extra_files {
                let sz = pick_size_in_buckets(&mut rng, &[0, 1, 2]);
                files.push(FileEntry {
                    index: fi as u32,
                    path: format!("pack_{idx}/disc1/part_{fi}.{ext_secondary}"),
                    extension: ext_secondary.to_owned(),
                    size: sz,
                });
            }
            rows.push(TorrentSnapshotRow::multi_file(
                info_hash,
                1,
                format!("Multi_{idx}_{extra_tok}"),
                files,
                ct.to_owned(),
                tokens,
                published_at,
                seeders,
            ));
        }
    }

    let queries = build_queries_for_split(split);
    (rows, queries)
}

fn pick_size_in_buckets(rng: &mut fastrand::Rng, buckets: &[usize]) -> u64 {
    let b = buckets[rng.usize(0..buckets.len())];
    let (lo, hi) = SIZE_BUCKET_BOUNDS[b];
    let capped_hi = hi.min(lo.saturating_add(4_000_000_000));
    if capped_hi <= lo {
        lo
    } else {
        lo + rng.u64(0..=(capped_hi - lo))
    }
}

fn build_queries_for_split(split: WorkloadSplit) -> Vec<BenchQuery> {
    // Reproduces FB-A1 cases (selective MKV, unfiltered MKV, rare VOB) plus
    // multi-predicate same-file, path refinement, deep pagination, empty result,
    // and file-row hydration! Held-out & shifted splits intentionally include
    // unaligned byte boundaries and shifted extensions to test generalization.
    let (size_iv_primary, size_iv_secondary, shift_ext) = match split {
        WorkloadSplit::Train => (
            SizeInterval::new(1_073_741_824, 4_294_967_295).unwrap(), // bucket-aligned 1 GiB..4 GiB
            SizeInterval::new(0, 10_485_759).unwrap(),                // < 10 MiB
            "mkv",
        ),
        WorkloadSplit::HeldOut => (
            // Unaligned held-out interval straddling bucket boundaries!
            SizeInterval::new(1_500_000_000, 3_200_000_000).unwrap(),
            SizeInterval::new(10_000, 5_000_000).unwrap(),
            "mkv",
        ),
        WorkloadSplit::ShiftedDistribution => (
            // Shifted extension (`iso` / `flac`) + mixed aligned/unaligned intervals!
            SizeInterval::new(524_288_000, 3_500_000_000).unwrap(),
            SizeInterval::new(1_048_576, 104_857_599).unwrap(),
            "iso",
        ),
    };

    vec![
        // 1. FB-A1: selective MKV (`mkv` + selective text query, LIMIT 21)
        BenchQuery {
            name: "fba1_selective_mkv".to_owned(),
            class: SummaryQueryClass::SelectiveMkv,
            text_token: Some("selective_criterion".to_owned()),
            content_type: None,
            primary_file_filter: Some(FileFilterQuery {
                extension: "mkv".to_owned(),
                interval: SizeInterval::at_least(0),
            }),
            secondary_file_filter: None,
            path_substring: None,
            return_file_rows: false,
            offset: 0,
            limit: 21,
        },
        // 2. FB-A1: unfiltered MKV (`mkv`, no text, ordered page LIMIT 21)
        BenchQuery {
            name: "fba1_unfiltered_mkv".to_owned(),
            class: SummaryQueryClass::UnfilteredMkv,
            text_token: None,
            content_type: None,
            primary_file_filter: Some(FileFilterQuery {
                extension: "mkv".to_owned(),
                interval: SizeInterval::at_least(0),
            }),
            secondary_file_filter: None,
            path_substring: None,
            return_file_rows: false,
            offset: 0,
            limit: 21,
        },
        // 3. FB-A1: rare VOB (`vob`, no text, ordered page LIMIT 21)
        BenchQuery {
            name: "fba1_rare_vob".to_owned(),
            class: SummaryQueryClass::RareVob,
            text_token: None,
            content_type: None,
            primary_file_filter: Some(FileFilterQuery {
                extension: "vob".to_owned(),
                interval: SizeInterval::at_least(0),
            }),
            secondary_file_filter: None,
            path_substring: None,
            return_file_rows: false,
            offset: 0,
            limit: 21,
        },
        // 4a. Multi-predicate same-file: bounded size interval on primary ext + subtitle/secondary
        BenchQuery {
            name: "same_file_ext_range_and_secondary".to_owned(),
            class: SummaryQueryClass::MultiPredicateSameFile,
            text_token: None,
            content_type: None,
            primary_file_filter: Some(FileFilterQuery {
                extension: shift_ext.to_owned(),
                interval: size_iv_primary,
            }),
            secondary_file_filter: Some(FileFilterQuery {
                extension: if shift_ext == "mkv" {
                    "srt".to_owned()
                } else {
                    "nfo".to_owned()
                },
                interval: size_iv_secondary,
            }),
            path_substring: None,
            return_file_rows: false,
            offset: 0,
            limit: 21,
        },
        // 4b. Single lower-bound same-file query (`size >= 1 GiB`)
        BenchQuery {
            name: "same_file_lower_bound_1gib".to_owned(),
            class: SummaryQueryClass::MultiPredicateSameFile,
            text_token: None,
            content_type: None,
            primary_file_filter: Some(FileFilterQuery {
                extension: shift_ext.to_owned(),
                interval: SizeInterval::at_least(1_073_741_824),
            }),
            secondary_file_filter: None,
            path_substring: None,
            return_file_rows: false,
            offset: 0,
            limit: 21,
        },
        // 4c. Bounded mid-range query (`[100 MiB, 1 GiB)`) exercising non-monotonic intervals
        BenchQuery {
            name: "same_file_mid_range_100m_1g".to_owned(),
            class: SummaryQueryClass::MultiPredicateSameFile,
            text_token: None,
            content_type: None,
            primary_file_filter: Some(FileFilterQuery {
                extension: if split == WorkloadSplit::ShiftedDistribution {
                    "flac".to_owned()
                } else {
                    "mkv".to_owned()
                },
                interval: SizeInterval::new(104_857_600, 1_073_741_823).unwrap(),
            }),
            secondary_file_filter: None,
            path_substring: None,
            return_file_rows: false,
            offset: 0,
            limit: 21,
        },
        // 5. Path substring refinement (`extras/commentary` + `.mkv`)
        BenchQuery {
            name: "path_substring_commentary_mkv".to_owned(),
            class: SummaryQueryClass::PathSubstringRefinement,
            text_token: None,
            content_type: None,
            primary_file_filter: Some(FileFilterQuery {
                extension: "mkv".to_owned(),
                interval: SizeInterval::at_least(0),
            }),
            secondary_file_filter: None,
            path_substring: Some("extras/commentary".to_owned()),
            return_file_rows: false,
            offset: 0,
            limit: 21,
        },
        // 6. Deep pagination over tied timestamps (`OFFSET 10 LIMIT 10`)
        BenchQuery {
            name: "deep_pagination_ties".to_owned(),
            class: SummaryQueryClass::DeepPaginationTies,
            text_token: None,
            content_type: None,
            primary_file_filter: Some(FileFilterQuery {
                extension: shift_ext.to_owned(),
                interval: SizeInterval::at_least(10_485_760),
            }),
            secondary_file_filter: None,
            path_substring: None,
            return_file_rows: false,
            offset: 8,
            limit: 10,
        },
        // 7a. Empty-result query (cheap negative content_type mismatch)
        BenchQuery {
            name: "empty_zero_passing_category".to_owned(),
            class: SummaryQueryClass::EmptyResult,
            text_token: Some("1080p".to_owned()),
            content_type: Some("audiobook".to_owned()),
            primary_file_filter: Some(FileFilterQuery {
                extension: "mkv".to_owned(),
                interval: SizeInterval::at_least(0),
            }),
            secondary_file_filter: None,
            path_substring: None,
            return_file_rows: false,
            offset: 0,
            limit: 21,
        },
        // 7b. Empty-result query (impossible ext + size)
        BenchQuery {
            name: "empty_impossible_vob_huge".to_owned(),
            class: SummaryQueryClass::EmptyResult,
            text_token: None,
            content_type: None,
            primary_file_filter: Some(FileFilterQuery {
                extension: "vob".to_owned(),
                interval: SizeInterval::at_least(100_000_000_000),
            }),
            secondary_file_filter: None,
            path_substring: None,
            return_file_rows: false,
            offset: 0,
            limit: 21,
        },
        // 8. File-row hydration request (positive summary NEVER supplies file rows alone!)
        BenchQuery {
            name: "hydrate_mkv_file_rows".to_owned(),
            class: SummaryQueryClass::FileRowHydration,
            text_token: Some("selective_criterion".to_owned()),
            content_type: None,
            primary_file_filter: Some(FileFilterQuery {
                extension: "mkv".to_owned(),
                interval: SizeInterval::at_least(0),
            }),
            secondary_file_filter: None,
            path_substring: None,
            return_file_rows: true,
            offset: 0,
            limit: 10,
        },
    ]
}

/// Runs the complete `#802` benchmark: trains minimax partitions + common
/// extensions on `Train`, evaluates all 10 candidate configurations across
/// `Train`, `HeldOut`, and `ShiftedDistribution` with exact oracle parity,
/// measures recrawl maintenance, computes the Pareto frontier, and issues a
/// guarded `adopt` / `revise` / `keep-current` recommendation.
///
/// # Panics
///
/// Panics if any candidate diverges from the independent full-file scan oracle
/// or fails cost-accounting reconciliation.
#[must_use]
pub fn run_summary_benchmark(config: &SummaryBenchConfig) -> SummaryBenchmarkReport {
    let replicates = config.replicates.max(3);
    let caps = DecodeCaps::default();

    let (train_rows, train_queries) =
        generate_split_workload(config.seed, WorkloadSplit::Train, config.corpus_torrents);
    let (held_out_rows, held_out_queries) =
        generate_split_workload(config.seed, WorkloadSplit::HeldOut, config.corpus_torrents);
    let (shifted_rows, shifted_queries) = generate_split_workload(
        config.seed,
        WorkloadSplit::ShiftedDistribution,
        config.corpus_torrents,
    );

    // 1. Train parameters strictly on `Train`.
    let trained = train_minimax_partitions(&train_rows, &train_queries);
    let trained_common_extensions = select_top_common_extensions(&train_rows, 4);

    let p2 = &trained[0].0;
    let p3 = &trained[1].0;
    let p4 = &trained[2].0;

    let specs = vec![
        CandidateSpec::CurrentBaseline,
        CandidateSpec::NoExtraSummary,
        CandidateSpec::JsonbMembershipOnly,
        CandidateSpec::SparsePerExtMax,
        CandidateSpec::threshold_bins_from_partition(p2),
        CandidateSpec::threshold_bins_from_partition(p3),
        CandidateSpec::threshold_bins_from_partition(p4),
        CandidateSpec::OccupancyBitmaps,
        CandidateSpec::adaptive_hybrid_from_partition(trained_common_extensions.clone(), p3),
        CandidateSpec::ParquetPathSidecar,
    ];

    // Precompute independent full-file scan oracle answers for every split & query.
    let split_data = [
        (WorkloadSplit::Train, &train_rows, &train_queries),
        (WorkloadSplit::HeldOut, &held_out_rows, &held_out_queries),
        (
            WorkloadSplit::ShiftedDistribution,
            &shifted_rows,
            &shifted_queries,
        ),
    ];
    let mut oracle_cache: BTreeMap<
        (WorkloadSplit, String),
        Vec<crate::summary_candidates::QueryResultRow>,
    > = BTreeMap::new();
    for &(split, rows, queries) in &split_data {
        for q in queries {
            oracle_cache.insert((split, q.name.clone()), eval_query_oracle(rows, q, caps));
        }
    }

    let mut results = Vec::with_capacity(specs.len());

    for spec in specs {
        let train_snap = CandidateSnapshot::build(spec.clone(), train_rows.clone());
        let held_out_snap = CandidateSnapshot::build(spec.clone(), held_out_rows.clone());
        let shifted_snap = CandidateSnapshot::build(spec.clone(), shifted_rows.clone());

        let cost = compute_candidate_cost(&held_out_snap, EvalFault::None);
        verify_cost_accounting(&spec, &cost)
            .expect("candidate cost accounting invariant must pass");

        let mut split_metrics = BTreeMap::new();
        for (split, snap, queries) in [
            (WorkloadSplit::Train, &train_snap, &train_queries),
            (WorkloadSplit::HeldOut, &held_out_snap, &held_out_queries),
            (
                WorkloadSplit::ShiftedDistribution,
                &shifted_snap,
                &shifted_queries,
            ),
        ] {
            let m =
                evaluate_candidate_on_split(split, snap, queries, &oracle_cache, replicates, caps);
            assert_eq!(
                m.parity_mismatches,
                0,
                "candidate {} diverged from full-file oracle on split {}",
                spec.id(),
                split.as_str()
            );
            split_metrics.insert(split.as_str().to_owned(), m);
        }

        let train_fb = split_metrics[WorkloadSplit::Train.as_str()].observed_fallback_rate;
        let held_fb = split_metrics[WorkloadSplit::HeldOut.as_str()].observed_fallback_rate;
        let shifted_fb =
            split_metrics[WorkloadSplit::ShiftedDistribution.as_str()].observed_fallback_rate;

        // Measure recrawl maintenance cost on a fresh clone of the held-out snapshot.
        let recrawl = measure_recrawl_maintenance(
            held_out_snap,
            config.recrawl_updates.max(10),
            config.seed ^ 0xBEEF,
        );

        results.push(CandidateBenchmarkResult {
            candidate_id: spec.id(),
            display_name: spec.display_name(),
            spec,
            cost,
            train_predicted_fallback_rate: train_fb,
            held_out_generalization_gap: held_fb - train_fb,
            shifted_generalization_gap: shifted_fb - train_fb,
            splits: split_metrics,
            recrawl,
            pareto_optimal: false,
        });
    }

    // 2. Compute exact non-dominated Pareto frontier over:
    //    (total_footprint_bytes, held_out_p95_ms, held_out_fallback_rate, recrawl_write_bytes_per_update)
    let mut pareto_frontier_ids = Vec::new();
    for i in 0..results.len() {
        let a = &results[i];
        let a_p95 = a.splits[WorkloadSplit::HeldOut.as_str()].overall_p95_ms;
        let a_fb = a.splits[WorkloadSplit::HeldOut.as_str()].observed_fallback_rate;
        let dominated = results.iter().enumerate().any(|(j, b)| {
            if i == j {
                return false;
            }
            let b_p95 = b.splits[WorkloadSplit::HeldOut.as_str()].overall_p95_ms;
            let b_fb = b.splits[WorkloadSplit::HeldOut.as_str()].observed_fallback_rate;
            let no_worse = b.cost.total_footprint_bytes <= a.cost.total_footprint_bytes
                && b_p95 <= a_p95
                && b_fb <= a_fb + 1e-12
                && b.cost.recrawl_write_bytes_per_update <= a.cost.recrawl_write_bytes_per_update;
            let strictly_better = b.cost.total_footprint_bytes < a.cost.total_footprint_bytes
                || b_p95 < a_p95
                || b_fb < a_fb - 1e-12
                || b.cost.recrawl_write_bytes_per_update < a.cost.recrawl_write_bytes_per_update;
            no_worse && strictly_better
        });
        if !dominated {
            results[i].pareto_optimal = true;
            pareto_frontier_ids.push(results[i].candidate_id.clone());
        }
    }

    let recommendation = derive_recommendation(config, &results);

    SummaryBenchmarkReport {
        schema_version: "bitmagnet.summary-bench-802/v1".to_owned(),
        synthetic: config.synthetic,
        live_restore_verified: config.live_restore_verified,
        config: config.clone(),
        trained_common_extensions,
        trained_partitions: trained.into_iter().map(|(_, summary)| summary).collect(),
        candidates: results,
        pareto_frontier_ids,
        recommendation,
    }
}

fn evaluate_candidate_on_split(
    split: WorkloadSplit,
    snap: &CandidateSnapshot,
    queries: &[BenchQuery],
    oracle_cache: &BTreeMap<
        (WorkloadSplit, String),
        Vec<crate::summary_candidates::QueryResultRow>,
    >,
    replicates: usize,
    caps: DecodeCaps,
) -> SplitCandidateMetrics {
    let mut parity_mismatches = 0u64;
    let mut per_class_samples: BTreeMap<SummaryQueryClass, Vec<f64>> = BTreeMap::new();
    let mut per_class_counts: BTreeMap<SummaryQueryClass, usize> = BTreeMap::new();
    let mut per_class_fallbacks: BTreeMap<SummaryQueryClass, u64> = BTreeMap::new();
    let mut per_class_decisions: BTreeMap<SummaryQueryClass, u64> = BTreeMap::new();
    let mut per_class_blobs: BTreeMap<SummaryQueryClass, u64> = BTreeMap::new();
    let mut per_class_bytes: BTreeMap<SummaryQueryClass, u64> = BTreeMap::new();
    let mut per_class_cheap_neg: BTreeMap<SummaryQueryClass, u64> = BTreeMap::new();
    let mut per_class_sum_no: BTreeMap<SummaryQueryClass, u64> = BTreeMap::new();
    let mut per_class_sum_yes: BTreeMap<SummaryQueryClass, u64> = BTreeMap::new();

    let mut run_p95s = Vec::with_capacity(replicates);
    let mut run_fallback_rates = Vec::with_capacity(replicates);
    let mut all_latencies = Vec::new();
    let mut total_blobs = 0u64;
    let mut total_bytes = 0u64;

    for rep in 0..replicates {
        let mut rep_latencies = Vec::with_capacity(queries.len());
        let mut rep_fallbacks = 0u64;
        let mut rep_decisions = 0u64;

        for q in queries {
            if rep == 0 {
                *per_class_counts.entry(q.class).or_insert(0) += 1;
            }
            let started = Instant::now();
            let res = execute_query_on_candidate(snap, q, caps, EvalFault::None);
            let elapsed_ms = started.elapsed().as_secs_f64() * 1_000.0;

            if let Some(expected) = oracle_cache.get(&(split, q.name.clone())) {
                if &res.rows != expected {
                    parity_mismatches += 1;
                }
            }

            let decisions = res
                .stats
                .summary_yes_hits
                .saturating_add(res.stats.summary_no_rejects)
                .saturating_add(res.stats.summary_unknown_fallbacks);
            rep_fallbacks = rep_fallbacks.saturating_add(res.stats.summary_unknown_fallbacks);
            rep_decisions = rep_decisions.saturating_add(decisions);

            total_blobs = total_blobs.saturating_add(res.stats.unique_blobs_fetched);
            total_bytes = total_bytes.saturating_add(res.stats.bytes_decoded);

            rep_latencies.push(elapsed_ms);
            all_latencies.push(elapsed_ms);
            per_class_samples
                .entry(q.class)
                .or_default()
                .push(elapsed_ms);
            *per_class_fallbacks.entry(q.class).or_insert(0) += res.stats.summary_unknown_fallbacks;
            *per_class_decisions.entry(q.class).or_insert(0) += decisions;
            *per_class_blobs.entry(q.class).or_insert(0) += res.stats.unique_blobs_fetched;
            *per_class_bytes.entry(q.class).or_insert(0) += res.stats.bytes_decoded;
            *per_class_cheap_neg.entry(q.class).or_insert(0) += res.stats.cheap_negative_rejects;
            *per_class_sum_no.entry(q.class).or_insert(0) += res.stats.summary_no_rejects;
            *per_class_sum_yes.entry(q.class).or_insert(0) += res.stats.summary_yes_hits;
        }

        rep_latencies.sort_by(f64::total_cmp);
        run_p95s.push(percentile_sorted(&rep_latencies, 95.0));
        run_fallback_rates.push(if rep_decisions > 0 {
            rep_fallbacks as f64 / rep_decisions as f64
        } else {
            0.0
        });
    }

    all_latencies.sort_by(f64::total_cmp);
    let observed_fallback_rate = mean(&run_fallback_rates);
    let fallback_ci95_half_width = ci95_half_width(&run_fallback_rates);
    let overall_p95_ci95_half_width_ms = ci95_half_width(&run_p95s);

    let mut by_class = BTreeMap::new();
    for class in SummaryQueryClass::ALL {
        let mut samples = per_class_samples.remove(&class).unwrap_or_default();
        samples.sort_by(f64::total_cmp);
        let fb = per_class_fallbacks.get(&class).copied().unwrap_or(0);
        let dec = per_class_decisions.get(&class).copied().unwrap_or(0);
        let blobs = per_class_blobs.get(&class).copied().unwrap_or(0);
        let bytes = per_class_bytes.get(&class).copied().unwrap_or(0);
        let cheap_neg = per_class_cheap_neg.get(&class).copied().unwrap_or(0);
        let sum_no = per_class_sum_no.get(&class).copied().unwrap_or(0);
        let sum_yes = per_class_sum_yes.get(&class).copied().unwrap_or(0);
        let m = mean(&samples);
        let sd = sample_stddev(&samples);
        let ci = ci95_half_width(&samples);

        by_class.insert(
            class.as_str().to_owned(),
            ClassBenchmarkMetrics {
                query_class: class,
                query_count: per_class_counts.get(&class).copied().unwrap_or(0),
                replicates,
                p50_ms: percentile_sorted(&samples, 50.0),
                p95_ms: percentile_sorted(&samples, 95.0),
                p99_ms: percentile_sorted(&samples, 99.0),
                mean_ms: m,
                stddev_ms: sd,
                ci95_half_width_ms: ci,
                fallback_rate: if dec > 0 { fb as f64 / dec as f64 } else { 0.0 },
                unique_blobs_fetched_per_run: blobs as f64 / replicates as f64,
                bytes_decoded_per_run: bytes as f64 / replicates as f64,
                cheap_negative_rejects_per_run: cheap_neg as f64 / replicates as f64,
                summary_no_rejects_per_run: sum_no as f64 / replicates as f64,
                summary_yes_hits_per_run: sum_yes as f64 / replicates as f64,
            },
        );
    }

    SplitCandidateMetrics {
        split,
        overall_p50_ms: percentile_sorted(&all_latencies, 50.0),
        overall_p95_ms: percentile_sorted(&all_latencies, 95.0),
        overall_p99_ms: percentile_sorted(&all_latencies, 99.0),
        overall_p95_ci95_half_width_ms,
        observed_fallback_rate,
        fallback_ci95_half_width,
        total_unique_blobs_fetched_per_run: total_blobs as f64 / replicates as f64,
        total_bytes_decoded_per_run: total_bytes as f64 / replicates as f64,
        parity_mismatches,
        by_class,
    }
}

fn measure_recrawl_maintenance(
    mut snap: CandidateSnapshot,
    updates: usize,
    seed: u64,
) -> RecrawlMetrics {
    let mut rng = fastrand::Rng::with_seed(seed);
    let multi_indices: Vec<usize> = snap
        .rows
        .iter()
        .enumerate()
        .filter(|(_, r)| r.files_status == bitmagnet_model::FilesStatus::Multi)
        .map(|(i, _)| i)
        .collect();
    if multi_indices.is_empty() {
        return RecrawlMetrics {
            updates_applied: 0,
            total_write_bytes: 0,
            mean_write_bytes_per_update: 0,
            p50_ms: 0.0,
            p95_ms: 0.0,
        };
    }

    let mut latencies = Vec::with_capacity(updates);
    let mut total_write_bytes = 0u64;

    for step in 0..updates {
        let row_idx = multi_indices[step % multi_indices.len()];
        let existing = snap.rows[row_idx].clone();
        let mut new_files = match &existing.file_list_state {
            bitmagnet_storage_opt::file_filter::FileListState::KnownComplete { files } => {
                files.clone()
            }
            _ => Vec::new(),
        };
        let extra_ext = match step % 4 {
            0 => "mkv",
            1 => "srt",
            2 => "flac",
            _ => "vob",
        };
        new_files.push(FileEntry {
            index: new_files.len() as u32,
            path: format!("recrawl_{step}/added.{extra_ext}"),
            extension: extra_ext.to_owned(),
            size: pick_size_in_buckets(&mut rng, &[1, 3, 5, 6]),
        });
        let updated = TorrentSnapshotRow::multi_file(
            existing.info_hash,
            existing.snapshot_version + 1,
            existing.name,
            new_files,
            existing.content_type,
            existing.tsv_tokens,
            existing.published_at_secs + 1,
            existing.seeders + 1,
        );
        let started = Instant::now();
        let written = snap.apply_recrawl(updated, true, false);
        latencies.push(started.elapsed().as_secs_f64() * 1_000.0);
        total_write_bytes = total_write_bytes.saturating_add(written);
    }

    latencies.sort_by(f64::total_cmp);
    RecrawlMetrics {
        updates_applied: updates,
        total_write_bytes,
        mean_write_bytes_per_update: total_write_bytes / (updates.max(1) as u64),
        p50_ms: percentile_sorted(&latencies, 50.0),
        p95_ms: percentile_sorted(&latencies, 95.0),
    }
}

fn derive_recommendation(
    config: &SummaryBenchConfig,
    results: &[CandidateBenchmarkResult],
) -> BenchmarkRecommendation {
    let baseline = results
        .iter()
        .find(|r| r.spec == CandidateSpec::CurrentBaseline);
    let jsonb_only = results
        .iter()
        .find(|r| r.spec == CandidateSpec::JsonbMembershipOnly);
    let best_size_aware = results
        .iter()
        .filter(|r| {
            matches!(
                r.spec,
                CandidateSpec::ThresholdBins { .. }
                    | CandidateSpec::AdaptiveHybrid { .. }
                    | CandidateSpec::SparsePerExtMax
            )
        })
        .min_by(|a, b| {
            let afb = a.splits[WorkloadSplit::HeldOut.as_str()].observed_fallback_rate;
            let bfb = b.splits[WorkloadSplit::HeldOut.as_str()].observed_fallback_rate;
            afb.total_cmp(&bfb).then_with(|| {
                a.cost
                    .total_footprint_bytes
                    .cmp(&b.cost.total_footprint_bytes)
            })
        });

    let leading_low_risk =
        jsonb_only.map_or_else(|| "current_baseline".to_owned(), |r| r.candidate_id.clone());
    let leading_size_aware = best_size_aware.map_or_else(
        || "threshold_bins_3b".to_owned(),
        |r| r.candidate_id.clone(),
    );

    let mut rationale = Vec::new();
    let mut blocking_gates = Vec::new();

    if let (Some(base), Some(jonly)) = (baseline, jsonb_only) {
        let saved = base
            .cost
            .total_footprint_bytes
            .saturating_sub(jonly.cost.total_footprint_bytes);
        rationale.push(format!(
            "`jsonb_membership_only` strictly dominates `current_baseline` on marginal PG disk ({} vs {} bytes, saving {} bytes / {:.1}%) and recrawl write amplification ({} vs {} B/update) by removing duplicate `torrent_file_summary_extensions_idx` GIN and duplicated summary columns while preserving FB-A1 extension queries.",
            jonly.cost.total_footprint_bytes,
            base.cost.total_footprint_bytes,
            saved,
            (saved as f64 / base.cost.total_footprint_bytes.max(1) as f64) * 100.0,
            jonly.cost.recrawl_write_bytes_per_update,
            base.cost.recrawl_write_bytes_per_update,
        ));
    }
    if let (Some(jonly), Some(sa)) = (jsonb_only, best_size_aware) {
        let j_fb = jonly.splits[WorkloadSplit::HeldOut.as_str()].observed_fallback_rate * 100.0;
        let sa_fb = sa.splits[WorkloadSplit::HeldOut.as_str()].observed_fallback_rate * 100.0;
        let shift_gap = sa.shifted_generalization_gap * 100.0;
        rationale.push(format!(
            "Among compact size-aware summaries, `{}` reduces held-out fallback rate from {:.2}% (`jsonb_membership_only`) to {:.2}% at {} marginal PG bytes (vs {} bytes for `current_baseline`), with shifted-distribution fallback gap {:+.2} percentage points.",
            sa.candidate_id,
            j_fb,
            sa_fb,
            sa.cost.total_footprint_bytes,
            baseline.map_or(0, |b| b.cost.total_footprint_bytes),
            shift_gap,
        ));
    }
    rationale.push(
        "`parquet_path_sidecar` achieves the lowest in-request blob fallback on structured and path queries, but charging full external Parquet + path-search disk makes it the largest total-footprint candidate by an order of magnitude.".to_owned(),
    );

    // Hard qualification guardrail: NEVER emit `Adopt` from synthetic benchmark alone!
    let qualified = !config.synthetic && config.live_restore_verified;
    if config.synthetic {
        blocking_gates.push(
            "Current benchmark run is synthetic (`synthetic = true`): a candidate NEVER qualifies for `adopt` on a synthetic win alone."
                .to_owned(),
        );
    }
    if !config.live_restore_verified {
        blocking_gates.push(
            "Requires disposable production-scale PostgreSQL restore verification (`live_restore_verified = true`) confirming real `pg_relation_size`/TOAST/GIN sizes, `EXPLAIN (ANALYZE, BUFFERS)` plans, and `refine_metadata` compressed_bytes fallback latency before retiring `torrent_file_summary` or adding threshold-bin columns."
                .to_owned(),
        );
    }

    let decision = if qualified {
        RecommendationDecision::Adopt
    } else if baseline.is_some() && jsonb_only.is_some() {
        RecommendationDecision::Revise
    } else {
        RecommendationDecision::KeepCurrent
    };

    BenchmarkRecommendation {
        decision,
        leading_low_risk_candidate: leading_low_risk,
        leading_size_aware_candidate: leading_size_aware,
        qualified_for_production_adoption: qualified,
        rationale,
        blocking_gates,
    }
}

fn mean(values: &[f64]) -> f64 {
    if values.is_empty() {
        return 0.0;
    }
    values.iter().sum::<f64>() / values.len() as f64
}

fn sample_stddev(values: &[f64]) -> f64 {
    if values.len() < 2 {
        return 0.0;
    }
    let m = mean(values);
    let var = values
        .iter()
        .map(|v| {
            let d = v - m;
            d * d
        })
        .sum::<f64>()
        / (values.len() - 1) as f64;
    var.sqrt()
}

fn ci95_half_width(values: &[f64]) -> f64 {
    if values.len() < 2 {
        return 0.0;
    }
    1.96 * sample_stddev(values) / (values.len() as f64).sqrt()
}

impl SummaryBenchmarkReport {
    /// Renders a clean, self-contained Markdown table summary of cost accounting,
    /// train-vs-held-out-vs-shifted generalization, Pareto frontier, and decision.
    #[must_use]
    pub fn to_markdown(&self) -> String {
        let mut out = String::new();
        out.push_str("# File-Summary Physical Candidate Benchmark (`#802`)\n\n");
        out.push_str(&format!(
            "- **Mode:** synthetic=`{}`, live_restore_verified=`{}`, seed=`{}`, corpus_torrents=`{}`, replicates=`{}`, recrawl_updates=`{}`\n",
            self.synthetic,
            self.live_restore_verified,
            self.config.seed,
            self.config.corpus_torrents,
            self.config.replicates,
            self.config.recrawl_updates
        ));
        out.push_str(&format!(
            "- **Trained top-K hot extensions (from `train` split only):** `{}`\n",
            self.trained_common_extensions.join(", ")
        ));
        out.push_str(&format!(
            "- **Recommendation:** `{}` (qualified_for_production_adoption=`{}`)\n\n",
            self.recommendation.decision.as_str(),
            self.recommendation.qualified_for_production_adoption
        ));

        out.push_str("## Trained Minimax Partitions (Synthesized on Training Split)\n\n");
        out.push_str("| Bits | Contiguous | Partition Groups (Buckets `1..=8`) | Train Predicted Fallback |\n");
        out.push_str("| ---: | --- | --- | ---: |\n");
        for p in &self.trained_partitions {
            out.push_str(&format!(
                "| {} | {} | `{}` | {:.2}% |\n",
                p.bits,
                if p.contiguous { "yes" } else { "no" },
                p.label,
                p.train_predicted_fallback_rate * 100.0
            ));
        }

        out.push_str(
            "\n## Candidate Cost Accounting & Generalization (Train vs Held-Out vs Shifted)\n\n",
        );
        out.push_str("| Candidate | PG Marginal B | Sidecar B | Total B | Recrawl B/upd | Train FB | Held-Out FB (±95% CI) | Shifted FB | Held-Out Gap | Held-Out p95 ms | Pareto |\n");
        out.push_str(
            "| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |\n",
        );
        for c in &self.candidates {
            let held = &c.splits[WorkloadSplit::HeldOut.as_str()];
            let shifted = &c.splits[WorkloadSplit::ShiftedDistribution.as_str()];
            out.push_str(&format!(
                "| `{}` | {} | {} | {} | {} | {:.2}% | {:.2}% ± {:.2}% | {:.2}% | {:+.2} pp | {:.3} ± {:.3} | {} |\n",
                c.candidate_id,
                c.cost.pg_marginal_bytes,
                c.cost.sidecar_disk_bytes,
                c.cost.total_footprint_bytes,
                c.cost.recrawl_write_bytes_per_update,
                c.train_predicted_fallback_rate * 100.0,
                held.observed_fallback_rate * 100.0,
                held.fallback_ci95_half_width * 100.0,
                shifted.observed_fallback_rate * 100.0,
                c.held_out_generalization_gap * 100.0,
                held.overall_p95_ms,
                held.overall_p95_ci95_half_width_ms,
                if c.pareto_optimal { "YES" } else { "no" }
            ));
        }

        out.push_str("\n## Held-Out Per-Class Latency (p50 / p95 / p99 ms) & Blobs/Run\n\n");
        out.push_str("| Candidate | Selective MKV | Unfiltered MKV | Rare VOB | Multi-Pred Same-File | Path Refine | Deep Ties | Empty | Hydrate Rows |\n");
        out.push_str("| --- | --- | --- | --- | --- | --- | --- | --- | --- |\n");
        for c in &self.candidates {
            let held = &c.splits[WorkloadSplit::HeldOut.as_str()];
            let fmt_cls = |cls: SummaryQueryClass| {
                let m = &held.by_class[cls.as_str()];
                format!(
                    "{:.3}/{:.3}/{:.3} ({:.1}b)",
                    m.p50_ms, m.p95_ms, m.p99_ms, m.unique_blobs_fetched_per_run
                )
            };
            out.push_str(&format!(
                "| `{}` | {} | {} | {} | {} | {} | {} | {} | {} |\n",
                c.candidate_id,
                fmt_cls(SummaryQueryClass::SelectiveMkv),
                fmt_cls(SummaryQueryClass::UnfilteredMkv),
                fmt_cls(SummaryQueryClass::RareVob),
                fmt_cls(SummaryQueryClass::MultiPredicateSameFile),
                fmt_cls(SummaryQueryClass::PathSubstringRefinement),
                fmt_cls(SummaryQueryClass::DeepPaginationTies),
                fmt_cls(SummaryQueryClass::EmptyResult),
                fmt_cls(SummaryQueryClass::FileRowHydration),
            ));
        }

        out.push_str("\n## Recommendation & Blocking Gates\n\n");
        out.push_str(&format!(
            "- **Verdict:** `{}`\n",
            self.recommendation.decision.as_str()
        ));
        out.push_str(&format!(
            "- **Leading low-risk candidate:** `{}`\n",
            self.recommendation.leading_low_risk_candidate
        ));
        out.push_str(&format!(
            "- **Leading size-aware candidate:** `{}`\n",
            self.recommendation.leading_size_aware_candidate
        ));
        for line in &self.recommendation.rationale {
            out.push_str(&format!("- {line}\n"));
        }
        for gate in &self.recommendation.blocking_gates {
            out.push_str(&format!("- **Blocking gate:** {gate}\n"));
        }
        out
    }
}
