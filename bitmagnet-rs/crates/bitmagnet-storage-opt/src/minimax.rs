//! Exact 4,140-design × 256-subset × 36-interval = 38,154,240-case minimax
//! experiment and negative-control witnesses (`dashed/bitmagnet#797`).
//!
//! Zero hardcoded expected optima: every Bell(8) = 4,140 set partition
//! (contiguous and noncontiguous) is enumerated from scratch via restricted
//! growth strings, cross-checked against both an independent full-list scan and
//! indistinguishable-summary equivalence classes, and ranked using exact
//! reduced `u128` rationals.

use std::cmp::Ordering;
use std::collections::BTreeSet;
use std::fmt;

use serde::{Deserialize, Serialize};

use crate::file_filter::{
    bitmask_occupancy, decide_bitmask, eval_full_list, BitmaskDecision, FileEntry, FileFilterQuery,
    FileListState, OracleOutcome, SizeInterval,
};

/// Domain size for the bounded minimax experiment (`{1, 2, ..., 8}`).
pub const DOMAIN_SIZE: u8 = 8;

/// Expected Bell(8) partition count (verified independently by enumeration).
pub const BELL_8: usize = 4_140;

/// Number of subsets of `{1..=8}` (`2^8 = 256`, including empty).
pub const SUBSET_COUNT: usize = 256;

/// Number of nonempty inclusive intervals `[lo, hi]` with `1 <= lo <= hi <= 8`.
pub const INTERVAL_COUNT: usize = 36;

/// Total `(design, subset, interval)` cases evaluated (`4,140 * 256 * 36`).
pub const TOTAL_CASES: u64 = 38_154_240;

/// Exact reduced non-negative rational number (`num / den`, `den > 0`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Rational {
    pub num: u128,
    pub den: u128,
}

impl Rational {
    /// Constructs a reduced rational `num / den`.
    ///
    /// # Panics
    ///
    /// Panics if `den == 0`.
    #[must_use]
    pub const fn new(num: u128, den: u128) -> Self {
        assert!(den > 0, "rational denominator must be positive");
        if num == 0 {
            return Self { num: 0, den: 1 };
        }
        let g = gcd(num, den);
        Self {
            num: num / g,
            den: den / g,
        }
    }

    /// Formats `self * 100` as a rounded decimal percentage string with
    /// `decimals` fractional digits using pure integer arithmetic.
    #[must_use]
    pub(crate) fn to_percent_string(self, decimals: u32) -> String {
        let scale = 10u128.pow(decimals);
        let scaled_num = self.num * 100 * scale;
        // Round half up: (2 * scaled_num + den) / (2 * den)
        let rounded = (scaled_num * 2 + self.den) / (self.den * 2);
        let whole = rounded / scale;
        let frac = rounded % scale;
        if decimals == 0 {
            format!("{whole}%")
        } else {
            format!("{whole}.{frac:0width$}%", width = decimals as usize)
        }
    }
}

impl Ord for Rational {
    fn cmp(&self, other: &Self) -> Ordering {
        (self.num * other.den).cmp(&(other.num * self.den))
    }
}

impl PartialOrd for Rational {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl fmt::Display for Rational {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}/{}", self.num, self.den)
    }
}

const fn gcd(mut a: u128, mut b: u128) -> u128 {
    while b != 0 {
        let r = a % b;
        a = b;
        b = r;
    }
    a
}

/// Bitmask representation of a set partition of `{1..=n}` (`n <= 8`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct MaskPartition {
    pub n: u8,
    pub k: u8,
    pub groups: [u8; 8],
}

impl MaskPartition {
    /// Returns true iff every group in the partition is a contiguous range
    /// `[a..=b]` (i.e. a single run of consecutive 1-bits).
    #[must_use]
    pub const fn is_contiguous(&self) -> bool {
        let mut i = 0usize;
        while i < self.k as usize {
            let g = self.groups[i];
            if g == 0 {
                return false;
            }
            let shifted = g >> g.trailing_zeros();
            if (shifted & shifted.wrapping_add(1)) != 0 {
                return false;
            }
            i += 1;
        }
        true
    }

    /// Converts the partition into 1-indexed sorted size groups (e.g.
    /// `[[1, 2, 7, 8], [3, 4], [5, 6]]`).
    #[must_use]
    pub fn groups_1_based(&self) -> Vec<Vec<u8>> {
        let mut out = Vec::with_capacity(self.k as usize);
        for i in 0..self.k as usize {
            let mask = self.groups[i];
            let mut elems = Vec::new();
            for bit in 0..self.n {
                if (mask & (1u8 << bit)) != 0 {
                    elems.push(bit + 1);
                }
            }
            out.push(elems);
        }
        out
    }

    /// Human-readable canonical notation, e.g. `{1,2,7,8}, {3,4}, {5,6}`.
    #[must_use]
    pub(crate) fn format_groups(&self) -> String {
        self.groups_1_based()
            .into_iter()
            .map(|g| {
                let inner = g
                    .into_iter()
                    .map(|v| v.to_string())
                    .collect::<Vec<_>>()
                    .join(",");
                format!("{{{inner}}}")
            })
            .collect::<Vec<_>>()
            .join(", ")
    }
}

/// Enumerates every set partition of `{1..=n}` (`1 <= n <= 8`) exactly once in
/// canonical restricted-growth-string order.
///
/// # Panics
///
/// Panics if `n == 0` or `n > 8`.
#[must_use]
pub fn enumerate_partitions(n: u8) -> Vec<MaskPartition> {
    assert!((1..=8).contains(&n), "n must be in 1..=8");
    let mut results = Vec::new();
    let mut rgs = [0u8; 8];

    fn backtrack(
        pos: usize,
        n: usize,
        next_group: u8,
        rgs: &mut [u8; 8],
        out: &mut Vec<MaskPartition>,
    ) {
        if pos == n {
            let mut groups = [0u8; 8];
            for (elem, &g) in rgs.iter().enumerate().take(n) {
                groups[g as usize] |= 1u8 << elem;
            }
            out.push(MaskPartition {
                n: n as u8,
                k: next_group,
                groups,
            });
            return;
        }
        for g in 0..next_group {
            rgs[pos] = g;
            backtrack(pos + 1, n, next_group, rgs, out);
        }
        rgs[pos] = next_group;
        backtrack(pos + 1, n, next_group + 1, rgs, out);
    }

    rgs[0] = 0;
    backtrack(1, n as usize, 1, &mut rgs, &mut results);
    results
}

/// An inclusive query interval `[lo, hi]` (`1 <= lo <= hi <= 8`) together with
/// its 8-bit mask and weights under Workload A and Workload B.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WeightedInterval {
    pub lo: u8,
    pub hi: u8,
    pub mask: u8,
    pub weight_a: u64,
    pub weight_b: u64,
}

/// Returns all 36 nonempty inclusive intervals over `{1..=8}` with Workload A
/// (uniform weight 1) and Workload B (`[1,1]`, `[2,4]`, `[5,8]` weighted 20;
/// remaining 33 weighted 1).
#[must_use]
pub fn workload_intervals() -> Vec<WeightedInterval> {
    let mut intervals = Vec::with_capacity(INTERVAL_COUNT);
    for lo in 1..=DOMAIN_SIZE {
        for hi in lo..=DOMAIN_SIZE {
            let mut mask = 0u8;
            for v in lo..=hi {
                mask |= 1u8 << (v - 1);
            }
            let weight_a = 1;
            let weight_b = match (lo, hi) {
                (1, 1) | (2, 4) | (5, 8) => 20,
                _ => 1,
            };
            intervals.push(WeightedInterval {
                lo,
                hi,
                mask,
                weight_a,
                weight_b,
            });
        }
    }
    intervals
}

/// Evaluation metrics for a single partition design.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DesignScore {
    pub bits: u8,
    pub contiguous: bool,
    pub groups: Vec<Vec<u8>>,
    pub label: String,
    pub fallback_a: Rational,
    pub fallback_a_percent: String,
    pub fallback_b: Rational,
    pub fallback_b_percent: String,
    pub worst_fallback: Rational,
    pub worst_fallback_percent: String,
}

/// Pareto-optimal `(fallback_A, fallback_B)` point with all witness partitions
/// attaining that exact pair.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ParetoPoint {
    pub bits: u8,
    pub fallback_a: Rational,
    pub fallback_a_percent: String,
    pub fallback_b: Rational,
    pub fallback_b_percent: String,
    pub worst_fallback: Rational,
    pub worst_fallback_percent: String,
    pub witnesses: Vec<DesignScore>,
}

/// Summary of the exact minimax optimum and Pareto frontier at one bit budget.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BudgetSummary {
    pub bits: u8,
    pub total_designs: usize,
    pub contiguous_designs: usize,
    pub minimax_worst_fallback: Rational,
    pub minimax_worst_fallback_percent: String,
    pub minimax_ties: Vec<DesignScore>,
    pub contiguous_minimax_worst_fallback: Rational,
    pub contiguous_minimax_worst_fallback_percent: String,
    pub contiguous_minimax_ties: Vec<DesignScore>,
    pub pareto_frontier: Vec<ParetoPoint>,
}

/// Complete, reproducible report of the exact 38,154,240-case experiment.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MinimaxReport {
    pub domain_size: u8,
    pub partition_count: usize,
    pub subset_count: usize,
    pub interval_count: usize,
    pub total_cases: u64,
    pub workload_a_total_weight: u64,
    pub workload_b_total_weight: u64,
    pub incorrect_definitive_answers: u64,
    pub unnecessary_fallbacks: u64,
    pub missed_fallbacks: u64,
    pub by_budget: Vec<BudgetSummary>,
    pub global_pareto_frontier: Vec<ParetoPoint>,
}

impl MinimaxReport {
    /// Formats a concise, publication-ready Markdown summary table with exact
    /// fractions, decimal percentages, all ties, and contiguous comparisons.
    #[must_use]
    pub fn to_markdown(&self) -> String {
        let mut out = String::new();
        out.push_str("# Exact 4,140-Design × 256-Subset × 36-Interval Minimax Report (#797)\n\n");
        out.push_str(&format!(
            "- Domain: `1..={}` (`{}` subsets, `{}` nonempty inclusive intervals)\n",
            self.domain_size, self.subset_count, self.interval_count
        ));
        out.push_str(&format!(
            "- Partitions enumerated: `{}` (`Bell(8)`) — total cases verified: `{}`\n",
            self.partition_count, self.total_cases
        ));
        out.push_str(&format!(
            "- Cross-check: `{}` incorrect definitive answers, `{}` unnecessary fallbacks, `{}` missed fallbacks\n\n",
            self.incorrect_definitive_answers, self.unnecessary_fallbacks, self.missed_fallbacks
        ));
        out.push_str("| Bits | Designs (Contig) | Minimax Worst | Ties | Unrestricted Optimum(s) | Contiguous Minimax | Contig Optimum(s) |\n");
        out.push_str("| ---: | ---: | ---: | ---: | --- | ---: | --- |\n");
        for b in &self.by_budget {
            let best_labels = b
                .minimax_ties
                .iter()
                .map(|d| {
                    format!(
                        "`{}` (A={}, B={})",
                        d.label, d.fallback_a_percent, d.fallback_b_percent
                    )
                })
                .collect::<Vec<_>>()
                .join("; ");
            let contig_labels = b
                .contiguous_minimax_ties
                .iter()
                .map(|d| {
                    format!(
                        "`{}` (A={}, B={})",
                        d.label, d.fallback_a_percent, d.fallback_b_percent
                    )
                })
                .collect::<Vec<_>>()
                .join("; ");
            out.push_str(&format!(
                "| {} | {} ({}) | `{}` ({}) | {} | {} | `{}` ({}) | {} |\n",
                b.bits,
                b.total_designs,
                b.contiguous_designs,
                b.minimax_worst_fallback,
                b.minimax_worst_fallback_percent,
                b.minimax_ties.len(),
                best_labels,
                b.contiguous_minimax_worst_fallback,
                b.contiguous_minimax_worst_fallback_percent,
                contig_labels,
            ));
        }
        out
    }
}

fn pareto_for_scores(bits: u8, scores: &[DesignScore]) -> Vec<ParetoPoint> {
    // A point (a1, b1) dominates (a2, b2) iff a1 <= a2 && b1 <= b2 && (a1, b1) != (a2, b2).
    let mut unique_pairs: BTreeSet<(Rational, Rational)> = BTreeSet::new();
    for s in scores {
        unique_pairs.insert((s.fallback_a, s.fallback_b));
    }

    let mut frontier = Vec::new();
    for &(fa, fb) in &unique_pairs {
        let dominated = unique_pairs
            .iter()
            .any(|&(oa, ob)| oa <= fa && ob <= fb && (oa < fa || ob < fb));
        if !dominated {
            let witnesses: Vec<DesignScore> = scores
                .iter()
                .filter(|s| s.fallback_a == fa && s.fallback_b == fb)
                .cloned()
                .collect();
            let worst = if fa >= fb { fa } else { fb };
            frontier.push(ParetoPoint {
                bits,
                fallback_a: fa,
                fallback_a_percent: fa.to_percent_string(4),
                fallback_b: fb,
                fallback_b_percent: fb.to_percent_string(4),
                worst_fallback: worst,
                worst_fallback_percent: worst.to_percent_string(4),
                witnesses,
            });
        }
    }
    frontier
}

/// Runs the complete, unapproximated 4,140-design × 256-subset × 36-interval
/// minimax experiment and cross-checks every single one of the 38,154,240 cases
/// against both the independent full-list scan and equivalence-class grouping.
#[must_use]
pub fn run_minimax_experiment() -> MinimaxReport {
    let partitions = enumerate_partitions(DOMAIN_SIZE);
    let intervals = workload_intervals();
    let total_weight_a: u64 = intervals.iter().map(|iv| iv.weight_a).sum();
    let total_weight_b: u64 = intervals.iter().map(|iv| iv.weight_b).sum();
    let den_a = u128::from(total_weight_a) * (SUBSET_COUNT as u128);
    let den_b = u128::from(total_weight_b) * (SUBSET_COUNT as u128);

    let mut total_cases = 0u64;
    let mut incorrect_definitive = 0u64;
    let mut unnecessary_fallbacks = 0u64;
    let mut missed_fallbacks = 0u64;

    let mut all_scores: Vec<DesignScore> = Vec::with_capacity(partitions.len());

    // Precompute occupancy lookup table per partition to keep the 38.15M
    // evaluation + full equivalence-class cross-check fast even in debug builds.
    let mut occ_table = [0u8; SUBSET_COUNT];
    let mut seen_true = [false; SUBSET_COUNT];
    let mut seen_false = [false; SUBSET_COUNT];

    for part in &partitions {
        let k = part.k as usize;
        let occ_states = 1usize << k;

        for (subset, slot) in occ_table.iter_mut().enumerate() {
            *slot = bitmask_occupancy(&part.groups, k, subset as u8);
        }

        let mut weighted_unk_a = 0u128;
        let mut weighted_unk_b = 0u128;

        for iv in &intervals {
            seen_true[..occ_states].fill(false);
            seen_false[..occ_states].fill(false);

            // Pass 1: independent exhaustive full-list scan grouped by summary.
            for (subset, &occ) in occ_table.iter().enumerate() {
                let full = ((subset as u8) & iv.mask) != 0;
                if full {
                    seen_true[occ as usize] = true;
                } else {
                    seen_false[occ as usize] = true;
                }
            }

            // Pass 2: evaluate tri-state rule for every (subset, interval) and
            // cross-check against BOTH full scan AND equivalence-class ambiguity.
            let mut unk_count_for_iv = 0u64;
            for (subset, &occ) in occ_table.iter().enumerate() {
                total_cases += 1;
                let full = ((subset as u8) & iv.mask) != 0;
                let decision = decide_bitmask(&part.groups, k, occ, iv.mask);
                let ambiguous = seen_true[occ as usize] && seen_false[occ as usize];

                match decision {
                    BitmaskDecision::Yes => {
                        if !full {
                            incorrect_definitive += 1;
                        }
                        if ambiguous {
                            missed_fallbacks += 1;
                        }
                    }
                    BitmaskDecision::No => {
                        if full {
                            incorrect_definitive += 1;
                        }
                        if ambiguous {
                            missed_fallbacks += 1;
                        }
                    }
                    BitmaskDecision::Unknown => {
                        unk_count_for_iv += 1;
                        if !ambiguous {
                            unnecessary_fallbacks += 1;
                        }
                    }
                }
            }

            weighted_unk_a += u128::from(unk_count_for_iv) * u128::from(iv.weight_a);
            weighted_unk_b += u128::from(unk_count_for_iv) * u128::from(iv.weight_b);
        }

        let fallback_a = Rational::new(weighted_unk_a, den_a);
        let fallback_b = Rational::new(weighted_unk_b, den_b);
        let worst = if fallback_a >= fallback_b {
            fallback_a
        } else {
            fallback_b
        };

        all_scores.push(DesignScore {
            bits: part.k,
            contiguous: part.is_contiguous(),
            groups: part.groups_1_based(),
            label: part.format_groups(),
            fallback_a,
            fallback_a_percent: fallback_a.to_percent_string(4),
            fallback_b,
            fallback_b_percent: fallback_b.to_percent_string(4),
            worst_fallback: worst,
            worst_fallback_percent: worst.to_percent_string(4),
        });
    }

    let mut by_budget = Vec::with_capacity(DOMAIN_SIZE as usize);
    for bits in 1..=DOMAIN_SIZE {
        let bucket: Vec<DesignScore> = all_scores
            .iter()
            .filter(|s| s.bits == bits)
            .cloned()
            .collect();
        let contig_bucket: Vec<DesignScore> =
            bucket.iter().filter(|s| s.contiguous).cloned().collect();

        let best_worst = bucket
            .iter()
            .map(|s| s.worst_fallback)
            .min()
            .expect("each bit budget 1..=8 has at least one partition");
        let mut minimax_ties: Vec<DesignScore> = bucket
            .iter()
            .filter(|s| s.worst_fallback == best_worst)
            .cloned()
            .collect();
        minimax_ties.sort_by(|a, b| a.label.cmp(&b.label));

        let best_contig_worst = contig_bucket
            .iter()
            .map(|s| s.worst_fallback)
            .min()
            .expect("each bit budget 1..=8 has at least one contiguous partition");
        let mut contiguous_minimax_ties: Vec<DesignScore> = contig_bucket
            .iter()
            .filter(|s| s.worst_fallback == best_contig_worst)
            .cloned()
            .collect();
        contiguous_minimax_ties.sort_by(|a, b| a.label.cmp(&b.label));

        let pareto_frontier = pareto_for_scores(bits, &bucket);

        by_budget.push(BudgetSummary {
            bits,
            total_designs: bucket.len(),
            contiguous_designs: contig_bucket.len(),
            minimax_worst_fallback: best_worst,
            minimax_worst_fallback_percent: best_worst.to_percent_string(4),
            minimax_ties,
            contiguous_minimax_worst_fallback: best_contig_worst,
            contiguous_minimax_worst_fallback_percent: best_contig_worst.to_percent_string(4),
            contiguous_minimax_ties,
            pareto_frontier,
        });
    }

    // Global Pareto frontier over `(bits, fallback_A, fallback_B)`.
    let mut global_candidates: Vec<ParetoPoint> = by_budget
        .iter()
        .flat_map(|b| b.pareto_frontier.iter().cloned())
        .collect();
    let global_pareto_frontier = global_candidates
        .drain(..)
        .filter(|pt| {
            !by_budget
                .iter()
                .flat_map(|b| b.pareto_frontier.iter())
                .any(|other| {
                    other.bits <= pt.bits
                        && other.fallback_a <= pt.fallback_a
                        && other.fallback_b <= pt.fallback_b
                        && (other.bits < pt.bits
                            || other.fallback_a < pt.fallback_a
                            || other.fallback_b < pt.fallback_b)
                })
        })
        .collect();

    MinimaxReport {
        domain_size: DOMAIN_SIZE,
        partition_count: partitions.len(),
        subset_count: SUBSET_COUNT,
        interval_count: INTERVAL_COUNT,
        total_cases,
        workload_a_total_weight: total_weight_a,
        workload_b_total_weight: total_weight_b,
        incorrect_definitive_answers: incorrect_definitive,
        unnecessary_fallbacks,
        missed_fallbacks,
        by_budget,
        global_pareto_frontier,
    }
}

/// Negative control #1 (#797): `count + total + min + max` cannot distinguish
/// `[1, 3, 7, 9]` from `[1, 4, 6, 9]`, which give opposite answers on `[4, 6]`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CountSumMinMaxWitness {
    pub set_a: Vec<u64>,
    pub set_b: Vec<u64>,
    pub query: SizeInterval,
    pub shared_count: usize,
    pub shared_sum: u64,
    pub shared_min: Option<u64>,
    pub shared_max: Option<u64>,
    pub answer_a: bool,
    pub answer_b: bool,
}

/// Evaluates and returns the exact `count + sum + min + max` insufficiency witness.
#[must_use]
pub fn counterexample_count_sum_min_max() -> CountSumMinMaxWitness {
    let set_a = vec![1, 3, 7, 9];
    let set_b = vec![1, 4, 6, 9];
    let query = SizeInterval::new(4, 6).expect("4 <= 6");

    let count_a = set_a.len();
    let count_b = set_b.len();
    let sum_a: u64 = set_a.iter().sum();
    let sum_b: u64 = set_b.iter().sum();
    let min_a = set_a.iter().copied().min();
    let min_b = set_b.iter().copied().min();
    let max_a = set_a.iter().copied().max();
    let max_b = set_b.iter().copied().max();

    assert_eq!(count_a, count_b);
    assert_eq!(sum_a, sum_b);
    assert_eq!(min_a, min_b);
    assert_eq!(max_a, max_b);

    let answer_a = set_a.iter().any(|&s| query.contains(s));
    let answer_b = set_b.iter().any(|&s| query.contains(s));

    CountSumMinMaxWitness {
        set_a,
        set_b,
        query,
        shared_count: count_a,
        shared_sum: sum_a,
        shared_min: min_a,
        shared_max: max_a,
        answer_a,
        answer_b,
    }
}

/// Negative control #2 (#794, #797): a small `.mkv` (`size=1`) plus a large
/// `.zip` (`size=100`) must NOT satisfy an `.mkv` lower-bound query `>= 50`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CrossFileWitness {
    pub files: Vec<FileEntry>,
    pub query: FileFilterQuery,
    pub outcome: OracleOutcome,
}

/// Evaluates and returns the exact cross-file false-positive rejection witness.
#[must_use]
pub fn counterexample_cross_file_ext_size() -> CrossFileWitness {
    let files = vec![
        FileEntry {
            index: 0,
            path: "sample/small.mkv".to_owned(),
            extension: "mkv".to_owned(),
            size: 1,
        },
        FileEntry {
            index: 1,
            path: "archive/big.zip".to_owned(),
            extension: "zip".to_owned(),
            size: 100,
        },
    ];
    let query = FileFilterQuery {
        extension: "mkv".to_owned(),
        interval: SizeInterval::at_least(50),
    };
    let outcome = eval_full_list(
        &FileListState::KnownComplete {
            files: files.clone(),
        },
        &query,
    );
    CrossFileWitness {
        files,
        query,
        outcome,
    }
}
