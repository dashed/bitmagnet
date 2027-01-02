//! Multi-objective constrained storage optimization, Pareto frontier,
//! balanced minimax, independent exhaustive reference, exact branch-and-bound
//! with admissible lower bounds, and Z3 SMT-LIB2 Optimize cross-check
//! (`dashed/bitmagnet#796`).

use std::collections::{BTreeMap, BTreeSet};
use std::io::Write;
use std::process::{Command, Stdio};

use serde::{Deserialize, Serialize};

use crate::design::{
    CandidateMetrics, DataPlacement, IndexChoice, MetadataRepresentation, StorageDesign,
    TRACKED_QUERY_CLASSES,
};
use crate::minimax::Rational;

/// Fixed precision scale (`10^9`, parts per billion) used to combine normalized
/// positive-denominator ratios across workload dimensions without `u128`
/// denominator overflow while preserving exact monotonicity and antitonicity.
const RATIO_SCALE: u128 = 1_000_000_000;

/// Exact rational uncertainty interval `[optimistic, conservative]` (`lo <= hi`),
/// where all objectives are oriented so smaller is better.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct RationalInterval {
    pub lo: Rational,
    pub hi: Rational,
}

impl RationalInterval {
    /// Reports whether `[self.lo, self.hi]` overlaps `[other.lo, other.hi]`.
    #[must_use]
    pub(crate) fn overlaps(self, other: Self) -> bool {
        self.lo <= other.hi && other.lo <= self.hi
    }
}

/// Computes exact normalized cost ratio `candidate / baseline` for minimization
/// metrics (smaller is better).
///
/// # Panics
///
/// Panics if `baseline == 0`.
#[must_use]
pub const fn normalized_cost_ratio(candidate: u64, baseline: u64) -> Rational {
    assert!(baseline > 0, "normalization baseline must be positive");
    Rational::new(candidate as u128, baseline as u128)
}

/// Computes exact normalized throughput penalty `baseline / candidate` for
/// maximization metrics (higher candidate throughput -> strictly smaller penalty).
///
/// # Panics
///
/// Panics if `candidate == 0`.
#[must_use]
pub const fn normalized_throughput_penalty(candidate_tput: u64, baseline_tput: u64) -> Rational {
    assert!(candidate_tput > 0, "candidate throughput must be positive");
    Rational::new(baseline_tput as u128, candidate_tput as u128)
}

/// Scaled integer ratio `ceil(num * RATIO_SCALE / den)` for conservative bounds
/// (preserves exact monotonicity in `num` and antitonicity in `den`).
const fn scaled_ratio_ceil(num: u64, den: u64) -> u128 {
    assert!(den > 0, "denominator must be strictly positive");
    let n = (num as u128) * RATIO_SCALE;
    let d = den as u128;
    n.div_ceil(d)
}

/// Scaled integer ratio `floor(num * RATIO_SCALE / den)` for optimistic bounds.
const fn scaled_ratio_floor(num: u64, den: u64) -> u128 {
    assert!(den > 0, "denominator must be strictly positive");
    let n = (num as u128) * RATIO_SCALE;
    let d = den as u128;
    n / d
}

/// Strictly positive normalization denominators for balanced minimax and
/// multi-objective scoring.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NormalizationBaseline {
    pub disk_bytes: u64,
    pub peak_disk_bytes: u64,
    pub p95_us: u64,
    pub p99_us: u64,
    pub memory_mib: u64,
    pub wal_bytes_per_commit: u64,
    pub ingest_ops_per_sec: u64,
    pub query_ops_per_sec: u64,
    pub freshness_lag_ms_scale: u64,
}

impl NormalizationBaseline {
    /// Validates that every denominator is strictly positive (`> 0`).
    pub fn validate(&self) -> Result<(), String> {
        let checks = [
            ("disk_bytes", self.disk_bytes),
            ("peak_disk_bytes", self.peak_disk_bytes),
            ("p95_us", self.p95_us),
            ("p99_us", self.p99_us),
            ("memory_mib", self.memory_mib),
            ("wal_bytes_per_commit", self.wal_bytes_per_commit),
            ("ingest_ops_per_sec", self.ingest_ops_per_sec),
            ("query_ops_per_sec", self.query_ops_per_sec),
            ("freshness_lag_ms_scale", self.freshness_lag_ms_scale),
        ];
        for (name, value) in checks {
            if value == 0 {
                return Err(format!(
                    "normalization baseline denominator `{name}` must be strictly positive"
                ));
            }
        }
        Ok(())
    }

    /// Derives a positive normalization baseline directly from the baseline
    /// layout's evaluated metrics.
    #[must_use]
    pub fn from_metrics(metrics: &CandidateMetrics) -> Self {
        Self {
            disk_bytes: metrics.disk.total_persistent_bytes().hi.max(1),
            peak_disk_bytes: metrics.disk.peak_migration_disk_bytes.hi.max(1),
            p95_us: metrics.worst_p95_us().hi.max(1),
            p99_us: metrics.worst_p99_us().hi.max(1),
            memory_mib: metrics.memory_mib.hi.max(1),
            wal_bytes_per_commit: metrics.wal_bytes_per_commit.hi.max(1),
            ingest_ops_per_sec: metrics.ingest_throughput_ops_per_sec.lo.max(1),
            query_ops_per_sec: metrics.query_throughput_ops_per_sec.lo.max(1),
            freshness_lag_ms_scale: metrics.freshness_lag_ms.hi.max(1_000),
        }
    }
}

/// Named workload mix with non-negative integer weights over all cost and
/// throughput dimensions (sum of weights must be positive).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkloadMix {
    pub name: String,
    pub weight_disk: u64,
    pub weight_peak_disk: u64,
    pub weight_p95_latency: u64,
    pub weight_p99_latency: u64,
    pub weight_memory: u64,
    pub weight_wal: u64,
    pub weight_ingest_throughput: u64,
    pub weight_query_throughput: u64,
    pub weight_freshness_lag: u64,
}

impl WorkloadMix {
    /// Total weight across all dimensions.
    #[must_use]
    pub(crate) const fn total_weight(&self) -> u64 {
        self.weight_disk
            + self.weight_peak_disk
            + self.weight_p95_latency
            + self.weight_p99_latency
            + self.weight_memory
            + self.weight_wal
            + self.weight_ingest_throughput
            + self.weight_query_throughput
            + self.weight_freshness_lag
    }

    /// Default set of three diverse workload mixes for balanced minimax:
    /// 1. `disk_constrained`: prioritizes persistent & peak disk
    /// 2. `interactive_query`: prioritizes p95/p99 latency & query throughput
    /// 3. `heavy_ingest_fresh`: prioritizes WAL, ingest throughput, and freshness
    #[must_use]
    pub fn default_mixes() -> Vec<Self> {
        vec![
            Self {
                name: "disk_constrained".to_owned(),
                weight_disk: 40,
                weight_peak_disk: 20,
                weight_p95_latency: 15,
                weight_p99_latency: 5,
                weight_memory: 5,
                weight_wal: 5,
                weight_ingest_throughput: 5,
                weight_query_throughput: 5,
                weight_freshness_lag: 0,
            },
            Self {
                name: "interactive_query".to_owned(),
                weight_disk: 15,
                weight_peak_disk: 5,
                weight_p95_latency: 30,
                weight_p99_latency: 15,
                weight_memory: 5,
                weight_wal: 5,
                weight_ingest_throughput: 5,
                weight_query_throughput: 20,
                weight_freshness_lag: 0,
            },
            Self {
                name: "heavy_ingest_fresh".to_owned(),
                weight_disk: 15,
                weight_peak_disk: 10,
                weight_p95_latency: 10,
                weight_p99_latency: 5,
                weight_memory: 5,
                weight_wal: 20,
                weight_ingest_throughput: 20,
                weight_query_throughput: 5,
                weight_freshness_lag: 10,
            },
        ]
    }
}

/// Hard resource, latency, throughput, WAL, memory, and freshness constraints.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct ConstraintSpec {
    pub max_total_disk_bytes: Option<u64>,
    pub max_peak_disk_bytes: Option<u64>,
    pub max_p95_us_by_class: BTreeMap<String, u64>,
    pub max_p99_us_by_class: BTreeMap<String, u64>,
    pub max_memory_mib: Option<u64>,
    pub max_wal_bytes_per_commit: Option<u64>,
    pub min_ingest_ops_per_sec: Option<u64>,
    pub min_query_ops_per_sec: Option<u64>,
    pub max_freshness_lag_ms: Option<u64>,
}

/// One hard constraint violation on a sound candidate.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConstraintViolation {
    pub constraint_name: String,
    pub observed_value: u64,
    pub limit_value: u64,
    pub unit: String,
}

impl ConstraintSpec {
    /// Checks all hard constraints conservatively against `metrics` (`hi` for
    /// upper bounds, `lo` for throughput lower bounds).
    #[must_use]
    pub fn check_violations(&self, metrics: &CandidateMetrics) -> Vec<ConstraintViolation> {
        let mut violations = Vec::new();
        let total_disk = metrics.disk.total_persistent_bytes().hi;
        if let Some(limit) = self.max_total_disk_bytes {
            if total_disk > limit {
                violations.push(ConstraintViolation {
                    constraint_name: "max_total_disk_bytes".to_owned(),
                    observed_value: total_disk,
                    limit_value: limit,
                    unit: "bytes".to_owned(),
                });
            }
        }
        if let Some(limit) = self.max_peak_disk_bytes {
            let peak = metrics.disk.peak_migration_disk_bytes.hi;
            if peak > limit {
                violations.push(ConstraintViolation {
                    constraint_name: "max_peak_disk_bytes".to_owned(),
                    observed_value: peak,
                    limit_value: limit,
                    unit: "bytes".to_owned(),
                });
            }
        }
        for (class, &limit) in &self.max_p95_us_by_class {
            if let Some(lat) = metrics.latencies_us.get(class) {
                if lat.p95_us.hi > limit {
                    violations.push(ConstraintViolation {
                        constraint_name: format!("max_p95_us:{class}"),
                        observed_value: lat.p95_us.hi,
                        limit_value: limit,
                        unit: "us".to_owned(),
                    });
                }
            }
        }
        for (class, &limit) in &self.max_p99_us_by_class {
            if let Some(lat) = metrics.latencies_us.get(class) {
                if lat.p99_us.hi > limit {
                    violations.push(ConstraintViolation {
                        constraint_name: format!("max_p99_us:{class}"),
                        observed_value: lat.p99_us.hi,
                        limit_value: limit,
                        unit: "us".to_owned(),
                    });
                }
            }
        }
        if let Some(limit) = self.max_memory_mib {
            if metrics.memory_mib.hi > limit {
                violations.push(ConstraintViolation {
                    constraint_name: "max_memory_mib".to_owned(),
                    observed_value: metrics.memory_mib.hi,
                    limit_value: limit,
                    unit: "mib".to_owned(),
                });
            }
        }
        if let Some(limit) = self.max_wal_bytes_per_commit {
            if metrics.wal_bytes_per_commit.hi > limit {
                violations.push(ConstraintViolation {
                    constraint_name: "max_wal_bytes_per_commit".to_owned(),
                    observed_value: metrics.wal_bytes_per_commit.hi,
                    limit_value: limit,
                    unit: "bytes".to_owned(),
                });
            }
        }
        if let Some(floor) = self.min_ingest_ops_per_sec {
            if metrics.ingest_throughput_ops_per_sec.lo < floor {
                violations.push(ConstraintViolation {
                    constraint_name: "min_ingest_ops_per_sec".to_owned(),
                    observed_value: metrics.ingest_throughput_ops_per_sec.lo,
                    limit_value: floor,
                    unit: "ops_per_sec".to_owned(),
                });
            }
        }
        if let Some(floor) = self.min_query_ops_per_sec {
            if metrics.query_throughput_ops_per_sec.lo < floor {
                violations.push(ConstraintViolation {
                    constraint_name: "min_query_ops_per_sec".to_owned(),
                    observed_value: metrics.query_throughput_ops_per_sec.lo,
                    limit_value: floor,
                    unit: "ops_per_sec".to_owned(),
                });
            }
        }
        if let Some(limit) = self.max_freshness_lag_ms {
            if metrics.freshness_lag_ms.hi > limit {
                violations.push(ConstraintViolation {
                    constraint_name: "max_freshness_lag_ms".to_owned(),
                    observed_value: metrics.freshness_lag_ms.hi,
                    limit_value: limit,
                    unit: "ms".to_owned(),
                });
            }
        }
        violations
    }
}

/// The three required optimization policies from `#796`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "policy", rename_all = "snake_case")]
pub enum OptimizationPolicy {
    /// Policy 1: minimize latency + inverse-throughput penalty subject to a hard
    /// disk budget and latency/throughput/resource goals.
    DiskBudgetWithGoals {
        constraints: ConstraintSpec,
        baseline: NormalizationBaseline,
    },
    /// Policy 2: minimize total persistent disk subject to latency, throughput,
    /// memory, WAL, peak-disk, and freshness limits.
    MinDiskUnderLimits {
        constraints: ConstraintSpec,
        baseline: NormalizationBaseline,
    },
    /// Policy 3: minimize the worst normalized cost across workload mixes
    /// (balanced minimax with positive denominators and correct throughput direction).
    BalancedMinimax {
        constraints: ConstraintSpec,
        mixes: Vec<WorkloadMix>,
        baseline: NormalizationBaseline,
    },
}

impl OptimizationPolicy {
    /// Returns the hard constraints attached to this policy.
    #[must_use]
    pub(crate) const fn constraints(&self) -> &ConstraintSpec {
        match self {
            Self::DiskBudgetWithGoals { constraints, .. }
            | Self::MinDiskUnderLimits { constraints, .. }
            | Self::BalancedMinimax { constraints, .. } => constraints,
        }
    }

    /// Returns the normalization baseline attached to this policy.
    #[must_use]
    pub(crate) const fn baseline(&self) -> &NormalizationBaseline {
        match self {
            Self::DiskBudgetWithGoals { baseline, .. }
            | Self::MinDiskUnderLimits { baseline, .. }
            | Self::BalancedMinimax { baseline, .. } => baseline,
        }
    }

    /// Validates all positive denominators and workload mixes.
    pub fn validate(&self) -> Result<(), String> {
        self.baseline().validate()?;
        if let Self::BalancedMinimax { mixes, .. } = self {
            if mixes.is_empty() {
                return Err("balanced_minimax requires at least one workload mix".to_owned());
            }
            for mix in mixes {
                if mix.total_weight() == 0 {
                    return Err(format!(
                        "workload mix `{}` must have strictly positive total weight",
                        mix.name
                    ));
                }
            }
        }
        Ok(())
    }
}

/// Evaluates a single workload mix score interval `[optimistic, conservative]`
/// using exact positive-denominator ratios and correct throughput inversion.
#[must_use]
pub fn evaluate_mix_score(
    metrics: &CandidateMetrics,
    mix: &WorkloadMix,
    baseline: &NormalizationBaseline,
) -> RationalInterval {
    let total_w = u128::from(mix.total_weight().max(1));
    let den = total_w * RATIO_SCALE;

    let disk = metrics.disk.total_persistent_bytes();
    let peak = metrics.disk.peak_migration_disk_bytes;
    let p95 = metrics.worst_p95_us();
    let p99 = metrics.worst_p99_us();
    let mem = metrics.memory_mib;
    let wal = metrics.wal_bytes_per_commit;
    let ingest = metrics.ingest_throughput_ops_per_sec;
    let query = metrics.query_throughput_ops_per_sec;
    let lag = metrics.freshness_lag_ms;

    // Conservative upper bound: `hi` for minimize metrics, `lo` for maximize metrics!
    let hi_sum = u128::from(mix.weight_disk) * scaled_ratio_ceil(disk.hi, baseline.disk_bytes)
        + u128::from(mix.weight_peak_disk) * scaled_ratio_ceil(peak.hi, baseline.peak_disk_bytes)
        + u128::from(mix.weight_p95_latency) * scaled_ratio_ceil(p95.hi, baseline.p95_us)
        + u128::from(mix.weight_p99_latency) * scaled_ratio_ceil(p99.hi, baseline.p99_us)
        + u128::from(mix.weight_memory) * scaled_ratio_ceil(mem.hi, baseline.memory_mib)
        + u128::from(mix.weight_wal) * scaled_ratio_ceil(wal.hi, baseline.wal_bytes_per_commit)
        + u128::from(mix.weight_ingest_throughput)
            * scaled_ratio_ceil(baseline.ingest_ops_per_sec, ingest.lo.max(1))
        + u128::from(mix.weight_query_throughput)
            * scaled_ratio_ceil(baseline.query_ops_per_sec, query.lo.max(1))
        + u128::from(mix.weight_freshness_lag)
            * scaled_ratio_ceil(lag.hi, baseline.freshness_lag_ms_scale);

    // Optimistic lower bound: `lo` for minimize metrics, `hi` for maximize metrics!
    let lo_sum = u128::from(mix.weight_disk) * scaled_ratio_floor(disk.lo, baseline.disk_bytes)
        + u128::from(mix.weight_peak_disk) * scaled_ratio_floor(peak.lo, baseline.peak_disk_bytes)
        + u128::from(mix.weight_p95_latency) * scaled_ratio_floor(p95.lo, baseline.p95_us)
        + u128::from(mix.weight_p99_latency) * scaled_ratio_floor(p99.lo, baseline.p99_us)
        + u128::from(mix.weight_memory) * scaled_ratio_floor(mem.lo, baseline.memory_mib)
        + u128::from(mix.weight_wal) * scaled_ratio_floor(wal.lo, baseline.wal_bytes_per_commit)
        + u128::from(mix.weight_ingest_throughput)
            * scaled_ratio_floor(baseline.ingest_ops_per_sec, ingest.hi.max(1))
        + u128::from(mix.weight_query_throughput)
            * scaled_ratio_floor(baseline.query_ops_per_sec, query.hi.max(1))
        + u128::from(mix.weight_freshness_lag)
            * scaled_ratio_floor(lag.lo, baseline.freshness_lag_ms_scale);

    RationalInterval {
        lo: Rational::new(lo_sum, den),
        hi: Rational::new(hi_sum, den),
    }
}

/// Evaluates the policy objective interval `[optimistic, conservative]` and
/// per-mix scores for a candidate.
#[must_use]
pub(crate) fn evaluate_policy_objective(
    metrics: &CandidateMetrics,
    policy: &OptimizationPolicy,
) -> (RationalInterval, BTreeMap<String, RationalInterval>) {
    match policy {
        OptimizationPolicy::DiskBudgetWithGoals { baseline, .. } => {
            let latency_tput_mix = WorkloadMix {
                name: "latency_and_throughput_goal".to_owned(),
                weight_disk: 0,
                weight_peak_disk: 0,
                weight_p95_latency: 40,
                weight_p99_latency: 20,
                weight_memory: 0,
                weight_wal: 10,
                weight_ingest_throughput: 10,
                weight_query_throughput: 20,
                weight_freshness_lag: 0,
            };
            let score = evaluate_mix_score(metrics, &latency_tput_mix, baseline);
            let mut map = BTreeMap::new();
            map.insert(latency_tput_mix.name, score);
            (score, map)
        }
        OptimizationPolicy::MinDiskUnderLimits { .. } => {
            let disk = metrics.disk.total_persistent_bytes();
            let interval = RationalInterval {
                lo: Rational::new(u128::from(disk.lo), 1),
                hi: Rational::new(u128::from(disk.hi), 1),
            };
            let mut map = BTreeMap::new();
            map.insert("total_persistent_bytes".to_owned(), interval);
            (interval, map)
        }
        OptimizationPolicy::BalancedMinimax {
            mixes, baseline, ..
        } => {
            let mut map = BTreeMap::new();
            let mut worst_lo = Rational::new(0, 1);
            let mut worst_hi = Rational::new(0, 1);
            for (idx, mix) in mixes.iter().enumerate() {
                let s = evaluate_mix_score(metrics, mix, baseline);
                if idx == 0 || s.lo > worst_lo {
                    worst_lo = s.lo;
                }
                if idx == 0 || s.hi > worst_hi {
                    worst_hi = s.hi;
                }
                map.insert(mix.name.clone(), s);
            }
            (
                RationalInterval {
                    lo: worst_lo,
                    hi: worst_hi,
                },
                map,
            )
        }
    }
}

/// 5-axis Pareto objective vector (all oriented smaller-is-better):
/// `[total_persistent_bytes, worst_p95_us, wal_bytes, query_tput_penalty, freshness_lag_ms]`.
pub type ParetoVector = [Rational; 5];

/// Builds the conservative 5-axis Pareto vector for `metrics`.
#[must_use]
pub(crate) fn pareto_vector(
    metrics: &CandidateMetrics,
    baseline: &NormalizationBaseline,
) -> ParetoVector {
    [
        Rational::new(u128::from(metrics.disk.total_persistent_bytes().hi), 1),
        Rational::new(u128::from(metrics.worst_p95_us().hi), 1),
        Rational::new(u128::from(metrics.wal_bytes_per_commit.hi), 1),
        normalized_throughput_penalty(
            metrics.query_throughput_ops_per_sec.lo.max(1),
            baseline.query_ops_per_sec,
        ),
        Rational::new(u128::from(metrics.freshness_lag_ms.hi), 1),
    ]
}

/// Exact Pareto dominance matching Lean's `Dominates`: `a` dominates `b` iff
/// `a[i] <= b[i]` for all coordinates and `a[j] < b[j]` for at least one `j`.
#[must_use]
pub fn dominates(a: &ParetoVector, b: &ParetoVector) -> bool {
    let mut strictly_better = false;
    for i in 0..5 {
        if a[i] > b[i] {
            return false;
        }
        if a[i] < b[i] {
            strictly_better = true;
        }
    }
    strictly_better
}

/// A verified-sound candidate after metric, constraint, and objective evaluation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EvaluatedCandidate {
    pub design: StorageDesign,
    pub metrics: CandidateMetrics,
    pub feasible: bool,
    pub violated_constraints: Vec<ConstraintViolation>,
    pub objective: RationalInterval,
    pub mix_scores: BTreeMap<String, RationalInterval>,
    pub pareto_vec: ParetoVector,
}

/// One non-dominated candidate on the Pareto frontier.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ParetoFrontierEntry {
    pub design_id: String,
    pub is_baseline: bool,
    pub total_disk_bytes: [u64; 2],
    pub worst_p95_us: [u64; 2],
    pub wal_bytes_per_commit: [u64; 2],
    pub query_throughput_ops_per_sec: [u64; 2],
    pub freshness_lag_ms: [u64; 2],
    pub objective: RationalInterval,
    pub pareto_vec: ParetoVector,
    pub overlaps_another_frontier_objective: bool,
}

/// Diagnostic summary for a constraint that eliminated sound candidates.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConstraintDiagnostic {
    pub constraint_name: String,
    pub eliminated_sound_candidates: usize,
    pub best_attainable_value: u64,
    pub requested_limit: u64,
    pub unit: String,
}

/// Detailed diagnostic returned when zero `ProvedSound` candidates satisfy all
/// constraints.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InfeasibilityReport {
    pub sound_candidates_considered: usize,
    pub summary: String,
    pub per_constraint: Vec<ConstraintDiagnostic>,
    pub blocking_constraints: Vec<String>,
}

/// Finite optimality certificate mirroring Lean's `minimax_witness_optimal` and
/// `branch_and_bound_pruning_sound`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OptimalityWitness {
    pub winner_ids: Vec<String>,
    pub winning_objective: Rational,
    pub feasible_sound_candidates: usize,
    pub nodes_visited: usize,
    pub subtrees_pruned_by_bound: usize,
    pub subtrees_pruned_by_feasibility: usize,
    pub candidates_pruned: usize,
    pub certificate_statement: String,
}

/// Policy selection outcome: either a verified optimal winner (+ all exact ties
/// and uncertainty overlap status) or a complete infeasibility explanation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub enum PolicySelection {
    Selected {
        winner_id: String,
        winner_is_baseline: bool,
        exact_ties: Vec<String>,
        winning_objective: Rational,
        winning_objective_interval: RationalInterval,
        runner_up_id: Option<String>,
        runner_up_objective_interval: Option<RationalInterval>,
        uncertainty_overlap_with_runner_up: bool,
        optimality_witness: Box<OptimalityWitness>,
    },
    Infeasible(InfeasibilityReport),
}

/// Complete optimization result produced by either the exhaustive reference or
/// branch-and-bound backend.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OptimizationResult {
    pub feasible_sound_count: usize,
    pub pareto_frontier: Vec<ParetoFrontierEntry>,
    pub selection: PolicySelection,
}

/// Evaluates constraints, policy objective, and Pareto vector for a slice of
/// verified-sound `(design, metrics)` pairs.
#[must_use]
pub fn evaluate_sound_candidates(
    sound: &[(StorageDesign, CandidateMetrics)],
    policy: &OptimizationPolicy,
) -> Vec<EvaluatedCandidate> {
    let constraints = policy.constraints();
    let baseline = policy.baseline();
    let mut out = Vec::with_capacity(sound.len());
    for (design, metrics) in sound {
        let violated_constraints = constraints.check_violations(metrics);
        let feasible = violated_constraints.is_empty();
        let (objective, mix_scores) = evaluate_policy_objective(metrics, policy);
        let pv = pareto_vector(metrics, baseline);
        out.push(EvaluatedCandidate {
            design: design.clone(),
            metrics: metrics.clone(),
            feasible,
            violated_constraints,
            objective,
            mix_scores,
            pareto_vec: pv,
        });
    }
    out
}

fn build_infeasibility_report(evaluated: &[EvaluatedCandidate]) -> InfeasibilityReport {
    let mut stats: BTreeMap<String, (usize, u64, u64, String, bool)> = BTreeMap::new();
    for cand in evaluated {
        for v in &cand.violated_constraints {
            let is_lower_bound = v.constraint_name.starts_with("min_");
            let entry = stats.entry(v.constraint_name.clone()).or_insert((
                0,
                v.observed_value,
                v.limit_value,
                v.unit.clone(),
                is_lower_bound,
            ));
            entry.0 += 1;
            if is_lower_bound {
                if v.observed_value > entry.1 {
                    entry.1 = v.observed_value;
                }
            } else if v.observed_value < entry.1 {
                entry.1 = v.observed_value;
            }
        }
    }

    let mut per_constraint: Vec<ConstraintDiagnostic> = stats
        .into_iter()
        .map(
            |(constraint_name, (count, best_val, limit_val, unit, _))| ConstraintDiagnostic {
                constraint_name,
                eliminated_sound_candidates: count,
                best_attainable_value: best_val,
                requested_limit: limit_val,
                unit,
            },
        )
        .collect();
    per_constraint.sort_by(|a, b| {
        b.eliminated_sound_candidates
            .cmp(&a.eliminated_sound_candidates)
            .then_with(|| a.constraint_name.cmp(&b.constraint_name))
    });

    let blocking_constraints: Vec<String> = per_constraint
        .iter()
        .filter(|d| d.eliminated_sound_candidates == evaluated.len() && !evaluated.is_empty())
        .map(|d| d.constraint_name.clone())
        .collect();

    let summary = if evaluated.is_empty() {
        "No ProvedSound candidates were available for optimization.".to_owned()
    } else if !blocking_constraints.is_empty() {
        format!(
            "All {} ProvedSound candidates were eliminated; individually unsatisfiable constraint(s): {}",
            evaluated.len(),
            blocking_constraints.join(", ")
        )
    } else {
        let names: Vec<&str> = per_constraint
            .iter()
            .map(|d| d.constraint_name.as_str())
            .collect();
        format!(
            "All {} ProvedSound candidates were eliminated by combined constraints: {}",
            evaluated.len(),
            names.join(", ")
        )
    };

    InfeasibilityReport {
        sound_candidates_considered: evaluated.len(),
        summary,
        per_constraint,
        blocking_constraints,
    }
}

fn build_pareto_entries(frontier_cands: &[&EvaluatedCandidate]) -> Vec<ParetoFrontierEntry> {
    let mut entries: Vec<ParetoFrontierEntry> = frontier_cands
        .iter()
        .map(|c| {
            let disk = c.metrics.disk.total_persistent_bytes();
            let p95 = c.metrics.worst_p95_us();
            let overlaps = frontier_cands
                .iter()
                .any(|o| o.design.id != c.design.id && c.objective.overlaps(o.objective));
            ParetoFrontierEntry {
                design_id: c.design.id.clone(),
                is_baseline: c.design.is_baseline,
                total_disk_bytes: [disk.lo, disk.hi],
                worst_p95_us: [p95.lo, p95.hi],
                wal_bytes_per_commit: [
                    c.metrics.wal_bytes_per_commit.lo,
                    c.metrics.wal_bytes_per_commit.hi,
                ],
                query_throughput_ops_per_sec: [
                    c.metrics.query_throughput_ops_per_sec.lo,
                    c.metrics.query_throughput_ops_per_sec.hi,
                ],
                freshness_lag_ms: [c.metrics.freshness_lag_ms.lo, c.metrics.freshness_lag_ms.hi],
                objective: c.objective,
                pareto_vec: c.pareto_vec,
                overlaps_another_frontier_objective: overlaps,
            }
        })
        .collect();
    entries.sort_by(|a, b| a.design_id.cmp(&b.design_id));
    entries
}

fn finalize_selection(
    evaluated: &[EvaluatedCandidate],
    feasible: &[&EvaluatedCandidate],
    best_obj: Option<Rational>,
    nodes_visited: usize,
    subtrees_pruned_by_bound: usize,
    subtrees_pruned_by_feasibility: usize,
    candidates_pruned: usize,
) -> PolicySelection {
    let Some(best_val) = best_obj else {
        return PolicySelection::Infeasible(build_infeasibility_report(evaluated));
    };

    let mut ties: Vec<&EvaluatedCandidate> = feasible
        .iter()
        .copied()
        .filter(|c| c.objective.hi == best_val)
        .collect();
    ties.sort_by(|a, b| a.design.id.cmp(&b.design.id));

    let winner = ties[0];
    let exact_ties: Vec<String> = ties.iter().map(|c| c.design.id.clone()).collect();

    // Find best strictly-worse runner-up to report uncertainty interval overlap.
    let runner_up = feasible
        .iter()
        .copied()
        .filter(|c| c.objective.hi > best_val)
        .min_by(|a, b| {
            a.objective
                .hi
                .cmp(&b.objective.hi)
                .then_with(|| a.design.id.cmp(&b.design.id))
        });

    let uncertainty_overlap_with_runner_up =
        runner_up.is_some_and(|ru| winner.objective.overlaps(ru.objective));

    PolicySelection::Selected {
        winner_id: winner.design.id.clone(),
        winner_is_baseline: winner.design.is_baseline,
        exact_ties: exact_ties.clone(),
        winning_objective: best_val,
        winning_objective_interval: winner.objective,
        runner_up_id: runner_up.map(|r| r.design.id.clone()),
        runner_up_objective_interval: runner_up.map(|r| r.objective),
        uncertainty_overlap_with_runner_up,
        optimality_witness: Box::new(OptimalityWitness {
            winner_ids: exact_ties,
            winning_objective: best_val,
            feasible_sound_candidates: feasible.len(),
            nodes_visited,
            subtrees_pruned_by_bound,
            subtrees_pruned_by_feasibility,
            candidates_pruned,
            certificate_statement: format!(
                "Verified ∀ c ∈ feasible_sound (|S| = {}), obj(winner) = {} <= obj(c); backed by Lean theorem `Bitmagnet.StorageOpt.ParetoMinimax.minimax_witness_optimal` and `branch_and_bound_pruning_sound`.",
                feasible.len(),
                best_val
            ),
        }),
    }
}

/// Independent exhaustive reference optimizer over all evaluated `ProvedSound`
/// candidates. Checks every candidate directly without pruning so branch-and-bound
/// and Z3 can be cross-checked against a simple, transparent ground truth.
#[must_use]
pub fn exhaustive_reference_optimize(evaluated: &[EvaluatedCandidate]) -> OptimizationResult {
    let feasible: Vec<&EvaluatedCandidate> = evaluated.iter().filter(|c| c.feasible).collect();

    let mut frontier: Vec<&EvaluatedCandidate> = Vec::new();
    for &c in &feasible {
        let is_dominated = feasible.iter().any(|&other| {
            other.design.id != c.design.id && dominates(&other.pareto_vec, &c.pareto_vec)
        });
        if !is_dominated {
            frontier.push(c);
        }
    }

    let best_obj = feasible.iter().map(|c| c.objective.hi).min();
    let selection = finalize_selection(evaluated, &feasible, best_obj, evaluated.len(), 0, 0, 0);

    OptimizationResult {
        feasible_sound_count: feasible.len(),
        pareto_frontier: build_pareto_entries(&frontier),
        selection,
    }
}

/// Componentwise ideal point (admissible lower bound) of a candidate subspace:
/// coordinatewise minimum for every minimization metric, coordinatewise maximum
/// for every maximization throughput metric.
fn subspace_ideal_metrics(slice: &[&EvaluatedCandidate]) -> CandidateMetrics {
    let first = &slice[0].metrics;
    let mut min_heap = first.disk.pg_heap_bytes.hi;
    let mut min_toast = first.disk.pg_toast_bytes.hi;
    let mut min_index = first.disk.pg_index_bytes.hi;
    let mut min_sidecar = first.disk.sidecar_bytes.hi;
    let mut min_peak = first.disk.peak_migration_disk_bytes.hi;
    let mut min_mem = first.memory_mib.hi;
    let mut min_wal = first.wal_bytes_per_commit.hi;
    let mut max_ingest = first.ingest_throughput_ops_per_sec.lo;
    let mut max_query = first.query_throughput_ops_per_sec.lo;
    let mut min_lag = first.freshness_lag_ms.hi;

    let mut min_p95: BTreeMap<String, u64> = first
        .latencies_us
        .iter()
        .map(|(k, v)| (k.clone(), v.p95_us.hi))
        .collect();
    let mut min_p99: BTreeMap<String, u64> = first
        .latencies_us
        .iter()
        .map(|(k, v)| (k.clone(), v.p99_us.hi))
        .collect();

    for &c in &slice[1..] {
        let m = &c.metrics;
        min_heap = min_heap.min(m.disk.pg_heap_bytes.hi);
        min_toast = min_toast.min(m.disk.pg_toast_bytes.hi);
        min_index = min_index.min(m.disk.pg_index_bytes.hi);
        min_sidecar = min_sidecar.min(m.disk.sidecar_bytes.hi);
        min_peak = min_peak.min(m.disk.peak_migration_disk_bytes.hi);
        min_mem = min_mem.min(m.memory_mib.hi);
        min_wal = min_wal.min(m.wal_bytes_per_commit.hi);
        max_ingest = max_ingest.max(m.ingest_throughput_ops_per_sec.lo);
        max_query = max_query.max(m.query_throughput_ops_per_sec.lo);
        min_lag = min_lag.min(m.freshness_lag_ms.hi);

        for (k, v) in &m.latencies_us {
            min_p95
                .entry(k.clone())
                .and_modify(|e| *e = (*e).min(v.p95_us.hi))
                .or_insert(v.p95_us.hi);
            min_p99
                .entry(k.clone())
                .and_modify(|e| *e = (*e).min(v.p99_us.hi))
                .or_insert(v.p99_us.hi);
        }
    }

    let mut latencies_us = BTreeMap::new();
    for class in TRACKED_QUERY_CLASSES {
        if let (Some(&p95), Some(&p99)) = (min_p95.get(*class), min_p99.get(*class)) {
            latencies_us.insert(
                (*class).to_owned(),
                crate::design::ClassLatency {
                    p95_us: crate::design::MetricInterval::point(p95),
                    p99_us: crate::design::MetricInterval::point(p99),
                },
            );
        }
    }
    for (k, &p95) in &min_p95 {
        if !latencies_us.contains_key(k) {
            let p99 = min_p99.get(k).copied().unwrap_or(p95);
            latencies_us.insert(
                k.clone(),
                crate::design::ClassLatency {
                    p95_us: crate::design::MetricInterval::point(p95),
                    p99_us: crate::design::MetricInterval::point(p99),
                },
            );
        }
    }

    CandidateMetrics {
        disk: crate::design::DiskBreakdown {
            pg_heap_bytes: crate::design::MetricInterval::point(min_heap),
            pg_toast_bytes: crate::design::MetricInterval::point(min_toast),
            pg_index_bytes: crate::design::MetricInterval::point(min_index),
            sidecar_bytes: crate::design::MetricInterval::point(min_sidecar),
            peak_migration_disk_bytes: crate::design::MetricInterval::point(min_peak),
        },
        latencies_us,
        memory_mib: crate::design::MetricInterval::point(min_mem),
        wal_bytes_per_commit: crate::design::MetricInterval::point(min_wal),
        ingest_throughput_ops_per_sec: crate::design::MetricInterval::point(max_ingest.max(1)),
        query_throughput_ops_per_sec: crate::design::MetricInterval::point(max_query.max(1)),
        freshness_lag_ms: crate::design::MetricInterval::point(min_lag),
    }
}

/// Exact branch-and-bound optimizer over a hierarchical grammar-axis tree with
/// provably admissible lower bounds (`Lean: branch_and_bound_pruning_sound` and
/// `branch_and_bound_pareto_pruning_sound`).
///
/// Guarantees 100% agreement with [`exhaustive_reference_optimize`] on
/// feasibility, optimal objective, ALL exact ties, and Pareto frontier.
#[must_use]
pub fn branch_and_bound_optimize(
    evaluated: &[EvaluatedCandidate],
    policy: &OptimizationPolicy,
) -> OptimizationResult {
    // Partition evaluated candidates into grammar-axis subtrees:
    // (metadata, index, data_placement).
    let mut subtrees: BTreeMap<
        (MetadataRepresentation, IndexChoice, DataPlacement),
        Vec<&EvaluatedCandidate>,
    > = BTreeMap::new();
    for cand in evaluated {
        subtrees
            .entry((
                cand.design.metadata,
                cand.design.index,
                cand.design.data_placement,
            ))
            .or_default()
            .push(cand);
    }

    // Order subtrees by their admissible lower bound ascending so good
    // incumbents are discovered early, maximizing sound pruning.
    let mut ordered_nodes: Vec<(Rational, CandidateMetrics, Vec<&EvaluatedCandidate>)> = subtrees
        .into_values()
        .map(|group| {
            let ideal = subspace_ideal_metrics(&group);
            let (lb_iv, _) = evaluate_policy_objective(&ideal, policy);
            (lb_iv.hi, ideal, group)
        })
        .collect();
    ordered_nodes.sort_by_key(|a| a.0);

    let constraints = policy.constraints();
    let mut best_obj: Option<Rational> = None;
    let mut nodes_visited = 0usize;
    let mut subtrees_pruned_by_bound = 0usize;
    let mut subtrees_pruned_by_feasibility = 0usize;
    let mut candidates_pruned = 0usize;

    // Pass 1: exact branch-and-bound for the scalar policy optimum (strict `<`
    // pruning preserves every exact tie!).
    for (lb_obj, ideal, group) in &ordered_nodes {
        nodes_visited += 1;
        // Admissible feasibility cut: if even the componentwise ideal violates
        // a hard constraint, every candidate in `group` violates it.
        if !constraints.check_violations(ideal).is_empty() {
            subtrees_pruned_by_feasibility += 1;
            candidates_pruned += group.len();
            continue;
        }
        // Admissible objective cut: `best_obj < lb_obj` => no candidate in
        // `group` can beat or tie `best_obj` (`branch_and_bound_pruning_sound`).
        if let Some(incumbent) = best_obj {
            if incumbent < *lb_obj {
                subtrees_pruned_by_bound += 1;
                candidates_pruned += group.len();
                continue;
            }
        }
        for &c in group {
            if !c.feasible {
                continue;
            }
            match best_obj {
                None => best_obj = Some(c.objective.hi),
                Some(cur) if c.objective.hi < cur => best_obj = Some(c.objective.hi),
                _ => {}
            }
        }
    }

    // Pass 2: exact Pareto branch-and-bound (`branch_and_bound_pareto_pruning_sound`).
    let baseline = policy.baseline();
    let mut frontier: Vec<&EvaluatedCandidate> = Vec::new();
    for (_, ideal, group) in &ordered_nodes {
        if !constraints.check_violations(ideal).is_empty() {
            continue;
        }
        let ideal_pv = pareto_vector(ideal, baseline);
        // If an incumbent frontier member already dominates the entire subtree's
        // componentwise ideal vector, every member of `group` is dominated!
        if frontier
            .iter()
            .any(|&f| dominates(&f.pareto_vec, &ideal_pv))
        {
            continue;
        }
        for &c in group {
            if !c.feasible {
                continue;
            }
            if frontier
                .iter()
                .any(|&f| f.design.id != c.design.id && dominates(&f.pareto_vec, &c.pareto_vec))
            {
                continue;
            }
            frontier.retain(|&f| !dominates(&c.pareto_vec, &f.pareto_vec));
            frontier.push(c);
        }
    }

    let feasible: Vec<&EvaluatedCandidate> = evaluated.iter().filter(|c| c.feasible).collect();
    let selection = finalize_selection(
        evaluated,
        &feasible,
        best_obj,
        nodes_visited,
        subtrees_pruned_by_bound,
        subtrees_pruned_by_feasibility,
        candidates_pruned,
    );

    OptimizationResult {
        feasible_sound_count: feasible.len(),
        pareto_frontier: build_pareto_entries(&frontier),
        selection,
    }
}

/// Outcome of the optional Z3 SMT-LIB2 Optimize cross-check.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum Z3CheckStatus {
    Agreed {
        z3_version: String,
        z3_chosen_id: String,
        z3_objective: Rational,
    },
    AgreedInfeasible {
        z3_version: String,
    },
    Disagreed {
        detail: String,
    },
    Unavailable {
        reason: String,
    },
    Unknown {
        reason: String,
    },
}

/// Generates an exact SMT-LIB2 Optimize script encoding policy selection over
/// all evaluated `ProvedSound` candidates using exact rational (`Real`)
/// arithmetic and runs `/usr/bin/z3` (or `z3` on `PATH`) to independently
/// verify the policy optimum.
#[must_use]
pub(crate) fn z3_cross_check(
    evaluated: &[EvaluatedCandidate],
    reference: &OptimizationResult,
) -> Z3CheckStatus {
    let version_out = Command::new("z3").arg("--version").output();
    let z3_version = match version_out {
        Ok(out) if out.status.success() => String::from_utf8_lossy(&out.stdout).trim().to_owned(),
        Ok(out) => {
            return Z3CheckStatus::Unavailable {
                reason: format!("z3 exited with status {}", out.status),
            };
        }
        Err(err) => {
            return Z3CheckStatus::Unavailable {
                reason: format!("z3 binary not available: {err}"),
            };
        }
    };

    let feasible: Vec<&EvaluatedCandidate> = evaluated.iter().filter(|c| c.feasible).collect();
    if feasible.is_empty() {
        return match &reference.selection {
            PolicySelection::Infeasible(_) => Z3CheckStatus::AgreedInfeasible { z3_version },
            PolicySelection::Selected { winner_id, .. } => Z3CheckStatus::Disagreed {
                detail: format!(
                    "no feasible candidates exist for Z3, but reference selected {winner_id}"
                ),
            },
        };
    }

    // Build exact SMT-LIB2 Optimize script using Boolean candidate selectors
    // and minimax epigraph constraints (`b_i => obj >= score(i, m)` for every
    // workload mix `m`), so Z3 independently computes both the per-candidate
    // worst-mix value and the global minimum over all feasible sound designs!
    let mut smt = String::new();
    smt.push_str("(declare-const obj Real)\n");
    for i in 0..feasible.len() {
        smt.push_str(&format!("(declare-const b{i} Bool)\n"));
    }
    smt.push_str("(assert (or");
    for i in 0..feasible.len() {
        smt.push_str(&format!(" b{i}"));
    }
    smt.push_str("))\n");
    for (i, cand) in feasible.iter().enumerate() {
        if cand.mix_scores.is_empty() {
            let r = cand.objective.hi;
            smt.push_str(&format!(
                "(assert (=> b{i} (>= obj (/ {}.0 {}.0))))\n",
                r.num, r.den
            ));
        } else {
            for score in cand.mix_scores.values() {
                let r = score.hi;
                smt.push_str(&format!(
                    "(assert (=> b{i} (>= obj (/ {}.0 {}.0))))\n",
                    r.num, r.den
                ));
            }
        }
    }
    smt.push_str("(minimize obj)\n");
    smt.push_str("(check-sat)\n");
    smt.push_str("(get-value (");
    for i in 0..feasible.len() {
        if i > 0 {
            smt.push(' ');
        }
        smt.push_str(&format!("b{i}"));
    }
    smt.push_str("))\n");

    let mut child = match Command::new("z3")
        .args(["-in", "-T:5"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
    {
        Ok(c) => c,
        Err(err) => {
            return Z3CheckStatus::Unavailable {
                reason: format!("failed to spawn z3: {err}"),
            };
        }
    };

    if let Some(mut stdin) = child.stdin.take() {
        if let Err(err) = stdin.write_all(smt.as_bytes()) {
            return Z3CheckStatus::Unknown {
                reason: format!("failed writing SMT-LIB2 to z3: {err}"),
            };
        }
    }

    let output = match child.wait_with_output() {
        Ok(o) => o,
        Err(err) => {
            return Z3CheckStatus::Unknown {
                reason: format!("failed waiting for z3: {err}"),
            };
        }
    };

    let stdout = String::from_utf8_lossy(&output.stdout);
    let mut lines = stdout.lines().map(str::trim).filter(|l| !l.is_empty());
    let Some(sat_line) = lines.next() else {
        return Z3CheckStatus::Unknown {
            reason: format!(
                "z3 returned empty output (stderr: {})",
                String::from_utf8_lossy(&output.stderr).trim()
            ),
        };
    };

    if sat_line == "unknown" || sat_line == "timeout" {
        return Z3CheckStatus::Unknown {
            reason: format!("z3 returned `{sat_line}`"),
        };
    }
    if sat_line != "sat" {
        return Z3CheckStatus::Disagreed {
            detail: format!("unexpected z3 verdict `{sat_line}` on nonempty feasible set"),
        };
    }

    // Parse `((b0 false) (b1 true) ...)` and pick the first `b<i> true`.
    let rest: String = lines.collect::<Vec<_>>().join(" ");
    let mut chosen_idx: Option<usize> = None;
    for token_pair in rest.split('(') {
        let cleaned = token_pair.trim_matches(|c| c == ')' || c == ' ');
        let mut parts = cleaned.split_whitespace();
        if let (Some(var), Some("true")) = (parts.next(), parts.next()) {
            if let Some(num_str) = var.strip_prefix('b') {
                if let Ok(idx) = num_str.parse::<usize>() {
                    chosen_idx = Some(idx);
                    break;
                }
            }
        }
    }

    let Some(idx) = chosen_idx else {
        return Z3CheckStatus::Unknown {
            reason: format!("could not parse any selected `b<i> true` from z3 output `{rest}`"),
        };
    };
    let Some(z3_cand) = feasible.get(idx) else {
        return Z3CheckStatus::Disagreed {
            detail: format!("z3 returned out-of-range index {idx}"),
        };
    };

    match &reference.selection {
        PolicySelection::Selected {
            exact_ties,
            winning_objective,
            ..
        } => {
            if z3_cand.objective.hi == *winning_objective && exact_ties.contains(&z3_cand.design.id)
            {
                Z3CheckStatus::Agreed {
                    z3_version,
                    z3_chosen_id: z3_cand.design.id.clone(),
                    z3_objective: z3_cand.objective.hi,
                }
            } else {
                Z3CheckStatus::Disagreed {
                    detail: format!(
                        "z3 chose {} (obj={}) vs reference ties {:?} (obj={})",
                        z3_cand.design.id, z3_cand.objective.hi, exact_ties, winning_objective
                    ),
                }
            }
        }
        PolicySelection::Infeasible(_) => Z3CheckStatus::Disagreed {
            detail: format!(
                "z3 found feasible optimum {} but reference reported infeasible",
                z3_cand.design.id
            ),
        },
    }
}

/// Cross-checks that two [`OptimizationResult`] values agree 100% on
/// feasibility, Pareto frontier, optimal objective, and exact tie sets.
pub fn assert_results_agree(
    exhaustive: &OptimizationResult,
    bnb: &OptimizationResult,
) -> Result<(), String> {
    if exhaustive.feasible_sound_count != bnb.feasible_sound_count {
        return Err(format!(
            "feasible sound count mismatch: exhaustive={} vs bnb={}",
            exhaustive.feasible_sound_count, bnb.feasible_sound_count
        ));
    }
    let ex_frontier: BTreeSet<&str> = exhaustive
        .pareto_frontier
        .iter()
        .map(|e| e.design_id.as_str())
        .collect();
    let bnb_frontier: BTreeSet<&str> = bnb
        .pareto_frontier
        .iter()
        .map(|e| e.design_id.as_str())
        .collect();
    if ex_frontier != bnb_frontier {
        return Err(format!(
            "Pareto frontier mismatch: exhaustive={ex_frontier:?} vs bnb={bnb_frontier:?}"
        ));
    }

    match (&exhaustive.selection, &bnb.selection) {
        (PolicySelection::Infeasible(_), PolicySelection::Infeasible(_)) => Ok(()),
        (
            PolicySelection::Selected {
                exact_ties: ex_ties,
                winning_objective: ex_obj,
                ..
            },
            PolicySelection::Selected {
                exact_ties: bnb_ties,
                winning_objective: bnb_obj,
                ..
            },
        ) => {
            if ex_obj != bnb_obj {
                return Err(format!(
                    "winning objective mismatch: exhaustive={ex_obj} vs bnb={bnb_obj}"
                ));
            }
            if ex_ties != bnb_ties {
                return Err(format!(
                    "exact tie set mismatch: exhaustive={ex_ties:?} vs bnb={bnb_ties:?}"
                ));
            }
            Ok(())
        }
        (ex, bb) => Err(format!(
            "selection outcome kind mismatch: exhaustive={ex:?} vs bnb={bb:?}"
        )),
    }
}
