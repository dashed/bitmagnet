//! End-to-end offline CEGIS + Pareto/Minimax storage optimization pipeline and
//! deterministic JSON/Markdown manifest builder (`dashed/bitmagnet#796`).

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::cegis::{run_cegis, CegisConfig, MinimizedCounterexample, VerificationStatus};
use crate::design::{
    enumerate_design_space, sha256_hex, CalibrationProfile, CandidateMetrics, DesignExclusion,
    SearchSpaceBounds, StorageDesign,
};
use crate::optimizer::{
    assert_results_agree, branch_and_bound_optimize, evaluate_sound_candidates,
    exhaustive_reference_optimize, z3_cross_check, ConstraintViolation, OptimizationPolicy,
    ParetoFrontierEntry, PolicySelection, RationalInterval, Z3CheckStatus,
};

/// Schema version embedded in every emitted optimization manifest.
pub const OPTIMIZER_MANIFEST_SCHEMA_VERSION: &str = "bitmagnet.storage-opt.cegis-pareto/v1";

/// Per-candidate entry in the deterministic optimization manifest.
///
/// Notice that `metrics`, `objective`, and `feasible` are `None` for any
/// candidate whose status is `Refuted` or `Unknown`: unsound or unverified
/// designs are rejected strictly BEFORE cost evaluation and Pareto selection.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CandidateManifestEntry {
    pub design: StorageDesign,
    pub verification: VerificationStatus,
    pub probes_executed: usize,
    pub metrics: Option<CandidateMetrics>,
    pub feasible: Option<bool>,
    pub violated_constraints: Vec<ConstraintViolation>,
    pub objective: Option<RationalInterval>,
    pub mix_scores: BTreeMap<String, RationalInterval>,
}

/// Summary counters from the CEGIS verification phase.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CegisManifestSummary {
    pub total_admissible: usize,
    pub proved_sound_count: usize,
    pub refuted_count: usize,
    pub unknown_count: usize,
    pub pruned_by_bank_count: usize,
    pub pruned_by_family_proof_count: usize,
    pub minimized_counterexamples_count: usize,
}

/// Cross-check agreement summary across independent optimization backends.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SolverCrossCheckSummary {
    pub exhaustive_vs_branch_and_bound_agreed: bool,
    pub agreement_detail: String,
    pub z3_check: Option<Z3CheckStatus>,
}

/// Options controlling an offline CEGIS + Pareto/Minimax optimization run.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OptimizationRunConfig {
    pub replay_command: String,
    pub cegis: CegisConfig,
    pub run_z3_cross_check: bool,
}

impl Default for OptimizationRunConfig {
    fn default() -> Self {
        Self {
            replay_command:
                "cargo run -p bitmagnet-storage-opt -- optimize --policy balanced-minimax --profile default --json"
                    .to_owned(),
            cegis: CegisConfig::default(),
            run_z3_cross_check: false,
        }
    }
}

/// Complete, byte-for-byte deterministic optimization manifest (`#796`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OptimizationManifest {
    pub schema_version: String,
    pub replay_command: String,
    pub input_fingerprint: String,
    pub workload_fingerprint: String,
    pub calibration_profile_name: String,
    pub calibration_source_kind: String,
    pub policy: OptimizationPolicy,
    pub search_bounds: SearchSpaceBounds,
    pub assumptions: Vec<String>,
    pub exclusions: Vec<DesignExclusion>,
    pub cegis_summary: CegisManifestSummary,
    pub counterexample_bank: Vec<MinimizedCounterexample>,
    pub candidates: Vec<CandidateManifestEntry>,
    pub feasible_sound_count: usize,
    pub pareto_frontier: Vec<ParetoFrontierEntry>,
    pub policy_result: PolicySelection,
    pub solver_cross_check: SolverCrossCheckSummary,
    pub evidence_references: Vec<String>,
    pub remaining_search_gap: String,
}

impl OptimizationManifest {
    /// Renders a concise, human-readable Markdown summary of the manifest.
    #[must_use]
    pub fn to_markdown(&self) -> String {
        let mut out = String::new();
        out.push_str("# Offline CEGIS + Pareto/Minimax Storage Optimization Report (#796)\n\n");
        out.push_str(&format!("- Replay: `{}`\n", self.replay_command));
        out.push_str(&format!(
            "- Calibration: `{}` (`{}`)\n",
            self.calibration_profile_name, self.calibration_source_kind
        ));
        out.push_str(&format!(
            "- Input fingerprint: `{}`\n- Workload fingerprint: `{}`\n",
            self.input_fingerprint, self.workload_fingerprint
        ));
        out.push_str(&format!(
            "- Search space: `{}` raw -> `{}` admissible (`{}` excluded) -> CEGIS: `{}` ProvedSound, `{}` Refuted ({} bank, {} family proof), `{}` Unknown\n",
            self.search_bounds.raw_combinations_inspected,
            self.search_bounds.admissible_candidates,
            self.search_bounds.structurally_excluded,
            self.cegis_summary.proved_sound_count,
            self.cegis_summary.refuted_count,
            self.cegis_summary.pruned_by_bank_count,
            self.cegis_summary.pruned_by_family_proof_count,
            self.cegis_summary.unknown_count,
        ));
        out.push_str(&format!(
            "- Minimized counterexamples in bank: `{}`\n",
            self.counterexample_bank.len()
        ));
        out.push_str(&format!(
            "- Feasible ProvedSound designs: `{}` | Pareto frontier size: `{}`\n",
            self.feasible_sound_count,
            self.pareto_frontier.len()
        ));
        out.push_str(&format!(
            "- Solver cross-check (Exhaustive vs Branch-and-Bound): `{}` ({})\n",
            self.solver_cross_check
                .exhaustive_vs_branch_and_bound_agreed,
            self.solver_cross_check.agreement_detail
        ));
        if let Some(z3) = &self.solver_cross_check.z3_check {
            out.push_str(&format!("- Z3 SMT-LIB2 cross-check: `{z3:?}`\n"));
        }
        out.push('\n');

        match &self.policy_result {
            PolicySelection::Selected {
                winner_id,
                winner_is_baseline,
                exact_ties,
                winning_objective,
                uncertainty_overlap_with_runner_up,
                ..
            } => {
                out.push_str("## Selected Policy Winner\n\n");
                out.push_str(&format!(
                    "- Winner: `{winner_id}` (baseline=`{winner_is_baseline}`)\n"
                ));
                out.push_str(&format!("- Winning objective: `{winning_objective}`\n"));
                out.push_str(&format!("- Exact ties: `{exact_ties:?}`\n"));
                out.push_str(&format!(
                    "- Uncertainty overlap with runner-up: `{uncertainty_overlap_with_runner_up}`\n\n"
                ));
            }
            PolicySelection::Infeasible(inf) => {
                out.push_str("## Policy Outcome: INFEASIBLE\n\n");
                out.push_str(&format!("- Summary: {}\n", inf.summary));
                for diag in &inf.per_constraint {
                    out.push_str(&format!(
                        "- Constraint `{}`: eliminated `{}` sound candidates (best attainable: `{} {}`, limit: `{} {}`)\n",
                        diag.constraint_name,
                        diag.eliminated_sound_candidates,
                        diag.best_attainable_value,
                        diag.unit,
                        diag.requested_limit,
                        diag.unit
                    ));
                }
                out.push('\n');
            }
        }

        if !self.pareto_frontier.is_empty() {
            out.push_str("## Pareto Frontier (Non-Dominated ProvedSound Feasible Designs)\n\n");
            out.push_str("| Design ID | Baseline | Total Disk (bytes, [lo, hi]) | Worst p95 (us) | WAL (bytes) | Query ops/s | Lag (ms) | Overlap |\n");
            out.push_str("| --- | --- | --- | --- | --- | --- | --- | --- |\n");
            for pt in &self.pareto_frontier {
                out.push_str(&format!(
                    "| `{}` | {} | [{}, {}] | [{}, {}] | [{}, {}] | [{}, {}] | [{}, {}] | {} |\n",
                    pt.design_id,
                    pt.is_baseline,
                    pt.total_disk_bytes[0],
                    pt.total_disk_bytes[1],
                    pt.worst_p95_us[0],
                    pt.worst_p95_us[1],
                    pt.wal_bytes_per_commit[0],
                    pt.wal_bytes_per_commit[1],
                    pt.query_throughput_ops_per_sec[0],
                    pt.query_throughput_ops_per_sec[1],
                    pt.freshness_lag_ms[0],
                    pt.freshness_lag_ms[1],
                    pt.overlaps_another_frontier_objective,
                ));
            }
            out.push('\n');
        }

        out.push_str(&format!(
            "## Remaining Search Gap\n\n{}\n",
            self.remaining_search_gap
        ));
        out
    }
}

/// Runs the complete offline CEGIS -> cost evaluation -> Pareto/Minimax
/// optimization -> independent verification pipeline and returns a
/// deterministic [`OptimizationManifest`].
pub fn run_storage_optimization(
    profile: &CalibrationProfile,
    policy: &OptimizationPolicy,
    config: &OptimizationRunConfig,
) -> Result<OptimizationManifest, String> {
    policy.validate()?;

    let enumerated = enumerate_design_space();
    let cegis = run_cegis(&enumerated.admissible, &config.cegis);

    // CRITICAL CEGIS GATE: ONLY `ProvedSound` designs enter cost evaluation!
    // `Refuted` and `Unknown` designs are rejected strictly BEFORE cost scoring.
    let mut sound_pairs: Vec<(StorageDesign, CandidateMetrics)> = Vec::new();
    for rec in &cegis.records {
        if rec.status.is_admitted_sound() {
            let metrics = profile.evaluate_design(&rec.design);
            sound_pairs.push((rec.design.clone(), metrics));
        }
    }

    let evaluated = evaluate_sound_candidates(&sound_pairs, policy);
    let exhaustive_res = exhaustive_reference_optimize(&evaluated);
    let bnb_res = branch_and_bound_optimize(&evaluated, policy);

    let (agreed, agreement_detail) = match assert_results_agree(&exhaustive_res, &bnb_res) {
        Ok(()) => (
            true,
            format!(
                "Exhaustive reference and Branch-and-Bound agreed identically on {} feasible sound designs, {} Pareto frontier entries, and policy outcome.",
                bnb_res.feasible_sound_count,
                bnb_res.pareto_frontier.len()
            ),
        ),
        Err(detail) => (false, detail),
    };

    let z3_check = if config.run_z3_cross_check {
        Some(z3_cross_check(&evaluated, &exhaustive_res))
    } else {
        None
    };

    let eval_by_id: BTreeMap<&str, &crate::optimizer::EvaluatedCandidate> = evaluated
        .iter()
        .map(|e| (e.design.id.as_str(), e))
        .collect();

    let candidates: Vec<CandidateManifestEntry> = cegis
        .records
        .iter()
        .map(|rec| {
            if let Some(ev) = eval_by_id.get(rec.design.id.as_str()) {
                CandidateManifestEntry {
                    design: rec.design.clone(),
                    verification: rec.status.clone(),
                    probes_executed: rec.probes_executed,
                    metrics: Some(ev.metrics.clone()),
                    feasible: Some(ev.feasible),
                    violated_constraints: ev.violated_constraints.clone(),
                    objective: Some(ev.objective),
                    mix_scores: ev.mix_scores.clone(),
                }
            } else {
                CandidateManifestEntry {
                    design: rec.design.clone(),
                    verification: rec.status.clone(),
                    probes_executed: rec.probes_executed,
                    metrics: None,
                    feasible: None,
                    violated_constraints: Vec::new(),
                    objective: None,
                    mix_scores: BTreeMap::new(),
                }
            }
        })
        .collect();

    let input_json = serde_json::to_vec(&(profile, policy, &enumerated.bounds, &config.cegis))
        .map_err(|err| format!("serialize fingerprint input: {err}"))?;
    let input_fingerprint = sha256_hex(&input_json);

    let workload_json = serde_json::to_vec(&(policy, &profile.baseline_latencies_us))
        .map_err(|err| format!("serialize workload fingerprint: {err}"))?;
    let workload_fingerprint = sha256_hex(&workload_json);

    Ok(OptimizationManifest {
        schema_version: OPTIMIZER_MANIFEST_SCHEMA_VERSION.to_owned(),
        replay_command: config.replay_command.clone(),
        input_fingerprint,
        workload_fingerprint,
        calibration_profile_name: profile.name.clone(),
        calibration_source_kind: profile.source_kind.clone(),
        policy: policy.clone(),
        search_bounds: enumerated.bounds,
        assumptions: vec![
            "All evaluations are strictly offline; no production DDL or live deployment is performed.".to_owned(),
            "Total persistent disk charges PostgreSQL heap + TOAST + indexes + ALL external sidecars (Parquet/Pathsearch).".to_owned(),
            "Throughput objectives are inverted (`baseline_tput / candidate_tput`) so higher throughput reduces penalty; all denominators are strictly positive.".to_owned(),
            "Unknown verification outcomes (budget exhaustion, solver timeout, missing proof basis) are rejected identically to Refuted and never admitted as ProvedSound.".to_owned(),
            "Optimality certificates hold strictly within the bounded 6-axis enumerated grammar and calibration profile.".to_owned(),
        ],
        exclusions: enumerated.exclusions,
        cegis_summary: CegisManifestSummary {
            total_admissible: cegis.total_admissible,
            proved_sound_count: cegis.proved_sound_count,
            refuted_count: cegis.refuted_count,
            unknown_count: cegis.unknown_count,
            pruned_by_bank_count: cegis.pruned_by_bank_count,
            pruned_by_family_proof_count: cegis.pruned_by_family_proof_count,
            minimized_counterexamples_count: cegis.counterexample_bank.len(),
        },
        counterexample_bank: cegis.counterexample_bank,
        candidates,
        feasible_sound_count: bnb_res.feasible_sound_count,
        pareto_frontier: bnb_res.pareto_frontier,
        policy_result: bnb_res.selection,
        solver_cross_check: SolverCrossCheckSummary {
            exhaustive_vs_branch_and_bound_agreed: agreed,
            agreement_detail,
            z3_check,
        },
        evidence_references: vec![
            "bitmagnet-lean/Bitmagnet/StorageOpt/FileFilter.lean (11 Lean 4 theorems, #794/#797)".to_owned(),
            "bitmagnet-lean/Bitmagnet/StorageOpt/ParetoMinimax.lean (16 Lean 4 theorems, #796)".to_owned(),
            "bitmagnet-rs/crates/bitmagnet-storage-opt/src/file_filter.rs (canonical #794 oracle + 4 Kani proofs)".to_owned(),
            "bitmagnet-rs/crates/bitmagnet-storage-opt/src/minimax.rs (exact 38,154,240-case Bell(8) #797 minimax)".to_owned(),
            "bitmagnet-rs/crates/bitmagnet-storage-bench/src/schema.rs (#795 inventory + benchmark schema)".to_owned(),
        ],
        remaining_search_gap: "Enumerated grammar covers 6 bounded offline design axes over the 8-bucket file-size summary domain. Unmodeled physical layouts (custom PostgreSQL AMs, multi-column compression dictionaries, live vacuum/bloat dynamics, and real disposable-restore EXPLAIN timings for novel layouts) remain outside this bounded search space and must be validated with `bitmagnet-storage-bench` (#795) before any production rollout.".to_owned(),
    })
}
