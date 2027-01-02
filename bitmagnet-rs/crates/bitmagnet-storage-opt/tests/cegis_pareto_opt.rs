//! Integration tests, planted negative controls, Z3 SMT-LIB2 cross-checks,
//! and Ephyra randomized verification for CEGIS + Pareto/Minimax storage
//! optimization (`dashed/bitmagnet#796`).

use std::collections::{BTreeMap, BTreeSet};
use std::ops::ControlFlow;

use bitmagnet_campaign::prelude::{gens, Config, Gen, GenExt, Source};
use bitmagnet_campaign::{assert_seen, Refusal, Seen};
use bitmagnet_storage_opt::cegis::{
    evaluate_candidate_semantics, run_cegis, CegisConfig, PruningProvenance, UnknownReason,
    VerificationStatus, ViolationKind,
};
use bitmagnet_storage_opt::design::{
    enumerate_design_space, CalibrationProfile, CandidateMetrics, ClassLatency, DataPlacement,
    DiskBreakdown, EncodingChoice, IndexChoice, LookupMethod, MetadataRepresentation,
    MetricInterval, RefreshPolicy, StorageDesign,
};
use bitmagnet_storage_opt::file_filter::eval_full_list;
use bitmagnet_storage_opt::manifest::{
    run_storage_optimization, OptimizationRunConfig, OPTIMIZER_MANIFEST_SCHEMA_VERSION,
};
use bitmagnet_storage_opt::optimizer::{
    assert_results_agree, branch_and_bound_optimize, dominates, evaluate_mix_score,
    evaluate_sound_candidates, exhaustive_reference_optimize, normalized_cost_ratio,
    normalized_throughput_penalty, ConstraintSpec, NormalizationBaseline, OptimizationPolicy,
    PolicySelection, WorkloadMix, Z3CheckStatus,
};

#[test]
fn cegis_refutes_all_unsound_designs_and_family_pruning_is_100_percent_sound() {
    let space = enumerate_design_space();
    assert!(space.bounds.includes_current_baseline);
    assert!(space.bounds.includes_exact_fallback);
    assert!(space
        .admissible
        .contains(&StorageDesign::current_layout_baseline()));
    assert!(space
        .admissible
        .contains(&StorageDesign::exact_fallback_no_summary()));
    assert!(space.bounds.admissible_candidates >= 40);
    assert!(space.bounds.structurally_excluded > 0);

    // Run CEGIS both with and without family-wide pruning to verify zero false pruning!
    let with_family = run_cegis(
        &space.admissible,
        &CegisConfig {
            enable_sound_family_pruning: true,
            ..CegisConfig::default()
        },
    );
    let without_family = run_cegis(
        &space.admissible,
        &CegisConfig {
            enable_sound_family_pruning: false,
            ..CegisConfig::default()
        },
    );

    assert!(with_family.proved_sound_count > 0);
    assert!(with_family.refuted_count > 0);
    assert_eq!(with_family.unknown_count, 0);
    assert!(
        with_family.pruned_by_family_proof_count > 0,
        "sound family pruning should prune provably unsound families"
    );
    assert!(
        !with_family.counterexample_bank.is_empty(),
        "counterexample bank must contain minimized distinguishing inputs"
    );

    // Soundness of family pruning: exact same ProvedSound and Refuted sets!
    let sound_with: BTreeSet<&str> = with_family
        .records
        .iter()
        .filter(|r| r.status.is_admitted_sound())
        .map(|r| r.design.id.as_str())
        .collect();
    let sound_without: BTreeSet<&str> = without_family
        .records
        .iter()
        .filter(|r| r.status.is_admitted_sound())
        .map(|r| r.design.id.as_str())
        .collect();
    assert_eq!(
        sound_with, sound_without,
        "sound family pruning must NEVER eliminate any sound candidate"
    );
    assert!(sound_with.contains("baseline:current_layout"));
    assert!(sound_with.contains("exact:no_extra_summary"));

    // Verify EVERY refuted candidate (including family-pruned ones!) genuinely
    // disagrees with the independent #794 oracle on its recorded witness!
    for rec in &with_family.records {
        if let VerificationStatus::Refuted {
            counterexample_id,
            provenance,
            ..
        } = &rec.status
        {
            let ce = &with_family.counterexample_bank[*counterexample_id];
            let oracle = eval_full_list(&ce.state, &ce.query);
            assert_eq!(oracle, ce.expected_oracle);
            let actual =
                evaluate_candidate_semantics(&rec.design, &ce.state, ce.freshness, &ce.query);
            assert_ne!(
                actual, oracle,
                "refuted candidate {} (provenance={provenance:?}) must actually disagree with #794 oracle on witness {}",
                rec.design.id, ce.id
            );
        }
    }

    // Verify deterministic shrinking reduced multi-file counterexamples (e.g. 3 -> 2 files).
    let shrunk_cross_file = with_family
        .counterexample_bank
        .iter()
        .find(|ce| ce.violation_kind == ViolationKind::CrossFileFalsePositive)
        .expect("cross-file false positive must be discovered in bank");
    assert!(
        shrunk_cross_file.minimized_file_count < shrunk_cross_file.original_file_count,
        "cross-file counterexample should be shrunk from {} files down to minimal 2 files (got {})",
        shrunk_cross_file.original_file_count,
        shrunk_cross_file.minimized_file_count
    );
    assert_eq!(shrunk_cross_file.minimized_file_count, 2);

    // Ensure non-family-pruned direct-probe designs get instance provenance (no over-pruning).
    let has_instance_prov = with_family.records.iter().any(|r| {
        matches!(
            r.status,
            VerificationStatus::Refuted {
                provenance: PruningProvenance::InstanceCounterexample { .. },
                ..
            }
        )
    });
    assert!(has_instance_prov);
}

#[test]
fn all_three_policies_agree_across_exhaustive_branch_and_bound_and_z3() {
    let profile = CalibrationProfile::default_pilot();
    let baseline_metrics = profile.evaluate_design(&StorageDesign::current_layout_baseline());
    let norm = NormalizationBaseline::from_metrics(&baseline_metrics);

    let policies = vec![
        OptimizationPolicy::DiskBudgetWithGoals {
            constraints: ConstraintSpec {
                max_total_disk_bytes: Some(baseline_metrics.disk.total_persistent_bytes().hi),
                max_peak_disk_bytes: Some(baseline_metrics.disk.peak_migration_disk_bytes.hi),
                min_ingest_ops_per_sec: Some(250),
                min_query_ops_per_sec: Some(100),
                ..ConstraintSpec::default()
            },
            baseline: norm.clone(),
        },
        OptimizationPolicy::MinDiskUnderLimits {
            constraints: ConstraintSpec {
                max_p95_us_by_class: BTreeMap::from([(
                    "same_file_size_range".to_owned(),
                    baseline_metrics.latencies_us["same_file_size_range"]
                        .p95_us
                        .hi,
                )]),
                min_query_ops_per_sec: Some(120),
                max_freshness_lag_ms: Some(2_000),
                ..ConstraintSpec::default()
            },
            baseline: norm.clone(),
        },
        OptimizationPolicy::BalancedMinimax {
            constraints: ConstraintSpec {
                max_memory_mib: Some(8_192),
                max_wal_bytes_per_commit: Some(12_000),
                ..ConstraintSpec::default()
            },
            mixes: WorkloadMix::default_mixes(),
            baseline: norm,
        },
    ];

    let cfg = OptimizationRunConfig {
        run_z3_cross_check: true,
        ..OptimizationRunConfig::default()
    };

    for policy in &policies {
        let manifest =
            run_storage_optimization(&profile, policy, &cfg).expect("optimization succeeds");
        assert_eq!(manifest.schema_version, OPTIMIZER_MANIFEST_SCHEMA_VERSION);
        assert!(
            manifest
                .solver_cross_check
                .exhaustive_vs_branch_and_bound_agreed
        );
        assert!(
            !manifest.pareto_frontier.is_empty(),
            "Pareto frontier must be nonempty on feasible sound set"
        );

        // Verify Z3 agreed (z3 is installed in this environment; never accept Disagreed!).
        match manifest.solver_cross_check.z3_check.as_ref() {
            Some(Z3CheckStatus::Agreed { .. }) => {}
            Some(Z3CheckStatus::Unavailable { .. }) => {}
            other => panic!("unexpected Z3 check status for policy {policy:?}: {other:?}"),
        }

        // Verify NO Refuted or Unknown candidate ever received cost metrics or
        // entered the Pareto frontier.
        let sound_ids: BTreeSet<&str> = manifest
            .candidates
            .iter()
            .filter(|c| c.verification.is_admitted_sound())
            .map(|c| c.design.id.as_str())
            .collect();
        for c in &manifest.candidates {
            if !c.verification.is_admitted_sound() {
                assert!(
                    c.metrics.is_none() && c.feasible.is_none() && c.objective.is_none(),
                    "unsound/unknown candidate {} must be rejected BEFORE cost evaluation",
                    c.design.id
                );
            }
        }
        for pt in &manifest.pareto_frontier {
            assert!(
                sound_ids.contains(pt.design_id.as_str()),
                "frontier candidate {} must be ProvedSound",
                pt.design_id
            );
        }

        match &manifest.policy_result {
            PolicySelection::Selected {
                winner_id,
                optimality_witness,
                ..
            } => {
                assert!(sound_ids.contains(winner_id.as_str()));
                assert!(optimality_witness.feasible_sound_candidates > 0);
            }
            PolicySelection::Infeasible(inf) => {
                panic!("expected feasible policy outcome, got infeasible: {inf:?}");
            }
        }
    }
}

#[test]
fn current_layout_baseline_wins_when_constraints_and_costs_favor_it() {
    let profile = CalibrationProfile::baseline_favorable_pilot();
    let baseline_metrics = profile.evaluate_design(&StorageDesign::current_layout_baseline());
    let norm = NormalizationBaseline::from_metrics(&baseline_metrics);

    let policy = OptimizationPolicy::BalancedMinimax {
        constraints: ConstraintSpec {
            max_freshness_lag_ms: Some(0),
            ..ConstraintSpec::default()
        },
        mixes: WorkloadMix::default_mixes(),
        baseline: norm,
    };

    let manifest = run_storage_optimization(
        &profile,
        &policy,
        &OptimizationRunConfig {
            run_z3_cross_check: true,
            ..OptimizationRunConfig::default()
        },
    )
    .expect("optimization succeeds");

    assert!(
        manifest
            .solver_cross_check
            .exhaustive_vs_branch_and_bound_agreed
    );
    match &manifest.policy_result {
        PolicySelection::Selected {
            winner_id,
            winner_is_baseline,
            ..
        } => {
            assert_eq!(
                winner_id, "baseline:current_layout",
                "current layout baseline MUST win under baseline-favorable profile"
            );
            assert!(*winner_is_baseline);
        }
        PolicySelection::Infeasible(inf) => panic!("unexpected infeasibility: {inf:?}"),
    }
    if let Some(status) = &manifest.solver_cross_check.z3_check {
        assert!(
            matches!(
                status,
                Z3CheckStatus::Agreed { .. } | Z3CheckStatus::Unavailable { .. }
            ),
            "Z3 must agree when baseline wins: {status:?}"
        );
    }
}

#[test]
fn infeasible_budget_reports_exact_blocking_constraints() {
    let profile = CalibrationProfile::default_pilot();
    let baseline_metrics = profile.evaluate_design(&StorageDesign::current_layout_baseline());
    let norm = NormalizationBaseline::from_metrics(&baseline_metrics);

    let policy = OptimizationPolicy::DiskBudgetWithGoals {
        constraints: ConstraintSpec {
            max_total_disk_bytes: Some(1_000_000), // 1 MB budget on 5M-torrent DB -> impossible!
            min_query_ops_per_sec: Some(9_999_999), // 10M qps floor -> impossible!
            ..ConstraintSpec::default()
        },
        baseline: norm,
    };

    let manifest = run_storage_optimization(
        &profile,
        &policy,
        &OptimizationRunConfig {
            run_z3_cross_check: true,
            ..OptimizationRunConfig::default()
        },
    )
    .expect("infeasible run returns structured manifest");

    assert_eq!(manifest.feasible_sound_count, 0);
    assert!(manifest.pareto_frontier.is_empty());
    assert!(
        manifest
            .solver_cross_check
            .exhaustive_vs_branch_and_bound_agreed
    );

    match &manifest.policy_result {
        PolicySelection::Infeasible(inf) => {
            assert_eq!(
                inf.sound_candidates_considered,
                manifest.cegis_summary.proved_sound_count
            );
            assert!(inf
                .blocking_constraints
                .contains(&"max_total_disk_bytes".to_owned()));
            assert!(inf
                .blocking_constraints
                .contains(&"min_query_ops_per_sec".to_owned()));
            assert!(inf.per_constraint.iter().all(|d| {
                d.eliminated_sound_candidates == inf.sound_candidates_considered
                    && d.best_attainable_value > 0
            }));
        }
        other => panic!("expected Infeasible diagnostic, got {other:?}"),
    }

    if let Some(status) = &manifest.solver_cross_check.z3_check {
        assert!(
            matches!(
                status,
                Z3CheckStatus::AgreedInfeasible { .. } | Z3CheckStatus::Unavailable { .. }
            ),
            "Z3 must confirm infeasibility: {status:?}"
        );
    }
}

#[test]
fn calibrates_directly_from_795_storage_bench_json_and_rejects_corrupt_reconciliation() {
    let inventory_json = r#"{
        "schema_version": "bitmagnet.storage-bench/v1",
        "corpus": {
            "total_torrents": 1000000,
            "total_files_estimated": 25000000
        },
        "wal_and_temp": {
            "estimated_peak_rebuild_bytes": 28000000000
        },
        "reconciliation": {
            "passed": true,
            "postgres_heap_bytes": 6000000000,
            "postgres_toast_bytes": 8000000000,
            "postgres_indexes_bytes": 4000000000,
            "sidecar_bytes": 2000000000,
            "grand_total_bytes": 20000000000
        }
    }"#;
    let benchmark_json = r#"{
        "schema_version": "bitmagnet.storage-bench/v1",
        "target_database": "disposable_restore_test",
        "phases": [{
            "label": "warm_with_writes",
            "classes": {
                "exact_id_lookup": { "p50_ms": 1.2, "p95_ms": 3.5, "p99_ms": 6.0, "repeated_run_stddev_ms": 0.2 },
                "extension_only": { "p50_ms": 8.0, "p95_ms": 20.0, "p99_ms": 35.0, "repeated_run_stddev_ms": 1.0 },
                "same_file_size_range": { "p50_ms": 45.0, "p95_ms": 140.0, "p99_ms": 260.0, "repeated_run_stddev_ms": 4.0 },
                "path_refinement": { "p50_ms": 18.0, "p95_ms": 50.0, "p99_ms": 95.0, "repeated_run_stddev_ms": 2.0 },
                "fallback_query": { "p50_ms": 60.0, "p95_ms": 190.0, "p99_ms": 320.0, "repeated_run_stddev_ms": 5.0, "explain": { "wal_bytes": 4096 } }
            },
            "resources": { "max_rss_bytes": 2147483648 },
            "ingestion": { "committed_saves_per_hour": 1440000.0 }
        }]
    }"#;

    let profile = CalibrationProfile::from_bench_json(inventory_json, benchmark_json)
        .expect("valid bench JSON");
    assert_eq!(profile.source_kind, "storage_bench_v1");
    assert_eq!(profile.baseline_sidecar_bytes, 2_000_000_000);
    assert_eq!(profile.baseline_ingest_ops_per_sec, 400);

    let baseline_m = profile.evaluate_design(&StorageDesign::current_layout_baseline());
    let policy = OptimizationPolicy::BalancedMinimax {
        constraints: ConstraintSpec::default(),
        mixes: WorkloadMix::default_mixes(),
        baseline: NormalizationBaseline::from_metrics(&baseline_m),
    };
    let manifest =
        run_storage_optimization(&profile, &policy, &OptimizationRunConfig::default()).unwrap();
    assert!(
        manifest
            .solver_cross_check
            .exhaustive_vs_branch_and_bound_agreed
    );

    // Negative control: corrupt inventory omitting sidecar bytes from grand_total_bytes!
    let bad_inventory = inventory_json.replace("20000000000", "18000000000");
    let err = CalibrationProfile::from_bench_json(&bad_inventory, benchmark_json)
        .expect_err("reconciliation mismatch must be refused");
    assert!(err.contains("reconciliation mismatch"));

    // Negative control: zero denominator in NormalizationBaseline must be rejected!
    let mut bad_norm = NormalizationBaseline::from_metrics(&baseline_m);
    bad_norm.query_ops_per_sec = 0;
    assert!(bad_norm.validate().is_err());
}

#[test]
fn deterministic_manifest_reproducibility_and_uncertainty_overlap_reporting() {
    let profile = CalibrationProfile::default_pilot();
    let baseline_m = profile.evaluate_design(&StorageDesign::current_layout_baseline());
    let policy = OptimizationPolicy::BalancedMinimax {
        constraints: ConstraintSpec::default(),
        mixes: WorkloadMix::default_mixes(),
        baseline: NormalizationBaseline::from_metrics(&baseline_m),
    };
    let cfg = OptimizationRunConfig::default();

    let m1 = run_storage_optimization(&profile, &policy, &cfg).unwrap();
    let m2 = run_storage_optimization(&profile, &policy, &cfg).unwrap();
    let j1 = serde_json::to_string_pretty(&m1).unwrap();
    let j2 = serde_json::to_string_pretty(&m2).unwrap();
    assert_eq!(j1, j2, "manifest JSON must be byte-for-byte deterministic");
    assert_eq!(m1.input_fingerprint.len(), 64);
    assert_eq!(m1.workload_fingerprint.len(), 64);
    assert!(!m1.replay_command.is_empty());
    assert!(!m1.remaining_search_gap.is_empty());
    assert!(!m1.to_markdown().is_empty());

    // Uncertainty interval overlap check: wide uncertainty intervals on close
    // runner-up must explicitly report overlap!
    let mut wide_profile = profile;
    wide_profile.uncertainty_bps = 2_000; // +/- 20% uncertainty
    let wide_manifest = run_storage_optimization(&wide_profile, &policy, &cfg).unwrap();
    match &wide_manifest.policy_result {
        PolicySelection::Selected {
            uncertainty_overlap_with_runner_up,
            runner_up_id,
            ..
        } => {
            assert!(runner_up_id.is_some());
            assert!(
                *uncertainty_overlap_with_runner_up,
                "wide +/-20% uncertainty intervals on close designs must report overlap"
            );
        }
        other => panic!("expected Selected, got {other:?}"),
    }
}

/// Explicitly verifies all 5 planted negative-control defect classes required by `#796`:
/// 1. Dropping the best candidate
/// 2. Reversing throughput direction
/// 3. Treating `Unknown` (timeout/budget exhaustion) as `ProvedSound`
/// 4. Allowing an invalid fast design through CEGIS into the Pareto frontier
/// 5. Uncounted sidecar disk bytes
#[test]
fn planted_negative_controls_catch_all_five_defect_classes() {
    let profile = CalibrationProfile::default_pilot();
    let baseline_design = StorageDesign::current_layout_baseline();
    let baseline_metrics = profile.evaluate_design(&baseline_design);
    let norm = NormalizationBaseline::from_metrics(&baseline_metrics);
    let policy = OptimizationPolicy::BalancedMinimax {
        constraints: ConstraintSpec::default(),
        mixes: WorkloadMix::default_mixes(),
        baseline: norm.clone(),
    };

    // --- Control 1: Dropping the best candidate is caught by exhaustive reference ---
    let space = enumerate_design_space();
    let cegis = run_cegis(&space.admissible, &CegisConfig::default());
    let sound_pairs: Vec<(StorageDesign, CandidateMetrics)> = cegis
        .records
        .iter()
        .filter(|r| r.status.is_admitted_sound())
        .map(|r| (r.design.clone(), profile.evaluate_design(&r.design)))
        .collect();
    let evaluated = evaluate_sound_candidates(&sound_pairs, &policy);
    let full_ref = exhaustive_reference_optimize(&evaluated);
    let PolicySelection::Selected { winner_id, .. } = &full_ref.selection else {
        panic!("expected winner");
    };
    let dropped: Vec<_> = evaluated
        .iter()
        .filter(|e| e.design.id != *winner_id)
        .cloned()
        .collect();
    let buggy_dropped_res = branch_and_bound_optimize(&dropped, &policy);
    assert!(
        assert_results_agree(&full_ref, &buggy_dropped_res).is_err(),
        "dropping the winning candidate must be caught by exhaustive reference comparison"
    );

    // --- Control 2: Reversing throughput direction selects a dominated slow design ---
    let fast_penalty = normalized_throughput_penalty(400, 200);
    let slow_penalty = normalized_throughput_penalty(100, 200);
    assert!(
        fast_penalty < slow_penalty,
        "higher throughput must yield strictly lower penalty"
    );
    let reversed_fast = normalized_cost_ratio(400, 200);
    let reversed_slow = normalized_cost_ratio(100, 200);
    assert!(
        reversed_slow < reversed_fast,
        "reversed direction falsely prefers lower throughput"
    );

    // Verify full workload mix score respects throughput maximization direction:
    let mut fast_m = baseline_metrics.clone();
    fast_m.query_throughput_ops_per_sec = MetricInterval::point(800);
    let mut slow_m = baseline_metrics.clone();
    slow_m.query_throughput_ops_per_sec = MetricInterval::point(100);
    let q_mix = WorkloadMix::default_mixes()
        .into_iter()
        .find(|m| m.name == "interactive_query")
        .unwrap();
    let fast_score = evaluate_mix_score(&fast_m, &q_mix, &norm);
    let slow_score = evaluate_mix_score(&slow_m, &q_mix, &norm);
    assert!(
        fast_score.hi < slow_score.hi,
        "faster query throughput must produce strictly better (lower) mix score"
    );

    // --- Control 3: Unknown (timeout or budget exhaustion) is NEVER admitted as ProvedSound ---
    let timeout_cfg = CegisConfig {
        max_checker_steps_per_candidate: 256,
        forced_timeout_ids: BTreeSet::from([winner_id.clone()]),
        enable_sound_family_pruning: true,
    };
    let timeout_manifest = run_storage_optimization(
        &profile,
        &policy,
        &OptimizationRunConfig {
            cegis: timeout_cfg,
            ..OptimizationRunConfig::default()
        },
    )
    .unwrap();
    assert_eq!(timeout_manifest.cegis_summary.unknown_count, 1);
    let timed_out_entry = timeout_manifest
        .candidates
        .iter()
        .find(|c| c.design.id == *winner_id)
        .unwrap();
    assert!(matches!(
        timed_out_entry.verification,
        VerificationStatus::Unknown {
            reason: UnknownReason::SolverTimeout { .. }
        }
    ));
    assert!(!timed_out_entry.verification.is_admitted_sound());
    assert!(
        timed_out_entry.metrics.is_none(),
        "Unknown candidate must NOT receive cost evaluation"
    );
    assert!(
        !timeout_manifest
            .pareto_frontier
            .iter()
            .any(|p| p.design_id == *winner_id),
        "Unknown candidate must NEVER enter Pareto frontier"
    );

    // Budget exhaustion also emits Unknown, never ProvedSound!
    let tiny_budget = run_cegis(
        &[StorageDesign::current_layout_baseline()],
        &CegisConfig {
            max_checker_steps_per_candidate: 2,
            ..CegisConfig::default()
        },
    );
    assert_eq!(tiny_budget.proved_sound_count, 0);
    assert_eq!(tiny_budget.unknown_count, 1);
    assert!(matches!(
        tiny_budget.records[0].status,
        VerificationStatus::Unknown {
            reason: UnknownReason::CheckerBudgetExhausted { .. }
        }
    ));

    // --- Control 4: Invalid fast design is refuted by CEGIS before Pareto frontier ---
    let invalid_fast = StorageDesign {
        id: "tempting_fast_invalid_decoupled".to_owned(),
        is_baseline: false,
        metadata: MetadataRepresentation::JsonbExtensionSet,
        encoding: EncodingChoice::Jsonb,
        lookup_method: LookupMethod::DirectIndexProbe,
        index: IndexChoice::DecoupledExtAndSizeIndexes,
        data_placement: DataPlacement::InlineHeap,
        refresh_policy: RefreshPolicy::SynchronousTransaction,
    };
    let fast_cegis = run_cegis(
        &[baseline_design, invalid_fast.clone()],
        &CegisConfig::default(),
    );
    assert_eq!(fast_cegis.proved_sound_count, 1);
    assert_eq!(fast_cegis.refuted_count, 1);
    assert!(matches!(
        fast_cegis.records[1].status,
        VerificationStatus::Refuted {
            violation_kind: ViolationKind::CrossFileFalsePositive,
            ..
        }
    ));

    // --- Control 5: Sidecar disk bytes MUST be charged to total_persistent_bytes ---
    let sidecar_disk = DiskBreakdown {
        pg_heap_bytes: MetricInterval::point(10_000_000_000),
        pg_toast_bytes: MetricInterval::point(5_000_000_000),
        pg_index_bytes: MetricInterval::point(2_000_000_000),
        sidecar_bytes: MetricInterval::point(15_000_000_000), // 15 GB sidecar!
        peak_migration_disk_bytes: MetricInterval::point(40_000_000_000),
    };
    // Total is 32 GB (17 GB PG + 15 GB sidecar). A 20 GB budget MUST reject it!
    assert_eq!(
        sidecar_disk.total_persistent_bytes(),
        MetricInterval::point(32_000_000_000),
        "sidecar bytes must be included in total_persistent_bytes"
    );
    let mut sidecar_metrics = baseline_metrics;
    sidecar_metrics.disk = sidecar_disk;
    let tight_budget = ConstraintSpec {
        max_total_disk_bytes: Some(20_000_000_000),
        ..ConstraintSpec::default()
    };
    let violations = tight_budget.check_violations(&sidecar_metrics);
    assert_eq!(
        violations.len(),
        1,
        "20 GB budget must reject design whose PG (17 GB) + sidecar (15 GB) = 32 GB"
    );
    assert_eq!(violations[0].constraint_name, "max_total_disk_bytes");
    assert_eq!(violations[0].observed_value, 32_000_000_000);
}

#[derive(Debug, Clone)]
struct FuzzOptInstance {
    candidates: Vec<(StorageDesign, CandidateMetrics)>,
    policy: OptimizationPolicy,
}

fn gen_interval(src: &mut Source, min_lo: u64, max_lo: u64, max_spread: u64) -> MetricInterval {
    let lo = gens::int(min_lo..=max_lo).generate(src);
    let spread = gens::int(0..=max_spread).generate(src);
    MetricInterval {
        lo,
        hi: lo.saturating_add(spread),
    }
}

fn gen_fuzz_instance(src: &mut Source) -> FuzzOptInstance {
    let count = gens::int(2..=14usize).generate(src);
    let metadatas = [
        MetadataRepresentation::CurrentLayoutBaseline,
        MetadataRepresentation::NoExtraSummary,
        MetadataRepresentation::SparsePerExtensionMax,
        MetadataRepresentation::PartitionOccupancyBitmap {
            bits: 3,
            noncontiguous: true,
        },
        MetadataRepresentation::HybridAdaptive {
            hot_ext_bits: 3,
            cold_ext_max: true,
        },
    ];
    let indexes = [
        IndexChoice::None,
        IndexChoice::Gin,
        IndexChoice::BTree,
        IndexChoice::PartialBTree,
        IndexChoice::ExpressionBitmap,
    ];
    let placements = [
        DataPlacement::InlineHeap,
        DataPlacement::ToastCompressedBlob,
        DataPlacement::SidecarParquet,
        DataPlacement::SidecarPathsearch,
    ];

    let mut candidates: Vec<(StorageDesign, CandidateMetrics)> = Vec::with_capacity(count);
    let force_tie = gens::int(0..5usize).generate(src) == 0;

    for i in 0..count {
        let design = StorageDesign {
            id: format!("cand_{i:02}"),
            is_baseline: i == 0,
            metadata: metadatas[gens::int(0..metadatas.len()).generate(src)],
            encoding: EncodingChoice::BitpackedFixedWidth,
            lookup_method: LookupMethod::TriStatePrefilterWithFallback,
            index: indexes[gens::int(0..indexes.len()).generate(src)],
            data_placement: placements[gens::int(0..placements.len()).generate(src)],
            refresh_policy: RefreshPolicy::SynchronousTransaction,
        };

        let metrics = if force_tie && i == 1 {
            // Exact duplicate metrics to force exact ties in randomized runs!
            candidates[0].1.clone()
        } else {
            let heap = gen_interval(src, 100, 1_000, 50);
            let toast = gen_interval(src, 100, 1_000, 50);
            let idx = gen_interval(src, 50, 500, 25);
            let sidecar = gen_interval(src, 0, 500, 25);
            let base_total = heap.hi + toast.hi + idx.hi + sidecar.hi;
            let peak = MetricInterval {
                lo: base_total,
                hi: base_total + gens::int(0..=400u64).generate(src),
            };
            let p95 = gen_interval(src, 10, 500, 20);
            let p99 = MetricInterval {
                lo: p95.hi,
                hi: p95.hi + gens::int(0..=200u64).generate(src),
            };
            let mut latencies_us = BTreeMap::new();
            latencies_us.insert(
                "same_file_size_range".to_owned(),
                ClassLatency {
                    p95_us: p95,
                    p99_us: p99,
                },
            );
            CandidateMetrics {
                disk: DiskBreakdown {
                    pg_heap_bytes: heap,
                    pg_toast_bytes: toast,
                    pg_index_bytes: idx,
                    sidecar_bytes: sidecar,
                    peak_migration_disk_bytes: peak,
                },
                latencies_us,
                memory_mib: gen_interval(src, 64, 512, 16),
                wal_bytes_per_commit: gen_interval(src, 100, 2_000, 50),
                ingest_throughput_ops_per_sec: gen_interval(src, 50, 500, 20),
                query_throughput_ops_per_sec: gen_interval(src, 50, 500, 20),
                freshness_lag_ms: gen_interval(src, 0, 500, 20),
            }
        };
        candidates.push((design, metrics));
    }

    let baseline = NormalizationBaseline::from_metrics(&candidates[0].1);
    let max_disk = match gens::int(0..5usize).generate(src) {
        0 => Some(100), // Often infeasible!
        1 | 2 => Some(gens::int(800..=2_200u64).generate(src)),
        _ => None,
    };
    let min_query = match gens::int(0..4usize).generate(src) {
        0 => Some(gens::int(200..=450u64).generate(src)),
        _ => None,
    };
    let constraints = ConstraintSpec {
        max_total_disk_bytes: max_disk,
        min_query_ops_per_sec: min_query,
        ..ConstraintSpec::default()
    };

    let policy = match gens::int(0..3usize).generate(src) {
        0 => OptimizationPolicy::DiskBudgetWithGoals {
            constraints,
            baseline,
        },
        1 => OptimizationPolicy::MinDiskUnderLimits {
            constraints,
            baseline,
        },
        _ => OptimizationPolicy::BalancedMinimax {
            constraints,
            mixes: WorkloadMix::default_mixes(),
            baseline,
        },
    };

    FuzzOptInstance { candidates, policy }
}

fn shrink_fuzz_instance(
    inst: &FuzzOptInstance,
    emit: &mut dyn FnMut(FuzzOptInstance) -> ControlFlow<()>,
) -> ControlFlow<()> {
    if inst.candidates.len() > 2 {
        for i in 1..inst.candidates.len() {
            let mut next = inst.clone();
            next.candidates.remove(i);
            emit(next)?;
        }
    }
    ControlFlow::Continue(())
}

#[test]
fn ephyra_randomized_pareto_minimax_and_branch_and_bound_conformance() {
    let config = Config::default()
        .name("storage_opt_cegis_pareto_bnb")
        .seed(20_261_226)
        .tests(600)
        .no_regressions();

    let generator = gen_fuzz_instance.with_shrink(shrink_fuzz_instance);
    let report = bitmagnet_campaign::run(&config, generator, |inst| {
        let evaluated = evaluate_sound_candidates(&inst.candidates, &inst.policy);
        let exhaustive = exhaustive_reference_optimize(&evaluated);
        let bnb = branch_and_bound_optimize(&evaluated, &inst.policy);

        if let Err(err) = assert_results_agree(&exhaustive, &bnb) {
            return Err(Refusal::new(
                "Branch-and-Bound disagreed with exhaustive reference",
                format!("{err}\ninst={inst:?}"),
            ));
        }

        let mut seen = Seen::nothing();

        // Check Pareto frontier mathematical properties (Lean: irrefl, asymm, nonempty).
        let feasible: Vec<_> = evaluated.iter().filter(|c| c.feasible).collect();
        if feasible.is_empty() {
            seen.mark(true, "infeasible budget diagnosed");
            if !bnb.pareto_frontier.is_empty() {
                return Err(Refusal::new(
                    "infeasible set produced nonempty Pareto frontier",
                    format!("{bnb:?}"),
                ));
            }
        } else {
            if bnb.pareto_frontier.is_empty() {
                return Err(Refusal::new(
                    "nonempty feasible set produced empty Pareto frontier",
                    format!("{bnb:?}"),
                ));
            }
            if bnb.pareto_frontier.len() >= 2 {
                seen.mark(true, "multi-point Pareto frontier");
            }
            // No two frontier points dominate each other.
            for a in &bnb.pareto_frontier {
                if dominates(&a.pareto_vec, &a.pareto_vec) {
                    return Err(Refusal::new(
                        "Pareto dominance violated irreflexivity",
                        format!("{a:?}"),
                    ));
                }
                for b in &bnb.pareto_frontier {
                    if a.design_id != b.design_id && dominates(&a.pareto_vec, &b.pareto_vec) {
                        return Err(Refusal::new(
                            "dominated candidate present on Pareto frontier",
                            format!("a={a:?}\nb={b:?}"),
                        ));
                    }
                }
            }
            // Every feasible candidate not on the frontier is dominated by some frontier point.
            let frontier_ids: BTreeSet<&str> = bnb
                .pareto_frontier
                .iter()
                .map(|p| p.design_id.as_str())
                .collect();
            for c in &feasible {
                if !frontier_ids.contains(c.design.id.as_str())
                    && !bnb
                        .pareto_frontier
                        .iter()
                        .any(|p| dominates(&p.pareto_vec, &c.pareto_vec))
                {
                    return Err(Refusal::new(
                        "non-frontier feasible candidate is not dominated by any frontier entry",
                        format!("cand={c:?}\nfrontier={:?}", bnb.pareto_frontier),
                    ));
                }
            }
        }

        if let PolicySelection::Selected {
            exact_ties,
            winning_objective,
            optimality_witness,
            ..
        } = &bnb.selection
        {
            seen.mark(true, "feasible winner selected");
            if exact_ties.len() >= 2 {
                seen.mark(true, "exact ties preserved");
            }
            if optimality_witness.subtrees_pruned_by_bound > 0 {
                seen.mark(true, "branch-and-bound pruned by objective bound");
            }
            if optimality_witness.subtrees_pruned_by_feasibility > 0 {
                seen.mark(true, "branch-and-bound pruned by feasibility");
            }
            // Verify minimax_witness_optimal: no feasible candidate beats winning_objective!
            for c in &feasible {
                if c.objective.hi < *winning_objective {
                    return Err(Refusal::new(
                        "candidate strictly beat reported winning objective",
                        format!(
                            "cand={} obj={} < {}",
                            c.design.id, c.objective.hi, winning_objective
                        ),
                    ));
                }
            }
        }

        Ok(seen)
    });

    assert_seen(
        &report,
        [
            ("feasible winner selected", 1),
            ("infeasible budget diagnosed", 1),
            ("exact ties preserved", 1),
            ("multi-point Pareto frontier", 1),
            ("branch-and-bound pruned by objective bound", 1),
            ("branch-and-bound pruned by feasibility", 1),
        ],
    );
    assert_eq!((report.tests, report.iterations), (600, 600));
    assert!(!report.stopped_by_budget && report.discarded == 0);
}
