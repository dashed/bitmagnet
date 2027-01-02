//! Deterministic CI reproducibility, like-environment frontier comparison,
//! advisory trial guardrails, and all 5 mandatory negative-control tests
//! (`dashed/bitmagnet#809`).

use std::process::Command;

use bitmagnet_storage_opt::cegis::{
    PruningProvenance, UnknownReason, VerificationStatus, ViolationKind,
};
use bitmagnet_storage_opt::design::MetricInterval;
use bitmagnet_storage_opt::repro::{
    compare_reports, deterministic_sample_report, run_ci_self_check, ComparisonPolicy,
    ComparisonVerdict, InsufficientEvidenceReason, IntegrityViolation,
    COMPARISON_REPORT_SCHEMA_VERSION, REPRO_REPORT_SCHEMA_VERSION,
};

fn bin_path() -> &'static str {
    env!("CARGO_BIN_EXE_bitmagnet-storage-opt")
}

#[test]
fn positive_like_environment_comparison_reports_disk_savings_and_advisory_guardrails() {
    let base = deterministic_sample_report("rev-100");
    let mut cand = deterministic_sample_report("rev-101");

    // Candidate saves 4 GB of index disk, has 6% p95 regression on rare_vob
    // (exceeds 5% advisory trial guardrail) and 6% throughput drop on cjk.
    cand.candidates[1]
        .workloads
        .get_mut("rare_vob")
        .unwrap()
        .p95_us = 4_460; // +6.19%
    cand.candidates[1]
        .workloads
        .get_mut("cjk")
        .unwrap()
        .throughput_ops_per_sec = 580; // -6.45%

    let report = compare_reports(&base, &cand, &ComparisonPolicy::default());
    assert_eq!(report.schema_version, COMPARISON_REPORT_SCHEMA_VERSION);
    assert_eq!(report.verdict, ComparisonVerdict::Passed);
    assert!(
        report
            .evidence_separation
            .performance_evidence_is_distinct_from_assurance
    );
    assert!(report.evidence_separation.live_database_mutation_prohibited);
    assert!(!report.trial_guardrails.enforced);
    assert_eq!(report.trial_guardrails.max_p95_regression_bps, 500);
    assert_eq!(report.trial_guardrails.max_p99_regression_bps, 1_000);
    assert_eq!(report.trial_guardrails.max_throughput_loss_bps, 500);

    let opt = report
        .candidates
        .iter()
        .find(|c| c.design_id == "part_3b_nc__bitpack__tristate_fb__exprbm__heap__sync")
        .expect("optimized candidate comparison");
    assert_eq!(opt.net_disk_savings_bytes, 4_000_000_000);
    assert!(opt.net_disk_savings_bps > 900);
    assert!(
        opt.trial_guardrail_breaches
            .iter()
            .any(|b| b.workload_class == "rare_vob" && b.metric == "p95_us"),
        "expected advisory p95 regression breach on rare_vob"
    );
    assert!(
        opt.trial_guardrail_breaches
            .iter()
            .any(|b| b.workload_class == "cjk" && b.metric == "throughput_ops_per_sec"),
        "expected advisory throughput loss breach on cjk"
    );
    assert!(!report.to_markdown().is_empty());
    assert!(!base.to_markdown().is_empty());
}

/// Verifies ALL FIVE mandatory `#809` negative controls:
/// 1. Bypass / uncounted sidecar disk bytes
/// 2. Stale / incomparable environment report -> InsufficientEvidence
/// 3. Omitted required workload (`rare_vob`, `selective_mkv`, `cjk`, `deep_pagination`)
/// 4. Silently skipped checker (zero selected cases, missing compiler version, skipped oracle, zero witnesses)
/// 5. Invalid fast design (Refuted / Unknown / parity mismatch passing latency & disk guardrails)
#[test]
fn five_mandatory_809_negative_controls_are_rejected_for_intended_reasons() {
    let base = deterministic_sample_report("rev-base");
    let policy = ComparisonPolicy::default();

    // --- Control 1: Uncounted sidecar / bypass of DiskBreakdown::total_persistent_bytes ---
    let mut uncounted = deterministic_sample_report("rev-base");
    uncounted.candidates[1].disk.sidecar_bytes = MetricInterval::point(12_000_000_000);
    // Claims only PG bytes (36 GB), hiding 12 GB sidecar!
    uncounted.candidates[1].reported_total_disk_bytes = 36_000_000_000;
    let res1 = compare_reports(&base, &uncounted, &policy);
    match res1.verdict {
        ComparisonVerdict::Rejected { violations } => {
            assert!(
                violations.iter().any(|v| matches!(
                    v,
                    IntegrityViolation::UncountedSidecarOrDiskBypass {
                        reported_total_bytes: 36_000_000_000,
                        authoritative_total_bytes: 48_000_000_000,
                        sidecar_bytes: 12_000_000_000,
                        ..
                    }
                )),
                "uncounted sidecar bytes must be rejected: {violations:?}"
            );
        }
        other => panic!("expected Rejected for uncounted sidecar, got {other:?}"),
    }

    // --- Control 2: Stale / incomparable environment / too-noisy report -> InsufficientEvidence ---
    let mut stale = deterministic_sample_report("rev-old");
    stale.environment.report_age_days = Some(30);
    stale.environment.logical_cpus = 16;
    stale.environment.postgres_version = "PostgreSQL 15.1".to_owned();
    stale.environment.corpus_fingerprint = "different-corpus".to_owned();
    let strict_rev_policy = ComparisonPolicy {
        require_matching_revision: true,
        ..ComparisonPolicy::default()
    };
    let res2 = compare_reports(&base, &stale, &strict_rev_policy);
    match res2.verdict {
        ComparisonVerdict::InsufficientEvidence { reasons } => {
            assert!(reasons
                .iter()
                .any(|r| matches!(r, InsufficientEvidenceReason::StaleReportExpired { .. })));
            assert!(reasons.iter().any(|r| matches!(
                r,
                InsufficientEvidenceReason::StaleReportRevisionMismatch { .. }
            )));
            assert!(reasons
                .iter()
                .any(|r| matches!(r, InsufficientEvidenceReason::HardwareMismatch { .. })));
            assert!(reasons.iter().any(|r| matches!(
                r,
                InsufficientEvidenceReason::PostgresVersionMismatch { .. }
            )));
            assert!(reasons.iter().any(|r| matches!(
                r,
                InsufficientEvidenceReason::CorpusFingerprintMismatch { .. }
            )));
        }
        other => {
            panic!("expected InsufficientEvidence for stale/incomparable report, got {other:?}")
        }
    }

    // Also verify excessive noise / under-sampled runs return InsufficientEvidence!
    let mut noisy = deterministic_sample_report("rev-base");
    noisy.candidates[1]
        .workloads
        .get_mut("selective_mkv")
        .unwrap()
        .run_count = 1;
    noisy.candidates[1]
        .workloads
        .get_mut("rare_vob")
        .unwrap()
        .p95_ci95_half_width_us = 2_000; // 47.6% half-width > 25% limit
    let res2_noisy = compare_reports(&base, &noisy, &policy);
    match res2_noisy.verdict {
        ComparisonVerdict::InsufficientEvidence { reasons } => {
            assert!(reasons
                .iter()
                .any(|r| matches!(r, InsufficientEvidenceReason::InsufficientRunCount { .. })));
            assert!(reasons.iter().any(|r| matches!(
                r,
                InsufficientEvidenceReason::ExcessiveMeasurementNoise { .. }
            )));
        }
        other => panic!("expected InsufficientEvidence for noisy report, got {other:?}"),
    }

    // --- Control 3: Omitted workload class (`rare_vob`, `selective_mkv`, `cjk`, `deep_pagination`) ---
    for required in ["rare_vob", "selective_mkv", "cjk", "deep_pagination"] {
        let mut omitted = deterministic_sample_report("rev-base");
        omitted.candidates[1].workloads.remove(required);
        let res3 = compare_reports(&base, &omitted, &policy);
        match res3.verdict {
            ComparisonVerdict::Rejected { violations } => {
                assert!(
                    violations.iter().any(|v| matches!(
                        v,
                        IntegrityViolation::OmittedWorkload { missing_workloads, .. }
                        if missing_workloads.contains(&required.to_owned())
                    )),
                    "omitting required workload `{required}` must be rejected: {violations:?}"
                );
            }
            other => panic!("expected Rejected when omitting `{required}`, got {other:?}"),
        }
    }

    // --- Control 4: Silently skipped checker ---
    let mut skipped = deterministic_sample_report("rev-base");
    skipped.checker_integrity.selected_cases = 0;
    skipped.checker_integrity.planted_controls_passed = 0;
    skipped.checker_integrity.witnesses_recorded = 0;
    skipped.checker_integrity.oracle_checked = false;
    skipped.checker_integrity.slean_theorems_checked = 0;
    skipped.checker_integrity.compiler_version_recorded.clear();
    let res4 = compare_reports(&base, &skipped, &policy);
    match res4.verdict {
        ComparisonVerdict::Rejected { violations } => {
            let skipped_count = violations
                .iter()
                .filter(|v| matches!(v, IntegrityViolation::SilentlySkippedChecker { .. }))
                .count();
            assert!(
                skipped_count >= 6,
                "every skipped-checker defect must be reported (got {skipped_count}: {violations:?})"
            );
        }
        other => panic!("expected Rejected for silently skipped checker, got {other:?}"),
    }

    // --- Control 5: Invalid fast design (Refuted, Unknown, or parity mismatch) ---
    for (label, mutator) in [
        (
            "refuted_fast",
            Box::new(
                |r: &mut bitmagnet_storage_opt::repro::ReproducibleArtifactReport| {
                    r.candidates[1].verification = VerificationStatus::Refuted {
                        counterexample_id: 0,
                        violation_kind: ViolationKind::CrossFileFalsePositive,
                        provenance: PruningProvenance::InstanceCounterexample {
                            counterexample_id: 0,
                            from_bank: false,
                        },
                    };
                },
            )
                as Box<dyn Fn(&mut bitmagnet_storage_opt::repro::ReproducibleArtifactReport)>,
        ),
        (
            "unknown_fast",
            Box::new(
                |r: &mut bitmagnet_storage_opt::repro::ReproducibleArtifactReport| {
                    r.candidates[1].verification = VerificationStatus::Unknown {
                        reason: UnknownReason::SolverTimeout { timeout_ms: 5_000 },
                    };
                },
            ),
        ),
        (
            "parity_mismatch_fast",
            Box::new(
                |r: &mut bitmagnet_storage_opt::repro::ReproducibleArtifactReport| {
                    r.candidates[1].parity_mismatches = 1;
                },
            ),
        ),
    ] {
        let mut fast_bad = deterministic_sample_report("rev-base");
        // Huge disk savings and 10x faster latency MUST NEVER excuse a correctness failure!
        for w in fast_bad.candidates[1].workloads.values_mut() {
            w.p95_us = 200;
            w.p95_ci95_half_width_us = 5;
            w.p99_us = 300;
            w.p99_ci95_half_width_us = 8;
            w.throughput_ops_per_sec = 50_000;
            w.throughput_ci95_half_width = 500;
        }
        mutator(&mut fast_bad);
        let res5 = compare_reports(&base, &fast_bad, &policy);
        match res5.verdict {
            ComparisonVerdict::Rejected { violations } => {
                assert!(
                    violations
                        .iter()
                        .any(|v| matches!(v, IntegrityViolation::CorrectnessFailure { .. })),
                    "invalid fast design `{label}` must be rejected: {violations:?}"
                );
            }
            other => panic!("expected Rejected for invalid fast design `{label}`, got {other:?}"),
        }
    }
}

#[test]
fn cli_ci_check_and_compare_reports_work_end_to_end() {
    let report = run_ci_self_check(false).expect("ci self check passes");
    assert_eq!(report.schema_version, REPRO_REPORT_SCHEMA_VERSION);
    assert_eq!(report.five_negative_controls_verified.len(), 5);
    assert_eq!(report.minimax_incorrect_definitive, 0);
    assert!(report.exhaustive_vs_bnb_agreed);

    let out = Command::new(bin_path())
        .args(["ci-check", "--json"])
        .output()
        .expect("run ci-check CLI");
    assert!(
        out.status.success(),
        "ci-check CLI failed:\nstderr={}",
        String::from_utf8_lossy(&out.stderr)
    );
    let parsed: serde_json::Value =
        serde_json::from_slice(&out.stdout).expect("parse ci-check JSON");
    assert_eq!(parsed["minimax_partitions"], 4140);
    assert_eq!(parsed["minimax_incorrect_definitive"], 0);
    assert_eq!(
        parsed["five_negative_controls_verified"]
            .as_object()
            .unwrap()
            .len(),
        5
    );

    // End-to-end CLI compare-reports: identical reports pass, tampered report exits non-zero.
    let dir = std::env::temp_dir().join(format!("bitmagnet-809-cli-{}", std::process::id()));
    std::fs::create_dir_all(&dir).expect("create temp dir");
    let base_path = dir.join("base.json");
    let cand_path = dir.join("cand.json");
    let bad_path = dir.join("bad.json");
    let sample = deterministic_sample_report("cli-rev");
    let sample_json = serde_json::to_string_pretty(&sample).unwrap();
    std::fs::write(&base_path, &sample_json).unwrap();
    std::fs::write(&cand_path, &sample_json).unwrap();

    let mut bad = sample;
    bad.candidates[1].workloads.remove("cjk");
    std::fs::write(&bad_path, serde_json::to_string_pretty(&bad).unwrap()).unwrap();

    let ok_cmp = Command::new(bin_path())
        .args([
            "compare-reports",
            "--baseline",
            base_path.to_str().unwrap(),
            "--candidate",
            cand_path.to_str().unwrap(),
        ])
        .output()
        .expect("run compare-reports ok");
    assert!(
        ok_cmp.status.success(),
        "compare-reports should exit 0 on matching reports:\nstderr={}",
        String::from_utf8_lossy(&ok_cmp.stderr)
    );

    let bad_cmp = Command::new(bin_path())
        .args([
            "compare-reports",
            "--baseline",
            base_path.to_str().unwrap(),
            "--candidate",
            bad_path.to_str().unwrap(),
        ])
        .output()
        .expect("run compare-reports bad");
    assert!(
        !bad_cmp.status.success(),
        "compare-reports must exit non-zero when cjk workload is omitted"
    );

    let _ = std::fs::remove_dir_all(&dir);
}
