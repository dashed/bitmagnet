//! Fail-closed validation for [`InventoryReport`] and [`BenchmarkReport`].
//!
//! Ensures missing query classes, zero/skipped runs, broken reconciliation
//! totals, non-disposable runs, or incompatible environments ALWAYS fail closed.

use crate::reconcile::verify_inventory_report;
use crate::safety::MIN_REQUIRED_GOOSE_MIGRATION;
use crate::schema::{
    BenchmarkReport, BenchmarkValidationSummary, InventoryReport, QueryClass, SCHEMA_VERSION,
};

/// Validates an [`InventoryReport`] fail-closed.
pub(crate) fn validate_inventory_report(report: &InventoryReport) -> Result<(), Vec<String>> {
    let mut errors = Vec::new();
    if report.schema_version != SCHEMA_VERSION {
        errors.push(format!(
            "unsupported schema_version {:?} (expected {:?})",
            report.schema_version, SCHEMA_VERSION
        ));
    }
    if !report.read_only_verified {
        errors.push("inventory report is missing read_only_verified = true".to_owned());
    }
    let recon = verify_inventory_report(report);
    if !recon.passed {
        errors.extend(recon.errors);
    }
    if errors.is_empty() {
        Ok(())
    } else {
        Err(errors)
    }
}

/// Validates a [`BenchmarkReport`] fail-closed.
///
/// Checks:
/// - `schema_version` matches [`SCHEMA_VERSION`]
/// - `disposable_guard_passed == true`
/// - smoke mode MUST be labeled `synthetic == true`
/// - compatible Goose migration head (`>= MIN_REQUIRED_GOOSE_MIGRATION`)
/// - non-empty `phases`
/// - every phase includes ALL 12 required [`QueryClass::ALL`] classes
/// - no class has `sample_count == 0` or `skipped_count > 0`
/// - all fractions are finite and in `[0.0, 1.0]`
/// - optional `post_run_inventory` passes full reconciliation
pub(crate) fn validate_benchmark_report(
    report: &BenchmarkReport,
    fail_on_query_errors: bool,
) -> BenchmarkValidationSummary {
    let mut missing_classes = Vec::new();
    let mut zero_sample_classes = Vec::new();
    let mut skipped_classes = Vec::new();
    let mut errors = Vec::new();

    if report.schema_version != SCHEMA_VERSION {
        errors.push(format!(
            "unsupported schema_version {:?} (expected {:?})",
            report.schema_version, SCHEMA_VERSION
        ));
    }
    if !report.disposable_guard_passed {
        errors.push("benchmark report did not pass disposable database guard".to_owned());
    }
    if report.mode == "smoke" && !report.synthetic {
        errors.push("smoke mode report MUST be explicitly labeled synthetic = true".to_owned());
    }
    match report.environment.applied_goose_migration_head {
        Some(head) if head >= MIN_REQUIRED_GOOSE_MIGRATION => {}
        other => errors.push(format!(
            "incompatible environment: applied Goose migration head is {other:?} (minimum required: {MIN_REQUIRED_GOOSE_MIGRATION})"
        )),
    }
    if report.phases.is_empty() {
        errors.push("benchmark report has zero phases (empty run)".to_owned());
    }

    for phase in &report.phases {
        if phase.repeat_runs == 0 {
            errors.push(format!("phase {:?} has repeat_runs == 0", phase.label));
        }
        for required in QueryClass::ALL {
            let key = required.as_str();
            match phase.classes.get(key) {
                None => {
                    let tag = format!("{}:{key}", phase.label);
                    missing_classes.push(tag.clone());
                    errors.push(format!("missing required query class {tag}"));
                }
                Some(metrics) => {
                    if metrics.sample_count == 0 {
                        let tag = format!("{}:{key}", phase.label);
                        zero_sample_classes.push(tag.clone());
                        errors.push(format!("query class {tag} has zero samples"));
                    }
                    if metrics.skipped_count > 0 {
                        let tag = format!("{}:{key}", phase.label);
                        skipped_classes.push(tag.clone());
                        errors.push(format!(
                            "query class {tag} had {} skipped run(s)",
                            metrics.skipped_count
                        ));
                    }
                    if !metrics.timeout_fraction.is_finite()
                        || !(0.0..=1.0).contains(&metrics.timeout_fraction)
                    {
                        errors.push(format!(
                            "query class {}:{key} has invalid timeout_fraction {}",
                            phase.label, metrics.timeout_fraction
                        ));
                    }
                    if !metrics.error_fraction.is_finite()
                        || !(0.0..=1.0).contains(&metrics.error_fraction)
                    {
                        errors.push(format!(
                            "query class {}:{key} has invalid error_fraction {}",
                            phase.label, metrics.error_fraction
                        ));
                    }
                    if fail_on_query_errors
                        && (metrics.error_count > 0 || metrics.timeout_count > 0)
                    {
                        errors.push(format!(
                            "query class {}:{key} had {} error(s) and {} timeout(s)",
                            phase.label, metrics.error_count, metrics.timeout_count
                        ));
                    }
                }
            }
        }
    }

    if let Some(inv) = &report.post_run_inventory {
        if let Err(inv_errors) = validate_inventory_report(inv) {
            for e in inv_errors {
                errors.push(format!("post_run_inventory: {e}"));
            }
        }
    }

    BenchmarkValidationSummary {
        passed: errors.is_empty(),
        missing_classes,
        zero_sample_classes,
        skipped_classes,
        errors,
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;
    use crate::reconcile::tests::sample_valid_inventory;
    use crate::schema::{
        BenchmarkPhase, CacheState, DualWriteStatus, EnvironmentMetadata, HardwareSummary,
        QueryClassMetrics, ResourceUsageSummary,
    };

    fn sample_valid_benchmark() -> BenchmarkReport {
        let mut classes = BTreeMap::new();
        for class in QueryClass::ALL {
            classes.insert(
                class.as_str().to_owned(),
                QueryClassMetrics {
                    query_class: class,
                    cache_state: CacheState::Warm,
                    concurrent_writes_active: false,
                    sample_count: 3,
                    skipped_count: 0,
                    timeout_count: 0,
                    error_count: 0,
                    timeout_fraction: 0.0,
                    error_fraction: 0.0,
                    p50_ms: 1.5,
                    p95_ms: 2.0,
                    p99_ms: 2.1,
                    min_ms: 1.0,
                    max_ms: 2.1,
                    mean_ms: 1.53,
                    run_medians_ms: vec![1.4, 1.5, 1.6],
                    repeated_run_stddev_ms: 0.1,
                    repeated_run_iqr_ms: 0.1,
                    repeated_run_min_p50_ms: 1.4,
                    repeated_run_max_p50_ms: 1.6,
                    rows_returned_total: 10,
                    full_blob_fetches: 0,
                    bytes_decoded: 0,
                    rejected_candidates: 0,
                    explain: None,
                },
            );
        }

        let phase = BenchmarkPhase {
            label: "warm_read_only".to_owned(),
            cache_state: CacheState::Warm,
            concurrent_writes_active: false,
            repeat_runs: 3,
            classes,
            resources: ResourceUsageSummary {
                cpu_user_ms: 5.0,
                cpu_system_ms: 1.0,
                max_rss_bytes: Some(64 * 1024 * 1024),
            },
            ingestion: None,
        };

        let mut report = BenchmarkReport {
            schema_version: SCHEMA_VERSION.to_owned(),
            generated_at: "2027-01-02T00:00:00Z".to_owned(),
            mode: "smoke".to_owned(),
            synthetic: true,
            seed: 795,
            disposable_guard_passed: true,
            target_database: "bitmagnet_smoke".to_owned(),
            environment: EnvironmentMetadata {
                git_revision: "test-rev".to_owned(),
                applied_goose_migration_head: Some(48),
                expected_newest_migration: 48,
                postgres_version: "PostgreSQL 16.4".to_owned(),
                postgres_settings: BTreeMap::new(),
                enabled_search_backends: vec!["postgres".to_owned()],
                hardware: HardwareSummary {
                    os: "linux".to_owned(),
                    arch: "x86_64".to_owned(),
                    logical_cpus: 4,
                    total_memory_bytes: None,
                },
                stats_reset_at: None,
                stats_observation_seconds: None,
                cache_state: CacheState::Warm,
                seed: Some(795),
                torrent_files_exists: false,
                dual_write_detected: DualWriteStatus::LegacyTableAbsent,
            },
            phases: vec![phase],
            post_run_inventory: Some(sample_valid_inventory(true)),
            validation: BenchmarkValidationSummary {
                passed: true,
                missing_classes: Vec::new(),
                zero_sample_classes: Vec::new(),
                skipped_classes: Vec::new(),
                errors: Vec::new(),
            },
        };
        report.validation = validate_benchmark_report(&report, true);
        report
    }

    #[test]
    fn positive_control_all_twelve_classes_pass() {
        let report = sample_valid_benchmark();
        assert!(report.validation.passed, "{:?}", report.validation.errors);
    }

    #[test]
    fn negative_control_missing_query_class_fails() {
        let mut report = sample_valid_benchmark();
        report.phases[0].classes.remove("cjk_search");
        let v = validate_benchmark_report(&report, true);
        assert!(!v.passed);
        assert_eq!(v.missing_classes, vec!["warm_read_only:cjk_search"]);
    }

    #[test]
    fn negative_control_empty_or_skipped_run_fails() {
        let mut zero_run = sample_valid_benchmark();
        zero_run.phases[0]
            .classes
            .get_mut("broad_term")
            .unwrap()
            .sample_count = 0;
        let v = validate_benchmark_report(&zero_run, true);
        assert!(!v.passed);
        assert_eq!(v.zero_sample_classes, vec!["warm_read_only:broad_term"]);

        let mut skipped = sample_valid_benchmark();
        skipped.phases[0]
            .classes
            .get_mut("torznab_newest")
            .unwrap()
            .skipped_count = 1;
        let v2 = validate_benchmark_report(&skipped, true);
        assert!(!v2.passed);
        assert_eq!(v2.skipped_classes, vec!["warm_read_only:torznab_newest"]);

        let mut empty_phases = sample_valid_benchmark();
        empty_phases.phases.clear();
        let v3 = validate_benchmark_report(&empty_phases, true);
        assert!(!v3.passed);
    }

    #[test]
    fn negative_control_incompatible_environment_and_unlabeled_smoke_fail() {
        let mut bad_env = sample_valid_benchmark();
        bad_env.environment.applied_goose_migration_head = Some(15);
        assert!(!validate_benchmark_report(&bad_env, true).passed);

        let mut unlabeled_smoke = sample_valid_benchmark();
        unlabeled_smoke.synthetic = false;
        assert!(!validate_benchmark_report(&unlabeled_smoke, true).passed);
    }
}
