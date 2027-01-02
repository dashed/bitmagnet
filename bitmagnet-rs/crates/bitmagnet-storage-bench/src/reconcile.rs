//! Authoritative storage footprint reconciliation (zero TOAST or blob double-counting)
//! and historical baseline comparison against `docs/dev/space-savings-vs-torrent-files.md`
//! and `docs/dev/fba1-jsonb-dropgate-results.md`.

use serde::{Deserialize, Serialize};

use crate::schema::{InventoryReport, ReconciliationCheck, ReconciliationResult, TableInventory};

/// Structured input to [`compute_reconciliation`].
pub(crate) struct ReconciliationInput<'a> {
    pub(crate) tables: &'a [TableInventory],
    pub(crate) other_tables: &'a [TableInventory],
    pub(crate) blob_compressed_bytes_total: u64,
    pub(crate) sidecar_total_bytes: u64,
    pub(crate) claimed_grand_total_override: Option<u64>,
    pub(crate) read_only_verified: bool,
    pub(crate) total_torrents: u64,
    pub(crate) files_data_not_null: u64,
    pub(crate) files_data_null: u64,
    pub(crate) files_status_sum: u64,
}

/// Computes and verifies all storage reconciliation invariants for an [`InventoryReport`].
///
/// Guarantees checked:
/// 1. Every table satisfies `heap_bytes == heap_main_bytes + heap_aux_forks_bytes`.
/// 2. Every table satisfies `toast_bytes == toast_heap_bytes + toast_index_bytes`.
/// 3. Every table satisfies `indexes_bytes == sum(idx.size_bytes)`.
/// 4. Every table satisfies `table_total_bytes == heap_bytes + toast_bytes + indexes_bytes`
///    (catches double-counted TOAST heap/index).
/// 5. `postgres_inventoried_bytes == sum(table.table_total_bytes)` across all inventoried tables.
/// 6. `torrents.files_data` blob bytes (`corpus.blob_compressed_bytes.total_bytes`) are strictly
///    accounted inside `torrents` storage and NEVER added again to `postgres_inventoried_bytes`
///    or `grand_total_bytes`.
/// 7. `grand_total_bytes == postgres_inventoried_bytes + sidecars.total_sidecar_bytes`.
/// 8. `corpus.total_torrents == corpus.files_data_not_null + corpus.files_data_null` and
///    `corpus.total_torrents == sum(corpus.files_status_counts)`.
/// 9. `read_only_verified == true`.
pub(crate) fn compute_reconciliation(input: &ReconciliationInput<'_>) -> ReconciliationResult {
    let ReconciliationInput {
        tables,
        other_tables,
        blob_compressed_bytes_total,
        sidecar_total_bytes,
        claimed_grand_total_override,
        read_only_verified,
        total_torrents,
        files_data_not_null,
        files_data_null,
        files_status_sum,
    } = *input;
    let mut checks = Vec::new();
    let mut errors = Vec::new();

    let all_tables: Vec<&TableInventory> = tables
        .iter()
        .chain(other_tables.iter())
        .filter(|t| t.present)
        .collect();

    let mut pg_total: u64 = 0;
    let mut pg_heap: u64 = 0;
    let mut pg_toast: u64 = 0;
    let mut pg_indexes: u64 = 0;
    let mut torrents_heap_plus_toast: Option<u64> = None;

    for table in &all_tables {
        let expected_heap = table
            .heap_main_bytes
            .saturating_add(table.heap_aux_forks_bytes);
        let heap_ok = table.heap_bytes == expected_heap;
        if !heap_ok {
            errors.push(format!(
                "table {} heap mismatch: heap_bytes={} != main({}) + aux_forks({})",
                table.table_name,
                table.heap_bytes,
                table.heap_main_bytes,
                table.heap_aux_forks_bytes
            ));
        }
        checks.push(ReconciliationCheck {
            name: format!("table.{}.heap_forks", table.table_name),
            passed: heap_ok,
            expected_bytes: expected_heap,
            actual_bytes: table.heap_bytes,
            message: "heap_bytes == heap_main_bytes + heap_aux_forks_bytes".to_owned(),
        });

        let expected_toast = table
            .toast_heap_bytes
            .saturating_add(table.toast_index_bytes);
        let toast_ok = table.toast_bytes == expected_toast;
        if !toast_ok {
            errors.push(format!(
                "table {} TOAST mismatch: toast_bytes={} != toast_heap({}) + toast_index({})",
                table.table_name,
                table.toast_bytes,
                table.toast_heap_bytes,
                table.toast_index_bytes
            ));
        }
        checks.push(ReconciliationCheck {
            name: format!("table.{}.toast_parts", table.table_name),
            passed: toast_ok,
            expected_bytes: expected_toast,
            actual_bytes: table.toast_bytes,
            message: "toast_bytes == toast_heap_bytes + toast_index_bytes".to_owned(),
        });

        let sum_idx: u64 = table.indexes.iter().map(|i| i.size_bytes).sum();
        let idx_ok = table.indexes_bytes == sum_idx;
        if !idx_ok {
            errors.push(format!(
                "table {} indexes mismatch: indexes_bytes={} != sum(indexes)={}",
                table.table_name, table.indexes_bytes, sum_idx
            ));
        }
        checks.push(ReconciliationCheck {
            name: format!("table.{}.indexes_sum", table.table_name),
            passed: idx_ok,
            expected_bytes: sum_idx,
            actual_bytes: table.indexes_bytes,
            message: "indexes_bytes == sum(per_index.size_bytes)".to_owned(),
        });

        let expected_total = table
            .heap_bytes
            .saturating_add(table.toast_bytes)
            .saturating_add(table.indexes_bytes);
        let total_ok = table.table_total_bytes == expected_total;
        if !total_ok {
            errors.push(format!(
                "table {} total mismatch (possible TOAST double-count): table_total_bytes={} != heap({}) + toast({}) + indexes({}) = {}",
                table.table_name,
                table.table_total_bytes,
                table.heap_bytes,
                table.toast_bytes,
                table.indexes_bytes,
                expected_total
            ));
        }
        checks.push(ReconciliationCheck {
            name: format!("table.{}.total_no_toast_double_count", table.table_name),
            passed: total_ok,
            expected_bytes: expected_total,
            actual_bytes: table.table_total_bytes,
            message: "table_total_bytes == heap_bytes + toast_bytes + indexes_bytes (TOAST counted exactly once)".to_owned(),
        });

        pg_total = pg_total.saturating_add(table.table_total_bytes);
        pg_heap = pg_heap.saturating_add(table.heap_bytes);
        pg_toast = pg_toast.saturating_add(table.toast_bytes);
        pg_indexes = pg_indexes.saturating_add(table.indexes_bytes);

        if table.table_name == "torrents" {
            torrents_heap_plus_toast = Some(table.heap_bytes.saturating_add(table.toast_bytes));
        }
    }

    let expected_pg_parts = pg_heap.saturating_add(pg_toast).saturating_add(pg_indexes);
    let pg_parts_ok = pg_total == expected_pg_parts;
    if !pg_parts_ok {
        errors.push(format!(
            "postgres totals mismatch: pg_total={} != heap({}) + toast({}) + indexes({})",
            pg_total, pg_heap, pg_toast, pg_indexes
        ));
    }
    checks.push(ReconciliationCheck {
        name: "postgres.components_sum".to_owned(),
        passed: pg_parts_ok,
        expected_bytes: expected_pg_parts,
        actual_bytes: pg_total,
        message: "postgres_inventoried_bytes == postgres_heap + postgres_toast + postgres_indexes"
            .to_owned(),
    });

    let expected_grand = pg_total.saturating_add(sidecar_total_bytes);
    let actual_grand = claimed_grand_total_override.unwrap_or(expected_grand);
    let grand_ok = actual_grand == expected_grand;
    if !grand_ok {
        errors.push(format!(
            "grand total mismatch (possible blob or sidecar double-count): grand_total_bytes={} != pg_total({}) + sidecar_bytes({}) = {} (blob_bytes_included_in_torrents={})",
            actual_grand,
            pg_total,
            sidecar_total_bytes,
            expected_grand,
            blob_compressed_bytes_total
        ));
    }
    checks.push(ReconciliationCheck {
        name: "grand_total.no_blob_double_count".to_owned(),
        passed: grand_ok,
        expected_bytes: expected_grand,
        actual_bytes: actual_grand,
        message: "grand_total_bytes == postgres_inventoried_bytes + sidecar_bytes (files_data blobs are already inside torrents heap+TOAST and not added again)".to_owned(),
    });

    // Informational sanity check: if torrents table is present and has nonzero blob bytes,
    // verify torrents storage is non-zero (note PG TOAST may additionally compress or inline,
    // so compressed blob bytes vs physical pages is checked non-strictly for zero-storage corruption).
    if let Some(storage) = torrents_heap_plus_toast {
        let storage_ok = blob_compressed_bytes_total == 0 || storage > 0;
        if !storage_ok {
            errors.push(format!(
                "torrents table reports 0 heap+TOAST bytes despite {blob_compressed_bytes_total} compressed blob bytes"
            ));
        }
        checks.push(ReconciliationCheck {
            name: "torrents.blob_subset_sanity".to_owned(),
            passed: storage_ok,
            expected_bytes: storage,
            actual_bytes: blob_compressed_bytes_total,
            message: "torrents heap+TOAST is non-zero whenever files_data blobs are present"
                .to_owned(),
        });
    }

    let blob_count_sum = files_data_not_null.saturating_add(files_data_null);
    let blob_counts_ok = total_torrents == blob_count_sum;
    if !blob_counts_ok {
        errors.push(format!(
            "corpus torrent count mismatch: total_torrents={} != files_data_not_null({}) + files_data_null({})",
            total_torrents, files_data_not_null, files_data_null
        ));
    }
    checks.push(ReconciliationCheck {
        name: "corpus.files_data_partition".to_owned(),
        passed: blob_counts_ok,
        expected_bytes: total_torrents,
        actual_bytes: blob_count_sum,
        message: "total_torrents == files_data_not_null + files_data_null".to_owned(),
    });

    let status_ok = total_torrents == files_status_sum;
    if !status_ok {
        errors.push(format!(
            "corpus files_status count mismatch: total_torrents={} != sum(files_status_counts)={}",
            total_torrents, files_status_sum
        ));
    }
    checks.push(ReconciliationCheck {
        name: "corpus.files_status_partition".to_owned(),
        passed: status_ok,
        expected_bytes: total_torrents,
        actual_bytes: files_status_sum,
        message: "total_torrents == sum(files_status_counts)".to_owned(),
    });

    if !read_only_verified {
        errors.push(
            "inventory snapshot did not verify PostgreSQL transaction_read_only = on".to_owned(),
        );
    }
    checks.push(ReconciliationCheck {
        name: "session.read_only_verified".to_owned(),
        passed: read_only_verified,
        expected_bytes: 1,
        actual_bytes: u64::from(read_only_verified),
        message: "Command 1 verified transaction_read_only = on".to_owned(),
    });

    ReconciliationResult {
        passed: errors.is_empty(),
        tables_reconciled: all_tables.len(),
        postgres_inventoried_bytes: pg_total,
        postgres_heap_bytes: pg_heap,
        postgres_toast_bytes: pg_toast,
        postgres_indexes_bytes: pg_indexes,
        blob_bytes_included_in_torrents_storage: blob_compressed_bytes_total,
        sidecar_bytes: sidecar_total_bytes,
        grand_total_bytes: actual_grand,
        checks,
        errors,
    }
}

/// Re-verifies an existing [`InventoryReport`] (for `validate` and negative controls).
pub(crate) fn verify_inventory_report(report: &InventoryReport) -> ReconciliationResult {
    let status_sum: u64 = report.corpus.files_status_counts.values().copied().sum();
    let mut result = compute_reconciliation(&ReconciliationInput {
        tables: &report.tables,
        other_tables: &report.other_tables,
        blob_compressed_bytes_total: report.corpus.blob_compressed_bytes.total_bytes,
        sidecar_total_bytes: report.sidecars.total_sidecar_bytes,
        claimed_grand_total_override: Some(report.reconciliation.grand_total_bytes),
        read_only_verified: report.read_only_verified,
        total_torrents: report.corpus.total_torrents,
        files_data_not_null: report.corpus.files_data_not_null,
        files_data_null: report.corpus.files_data_null,
        files_status_sum: status_sum,
    });

    // Also catch any discrepancy between the report's stored reconciliation totals and recomputed totals.
    if report.reconciliation.postgres_inventoried_bytes != result.postgres_inventoried_bytes {
        result.passed = false;
        result.errors.push(format!(
            "stored postgres_inventoried_bytes ({}) disagrees with recomputed sum ({})",
            report.reconciliation.postgres_inventoried_bytes, result.postgres_inventoried_bytes
        ));
    }
    if report.reconciliation.postgres_toast_bytes != result.postgres_toast_bytes {
        result.passed = false;
        result.errors.push(format!(
            "stored postgres_toast_bytes ({}) disagrees with recomputed sum ({})",
            report.reconciliation.postgres_toast_bytes, result.postgres_toast_bytes
        ));
    }
    if report.reconciliation.sidecar_bytes != report.sidecars.total_sidecar_bytes {
        result.passed = false;
        result.errors.push(format!(
            "stored reconciliation.sidecar_bytes ({}) disagrees with sidecars.total_sidecar_bytes ({})",
            report.reconciliation.sidecar_bytes, report.sidecars.total_sidecar_bytes
        ));
    }

    result
}

/// One line item comparing historical deployment figures to a fresh inventory snapshot.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(crate) struct BaselineComparisonLine {
    pub(crate) component: String,
    pub(crate) historical_source: String,
    pub(crate) historical_deployment_label: String,
    pub(crate) historical_bytes_approx: u64,
    pub(crate) fresh_measurement_bytes: Option<u64>,
    pub(crate) fresh_is_synthetic: bool,
    pub(crate) delta_bytes: Option<i128>,
    pub(crate) note: String,
}

/// Structured baseline reconciliation comparing fresh measurements against
/// `docs/dev/space-savings-vs-torrent-files.md` and `docs/dev/fba1-jsonb-dropgate-results.md`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(crate) struct HistoricalBaselineComparison {
    pub(crate) schema_version: String,
    pub(crate) fresh_synthetic: bool,
    pub(crate) fresh_git_revision: String,
    pub(crate) fresh_goose_head: Option<i64>,
    pub(crate) fresh_total_torrents: u64,
    pub(crate) provenance_note: String,
    pub(crate) lines: Vec<BaselineComparisonLine>,
}

const GIB: u64 = 1024 * 1024 * 1024;
const GB: u64 = 1_000_000_000;
const MB: u64 = 1_000_000;

/// Compares a fresh [`InventoryReport`] against the historical deployment baselines
/// documented in `docs/dev/space-savings-vs-torrent-files.md` and
/// `docs/dev/fba1-jsonb-dropgate-results.md`.
pub(crate) fn compare_against_historical_baselines(
    report: &InventoryReport,
) -> HistoricalBaselineComparison {
    let find_table = |name: &str| {
        report
            .tables
            .iter()
            .find(|t| t.table_name == name && t.present)
    };
    let find_index = |table: &str, idx_name: &str| {
        find_table(table).and_then(|t| t.indexes.iter().find(|i| i.index_name == idx_name))
    };

    let tf_bytes = find_table("torrent_files").map(|t| t.table_total_bytes);
    let tf_heap = find_table("torrent_files").map(|t| t.heap_bytes);
    let tf_idx = find_table("torrent_files").map(|t| t.indexes_bytes);
    let blob_bytes = Some(report.corpus.blob_compressed_bytes.total_bytes);
    let summary_bytes = find_table("torrent_file_summary").map(|t| t.table_total_bytes);
    let ext_gin_bytes =
        find_index("torrents", "torrents_file_extensions_idx").map(|i| i.size_bytes);
    let parquet_sidecar = report
        .sidecars
        .entries
        .iter()
        .filter(|e| e.kind == crate::schema::SidecarKind::Parquet && e.exists)
        .map(|e| e.total_bytes)
        .reduce(|a, b| a + b);
    let pathsearch_sidecar = report
        .sidecars
        .entries
        .iter()
        .filter(|e| e.kind == crate::schema::SidecarKind::Pathsearch && e.exists)
        .map(|e| e.total_bytes)
        .reduce(|a, b| a + b);

    let line = |component: &str,
                source: &str,
                historical_bytes_approx: u64,
                fresh: Option<u64>,
                note: &str| BaselineComparisonLine {
        component: component.to_owned(),
        historical_source: source.to_owned(),
        historical_deployment_label:
            "historical_deployment_2026_06 (HEL1/FSN1 ~16.97M multi-file / ~857-879M files)"
                .to_owned(),
        historical_bytes_approx,
        fresh_measurement_bytes: fresh,
        fresh_is_synthetic: report.synthetic,
        delta_bytes: fresh.map(|f| i128::from(f) - i128::from(historical_bytes_approx)),
        note: note.to_owned(),
    };

    let lines = vec![
        line(
            "torrent_files.total",
            "docs/dev/space-savings-vs-torrent-files.md",
            276 * GB,
            tf_bytes,
            "Historical 276 GB total (119 GB heap + 157 GB indexes); None when table is absent.",
        ),
        line(
            "torrent_files.heap",
            "docs/dev/space-savings-vs-torrent-files.md",
            119 * GB,
            tf_heap,
            "Historical heap-only portion of torrent_files.",
        ),
        line(
            "torrent_files.indexes",
            "docs/dev/space-savings-vs-torrent-files.md",
            157 * GB,
            tf_idx,
            "Historical index-only portion of torrent_files.",
        ),
        line(
            "torrents.files_data_compressed_bytes",
            "docs/dev/space-savings-vs-torrent-files.md",
            16 * GB,
            blob_bytes,
            "Logical compressed byte sum of files_data (subset of torrents heap+TOAST; never added on top of torrents total).",
        ),
        line(
            "torrent_file_summary.total",
            "docs/dev/space-savings-vs-torrent-files.md",
            3_300 * MB,
            summary_bytes,
            "Historical ~3.3 GB for 16.98M summaries.",
        ),
        line(
            "torrents_file_extensions_idx (JSONB GIN)",
            "docs/dev/fba1-jsonb-dropgate-results.md",
            119 * MB,
            ext_gin_bytes,
            "FB-A1 measured +119 MB GIN for jsonb_path_ops on 16.96M multi-file torrents.",
        ),
        line(
            "sidecar.parquet",
            "docs/dev/space-savings-vs-torrent-files.md",
            12_300 * MB,
            parquet_sidecar,
            "Historical ARCH-C optimized DuckDB-on-Parquet layout (~12.3 GB; slim 3.86 GB).",
        ),
        line(
            "sidecar.pathsearch",
            "docs/dev/space-savings-vs-torrent-files.md",
            14 * GIB,
            pathsearch_sidecar,
            "Historical PS-MB1/PSX keyed WithFreqs per-torrent pathsearch index (~14.0 GiB).",
        ),
    ];

    HistoricalBaselineComparison {
        schema_version: crate::schema::SCHEMA_VERSION.to_owned(),
        fresh_synthetic: report.synthetic,
        fresh_git_revision: report.environment.git_revision.clone(),
        fresh_goose_head: report.environment.applied_goose_migration_head,
        fresh_total_torrents: report.corpus.total_torrents,
        provenance_note: "Historical numbers are from the June 2026 HEL1/FSN1 deployment studies and reflect different corpus sizes/components; compare per-torrent/per-file density and fresh snapshot totals rather than subtracting historical components directly.".to_owned(),
        lines,
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use std::collections::BTreeMap;

    use super::*;
    use crate::schema::{
        ByteDistribution, CacheState, CorpusDistribution, DensityMetrics, DualWriteStatus,
        EnvironmentMetadata, HardwareSummary, IdentityKeyDistribution, IndexInventory,
        SidecarInventory, SummaryDrift, WalAndTempMetrics, ZERO_SCAN_DELETION_CAUTION,
    };

    pub(crate) fn sample_valid_inventory(synthetic: bool) -> InventoryReport {
        let torrents = TableInventory {
            table_name: "torrents".to_owned(),
            present: true,
            live_tuples: 100,
            dead_tuples: 5,
            estimated_dead_bytes: 500,
            heap_main_bytes: 8_000,
            heap_aux_forks_bytes: 2_000,
            heap_bytes: 10_000,
            toast_heap_bytes: 4_000,
            toast_index_bytes: 1_000,
            toast_bytes: 5_000,
            indexes_bytes: 3_000,
            table_total_bytes: 18_000,
            indexes: vec![IndexInventory {
                index_name: "torrents_pkey".to_owned(),
                size_bytes: 3_000,
                idx_scan: 42,
                idx_tup_read: 100,
                idx_tup_fetch: 100,
                is_unique: true,
                is_primary: true,
                is_valid: true,
                definition:
                    "CREATE UNIQUE INDEX torrents_pkey ON public.torrents USING btree (info_hash)"
                        .to_owned(),
                observation_period_seconds: Some(3600.0),
                known_callers: vec!["primary key lookups".to_owned()],
                deletion_caution_note: ZERO_SCAN_DELETION_CAUTION.to_owned(),
            }],
        };
        let mut status = BTreeMap::new();
        status.insert("multi".to_owned(), 60);
        status.insert("single".to_owned(), 40);

        let recon = compute_reconciliation(&ReconciliationInput {
            tables: std::slice::from_ref(&torrents),
            other_tables: &[],
            blob_compressed_bytes_total: 3_500,
            sidecar_total_bytes: 2_000,
            claimed_grand_total_override: None,
            read_only_verified: true,
            total_torrents: 100,
            files_data_not_null: 60,
            files_data_null: 40,
            files_status_sum: 100,
        });

        InventoryReport {
            schema_version: crate::schema::SCHEMA_VERSION.to_owned(),
            generated_at: "2027-01-02T00:00:00Z".to_owned(),
            synthetic,
            read_only_verified: true,
            zero_scan_caution: ZERO_SCAN_DELETION_CAUTION.to_owned(),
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
                    total_memory_bytes: Some(8 * GIB),
                },
                stats_reset_at: Some("2027-01-01T00:00:00Z".to_owned()),
                stats_observation_seconds: Some(3600.0),
                cache_state: CacheState::Warm,
                seed: Some(795),
                torrent_files_exists: false,
                dual_write_detected: DualWriteStatus::LegacyTableAbsent,
            },
            tables: vec![torrents],
            other_tables: Vec::new(),
            database_total_bytes: 18_000,
            corpus: CorpusDistribution {
                total_torrents: 100,
                total_files_estimated: 500,
                identity_keys: IdentityKeyDistribution {
                    info_hash_v1_null: 5,
                    info_hash_v1_equals_pk: 90,
                    info_hash_v1_alias: 5,
                    info_hash_v2_non_null: 10,
                    info_hash_v2_null: 90,
                    hybrid_both_v1_and_v2: 5,
                    pure_v2_only: 5,
                },
                files_status_counts: status,
                files_data_not_null: 60,
                files_data_null: 40,
                blob_compressed_bytes: ByteDistribution {
                    count: 60,
                    total_bytes: 3_500,
                    min_bytes: 20,
                    p50_bytes: 55,
                    p95_bytes: 90,
                    p99_bytes: 110,
                    max_bytes: 120,
                    mean_bytes: 58.33,
                },
                summary_drift: SummaryDrift {
                    torrents_with_blob_missing_summary: 0,
                    summaries_without_blob: 0,
                    file_count_mismatch_vs_torrents_files_count: 0,
                    extensions_mismatch_jsonb_vs_summary: 0,
                    multi_status_without_blob_or_legacy_files: 0,
                    legacy_torrent_files_torrents_missing_blob: None,
                },
            },
            sidecars: SidecarInventory {
                entries: Vec::new(),
                total_sidecar_bytes: 2_000,
            },
            wal_and_temp: WalAndTempMetrics {
                pg_stat_database_temp_files: 0,
                pg_stat_database_temp_bytes: 0,
                pg_stat_wal_bytes: Some(0),
                estimated_peak_rebuild_bytes: 18_000,
                peak_rebuild_formula: "max(table_total_bytes)".to_owned(),
            },
            density: DensityMetrics {
                torrent_count: 100,
                file_count: 500,
                pg_bytes_per_torrent: Some(180.0),
                pg_bytes_per_file: Some(36.0),
                total_bytes_per_torrent: Some(200.0),
                total_bytes_per_file: Some(40.0),
            },
            reconciliation: recon,
        }
    }

    #[test]
    fn positive_control_reconciliation_passes() {
        let report = sample_valid_inventory(true);
        let verified = verify_inventory_report(&report);
        assert!(verified.passed, "errors: {:?}", verified.errors);
        assert_eq!(verified.postgres_inventoried_bytes, 18_000);
        assert_eq!(verified.grand_total_bytes, 20_000);
        assert_eq!(verified.blob_bytes_included_in_torrents_storage, 3_500);
    }

    #[test]
    fn negative_control_double_counted_toast_fails_reconciliation() {
        let mut report = sample_valid_inventory(true);
        // Simulate classic bug: adding toast_bytes a second time into table_total_bytes.
        report.tables[0].table_total_bytes += report.tables[0].toast_bytes;
        let verified = verify_inventory_report(&report);
        assert!(!verified.passed);
        assert!(
            verified
                .errors
                .iter()
                .any(|e| e.contains("TOAST double-count")),
            "expected TOAST double-count error, got: {:?}",
            verified.errors
        );
    }

    #[test]
    fn negative_control_double_counted_blob_in_grand_total_fails_reconciliation() {
        let mut report = sample_valid_inventory(true);
        // Simulate adding files_data blobs on top of torrents storage.
        report.reconciliation.grand_total_bytes += report.corpus.blob_compressed_bytes.total_bytes;
        let verified = verify_inventory_report(&report);
        assert!(!verified.passed);
        assert!(
            verified
                .errors
                .iter()
                .any(|e| e.contains("grand total mismatch")),
            "expected grand total double-count error, got: {:?}",
            verified.errors
        );
    }
}
