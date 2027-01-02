//! Command 1 — Read-only snapshot storage footprint inventory (`inventory`).
//!
//! Connects strictly read-only via [`bitmagnet_db::Reader::snapshot`]
//! (`BEGIN ISOLATION LEVEL REPEATABLE READ, READ ONLY`), explicitly verifies
//! `SHOW transaction_read_only = 'on'`, inventories all core Bitmagnet tables
//! and indexes without double-counting TOAST or `files_data` blobs, inspects
//! corpus key/status/blob distributions and summary drift, scans optional
//! sidecar directories read-only, and reconciles all totals fail-closed.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::time::Duration;

use anyhow::{bail, Context, Result};
use bitmagnet_db::{read_goose_applied_head, PgPool, Reader, Snapshot, NEWEST_MIGRATION};
use chrono::Utc;
use sqlx::Row as _;
use tokio::time::Instant;

use crate::reconcile::{compute_reconciliation, ReconciliationInput};
use crate::schema::{
    ByteDistribution, CacheState, CorpusDistribution, DensityMetrics, DualWriteStatus,
    EnvironmentMetadata, HardwareSummary, IdentityKeyDistribution, IndexInventory, InventoryReport,
    SidecarArtifact, SidecarInventory, SidecarKind, SummaryDrift, TableInventory,
    WalAndTempMetrics, CORE_INVENTORY_TABLES, SCHEMA_VERSION, TRACKED_PG_SETTINGS,
    ZERO_SCAN_DELETION_CAUTION,
};

/// Options controlling a read-only storage inventory run.
#[derive(Debug, Clone)]
pub(crate) struct InventoryOptions {
    pub(crate) synthetic: bool,
    pub(crate) seed: Option<u64>,
    pub(crate) cache_state: CacheState,
    pub(crate) enabled_search_backends: Vec<String>,
    pub(crate) sidecar_dirs: Vec<(SidecarKind, String)>,
    pub(crate) git_revision: Option<String>,
    pub(crate) deterministic_timestamp: Option<String>,
    pub(crate) timeout: Duration,
}

/// Runs the strictly read-only storage footprint inventory against `pool`.
pub(crate) async fn run_inventory(
    pool: &PgPool,
    opts: &InventoryOptions,
) -> Result<InventoryReport> {
    let deadline = Instant::now() + opts.timeout;
    let applied_goose_head = match read_goose_applied_head(pool).await {
        Ok(head) => head.map(|h| h.version),
        Err(_) => None,
    };

    let snapshot = Reader::until(pool, deadline)
        .snapshot()
        .await
        .context("open read-only repeatable-read snapshot")?;

    // Belt-and-suspenders verification that PostgreSQL enforces read-only mode.
    let (ro_rows, snapshot) = snapshot
        .fetch_all(sqlx::query("SHOW transaction_read_only"))
        .await
        .context("verify transaction_read_only")?;
    let ro_value: String = ro_rows
        .first()
        .and_then(|r| r.try_get(0).ok())
        .unwrap_or_default();
    let read_only_verified = ro_value.eq_ignore_ascii_case("on");
    if !read_only_verified {
        let _ = snapshot.end().await;
        bail!("PostgreSQL snapshot did not report transaction_read_only = on (got {ro_value:?})");
    }

    let (pg_version, snapshot) = query_scalar_string(snapshot, "SELECT version()").await?;
    let (postgres_settings, snapshot) = query_pg_settings(snapshot).await?;
    let (db_stats, snapshot) = query_database_stats(snapshot).await?;
    let (wal_bytes, snapshot) = query_wal_bytes(snapshot).await?;

    let (present_tables, snapshot) = query_present_public_tables(snapshot).await?;
    let torrent_files_exists = present_tables.contains("torrent_files");

    let (tables, other_tables, snapshot) =
        query_all_table_inventories(snapshot, &present_tables, db_stats.observation_seconds)
            .await?;

    let (corpus, dual_write_detected, snapshot) =
        query_corpus_and_drift(snapshot, &present_tables).await?;

    snapshot.end().await.context("close read-only snapshot")?;

    let sidecars = scan_sidecar_dirs(&opts.sidecar_dirs);

    let status_sum: u64 = corpus.files_status_counts.values().copied().sum();
    let reconciliation = compute_reconciliation(&ReconciliationInput {
        tables: &tables,
        other_tables: &other_tables,
        blob_compressed_bytes_total: corpus.blob_compressed_bytes.total_bytes,
        sidecar_total_bytes: sidecars.total_sidecar_bytes,
        claimed_grand_total_override: None,
        read_only_verified,
        total_torrents: corpus.total_torrents,
        files_data_not_null: corpus.files_data_not_null,
        files_data_null: corpus.files_data_null,
        files_status_sum: status_sum,
    });
    if !reconciliation.passed {
        bail!(
            "storage inventory reconciliation failed: {}",
            reconciliation.errors.join("; ")
        );
    }

    let largest_table_bytes = tables
        .iter()
        .chain(other_tables.iter())
        .filter(|t| t.present)
        .map(|t| t.table_total_bytes)
        .max()
        .unwrap_or(0);
    let sidecar_peak = sidecars
        .entries
        .iter()
        .map(|e| e.peak_rebuild_estimate_bytes)
        .max()
        .unwrap_or(0);
    let estimated_peak_rebuild_bytes = largest_table_bytes.max(sidecar_peak);

    let density = compute_density(
        corpus.total_torrents,
        corpus.total_files_estimated,
        reconciliation.postgres_inventoried_bytes,
        reconciliation.grand_total_bytes,
    );

    let git_revision = opts
        .git_revision
        .clone()
        .unwrap_or_else(detect_git_revision);
    let generated_at = opts
        .deterministic_timestamp
        .clone()
        .unwrap_or_else(|| Utc::now().to_rfc3339());

    Ok(InventoryReport {
        schema_version: SCHEMA_VERSION.to_owned(),
        generated_at,
        synthetic: opts.synthetic,
        read_only_verified,
        zero_scan_caution: ZERO_SCAN_DELETION_CAUTION.to_owned(),
        environment: EnvironmentMetadata {
            git_revision,
            applied_goose_migration_head: applied_goose_head,
            expected_newest_migration: NEWEST_MIGRATION,
            postgres_version: pg_version,
            postgres_settings,
            enabled_search_backends: opts.enabled_search_backends.clone(),
            hardware: collect_hardware_summary(),
            stats_reset_at: db_stats.stats_reset_at,
            stats_observation_seconds: db_stats.observation_seconds,
            cache_state: opts.cache_state,
            seed: opts.seed,
            torrent_files_exists,
            dual_write_detected,
        },
        tables,
        other_tables,
        database_total_bytes: db_stats.database_total_bytes,
        corpus,
        sidecars,
        wal_and_temp: WalAndTempMetrics {
            pg_stat_database_temp_files: db_stats.temp_files,
            pg_stat_database_temp_bytes: db_stats.temp_bytes,
            pg_stat_wal_bytes: wal_bytes,
            estimated_peak_rebuild_bytes,
            peak_rebuild_formula:
                "max(largest_present_table_total_bytes, largest_sidecar_rebuild_headroom_bytes)"
                    .to_owned(),
        },
        density,
        reconciliation,
    })
}

struct DbStatsRow {
    database_total_bytes: u64,
    stats_reset_at: Option<String>,
    observation_seconds: Option<f64>,
    temp_files: u64,
    temp_bytes: u64,
}

async fn query_scalar_string(snapshot: Snapshot, sql: &str) -> Result<(String, Snapshot)> {
    let (rows, snapshot) = snapshot
        .fetch_all(sqlx::query(sqlx::AssertSqlSafe(sql.to_owned())))
        .await?;
    let val = rows
        .first()
        .and_then(|r| r.try_get::<String, _>(0).ok())
        .unwrap_or_default();
    Ok((val, snapshot))
}

async fn query_pg_settings(snapshot: Snapshot) -> Result<(BTreeMap<String, String>, Snapshot)> {
    let names: Vec<String> = TRACKED_PG_SETTINGS
        .iter()
        .map(|s| (*s).to_owned())
        .collect();
    let (rows, snapshot) = snapshot
        .fetch_all(
            sqlx::query(
                "SELECT name, COALESCE(setting, '') || CASE WHEN unit IS NOT NULL AND unit <> '' THEN ' ' || unit ELSE '' END AS value
                 FROM pg_settings
                 WHERE name = ANY($1::text[])
                 ORDER BY name",
            )
            .bind(names),
        )
        .await
        .context("read pg_settings")?;
    let mut map = BTreeMap::new();
    for row in rows {
        let name: String = row.try_get("name")?;
        let value: String = row.try_get("value")?;
        map.insert(name, value);
    }
    Ok((map, snapshot))
}

async fn query_database_stats(snapshot: Snapshot) -> Result<(DbStatsRow, Snapshot)> {
    let (rows, snapshot) = snapshot
        .fetch_all(sqlx::query(
            "SELECT
                pg_database_size(current_database())::bigint AS db_bytes,
                to_char(stats_reset AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS\"Z\"') AS stats_reset_utc,
                EXTRACT(EPOCH FROM (now() - stats_reset))::double precision AS observation_seconds,
                COALESCE(temp_files, 0)::bigint AS temp_files,
                COALESCE(temp_bytes, 0)::bigint AS temp_bytes
             FROM pg_stat_database
             WHERE datname = current_database()",
        ))
        .await
        .context("read pg_stat_database")?;
    let row = rows
        .first()
        .context("pg_stat_database returned no row for current_database()")?;
    Ok((
        DbStatsRow {
            database_total_bytes: to_u64(row.try_get::<i64, _>("db_bytes")?),
            stats_reset_at: row.try_get("stats_reset_utc")?,
            observation_seconds: row.try_get("observation_seconds")?,
            temp_files: to_u64(row.try_get::<i64, _>("temp_files")?),
            temp_bytes: to_u64(row.try_get::<i64, _>("temp_bytes")?),
        },
        snapshot,
    ))
}

async fn query_wal_bytes(snapshot: Snapshot) -> Result<(Option<u64>, Snapshot)> {
    let (exists_rows, snapshot) = snapshot
        .fetch_all(sqlx::query(
            "SELECT to_regclass('pg_catalog.pg_stat_wal') IS NOT NULL AS has_wal",
        ))
        .await?;
    let has_wal: bool = exists_rows
        .first()
        .and_then(|r| r.try_get("has_wal").ok())
        .unwrap_or(false);
    if !has_wal {
        return Ok((None, snapshot));
    }
    let (rows, snapshot) = snapshot
        .fetch_all(sqlx::query(
            "SELECT COALESCE(wal_bytes, 0)::bigint AS wal_bytes FROM pg_stat_wal",
        ))
        .await
        .context("read pg_stat_wal")?;
    let wal_bytes = rows
        .first()
        .and_then(|r| r.try_get::<i64, _>("wal_bytes").ok())
        .map(to_u64);
    Ok((wal_bytes, snapshot))
}

async fn query_present_public_tables(snapshot: Snapshot) -> Result<(BTreeSet<String>, Snapshot)> {
    let (rows, snapshot) = snapshot
        .fetch_all(sqlx::query(
            "SELECT c.relname
             FROM pg_class c
             JOIN pg_namespace n ON n.oid = c.relnamespace
             WHERE n.nspname = 'public' AND c.relkind IN ('r', 'p')
             ORDER BY c.relname",
        ))
        .await
        .context("list public tables")?;
    let mut set = BTreeSet::new();
    for row in rows {
        let name: String = row.try_get("relname")?;
        set.insert(name);
    }
    Ok((set, snapshot))
}

async fn query_all_table_inventories(
    snapshot: Snapshot,
    present_tables: &BTreeSet<String>,
    observation_seconds: Option<f64>,
) -> Result<(Vec<TableInventory>, Vec<TableInventory>, Snapshot)> {
    // Query exact non-overlapping sizes for every public base/partitioned table.
    // Note PostgreSQL exact identities:
    //   pg_table_size(c.oid)          = heap(main+fsm+vm+init) + toast(heap+forks+index)
    //   pg_total_relation_size(toast) = toast(heap+forks+index)
    //   pg_indexes_size(c.oid)        = sum(pg_total_relation_size(i.indexrelid))
    //   pg_total_relation_size(c.oid) = pg_table_size(c.oid) + pg_indexes_size(c.oid)
    let (table_rows, snapshot) = snapshot
        .fetch_all(sqlx::query(
            "SELECT
                c.relname AS table_name,
                COALESCE(s.n_live_tup, 0)::bigint AS live_tuples,
                COALESCE(s.n_dead_tup, 0)::bigint AS dead_tuples,
                pg_relation_size(c.oid, 'main')::bigint AS heap_main_bytes,
                pg_table_size(c.oid)::bigint AS pg_table_bytes,
                CASE WHEN c.reltoastrelid <> 0
                     THEN pg_table_size(c.reltoastrelid)::bigint
                     ELSE 0::bigint END AS toast_heap_bytes,
                CASE WHEN c.reltoastrelid <> 0
                     THEN pg_indexes_size(c.reltoastrelid)::bigint
                     ELSE 0::bigint END AS toast_index_bytes,
                CASE WHEN c.reltoastrelid <> 0
                     THEN pg_total_relation_size(c.reltoastrelid)::bigint
                     ELSE 0::bigint END AS toast_total_bytes,
                pg_indexes_size(c.oid)::bigint AS indexes_bytes,
                pg_total_relation_size(c.oid)::bigint AS table_total_bytes
             FROM pg_class c
             JOIN pg_namespace n ON n.oid = c.relnamespace
             LEFT JOIN pg_stat_user_tables s ON s.relid = c.oid
             WHERE n.nspname = 'public' AND c.relkind IN ('r', 'p')
             ORDER BY c.relname",
        ))
        .await
        .context("query table storage sizes")?;

    let (index_rows, snapshot) = snapshot
        .fetch_all(sqlx::query(
            "SELECT
                t.relname AS table_name,
                ic.relname AS index_name,
                pg_total_relation_size(i.indexrelid)::bigint AS size_bytes,
                COALESCE(su.idx_scan, 0)::bigint AS idx_scan,
                COALESCE(su.idx_tup_read, 0)::bigint AS idx_tup_read,
                COALESCE(su.idx_tup_fetch, 0)::bigint AS idx_tup_fetch,
                i.indisunique AS is_unique,
                i.indisprimary AS is_primary,
                i.indisvalid AS is_valid,
                pg_get_indexdef(i.indexrelid) AS definition
             FROM pg_index i
             JOIN pg_class t ON t.oid = i.indrelid
             JOIN pg_namespace n ON n.oid = t.relnamespace
             JOIN pg_class ic ON ic.oid = i.indexrelid
             LEFT JOIN pg_stat_user_indexes su ON su.indexrelid = i.indexrelid
             WHERE n.nspname = 'public' AND t.relkind IN ('r', 'p')
             ORDER BY t.relname, ic.relname",
        ))
        .await
        .context("query index storage sizes and scans")?;

    let mut indexes_by_table: BTreeMap<String, Vec<IndexInventory>> = BTreeMap::new();
    for row in index_rows {
        let table_name: String = row.try_get("table_name")?;
        let index_name: String = row.try_get("index_name")?;
        let callers = known_index_callers(&table_name, &index_name);
        indexes_by_table
            .entry(table_name)
            .or_default()
            .push(IndexInventory {
                index_name,
                size_bytes: to_u64(row.try_get::<i64, _>("size_bytes")?),
                idx_scan: to_u64(row.try_get::<i64, _>("idx_scan")?),
                idx_tup_read: to_u64(row.try_get::<i64, _>("idx_tup_read")?),
                idx_tup_fetch: to_u64(row.try_get::<i64, _>("idx_tup_fetch")?),
                is_unique: row.try_get("is_unique")?,
                is_primary: row.try_get("is_primary")?,
                is_valid: row.try_get("is_valid")?,
                definition: row.try_get("definition")?,
                observation_period_seconds: observation_seconds,
                known_callers: callers,
                deletion_caution_note: ZERO_SCAN_DELETION_CAUTION.to_owned(),
            });
    }

    let mut by_name: BTreeMap<String, TableInventory> = BTreeMap::new();
    for row in table_rows {
        let table_name: String = row.try_get("table_name")?;
        let live_tuples = to_u64(row.try_get::<i64, _>("live_tuples")?);
        let dead_tuples = to_u64(row.try_get::<i64, _>("dead_tuples")?);
        let heap_main_bytes = to_u64(row.try_get::<i64, _>("heap_main_bytes")?);
        let pg_table_bytes = to_u64(row.try_get::<i64, _>("pg_table_bytes")?);
        let toast_heap_bytes = to_u64(row.try_get::<i64, _>("toast_heap_bytes")?);
        let toast_index_bytes = to_u64(row.try_get::<i64, _>("toast_index_bytes")?);
        let toast_bytes = to_u64(row.try_get::<i64, _>("toast_total_bytes")?);
        let indexes_bytes = to_u64(row.try_get::<i64, _>("indexes_bytes")?);
        let table_total_bytes = to_u64(row.try_get::<i64, _>("table_total_bytes")?);

        let heap_bytes = pg_table_bytes.saturating_sub(toast_bytes);
        let heap_aux_forks_bytes = heap_bytes.saturating_sub(heap_main_bytes);
        let estimated_dead_bytes = estimate_dead_bytes(heap_bytes, live_tuples, dead_tuples);
        let indexes = indexes_by_table.remove(&table_name).unwrap_or_default();

        by_name.insert(
            table_name.clone(),
            TableInventory {
                table_name,
                present: true,
                live_tuples,
                dead_tuples,
                estimated_dead_bytes,
                heap_main_bytes,
                heap_aux_forks_bytes,
                heap_bytes,
                toast_heap_bytes,
                toast_index_bytes,
                toast_bytes,
                indexes_bytes,
                table_total_bytes,
                indexes,
            },
        );
    }

    let mut core = Vec::with_capacity(CORE_INVENTORY_TABLES.len());
    for &name in CORE_INVENTORY_TABLES {
        if let Some(inv) = by_name.remove(name) {
            core.push(inv);
        } else {
            core.push(TableInventory {
                table_name: name.to_owned(),
                present: present_tables.contains(name),
                live_tuples: 0,
                dead_tuples: 0,
                estimated_dead_bytes: 0,
                heap_main_bytes: 0,
                heap_aux_forks_bytes: 0,
                heap_bytes: 0,
                toast_heap_bytes: 0,
                toast_index_bytes: 0,
                toast_bytes: 0,
                indexes_bytes: 0,
                table_total_bytes: 0,
                indexes: Vec::new(),
            });
        }
    }

    let other: Vec<TableInventory> = by_name.into_values().collect();
    Ok((core, other, snapshot))
}

async fn query_corpus_and_drift(
    snapshot: Snapshot,
    present_tables: &BTreeSet<String>,
) -> Result<(CorpusDistribution, DualWriteStatus, Snapshot)> {
    if !present_tables.contains("torrents") {
        let empty = CorpusDistribution {
            total_torrents: 0,
            total_files_estimated: 0,
            identity_keys: IdentityKeyDistribution {
                info_hash_v1_null: 0,
                info_hash_v1_equals_pk: 0,
                info_hash_v1_alias: 0,
                info_hash_v2_non_null: 0,
                info_hash_v2_null: 0,
                hybrid_both_v1_and_v2: 0,
                pure_v2_only: 0,
            },
            files_status_counts: BTreeMap::new(),
            files_data_not_null: 0,
            files_data_null: 0,
            blob_compressed_bytes: ByteDistribution {
                count: 0,
                total_bytes: 0,
                min_bytes: 0,
                p50_bytes: 0,
                p95_bytes: 0,
                p99_bytes: 0,
                max_bytes: 0,
                mean_bytes: 0.0,
            },
            summary_drift: SummaryDrift {
                torrents_with_blob_missing_summary: 0,
                summaries_without_blob: 0,
                file_count_mismatch_vs_torrents_files_count: 0,
                extensions_mismatch_jsonb_vs_summary: 0,
                multi_status_without_blob_or_legacy_files: 0,
                legacy_torrent_files_torrents_missing_blob: None,
            },
        };
        return Ok((empty, DualWriteStatus::InsufficientData, snapshot));
    }

    let (col_rows, snapshot) = snapshot
        .fetch_all(sqlx::query(
            "SELECT column_name
             FROM information_schema.columns
             WHERE table_schema = 'public' AND table_name = 'torrents'",
        ))
        .await?;
    let torrent_cols: BTreeSet<String> = col_rows
        .into_iter()
        .filter_map(|r| r.try_get("column_name").ok())
        .collect();

    let has_v1_v2 = torrent_cols.contains("info_hash_v1") && torrent_cols.contains("info_hash_v2");
    let has_files_data = torrent_cols.contains("files_data");
    let has_file_extensions = torrent_cols.contains("file_extensions");
    let has_files_count = torrent_cols.contains("files_count");
    let has_summary = present_tables.contains("torrent_file_summary");
    let has_legacy_files = present_tables.contains("torrent_files");

    let key_sql = if has_v1_v2 {
        "SELECT
            COUNT(*)::bigint AS total_torrents,
            COUNT(*) FILTER (WHERE info_hash_v1 IS NULL)::bigint AS v1_null,
            COUNT(*) FILTER (WHERE info_hash_v1 IS NOT NULL AND info_hash_v1 = info_hash)::bigint AS v1_eq_pk,
            COUNT(*) FILTER (WHERE info_hash_v1 IS NOT NULL AND info_hash_v1 <> info_hash)::bigint AS v1_alias,
            COUNT(*) FILTER (WHERE info_hash_v2 IS NOT NULL)::bigint AS v2_non_null,
            COUNT(*) FILTER (WHERE info_hash_v2 IS NULL)::bigint AS v2_null,
            COUNT(*) FILTER (WHERE info_hash_v1 IS NOT NULL AND info_hash_v2 IS NOT NULL)::bigint AS hybrid_both,
            COUNT(*) FILTER (WHERE info_hash_v1 IS NULL AND info_hash_v2 IS NOT NULL)::bigint AS pure_v2
         FROM torrents"
    } else {
        "SELECT
            COUNT(*)::bigint AS total_torrents,
            COUNT(*)::bigint AS v1_null,
            0::bigint AS v1_eq_pk,
            0::bigint AS v1_alias,
            0::bigint AS v2_non_null,
            COUNT(*)::bigint AS v2_null,
            0::bigint AS hybrid_both,
            0::bigint AS pure_v2
         FROM torrents"
    };
    let (key_rows, snapshot) = snapshot
        .fetch_all(sqlx::query(sqlx::AssertSqlSafe(key_sql.to_owned())))
        .await
        .context("query torrent identity key counts")?;
    let kr = key_rows.first().context("identity key query empty")?;
    let total_torrents = to_u64(kr.try_get::<i64, _>("total_torrents")?);
    let identity_keys = IdentityKeyDistribution {
        info_hash_v1_null: to_u64(kr.try_get::<i64, _>("v1_null")?),
        info_hash_v1_equals_pk: to_u64(kr.try_get::<i64, _>("v1_eq_pk")?),
        info_hash_v1_alias: to_u64(kr.try_get::<i64, _>("v1_alias")?),
        info_hash_v2_non_null: to_u64(kr.try_get::<i64, _>("v2_non_null")?),
        info_hash_v2_null: to_u64(kr.try_get::<i64, _>("v2_null")?),
        hybrid_both_v1_and_v2: to_u64(kr.try_get::<i64, _>("hybrid_both")?),
        pure_v2_only: to_u64(kr.try_get::<i64, _>("pure_v2")?),
    };

    let (status_rows, snapshot) = snapshot
        .fetch_all(sqlx::query(
            "SELECT files_status::text AS status, COUNT(*)::bigint AS cnt
             FROM torrents
             GROUP BY files_status
             ORDER BY files_status::text",
        ))
        .await
        .context("query files_status distribution")?;
    let mut files_status_counts = BTreeMap::new();
    for status in ["multi", "no_info", "over_threshold", "single"] {
        files_status_counts.insert(status.to_owned(), 0_u64);
    }
    for row in status_rows {
        let status: String = row.try_get("status")?;
        let cnt = to_u64(row.try_get::<i64, _>("cnt")?);
        files_status_counts.insert(status, cnt);
    }

    let (files_data_not_null, files_data_null, blob_compressed_bytes, snapshot) = if has_files_data
    {
        let (blob_rows, snapshot) = snapshot
            .fetch_all(sqlx::query(
                "SELECT
                    COUNT(*) FILTER (WHERE files_data IS NOT NULL)::bigint AS not_null,
                    COUNT(*) FILTER (WHERE files_data IS NULL)::bigint AS is_null,
                    COALESCE(SUM(octet_length(files_data)), 0)::bigint AS total_bytes,
                    COALESCE(MIN(octet_length(files_data)), 0)::bigint AS min_bytes,
                    COALESCE(percentile_disc(0.50) WITHIN GROUP (ORDER BY octet_length(files_data)), 0)::bigint AS p50_bytes,
                    COALESCE(percentile_disc(0.95) WITHIN GROUP (ORDER BY octet_length(files_data)), 0)::bigint AS p95_bytes,
                    COALESCE(percentile_disc(0.99) WITHIN GROUP (ORDER BY octet_length(files_data)), 0)::bigint AS p99_bytes,
                    COALESCE(MAX(octet_length(files_data)), 0)::bigint AS max_bytes,
                    COALESCE(AVG(octet_length(files_data)), 0)::double precision AS mean_bytes
                 FROM torrents",
            ))
            .await
            .context("query files_data byte distribution")?;
        let br = blob_rows.first().context("blob distribution query empty")?;
        let not_null = to_u64(br.try_get::<i64, _>("not_null")?);
        let is_null = to_u64(br.try_get::<i64, _>("is_null")?);
        let dist = ByteDistribution {
            count: not_null,
            total_bytes: to_u64(br.try_get::<i64, _>("total_bytes")?),
            min_bytes: to_u64(br.try_get::<i64, _>("min_bytes")?),
            p50_bytes: to_u64(br.try_get::<i64, _>("p50_bytes")?),
            p95_bytes: to_u64(br.try_get::<i64, _>("p95_bytes")?),
            p99_bytes: to_u64(br.try_get::<i64, _>("p99_bytes")?),
            max_bytes: to_u64(br.try_get::<i64, _>("max_bytes")?),
            mean_bytes: br.try_get("mean_bytes")?,
        };
        (not_null, is_null, dist, snapshot)
    } else {
        (
            0,
            total_torrents,
            ByteDistribution {
                count: 0,
                total_bytes: 0,
                min_bytes: 0,
                p50_bytes: 0,
                p95_bytes: 0,
                p99_bytes: 0,
                max_bytes: 0,
                mean_bytes: 0.0,
            },
            snapshot,
        )
    };

    // Estimate total files across corpus from summary + single-file torrents (or legacy torrent_files).
    let (total_files_estimated, snapshot) = if has_summary {
        let (rows, snapshot) = snapshot
            .fetch_all(sqlx::query(
                "SELECT
                    (SELECT COALESCE(SUM(file_count), 0)::bigint FROM torrent_file_summary)
                    + (SELECT COUNT(*)::bigint FROM torrents WHERE files_status = 'single') AS est_files",
            ))
            .await?;
        let est = rows
            .first()
            .and_then(|r| r.try_get::<i64, _>("est_files").ok())
            .map_or(0, to_u64);
        (est, snapshot)
    } else if has_legacy_files {
        let (rows, snapshot) = snapshot
            .fetch_all(sqlx::query(
                "SELECT
                    (SELECT COUNT(*)::bigint FROM torrent_files)
                    + (SELECT COUNT(*)::bigint FROM torrents WHERE files_status = 'single') AS est_files",
            ))
            .await?;
        let est = rows
            .first()
            .and_then(|r| r.try_get::<i64, _>("est_files").ok())
            .map_or(0, to_u64);
        (est, snapshot)
    } else {
        (0, snapshot)
    };

    // Summary drift counters
    let (
        torrents_with_blob_missing_summary,
        summaries_without_blob,
        file_count_mismatch,
        ext_mismatch,
        snapshot,
    ) = if has_summary && has_files_data {
        let count_expr = if has_files_count {
            "COUNT(*) FILTER (WHERE t.files_count IS NOT NULL AND t.files_count > 0 AND t.files_count <> s.file_count)::bigint"
        } else {
            "0::bigint"
        };
        let ext_expr = if has_file_extensions {
            "COUNT(*) FILTER (WHERE t.file_extensions IS DISTINCT FROM s.extensions)::bigint"
        } else {
            "0::bigint"
        };
        let drift_sql = format!(
            "SELECT
                    (SELECT COUNT(*)::bigint FROM torrents t
                     LEFT JOIN torrent_file_summary s ON s.info_hash = t.info_hash
                     WHERE t.files_data IS NOT NULL AND s.info_hash IS NULL) AS blob_no_summary,
                    (SELECT COUNT(*)::bigint FROM torrent_file_summary s
                     JOIN torrents t ON t.info_hash = s.info_hash
                     WHERE t.files_data IS NULL) AS summary_no_blob,
                    (SELECT {count_expr} FROM torrents t
                     JOIN torrent_file_summary s ON s.info_hash = t.info_hash) AS count_mismatch,
                    (SELECT {ext_expr} FROM torrents t
                     JOIN torrent_file_summary s ON s.info_hash = t.info_hash) AS ext_mismatch"
        );
        let (rows, snapshot) = snapshot
            .fetch_all(sqlx::query(sqlx::AssertSqlSafe(drift_sql)))
            .await
            .context("query summary drift")?;
        let dr = rows.first().context("summary drift query empty")?;
        (
            to_u64(dr.try_get::<i64, _>("blob_no_summary")?),
            to_u64(dr.try_get::<i64, _>("summary_no_blob")?),
            to_u64(dr.try_get::<i64, _>("count_mismatch")?),
            to_u64(dr.try_get::<i64, _>("ext_mismatch")?),
            snapshot,
        )
    } else {
        (0, 0, 0, 0, snapshot)
    };

    // Multi-status torrents lacking both blob and legacy rows + dual-write detection
    let (multi_missing, legacy_missing_blob, dual_write_detected, snapshot) = if has_legacy_files {
        let missing_sql = if has_files_data {
            "SELECT
                COUNT(*) FILTER (
                    WHERE t.files_status = 'multi'
                      AND t.files_data IS NULL
                      AND NOT EXISTS (SELECT 1 FROM torrent_files tf WHERE tf.info_hash = t.info_hash)
                )::bigint AS multi_missing,
                COUNT(*) FILTER (
                    WHERE t.files_data IS NULL
                      AND EXISTS (SELECT 1 FROM torrent_files tf WHERE tf.info_hash = t.info_hash)
                )::bigint AS legacy_missing_blob,
                COUNT(*) FILTER (
                    WHERE t.files_data IS NOT NULL
                      AND EXISTS (SELECT 1 FROM torrent_files tf WHERE tf.info_hash = t.info_hash)
                )::bigint AS overlap_total,
                COUNT(*) FILTER (
                    WHERE t.files_data IS NOT NULL
                      AND t.updated_at >= (SELECT COALESCE(MAX(updated_at), now()) - interval '24 hours' FROM torrents)
                      AND EXISTS (SELECT 1 FROM torrent_files tf WHERE tf.info_hash = t.info_hash)
                )::bigint AS overlap_recent,
                COUNT(*) FILTER (
                    WHERE EXISTS (SELECT 1 FROM torrent_files tf WHERE tf.info_hash = t.info_hash)
                )::bigint AS legacy_torrents
             FROM torrents t"
        } else {
            "SELECT
                COUNT(*) FILTER (
                    WHERE t.files_status = 'multi'
                      AND NOT EXISTS (SELECT 1 FROM torrent_files tf WHERE tf.info_hash = t.info_hash)
                )::bigint AS multi_missing,
                COUNT(*) FILTER (
                    WHERE EXISTS (SELECT 1 FROM torrent_files tf WHERE tf.info_hash = t.info_hash)
                )::bigint AS legacy_missing_blob,
                0::bigint AS overlap_total,
                0::bigint AS overlap_recent,
                COUNT(*) FILTER (
                    WHERE EXISTS (SELECT 1 FROM torrent_files tf WHERE tf.info_hash = t.info_hash)
                )::bigint AS legacy_torrents
             FROM torrents t"
        };
        let (rows, snapshot) = snapshot
            .fetch_all(sqlx::query(sqlx::AssertSqlSafe(missing_sql.to_owned())))
            .await
            .context("query dual-write and legacy drift")?;
        let r = rows.first().context("dual-write query empty")?;
        let multi_missing = to_u64(r.try_get::<i64, _>("multi_missing")?);
        let legacy_missing_blob = to_u64(r.try_get::<i64, _>("legacy_missing_blob")?);
        let overlap_total = to_u64(r.try_get::<i64, _>("overlap_total")?);
        let overlap_recent = to_u64(r.try_get::<i64, _>("overlap_recent")?);
        let legacy_torrents = to_u64(r.try_get::<i64, _>("legacy_torrents")?);
        let dw = if overlap_total > 0 {
            DualWriteStatus::Detected {
                overlapping_torrents: overlap_total,
                recent_overlapping_torrents: overlap_recent,
            }
        } else if files_data_not_null == 0 && legacy_torrents == 0 {
            DualWriteStatus::InsufficientData
        } else {
            DualWriteStatus::NotDetected {
                torrents_with_blob: files_data_not_null,
                torrents_with_legacy_files: legacy_torrents,
            }
        };
        (multi_missing, Some(legacy_missing_blob), dw, snapshot)
    } else {
        let multi_missing = if has_files_data {
            let (rows, snapshot) = snapshot
                .fetch_all(sqlx::query(
                    "SELECT COUNT(*)::bigint AS multi_missing
                     FROM torrents
                     WHERE files_status = 'multi' AND files_data IS NULL",
                ))
                .await?;
            let cnt = rows
                .first()
                .and_then(|r| r.try_get::<i64, _>("multi_missing").ok())
                .map_or(0, to_u64);
            return Ok((
                CorpusDistribution {
                    total_torrents,
                    total_files_estimated,
                    identity_keys,
                    files_status_counts,
                    files_data_not_null,
                    files_data_null,
                    blob_compressed_bytes,
                    summary_drift: SummaryDrift {
                        torrents_with_blob_missing_summary,
                        summaries_without_blob,
                        file_count_mismatch_vs_torrents_files_count: file_count_mismatch,
                        extensions_mismatch_jsonb_vs_summary: ext_mismatch,
                        multi_status_without_blob_or_legacy_files: cnt,
                        legacy_torrent_files_torrents_missing_blob: None,
                    },
                },
                DualWriteStatus::LegacyTableAbsent,
                snapshot,
            ));
        } else {
            0
        };
        (
            multi_missing,
            None,
            DualWriteStatus::LegacyTableAbsent,
            snapshot,
        )
    };

    Ok((
        CorpusDistribution {
            total_torrents,
            total_files_estimated,
            identity_keys,
            files_status_counts,
            files_data_not_null,
            files_data_null,
            blob_compressed_bytes,
            summary_drift: SummaryDrift {
                torrents_with_blob_missing_summary,
                summaries_without_blob,
                file_count_mismatch_vs_torrents_files_count: file_count_mismatch,
                extensions_mismatch_jsonb_vs_summary: ext_mismatch,
                multi_status_without_blob_or_legacy_files: multi_missing,
                legacy_torrent_files_torrents_missing_blob: legacy_missing_blob,
            },
        },
        dual_write_detected,
        snapshot,
    ))
}

/// Scans optional sidecar directories strictly read-only.
pub(crate) fn scan_sidecar_dirs(specs: &[(SidecarKind, String)]) -> SidecarInventory {
    let mut entries = Vec::with_capacity(specs.len());
    let mut total_sidecar_bytes = 0_u64;

    for (kind, path_str) in specs {
        let path = Path::new(path_str);
        if !path.exists() {
            entries.push(SidecarArtifact {
                kind: *kind,
                path: path_str.clone(),
                exists: false,
                file_count: 0,
                total_bytes: 0,
                peak_rebuild_estimate_bytes: 0,
            });
            continue;
        }
        let (file_count, total_bytes) = walk_dir_bytes(path);
        // Atomic generation swap or segment force-merge needs ~2x steady-state headroom.
        let peak_rebuild_estimate_bytes = total_bytes.saturating_mul(2);
        total_sidecar_bytes = total_sidecar_bytes.saturating_add(total_bytes);
        entries.push(SidecarArtifact {
            kind: *kind,
            path: path_str.clone(),
            exists: true,
            file_count,
            total_bytes,
            peak_rebuild_estimate_bytes,
        });
    }

    SidecarInventory {
        entries,
        total_sidecar_bytes,
    }
}

fn walk_dir_bytes(root: &Path) -> (u64, u64) {
    if root.is_file() {
        let bytes = root.metadata().map(|m| m.len()).unwrap_or(0);
        return (1, bytes);
    }
    let mut files = 0_u64;
    let mut bytes = 0_u64;
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        let Ok(read_dir) = std::fs::read_dir(&dir) else {
            continue;
        };
        for entry in read_dir.flatten() {
            let Ok(meta) = entry.metadata() else {
                continue;
            };
            if meta.is_dir() {
                stack.push(entry.path());
            } else if meta.is_file() {
                files = files.saturating_add(1);
                bytes = bytes.saturating_add(meta.len());
            }
        }
    }
    (files, bytes)
}

fn compute_density(
    torrent_count: u64,
    file_count: u64,
    pg_bytes: u64,
    grand_total_bytes: u64,
) -> DensityMetrics {
    let ratio = |num: u64, den: u64| (den > 0).then(|| num as f64 / den as f64);
    DensityMetrics {
        torrent_count,
        file_count,
        pg_bytes_per_torrent: ratio(pg_bytes, torrent_count),
        pg_bytes_per_file: ratio(pg_bytes, file_count),
        total_bytes_per_torrent: ratio(grand_total_bytes, torrent_count),
        total_bytes_per_file: ratio(grand_total_bytes, file_count),
    }
}

fn estimate_dead_bytes(heap_bytes: u64, live_tuples: u64, dead_tuples: u64) -> u64 {
    let total = live_tuples.saturating_add(dead_tuples);
    if total == 0 || dead_tuples == 0 {
        return 0;
    }
    ((u128::from(heap_bytes) * u128::from(dead_tuples)) / u128::from(total)) as u64
}

fn to_u64(v: i64) -> u64 {
    u64::try_from(v).unwrap_or(0)
}

pub(crate) fn collect_hardware_summary() -> HardwareSummary {
    let logical_cpus = std::thread::available_parallelism()
        .map(std::num::NonZeroUsize::get)
        .unwrap_or(1);
    let total_memory_bytes = read_linux_mem_total_bytes();
    HardwareSummary {
        os: std::env::consts::OS.to_owned(),
        arch: std::env::consts::ARCH.to_owned(),
        logical_cpus,
        total_memory_bytes,
    }
}

fn read_linux_mem_total_bytes() -> Option<u64> {
    let text = std::fs::read_to_string("/proc/meminfo").ok()?;
    for line in text.lines() {
        if let Some(rest) = line.strip_prefix("MemTotal:") {
            let kb: u64 = rest.split_whitespace().next()?.parse().ok()?;
            return Some(kb.saturating_mul(1024));
        }
    }
    None
}

pub(crate) fn detect_git_revision() -> String {
    std::process::Command::new("git")
        .args(["rev-parse", "--short=12", "HEAD"])
        .output()
        .ok()
        .filter(|out| out.status.success())
        .and_then(|out| String::from_utf8(out.stdout).ok())
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "unknown".to_owned())
}

/// Maps well-known Bitmagnet indexes to their documented query callers so
/// zero-scan findings are always contextualized with codebase ownership.
fn known_index_callers(table_name: &str, index_name: &str) -> Vec<String> {
    match (table_name, index_name) {
        ("torrents", "torrents_pkey") => vec![
            "primary key joins & hydration (bitmagnet-search-query, bitmagnet-db, bitmagnet-processor)".to_owned(),
        ],
        ("torrents", "torrents_info_hash_v1_idx") => vec![
            "bitmagnet-dht-crawler (OTHER_HASH_SQL v1 ANY($1::bytea[]) lookup, #775)".to_owned(),
            "internal/dhtcrawler/persist.go".to_owned(),
        ],
        ("torrents", "torrents_info_hash_v2_idx") => vec![
            "bitmagnet-dht-crawler (OTHER_HASH_SQL v2 lookup, BEP 52)".to_owned(),
        ],
        ("torrents", "torrents_file_extensions_idx") => vec![
            "bitmagnet-search-query (Criteria::FileExtensionIn jsonb_path_ops @>)".to_owned(),
            "internal/database/search/criteria_torrent_file_extension.go".to_owned(),
        ],
        ("torrents", "torrents_updated_at_info_hash_idx") => vec![
            "bitmagnet-db (stream_changed_torrents / L1-L2-L3 index follower contract)".to_owned(),
        ],
        ("torrents", "torrents_extension_idx") => vec![
            "bitmagnet-search-query (single-file extension filter branch)".to_owned(),
        ],
        ("torrents", "torrents_files_status_idx") => vec![
            "bitmagnet-search-query / blobmigration backfill filters".to_owned(),
        ],
        ("torrent_contents", name) if name.contains("tsv") => vec![
            "bitmagnet-search-query (full-text search GIN scan)".to_owned(),
            "internal/database/search/query.go".to_owned(),
        ],
        ("torrent_contents", name) if name.contains("published_at") => vec![
            "bitmagnet-search-query (newest window / Torznab & default ordering)".to_owned(),
        ],
        ("torrent_contents", name) if name.contains("seeders") => vec![
            "bitmagnet-search-query (FIND-2 popularity ordering / seeders sort)".to_owned(),
        ],
        ("torrent_file_summary", "torrent_file_summary_extensions_idx") => vec![
            "summary extension containment / parity verification".to_owned(),
        ],
        ("torrents_torrent_sources", "torrents_torrent_sources_info_hash_idx") => vec![
            "bitmagnet-search-query (hydration & source filter EXISTS)".to_owned(),
        ],
        ("queue_jobs", name) if name.contains("claim") => vec![
            "bitmagnet-queue (worker job claim hot path)".to_owned(),
        ],
        _ => Vec::new(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scans_sidecar_directories_read_only() {
        let dir = tempfile::tempdir().expect("tempdir");
        std::fs::write(dir.path().join("segment.idx"), vec![0_u8; 1024]).expect("write file");
        let missing = dir.path().join("does_not_exist");

        let inv = scan_sidecar_dirs(&[
            (SidecarKind::Pathsearch, dir.path().display().to_string()),
            (SidecarKind::Parquet, missing.display().to_string()),
        ]);

        assert_eq!(inv.entries.len(), 2);
        assert!(inv.entries[0].exists);
        assert_eq!(inv.entries[0].file_count, 1);
        assert_eq!(inv.entries[0].total_bytes, 1024);
        assert_eq!(inv.entries[0].peak_rebuild_estimate_bytes, 2048);
        assert!(!inv.entries[1].exists);
        assert_eq!(inv.total_sidecar_bytes, 1024);
    }

    #[test]
    fn estimates_dead_bytes_safely() {
        assert_eq!(estimate_dead_bytes(10_000, 75, 25), 2_500);
        assert_eq!(estimate_dead_bytes(10_000, 0, 0), 0);
        assert_eq!(estimate_dead_bytes(10_000, 100, 0), 0);
    }
}
