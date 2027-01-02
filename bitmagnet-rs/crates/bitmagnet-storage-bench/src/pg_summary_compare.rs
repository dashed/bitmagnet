//! Live disposable PostgreSQL comparison of physical file-summary candidates (#802).
//!
//! Creates isolated disposable tables (`bench802_*` — NEVER mutating or dropping
//! production tables or indexes!), populates deterministic fixtures, measures
//! real PostgreSQL `pg_relation_size`, `pg_indexes_size`, TOAST, and
//! `pg_total_relation_size`, captures real `EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON)`
//! plans for selective MKV, unfiltered MKV, rare VOB, and same-file `ext ∧ size`
//! queries, verifies exact result-set parity, and cleans up all `bench802_*`
//! tables before returning.

use std::collections::BTreeMap;
use std::time::Duration;

use anyhow::{bail, Context, Result};
use bitmagnet_db::place::Films;
use bitmagnet_db::{BoundedError, Commit, PgPool, Reader, Write};
use bitmagnet_model::{deserialize_files_bounded, FilesStatus};
use bitmagnet_storage_opt::file_filter::{
    eval_full_list, FileFilterQuery, FileListState, OracleOutcome, SizeInterval, SummaryDecision,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sqlx::Row as _;
use tokio::time::Instant;

use crate::stats::parse_explain_json;
use crate::summary_bench::{generate_split_workload, train_minimax_partitions, WorkloadSplit};
use crate::summary_candidates::{
    build_summary_for_row, decide_byte_interval_partition, resolve_file_count, CandidateSpec,
    CountSource, TorrentSnapshotRow,
};

/// Real PostgreSQL storage measurements for one candidate layout.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PgCandidateFootprint {
    pub candidate_id: String,
    pub heap_bytes: u64,
    pub toast_bytes: u64,
    pub indexes_bytes: u64,
    pub total_bytes: u64,
}

/// Real PostgreSQL EXPLAIN + execution parity summary for one candidate query.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PgCandidateQueryResult {
    pub query_name: String,
    pub rows_returned: usize,
    pub blobs_decoded: usize,
    pub root_node_type: String,
    pub planning_time_ms: f64,
    pub execution_time_ms: f64,
    pub shared_hit_blocks: u64,
    pub shared_read_blocks: u64,
}

/// Complete live PostgreSQL comparison report emitted by [`run_pg_candidate_comparison`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PgCandidateComparisonReport {
    pub corpus_torrents: usize,
    pub footprints: BTreeMap<String, PgCandidateFootprint>,
    pub queries: BTreeMap<String, Vec<PgCandidateQueryResult>>,
    pub parity_verified: bool,
    pub count_precedence_verified: bool,
    pub compressed_bytes_admission_verified: bool,
}

/// Executes the live disposable-PG candidate footprint & EXPLAIN comparison.
pub(crate) async fn run_pg_candidate_comparison(
    pool: &PgPool,
    seed: u64,
    corpus_torrents: usize,
    timeout: Duration,
) -> Result<PgCandidateComparisonReport> {
    let (train_rows, train_queries) =
        generate_split_workload(seed, WorkloadSplit::Train, corpus_torrents.max(64));
    let (rows, _) = generate_split_workload(seed, WorkloadSplit::HeldOut, corpus_torrents.max(64));
    let trained = train_minimax_partitions(&train_rows, &train_queries);
    let p3 = &trained[1].0;
    let p3_groups = p3.groups_1_based();
    let spec_bins = CandidateSpec::threshold_bins_from_partition(p3);
    let spec_bitmap = CandidateSpec::OccupancyBitmaps;

    // 1. Create isolated disposable comparison tables (never touches production tables).
    let setup = Write::begin(pool, Instant::now() + timeout)
        .await?
        .step(Films, async |mut tx, ()| {
            for stmt in [
                "DROP TABLE IF EXISTS bench802_base_summary CASCADE",
                "DROP TABLE IF EXISTS bench802_base_torrents CASCADE",
                "DROP TABLE IF EXISTS bench802_jsonb_torrents CASCADE",
                "DROP TABLE IF EXISTS bench802_bins_torrents CASCADE",
                "DROP TABLE IF EXISTS bench802_bitmap_torrents CASCADE",
                "CREATE TABLE bench802_base_torrents (
                    info_hash BYTEA PRIMARY KEY,
                    files_status TEXT NOT NULL,
                    extension TEXT,
                    size BIGINT NOT NULL,
                    files_count INT,
                    tsv_text TEXT NOT NULL,
                    published_at BIGINT NOT NULL,
                    file_extensions JSONB NOT NULL DEFAULT '[]'::jsonb,
                    files_data BYTEA
                )",
                "CREATE TABLE bench802_base_summary (
                    info_hash BYTEA PRIMARY KEY REFERENCES bench802_base_torrents(info_hash) ON DELETE CASCADE,
                    file_count INT NOT NULL,
                    total_size BIGINT NOT NULL,
                    largest_file_size BIGINT NOT NULL,
                    extensions JSONB NOT NULL DEFAULT '[]'::jsonb,
                    has_video BOOLEAN NOT NULL DEFAULT FALSE,
                    has_subtitle BOOLEAN NOT NULL DEFAULT FALSE,
                    has_audio BOOLEAN NOT NULL DEFAULT FALSE,
                    compressed_bytes BIGINT
                )",
                "CREATE TABLE bench802_jsonb_torrents (
                    info_hash BYTEA PRIMARY KEY,
                    files_status TEXT NOT NULL,
                    extension TEXT,
                    size BIGINT NOT NULL,
                    files_count INT,
                    tsv_text TEXT NOT NULL,
                    published_at BIGINT NOT NULL,
                    file_extensions JSONB NOT NULL DEFAULT '[]'::jsonb,
                    files_data BYTEA
                )",
                "CREATE TABLE bench802_bins_torrents (
                    info_hash BYTEA PRIMARY KEY,
                    files_status TEXT NOT NULL,
                    extension TEXT,
                    size BIGINT NOT NULL,
                    files_count INT,
                    tsv_text TEXT NOT NULL,
                    published_at BIGINT NOT NULL,
                    file_extensions JSONB NOT NULL DEFAULT '[]'::jsonb,
                    ext_bins JSONB NOT NULL DEFAULT '{}'::jsonb,
                    files_data BYTEA
                )",
                "CREATE TABLE bench802_bitmap_torrents (
                    info_hash BYTEA PRIMARY KEY,
                    files_status TEXT NOT NULL,
                    extension TEXT,
                    size BIGINT NOT NULL,
                    files_count INT,
                    tsv_text TEXT NOT NULL,
                    published_at BIGINT NOT NULL,
                    file_extensions JSONB NOT NULL DEFAULT '[]'::jsonb,
                    ext_bitmap JSONB NOT NULL DEFAULT '{}'::jsonb,
                    files_data BYTEA
                )",
            ] {
                sqlx::query(stmt)
                    .execute(&mut *tx)
                    .await
                    .map_err(BoundedError::from)?;
            }
            Ok::<_, BoundedError>(())
        })
        .await?
        .commit()
        .await;
    ensure_commit(setup, "create disposable bench802 tables")?;

    // Run body and ALWAYS clean up `bench802_*` tables afterwards.
    let result =
        populate_and_measure(pool, &rows, &spec_bins, &spec_bitmap, &p3_groups, timeout).await;

    let cleanup = Write::begin(pool, Instant::now() + timeout)
        .await?
        .step(Films, async |mut tx, ()| {
            for stmt in [
                "DROP TABLE IF EXISTS bench802_base_summary CASCADE",
                "DROP TABLE IF EXISTS bench802_base_torrents CASCADE",
                "DROP TABLE IF EXISTS bench802_jsonb_torrents CASCADE",
                "DROP TABLE IF EXISTS bench802_bins_torrents CASCADE",
                "DROP TABLE IF EXISTS bench802_bitmap_torrents CASCADE",
            ] {
                sqlx::query(stmt)
                    .execute(&mut *tx)
                    .await
                    .map_err(BoundedError::from)?;
            }
            Ok::<_, BoundedError>(())
        })
        .await?
        .commit()
        .await;
    let _ = ensure_commit(cleanup, "drop disposable bench802 tables");

    result
}

async fn populate_and_measure(
    pool: &PgPool,
    rows: &[TorrentSnapshotRow],
    spec_bins: &CandidateSpec,
    spec_bitmap: &CandidateSpec,
    p3_groups: &[Vec<u8>],
    timeout: Duration,
) -> Result<PgCandidateComparisonReport> {
    // 2. Populate all 4 disposable layouts deterministically.
    let populate = Write::begin(pool, Instant::now() + timeout)
        .await?
        .step(Films, async |mut tx, ()| {
            for row in rows {
                let status_str = match row.files_status {
                    FilesStatus::Single => "single",
                    FilesStatus::Multi => "multi",
                    FilesStatus::NoInfo => "no_info",
                    FilesStatus::OverThreshold => "over_threshold",
                };
                let tsv_text = row.tsv_tokens.iter().cloned().collect::<Vec<_>>().join(" ");
                let base_sum = build_summary_for_row(&CandidateSpec::CurrentBaseline, row, false);
                let bins_sum = build_summary_for_row(spec_bins, row, false);
                let bmp_sum = build_summary_for_row(spec_bitmap, row, false);

                let exts_vec: Vec<String> = base_sum
                    .as_ref()
                    .map(|s| s.jsonb_extensions.iter().cloned().collect())
                    .unwrap_or_default();
                let exts_json = serde_json::to_value(&exts_vec).unwrap_or_else(|_| Value::Array(vec![]));

                let bins_json = serde_json::to_value(
                    bins_sum
                        .as_ref()
                        .map(|s| &s.per_ext_occ_mask)
                        .cloned()
                        .unwrap_or_default(),
                )
                .unwrap_or_else(|_| Value::Object(serde_json::Map::new()));

                let bmp_json = serde_json::to_value(
                    bmp_sum
                        .as_ref()
                        .map(|s| &s.per_ext_occ_mask)
                        .cloned()
                        .unwrap_or_default(),
                )
                .unwrap_or_else(|_| Value::Object(serde_json::Map::new()));

                let fc = row.torrents_files_count.map(|c| c as i32);
                let size_i64 = i64::try_from(row.size).unwrap_or(i64::MAX);

                sqlx::query(
                    "INSERT INTO bench802_base_torrents
                     (info_hash, files_status, extension, size, files_count, tsv_text, published_at, file_extensions, files_data)
                     VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)",
                )
                .bind(row.info_hash.as_slice())
                .bind(status_str)
                .bind(row.single_extension.as_deref())
                .bind(size_i64)
                .bind(fc)
                .bind(&tsv_text)
                .bind(row.published_at_secs)
                .bind(&exts_json)
                .bind(row.files_data.as_deref())
                .execute(&mut *tx)
                .await
                .map_err(BoundedError::from)?;

                if let Some(s) = &base_sum {
                    let has_video = exts_vec.iter().any(|e| matches!(e.as_str(), "mkv" | "mp4" | "vob"));
                    let has_sub = exts_vec.iter().any(|e| matches!(e.as_str(), "srt" | "sub" | "ass"));
                    let has_aud = exts_vec.iter().any(|e| matches!(e.as_str(), "flac" | "mp3"));
                    sqlx::query(
                        "INSERT INTO bench802_base_summary
                         (info_hash, file_count, total_size, largest_file_size, extensions, has_video, has_subtitle, has_audio, compressed_bytes)
                         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)",
                    )
                    .bind(row.info_hash.as_slice())
                    .bind(s.summary_file_count.unwrap_or(0) as i32)
                    .bind(size_i64)
                    .bind(i64::try_from(s.summary_largest_file_size.unwrap_or(0)).unwrap_or(0))
                    .bind(&exts_json)
                    .bind(has_video)
                    .bind(has_sub)
                    .bind(has_aud)
                    .bind(s.summary_compressed_bytes.map(|b| i64::try_from(b).unwrap_or(0)))
                    .execute(&mut *tx)
                    .await
                    .map_err(BoundedError::from)?;
                }

                sqlx::query(
                    "INSERT INTO bench802_jsonb_torrents
                     (info_hash, files_status, extension, size, files_count, tsv_text, published_at, file_extensions, files_data)
                     VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)",
                )
                .bind(row.info_hash.as_slice())
                .bind(status_str)
                .bind(row.single_extension.as_deref())
                .bind(size_i64)
                .bind(fc)
                .bind(&tsv_text)
                .bind(row.published_at_secs)
                .bind(&exts_json)
                .bind(row.files_data.as_deref())
                .execute(&mut *tx)
                .await
                .map_err(BoundedError::from)?;

                sqlx::query(
                    "INSERT INTO bench802_bins_torrents
                     (info_hash, files_status, extension, size, files_count, tsv_text, published_at, file_extensions, ext_bins, files_data)
                     VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)",
                )
                .bind(row.info_hash.as_slice())
                .bind(status_str)
                .bind(row.single_extension.as_deref())
                .bind(size_i64)
                .bind(fc)
                .bind(&tsv_text)
                .bind(row.published_at_secs)
                .bind(&exts_json)
                .bind(&bins_json)
                .bind(row.files_data.as_deref())
                .execute(&mut *tx)
                .await
                .map_err(BoundedError::from)?;

                sqlx::query(
                    "INSERT INTO bench802_bitmap_torrents
                     (info_hash, files_status, extension, size, files_count, tsv_text, published_at, file_extensions, ext_bitmap, files_data)
                     VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)",
                )
                .bind(row.info_hash.as_slice())
                .bind(status_str)
                .bind(row.single_extension.as_deref())
                .bind(size_i64)
                .bind(fc)
                .bind(&tsv_text)
                .bind(row.published_at_secs)
                .bind(&exts_json)
                .bind(&bmp_json)
                .bind(row.files_data.as_deref())
                .execute(&mut *tx)
                .await
                .map_err(BoundedError::from)?;
            }

            // Build real PostgreSQL GIN indexes mirroring `migrations/00022_blob_indexes.sql`.
            for ddl in [
                "CREATE INDEX bench802_base_ext_gin ON bench802_base_torrents USING GIN (file_extensions jsonb_path_ops)",
                "CREATE INDEX bench802_base_summary_ext_gin ON bench802_base_summary USING GIN (extensions jsonb_path_ops)",
                "CREATE INDEX bench802_jsonb_ext_gin ON bench802_jsonb_torrents USING GIN (file_extensions jsonb_path_ops)",
                "CREATE INDEX bench802_bins_ext_gin ON bench802_bins_torrents USING GIN (file_extensions jsonb_path_ops)",
                "CREATE INDEX bench802_bins_summary_gin ON bench802_bins_torrents USING GIN (ext_bins jsonb_path_ops)",
                "CREATE INDEX bench802_bitmap_ext_gin ON bench802_bitmap_torrents USING GIN (file_extensions jsonb_path_ops)",
                "CREATE INDEX bench802_bitmap_summary_gin ON bench802_bitmap_torrents USING GIN (ext_bitmap jsonb_path_ops)",
                "ANALYZE bench802_base_torrents, bench802_base_summary, bench802_jsonb_torrents, bench802_bins_torrents, bench802_bitmap_torrents",
            ] {
                sqlx::query(ddl)
                    .execute(&mut *tx)
                    .await
                    .map_err(BoundedError::from)?;
            }

            Ok::<_, BoundedError>(())
        })
        .await?
        .commit()
        .await;
    ensure_commit(populate, "populate disposable bench802 tables")?;

    // 3. Measure real PostgreSQL pg_relation_size / TOAST / pg_indexes_size / pg_total_relation_size!
    let mut footprints = BTreeMap::new();
    let base_t = measure_table_footprint(pool, "bench802_base_torrents", timeout).await?;
    let base_s = measure_table_footprint(pool, "bench802_base_summary", timeout).await?;
    footprints.insert(
        "current_baseline".to_owned(),
        PgCandidateFootprint {
            candidate_id: "current_baseline".to_owned(),
            heap_bytes: base_t.heap_bytes + base_s.heap_bytes,
            toast_bytes: base_t.toast_bytes + base_s.toast_bytes,
            indexes_bytes: base_t.indexes_bytes + base_s.indexes_bytes,
            total_bytes: base_t.total_bytes + base_s.total_bytes,
        },
    );
    footprints.insert(
        "jsonb_membership_only".to_owned(),
        measure_table_footprint(pool, "bench802_jsonb_torrents", timeout).await?,
    );
    footprints.insert(
        "threshold_bins_3b".to_owned(),
        measure_table_footprint(pool, "bench802_bins_torrents", timeout).await?,
    );
    footprints.insert(
        "occupancy_bitmaps_8b".to_owned(),
        measure_table_footprint(pool, "bench802_bitmap_torrents", timeout).await?,
    );

    // 4. Execute real queries + EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) and verify parity!
    let mut queries = BTreeMap::new();
    let mut parity_sets: BTreeMap<String, Vec<Vec<u8>>> = BTreeMap::new();
    let mut parity_verified = true;

    for (cand_id, table_name, extra_col) in [
        ("current_baseline", "bench802_base_torrents", None),
        ("jsonb_membership_only", "bench802_jsonb_torrents", None),
        (
            "threshold_bins_3b",
            "bench802_bins_torrents",
            Some("ext_bins"),
        ),
        (
            "occupancy_bitmaps_8b",
            "bench802_bitmap_torrents",
            Some("ext_bitmap"),
        ),
    ] {
        let mut q_results = Vec::new();
        for (q_name, sql, param_ext, param_json, param_tok) in [
            (
                "selective_mkv",
                format!(
                    "SELECT info_hash FROM {table_name}
                     WHERE tsv_text LIKE $1
                       AND ((files_status = 'single' AND extension = $2)
                         OR (files_status = 'multi' AND file_extensions @> $3::jsonb))
                     ORDER BY published_at DESC, info_hash DESC
                     LIMIT 21"
                ),
                "mkv",
                serde_json::json!(["mkv"]),
                Some("%selective_criterion%"),
            ),
            (
                "unfiltered_mkv",
                format!(
                    "SELECT info_hash FROM {table_name}
                     WHERE (files_status = 'single' AND extension = $1)
                        OR (files_status = 'multi' AND file_extensions @> $2::jsonb)
                     ORDER BY published_at DESC, info_hash DESC
                     LIMIT 21"
                ),
                "mkv",
                serde_json::json!(["mkv"]),
                None,
            ),
            (
                "rare_vob",
                format!(
                    "SELECT info_hash FROM {table_name}
                     WHERE (files_status = 'single' AND extension = $1)
                        OR (files_status = 'multi' AND file_extensions @> $2::jsonb)
                     ORDER BY published_at DESC, info_hash DESC
                     LIMIT 21"
                ),
                "vob",
                serde_json::json!(["vob"]),
                None,
            ),
        ] {
            let (hashes, explain) =
                run_pg_query_and_explain(pool, &sql, param_tok, param_ext, &param_json, timeout)
                    .await?;
            if let Some(prev) = parity_sets.get(q_name) {
                if prev != &hashes {
                    parity_verified = false;
                }
            } else {
                parity_sets.insert(q_name.to_owned(), hashes.clone());
            }
            q_results.push(PgCandidateQueryResult {
                query_name: q_name.to_owned(),
                rows_returned: hashes.len(),
                blobs_decoded: 0,
                root_node_type: explain.root_node_type,
                planning_time_ms: explain.planning_time_ms,
                execution_time_ms: explain.execution_time_ms,
                shared_hit_blocks: explain.shared_hit_blocks,
                shared_read_blocks: explain.shared_read_blocks,
            });
        }

        // Same-file `mkv` in `[1 GiB, 4 GiB]` query: uses summary bins/bitmaps when
        // present to skip blob decode on definitive Yes/No, and falls back to exact
        // `deserialize_files_bounded` on Unknown!
        let (sf_hashes, sf_blobs, sf_explain) = run_pg_same_file_query(
            pool,
            table_name,
            extra_col,
            p3_groups,
            "mkv",
            SizeInterval::new(1_073_741_824, 4_294_967_295).expect("valid interval"),
            timeout,
        )
        .await?;
        if let Some(prev) = parity_sets.get("same_file_mkv_1g_4g") {
            if prev != &sf_hashes {
                parity_verified = false;
            }
        } else {
            parity_sets.insert("same_file_mkv_1g_4g".to_owned(), sf_hashes.clone());
        }
        q_results.push(PgCandidateQueryResult {
            query_name: "same_file_mkv_1g_4g".to_owned(),
            rows_returned: sf_hashes.len(),
            blobs_decoded: sf_blobs,
            root_node_type: sf_explain.root_node_type,
            planning_time_ms: sf_explain.planning_time_ms,
            execution_time_ms: sf_explain.execution_time_ms,
            shared_hit_blocks: sf_explain.shared_hit_blocks,
            shared_read_blocks: sf_explain.shared_read_blocks,
        });

        queries.insert(cand_id.to_owned(), q_results);
    }

    // 5. Verify count precedence and compressed_bytes summary-first admission directly against PG rows.
    let (count_precedence_verified, compressed_bytes_admission_verified) =
        verify_pg_count_and_admission_contracts(pool, rows, timeout).await?;

    Ok(PgCandidateComparisonReport {
        corpus_torrents: rows.len(),
        footprints,
        queries,
        parity_verified,
        count_precedence_verified,
        compressed_bytes_admission_verified,
    })
}

async fn measure_table_footprint(
    pool: &PgPool,
    table_name: &str,
    timeout: Duration,
) -> Result<PgCandidateFootprint> {
    let reader = Reader::until(pool, Instant::now() + timeout);
    let row = reader
        .fetch_one(
            sqlx::query(
                "SELECT
                    pg_table_size(c.oid)::bigint AS pg_table_bytes,
                    CASE WHEN c.reltoastrelid <> 0
                         THEN pg_total_relation_size(c.reltoastrelid)::bigint
                         ELSE 0::bigint END AS toast_bytes,
                    pg_indexes_size(c.oid)::bigint AS indexes_bytes,
                    pg_total_relation_size(c.oid)::bigint AS total_bytes
                 FROM pg_class c
                 JOIN pg_namespace n ON n.oid = c.relnamespace
                 WHERE n.nspname = 'public' AND c.relname = $1",
            )
            .bind(table_name),
        )
        .await
        .with_context(|| format!("measure footprint for {table_name}"))?;

    let pg_table = u64::try_from(row.try_get::<i64, _>("pg_table_bytes")?.max(0)).unwrap_or(0);
    let toast_bytes = u64::try_from(row.try_get::<i64, _>("toast_bytes")?.max(0)).unwrap_or(0);
    let indexes_bytes = u64::try_from(row.try_get::<i64, _>("indexes_bytes")?.max(0)).unwrap_or(0);
    let total_bytes = u64::try_from(row.try_get::<i64, _>("total_bytes")?.max(0)).unwrap_or(0);
    let heap_bytes = pg_table.saturating_sub(toast_bytes);

    Ok(PgCandidateFootprint {
        candidate_id: table_name.to_owned(),
        heap_bytes,
        toast_bytes,
        indexes_bytes,
        total_bytes,
    })
}

async fn run_pg_query_and_explain(
    pool: &PgPool,
    sql: &str,
    param_tok: Option<&str>,
    param_ext: &str,
    param_json: &Value,
    timeout: Duration,
) -> Result<(Vec<Vec<u8>>, crate::schema::ExplainSummary)> {
    let reader = Reader::until(pool, Instant::now() + timeout);
    let rows = if let Some(tok) = param_tok {
        reader
            .fetch_all(
                sqlx::query(sqlx::AssertSqlSafe(sql.to_owned()))
                    .bind(tok)
                    .bind(param_ext)
                    .bind(param_json),
            )
            .await?
    } else {
        reader
            .fetch_all(
                sqlx::query(sqlx::AssertSqlSafe(sql.to_owned()))
                    .bind(param_ext)
                    .bind(param_json),
            )
            .await?
    };

    let mut hashes = Vec::with_capacity(rows.len());
    for r in rows {
        hashes.push(r.try_get::<Vec<u8>, _>("info_hash")?);
    }

    let explain_sql = format!("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) {sql}");
    let explain_reader = Reader::until(pool, Instant::now() + timeout);
    let explain_row = if let Some(tok) = param_tok {
        explain_reader
            .fetch_one(
                sqlx::query(sqlx::AssertSqlSafe(explain_sql))
                    .bind(tok)
                    .bind(param_ext)
                    .bind(param_json),
            )
            .await?
    } else {
        explain_reader
            .fetch_one(
                sqlx::query(sqlx::AssertSqlSafe(explain_sql))
                    .bind(param_ext)
                    .bind(param_json),
            )
            .await?
    };
    let raw: Value = explain_row.try_get(0)?;
    let explain = parse_explain_json(&raw, None).map_err(|e| anyhow::anyhow!(e))?;
    Ok((hashes, explain))
}

async fn run_pg_same_file_query(
    pool: &PgPool,
    table_name: &str,
    extra_col: Option<&str>,
    p3_groups: &[Vec<u8>],
    ext: &str,
    interval: SizeInterval,
    timeout: Duration,
) -> Result<(Vec<Vec<u8>>, usize, crate::schema::ExplainSummary)> {
    let select_extra = extra_col.map_or_else(
        || "NULL::jsonb AS summary_map".to_owned(),
        |c| format!("{c} AS summary_map"),
    );
    let sql = format!(
        "SELECT info_hash, files_status, size, {select_extra}, files_data
         FROM {table_name}
         WHERE (files_status = 'single' AND extension = $1 AND size BETWEEN $2 AND $3)
            OR (files_status = 'multi' AND file_extensions @> $4::jsonb AND files_data IS NOT NULL)
         ORDER BY published_at DESC, info_hash DESC"
    );
    let ext_json = serde_json::json!([ext]);
    let min_i64 = i64::try_from(interval.min).unwrap_or(0);
    let max_i64 = i64::try_from(interval.max).unwrap_or(i64::MAX);

    let reader = Reader::until(pool, Instant::now() + timeout);
    let rows = reader
        .fetch_all(
            sqlx::query(sqlx::AssertSqlSafe(sql.clone()))
                .bind(ext)
                .bind(min_i64)
                .bind(max_i64)
                .bind(&ext_json),
        )
        .await?;

    let explain_sql = format!("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) {sql}");
    let explain_row = Reader::until(pool, Instant::now() + timeout)
        .fetch_one(
            sqlx::query(sqlx::AssertSqlSafe(explain_sql))
                .bind(ext)
                .bind(min_i64)
                .bind(max_i64)
                .bind(&ext_json),
        )
        .await?;
    let raw_explain: Value = explain_row.try_get(0)?;
    let explain = parse_explain_json(&raw_explain, None).map_err(|e| anyhow::anyhow!(e))?;

    let singletons: Vec<Vec<u8>> = (1..=8).map(|b| vec![b]).collect();
    let mut matched = Vec::new();
    let mut blobs_decoded = 0usize;
    let query = FileFilterQuery {
        extension: ext.to_owned(),
        interval,
    };

    for row in rows {
        let hash: Vec<u8> = row.try_get("info_hash")?;
        let status: String = row.try_get("files_status")?;
        if status == "single" {
            matched.push(hash);
            continue;
        }
        let summary_map: Option<Value> = row.try_get("summary_map")?;
        if let (Some(col_name), Some(map)) = (extra_col, summary_map) {
            if let Some(mask_u64) = map.get(ext).and_then(Value::as_u64) {
                let groups = if col_name == "ext_bitmap" {
                    &singletons
                } else {
                    p3_groups
                };
                match decide_byte_interval_partition(groups, mask_u64 as u8, interval) {
                    SummaryDecision::Yes => {
                        matched.push(hash);
                        continue;
                    }
                    SummaryDecision::No => {
                        continue;
                    }
                    SummaryDecision::Unknown { .. } => {}
                }
            }
        }
        let blob: Option<Vec<u8>> = row.try_get("files_data")?;
        if let Some(bytes) = blob {
            blobs_decoded += 1;
            let decoded = deserialize_files_bounded(&bytes, 32 * 1024 * 1024, 50_000)?;
            let entries = decoded
                .files
                .into_iter()
                .map(|f| bitmagnet_storage_opt::file_filter::FileEntry {
                    index: f.index,
                    path: f.path,
                    extension: f.extension,
                    size: f.size,
                })
                .collect();
            let state = FileListState::KnownComplete { files: entries };
            if eval_full_list(&state, &query) == (OracleOutcome::Definitive { matched: true }) {
                matched.push(hash);
            }
        }
    }

    Ok((matched, blobs_decoded, explain))
}

async fn verify_pg_count_and_admission_contracts(
    pool: &PgPool,
    rows: &[TorrentSnapshotRow],
    timeout: Duration,
) -> Result<(bool, bool)> {
    let reader = Reader::until(pool, Instant::now() + timeout);
    let pg_rows = reader
        .fetch_all(sqlx::query(
            "SELECT
                t.info_hash,
                t.files_count,
                s.file_count AS summary_file_count,
                s.compressed_bytes AS summary_compressed_bytes,
                octet_length(t.files_data)::bigint AS actual_compressed_bytes
             FROM bench802_base_torrents t
             JOIN bench802_base_summary s ON s.info_hash = t.info_hash
             LIMIT 10",
        ))
        .await?;

    let mut count_ok = !pg_rows.is_empty();
    let mut admission_ok = !pg_rows.is_empty();

    for r in pg_rows {
        let hash: Vec<u8> = r.try_get("info_hash")?;
        let fc: Option<i32> = r.try_get("files_count")?;
        let sfc: i32 = r.try_get("summary_file_count")?;
        let scb: Option<i64> = r.try_get("summary_compressed_bytes")?;
        let acb: Option<i64> = r.try_get("actual_compressed_bytes")?;

        if scb != acb || scb.is_none() {
            admission_ok = false;
        }
        if let Some(orig) = rows
            .iter()
            .find(|orig| orig.info_hash.as_slice() == hash.as_slice())
        {
            let (resolved, src) = resolve_file_count(orig, None);
            if fc.map(|v| v as u32) != resolved || src != CountSource::TorrentsFilesCount {
                count_ok = false;
            }
            if sfc <= 0 {
                count_ok = false;
            }
        }
    }

    Ok((count_ok, admission_ok))
}

fn ensure_commit(commit: Commit<()>, label: &str) -> Result<()> {
    match commit {
        Commit::Done(()) => Ok(()),
        Commit::RolledBack(err) => bail!("{label} rolled back: {err}"),
        Commit::Unknown(err) => bail!("{label} commit status unknown: {err}"),
    }
}
