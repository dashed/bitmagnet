//! Command 2 — Repeatable disposable-restore benchmark & deterministic smoke
//! workload harness (`benchmark` / `smoke`).
//!
//! Enforces [`crate::safety`] fail-closed before any database mutation,
//! executes all 12 required query classes across warm/cold & optional
//! concurrent-write phases, preserves `EXPLAIN (ANALYZE, BUFFERS, WAL, FORMAT JSON)`
//! plans, records blob fallback decode metrics, and validates fail-closed.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant as StdInstant};

use anyhow::{bail, Context, Result};
use bitmagnet_blocking::input_versions;
use bitmagnet_db::place::Films;
use bitmagnet_db::{read_goose_applied_head, BoundedError, Commit, PgPool, Reader, Write};
use bitmagnet_dht::InfoHash as DhtInfoHash;
use bitmagnet_dht_crawler::{
    DhtBatchWriter, DhtTorrentFileSummaryWrite, DhtTorrentWrite, PgDhtTorrentBatchWriter,
};
use bitmagnet_fts::{Tsvector, TsvectorWeight};
use bitmagnet_model::{
    deserialize_files_bounded, serialize_files, BlobFile, FilesStatus, InfoHash,
};
use bitmagnet_processor::{
    persist_write_set, TorrentContentPersistence, TorrentContentWrite, WriteSet,
};
use chrono::Utc;
use serde_json::Value;
use sqlx::Row as _;
use tokio::sync::watch;
use tokio::time::Instant;

use crate::inventory::{run_inventory, InventoryOptions};
use crate::safety::{verify_disposable_target, DisposableGuardConfig, TargetDatabaseFacts};
use crate::schema::{
    BenchmarkPhase, BenchmarkReport, BenchmarkValidationSummary, CacheState,
    ConcurrentIngestionMetrics, ExplainSummary, QueryClass, QueryClassMetrics, SidecarKind,
    SCHEMA_VERSION,
};
use crate::stats::{parse_explain_json, percentile_sorted, summarize_runs, ResourceSnapshot};
use crate::validation::validate_benchmark_report;
use crate::workload::{SyntheticCorpus, SyntheticTorrent, WorkloadTargets};

const MAX_BLOB_DECOMPRESSED_BYTES: usize = 32 * 1024 * 1024;
const MAX_BLOB_FILES: usize = 50_000;

/// Execution mode for Command 2.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum BenchmarkMode {
    /// Seeds a deterministic synthetic smoke corpus (`synthetic: true`) into the disposable DB.
    Smoke,
    /// Replays all 12 query classes against an already-populated disposable restore.
    Replay,
}

impl BenchmarkMode {
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::Smoke => "smoke",
            Self::Replay => "replay",
        }
    }
}

/// Options controlling a Command 2 benchmark run.
#[derive(Debug, Clone)]
pub(crate) struct BenchmarkOptions {
    pub(crate) mode: BenchmarkMode,
    pub(crate) guard: DisposableGuardConfig,
    pub(crate) seed: u64,
    pub(crate) smoke_torrents: usize,
    pub(crate) cold_runs: usize,
    pub(crate) warm_runs: usize,
    pub(crate) concurrent_writes: bool,
    pub(crate) query_timeout: Duration,
    pub(crate) explain_dir: Option<PathBuf>,
    pub(crate) sidecar_dirs: Vec<(SidecarKind, String)>,
    pub(crate) enabled_search_backends: Vec<String>,
    pub(crate) git_revision: Option<String>,
    pub(crate) deterministic_timestamp: Option<String>,
    pub(crate) include_post_inventory: bool,
    pub(crate) fail_on_query_errors: bool,
    pub(crate) targets_override: Option<WorkloadTargets>,
}

/// Executes Command 2 end-to-end against a verified disposable PostgreSQL database.
pub(crate) async fn run_benchmark(
    pool: &PgPool,
    opts: &BenchmarkOptions,
) -> Result<BenchmarkReport> {
    let facts = inspect_target_database(pool, opts.query_timeout).await?;
    verify_disposable_target(&opts.guard, &facts)
        .context("disposable database safety guard refused execution")?;

    let synthetic = opts.mode == BenchmarkMode::Smoke;
    let targets = match opts.mode {
        BenchmarkMode::Smoke => {
            let corpus = SyntheticCorpus::generate(opts.seed, opts.smoke_torrents);
            seed_synthetic_corpus(pool, &corpus, opts.query_timeout)
                .await
                .context("seed deterministic synthetic smoke corpus")?;
            corpus.targets
        }
        BenchmarkMode::Replay => {
            if let Some(t) = &opts.targets_override {
                t.clone()
            } else {
                discover_replay_targets(pool, opts.query_timeout)
                    .await
                    .context("discover replay workload targets from disposable restore")?
            }
        }
    };

    if let Some(dir) = &opts.explain_dir {
        std::fs::create_dir_all(dir)
            .with_context(|| format!("create explain output directory {}", dir.display()))?;
    }

    let mut phases = Vec::new();
    if opts.cold_runs > 0 {
        phases.push(
            run_phase(
                pool,
                "cold_read_only",
                CacheState::Cold,
                false,
                opts.cold_runs,
                &targets,
                opts,
            )
            .await?,
        );
    }
    if opts.warm_runs > 0 {
        phases.push(
            run_phase(
                pool,
                "warm_read_only",
                CacheState::Warm,
                false,
                opts.warm_runs,
                &targets,
                opts,
            )
            .await?,
        );
    }
    if opts.concurrent_writes {
        let repeat_runs = opts.warm_runs.max(1);
        phases.push(
            run_phase(
                pool,
                "warm_with_concurrent_writes",
                CacheState::Warm,
                true,
                repeat_runs,
                &targets,
                opts,
            )
            .await?,
        );
    }

    let inv_opts = InventoryOptions {
        synthetic,
        seed: Some(opts.seed),
        cache_state: if opts.cold_runs > 0 && opts.warm_runs > 0 {
            CacheState::Mixed
        } else if opts.cold_runs > 0 {
            CacheState::Cold
        } else {
            CacheState::Warm
        },
        enabled_search_backends: opts.enabled_search_backends.clone(),
        sidecar_dirs: opts.sidecar_dirs.clone(),
        git_revision: opts.git_revision.clone(),
        deterministic_timestamp: opts.deterministic_timestamp.clone(),
        timeout: opts.query_timeout.max(Duration::from_secs(60)),
    };
    let post_inventory = run_inventory(pool, &inv_opts)
        .await
        .context("capture post-run read-only storage inventory")?;
    let environment = post_inventory.environment.clone();
    let generated_at = post_inventory.generated_at.clone();

    let mut report = BenchmarkReport {
        schema_version: SCHEMA_VERSION.to_owned(),
        generated_at,
        mode: opts.mode.as_str().to_owned(),
        synthetic,
        seed: opts.seed,
        disposable_guard_passed: true,
        target_database: facts.database_name,
        environment,
        phases,
        post_run_inventory: opts.include_post_inventory.then_some(post_inventory),
        validation: BenchmarkValidationSummary {
            passed: false,
            missing_classes: Vec::new(),
            zero_sample_classes: Vec::new(),
            skipped_classes: Vec::new(),
            errors: Vec::new(),
        },
    };

    report.validation = validate_benchmark_report(&report, opts.fail_on_query_errors);
    if !report.validation.passed {
        bail!(
            "benchmark validation failed closed: {}",
            report.validation.errors.join("; ")
        );
    }

    Ok(report)
}

pub(crate) async fn inspect_target_database(
    pool: &PgPool,
    timeout: Duration,
) -> Result<TargetDatabaseFacts> {
    let applied_goose_head = match read_goose_applied_head(pool).await {
        Ok(head) => head.map(|h| h.version),
        Err(_) => None,
    };

    let snapshot = Reader::until(pool, Instant::now() + timeout)
        .snapshot()
        .await
        .context("open read-only inspection snapshot")?;

    let (db_rows, snapshot) = snapshot
        .fetch_all(sqlx::query(
            "SELECT
                current_database() AS db_name,
                shobj_description(d.oid, 'pg_database') AS db_comment
             FROM pg_database d
             WHERE d.datname = current_database()",
        ))
        .await?;
    let row = db_rows.first().context("pg_database inspection empty")?;
    let database_name: String = row.try_get("db_name")?;
    let database_comment: Option<String> = row.try_get("db_comment")?;

    let (tbl_rows, snapshot) = snapshot
        .fetch_all(sqlx::query(
            "SELECT c.relname
             FROM pg_class c
             JOIN pg_namespace n ON n.oid = c.relnamespace
             WHERE n.nspname = 'public' AND c.relkind IN ('r', 'p')
             ORDER BY c.relname",
        ))
        .await?;
    let mut present_tables = Vec::new();
    let mut has_disposable_marker_table = false;
    for r in tbl_rows {
        let name: String = r.try_get("relname")?;
        if name == "bitmagnet_disposable_marker" {
            has_disposable_marker_table = true;
        }
        present_tables.push(name);
    }
    snapshot.end().await?;

    Ok(TargetDatabaseFacts {
        database_name,
        database_comment,
        has_disposable_marker_table,
        applied_goose_head,
        present_tables,
    })
}

async fn seed_synthetic_corpus(
    pool: &PgPool,
    corpus: &SyntheticCorpus,
    timeout: Duration,
) -> Result<()> {
    persist_synthetic_batch(pool, &corpus.torrents, timeout)
        .await
        .context("persist synthetic corpus through authoritative crawler and processor writers")?;

    // Refresh planner statistics so EXPLAIN plans reflect the seeded distribution.
    let analyze = Write::begin(pool, Instant::now() + timeout)
        .await?
        .step(Films, async |mut tx, ()| {
            sqlx::query(
                "ANALYZE torrents, torrent_contents, torrents_torrent_sources, torrent_file_summary",
            )
            .execute(&mut *tx)
            .await
            .map_err(BoundedError::from)?;
            Ok::<_, BoundedError>(())
        })
        .await?
        .commit()
        .await;
    match analyze {
        Commit::Done(()) => Ok(()),
        Commit::RolledBack(err) => bail!("analyze rolled back: {err}"),
        Commit::Unknown(err) => bail!("analyze commit status unknown: {err}"),
    }
}

/// Persists synthetic torrents using the workspace's authoritative writers:
/// 1. [`PgDhtTorrentBatchWriter`] (`torrents`, `torrent_file_summary`, `torrents_torrent_sources`, `queue_jobs`)
/// 2. [`bitmagnet_processor::persist_write_set`] (`torrent_contents`)
async fn persist_synthetic_batch(
    pool: &PgPool,
    items: &[SyntheticTorrent],
    timeout: Duration,
) -> Result<()> {
    if items.is_empty() {
        return Ok(());
    }

    let writer = PgDhtTorrentBatchWriter::new(pool.clone());
    let dht_writes: Vec<DhtTorrentWrite> = items
        .iter()
        .map(to_dht_torrent_write)
        .collect::<Result<Vec<_>>>()?;

    // Write in chunks matching the crawler's batch size to keep transactions bounded.
    for chunk in dht_writes.chunks(100) {
        let _left_out = writer
            .write_batch(chunk)
            .await
            .map_err(|err| anyhow::anyhow!("crawler batch write failed: {err}"))?;
    }

    // Read committed versions via authoritative `bitmagnet_blocking::input_versions`
    // and persist `torrent_contents` via authoritative `bitmagnet_processor::persist_write_set`.
    let model_hashes: Vec<InfoHash> = items
        .iter()
        .map(|item| to_model_info_hash(&item.info_hash))
        .collect::<Result<Vec<_>>>()?;
    let (versions_by_hash, snapshot) = Reader::until(pool, Instant::now() + timeout)
        .snapshot()
        .await?
        .work(async |mut open| {
            input_versions(&mut open, &model_hashes)
                .await
                .map_err(BoundedError::from)
        })
        .await?;
    snapshot.end().await?;

    let mut write_set = WriteSet::default();
    let mut persistence = BTreeMap::new();
    let mut versions = BTreeMap::new();

    for (item, model_hash) in items.iter().zip(model_hashes.iter()) {
        let Some(version) = versions_by_hash.get(model_hash) else {
            continue;
        };
        let hash_hex = hex::encode(&item.info_hash);
        let ct_label = item.content_type.as_deref().unwrap_or("?");
        let row_id = format!("{hash_hex}:{ct_label}:?:?");

        let mut tsv = Tsvector::new();
        tsv.add_text(&item.tsv_source_text, TsvectorWeight::A);

        write_set.torrent_contents.push(TorrentContentWrite {
            id: row_id.clone(),
            info_hash: hash_hex.clone(),
            content_type: item.content_type.clone(),
            content_source: None,
            content_id: None,
            languages: Vec::new(),
            episodes: String::new(),
            video_resolution: None,
            video_source: None,
            video_codec: None,
            video_3d: None,
            video_modifier: None,
            release_group: None,
            size: u64::try_from(item.size).unwrap_or(0),
            files_count: item.files_count.and_then(|c| u64::try_from(c).ok()),
        });
        persistence.insert(
            row_id,
            TorrentContentPersistence {
                seeders: u64::try_from(item.seeders).ok(),
                leechers: u64::try_from(item.leechers).ok(),
                published_at_micros: item.published_at.timestamp_micros(),
                tsv: tsv.to_string(),
            },
        );
        versions.insert(hash_hex, version.clone());
    }

    if !write_set.torrent_contents.is_empty() {
        let _retry_hashes =
            persist_write_set(pool, &write_set, &persistence, &BTreeMap::new(), &versions)
                .await
                .context("persist synthetic torrent_contents via bitmagnet-processor")?;
    }

    Ok(())
}

fn to_model_info_hash(bytes: &[u8]) -> Result<InfoHash> {
    let arr: [u8; 20] = bytes
        .try_into()
        .map_err(|_| anyhow::anyhow!("info_hash must be 20 bytes, got {}", bytes.len()))?;
    Ok(InfoHash::new(arr))
}

fn to_dht_info_hash(bytes: &[u8]) -> Result<DhtInfoHash> {
    let arr: [u8; 20] = bytes
        .try_into()
        .map_err(|_| anyhow::anyhow!("info_hash must be 20 bytes, got {}", bytes.len()))?;
    Ok(DhtInfoHash::from(arr))
}

fn to_dht_torrent_write(item: &SyntheticTorrent) -> Result<DhtTorrentWrite> {
    let info_hash = to_dht_info_hash(&item.info_hash)?;
    let info_hash_v1 = item
        .info_hash_v1
        .as_deref()
        .map(to_dht_info_hash)
        .transpose()?;
    let info_hash_v2 = item
        .info_hash_v2
        .as_deref()
        .map(|b| {
            let arr: [u8; 32] = b
                .try_into()
                .map_err(|_| anyhow::anyhow!("info_hash_v2 must be 32 bytes, got {}", b.len()))?;
            Ok::<_, anyhow::Error>(arr)
        })
        .transpose()?;

    let (file_extensions, summary) = if let Some(blob) = &item.files_data {
        let mut exts = item.file_extensions.clone();
        exts.sort();
        exts.dedup();
        let largest_file_size: i64 = item
            .files
            .iter()
            .map(|f| i64::try_from(f.size).unwrap_or(i64::MAX))
            .max()
            .unwrap_or(0);
        let has_video = exts
            .iter()
            .any(|e| matches!(e.as_str(), "mkv" | "mp4" | "avi" | "vob"));
        let has_subtitle = exts
            .iter()
            .any(|e| matches!(e.as_str(), "srt" | "ass" | "sub"));
        let has_audio = exts
            .iter()
            .any(|e| matches!(e.as_str(), "flac" | "mp3" | "aac"));
        let summary = DhtTorrentFileSummaryWrite {
            file_count: u32::try_from(item.files.len()).unwrap_or(0),
            total_size: item.size.max(0),
            largest_file_size: largest_file_size.max(0),
            extensions: exts.clone(),
            has_video,
            has_subtitle,
            has_audio,
            compressed_bytes: Some(blob.len() as u64),
        };
        (Some(exts), Some(summary))
    } else {
        (None, None)
    };

    Ok(DhtTorrentWrite {
        info_hash,
        info_hash_v1,
        info_hash_v2,
        meta_version: u16::try_from(item.meta_version).unwrap_or(1),
        name: item.name.clone(),
        size: u64::try_from(item.size).unwrap_or(0),
        private: false,
        files_status: item.files_status,
        files_count: item.files_count.and_then(|c| u32::try_from(c).ok()),
        files_data: item.files_data.clone(),
        file_extensions,
        files: Vec::new(),
        summary,
        pieces: None,
    })
}

async fn discover_replay_targets(pool: &PgPool, timeout: Duration) -> Result<WorkloadTargets> {
    let snapshot = Reader::until(pool, Instant::now() + timeout)
        .snapshot()
        .await?;
    let (rows, snapshot) = snapshot
        .fetch_all(sqlx::query(
            "SELECT
                encode(info_hash, 'hex') AS pk_hex,
                encode(COALESCE(info_hash_v1, info_hash), 'hex') AS v1_hex,
                encode(COALESCE(info_hash_v2, info_hash), 'hex') AS v2_hex
             FROM torrents
             ORDER BY info_hash
             LIMIT 1",
        ))
        .await?;
    snapshot.end().await?;

    let (pk_hex, v1_hex, v2_hex) = if let Some(row) = rows.first() {
        (
            row.try_get::<String, _>("pk_hex")?,
            row.try_get::<String, _>("v1_hex")?,
            row.try_get::<String, _>("v2_hex")?,
        )
    } else {
        let zero20 = "00".repeat(20);
        (zero20.clone(), zero20.clone(), "00".repeat(32))
    };

    Ok(WorkloadTargets {
        exact_pk_hex: pk_hex,
        exact_v1_alias_hex: v1_hex,
        exact_v2_hex: v2_hex,
        broad_term: "1080p".to_owned(),
        rare_term: "zephyrus9941".to_owned(),
        cjk_term: "東京物語".to_owned(),
        common_extension: "mkv".to_owned(),
        rare_extension: "vob".to_owned(),
        same_file_ext: "mkv".to_owned(),
        same_file_min_bytes: 1_000_000_000,
        same_file_max_bytes: 4_000_000_000,
        path_substring: "extras/commentary".to_owned(),
        path_extension: "mkv".to_owned(),
        zero_passing_category: "audiobook".to_owned(),
        deep_ties_offset: 5,
        deep_ties_limit: 5,
        torznab_ranked_window: 50,
    })
}

async fn run_phase(
    pool: &PgPool,
    label: &str,
    cache_state: CacheState,
    concurrent_writes: bool,
    repeat_runs: usize,
    targets: &WorkloadTargets,
    opts: &BenchmarkOptions,
) -> Result<BenchmarkPhase> {
    let res_before = ResourceSnapshot::capture();

    let (stop_tx, writer_handle) = if concurrent_writes {
        let (tx, rx) = watch::channel(false);
        let pool_clone = pool.clone();
        let seed = opts.seed ^ 0x5A5A_5A5A;
        let timeout = opts.query_timeout;
        let handle =
            tokio::spawn(async move { run_concurrent_writer(pool_clone, seed, timeout, rx).await });
        (Some(tx), Some(handle))
    } else {
        (None, None)
    };

    let mut classes = BTreeMap::new();
    for class in QueryClass::ALL {
        let metrics = measure_query_class(
            pool,
            label,
            class,
            cache_state,
            concurrent_writes,
            repeat_runs,
            targets,
            opts.query_timeout,
            opts.explain_dir.as_deref(),
        )
        .await;
        classes.insert(class.as_str().to_owned(), metrics);
    }

    let ingestion = if let (Some(tx), Some(handle)) = (stop_tx, writer_handle) {
        let _ = tx.send(true);
        handle.await.ok()
    } else {
        None
    };

    let resources = ResourceSnapshot::capture().delta_since(res_before);

    Ok(BenchmarkPhase {
        label: label.to_owned(),
        cache_state,
        concurrent_writes_active: concurrent_writes,
        repeat_runs,
        classes,
        resources,
        ingestion,
    })
}

#[derive(Default)]
struct QueryExecutionOutcome {
    rows_returned: u64,
    full_blob_fetches: u64,
    bytes_decoded: u64,
    rejected_candidates: u64,
}

#[allow(clippy::too_many_arguments)]
async fn measure_query_class(
    pool: &PgPool,
    phase_label: &str,
    class: QueryClass,
    cache_state: CacheState,
    concurrent_writes: bool,
    repeat_runs: usize,
    targets: &WorkloadTargets,
    timeout: Duration,
    explain_dir: Option<&Path>,
) -> QueryClassMetrics {
    let mut runs_latencies: Vec<Vec<f64>> = Vec::with_capacity(repeat_runs);
    let mut sample_count = 0_usize;
    let mut timeout_count = 0_usize;
    let mut error_count = 0_usize;
    let mut rows_returned_total = 0_u64;
    let mut full_blob_fetches = 0_u64;
    let mut bytes_decoded = 0_u64;
    let mut rejected_candidates = 0_u64;

    for _ in 0..repeat_runs {
        let mut run_samples = Vec::new();
        let started = StdInstant::now();
        let outcome = execute_query_class(pool, class, targets, timeout).await;
        let elapsed_ms = started.elapsed().as_secs_f64() * 1_000.0;
        sample_count += 1;

        match outcome {
            Ok(out) => {
                run_samples.push(elapsed_ms);
                rows_returned_total = rows_returned_total.saturating_add(out.rows_returned);
                full_blob_fetches = full_blob_fetches.saturating_add(out.full_blob_fetches);
                bytes_decoded = bytes_decoded.saturating_add(out.bytes_decoded);
                rejected_candidates = rejected_candidates.saturating_add(out.rejected_candidates);
            }
            Err(err) => {
                if matches!(
                    err.downcast_ref::<BoundedError>(),
                    Some(BoundedError::TimedOut | BoundedError::TooLong)
                ) {
                    timeout_count += 1;
                } else {
                    error_count += 1;
                }
            }
        }
        runs_latencies.push(run_samples);
    }

    let explain =
        capture_explain_for_class(pool, phase_label, class, targets, timeout, explain_dir)
            .await
            .ok();

    let lat = summarize_runs(&runs_latencies);
    let denom = sample_count.max(1) as f64;

    QueryClassMetrics {
        query_class: class,
        cache_state,
        concurrent_writes_active: concurrent_writes,
        sample_count,
        skipped_count: 0,
        timeout_count,
        error_count,
        timeout_fraction: timeout_count as f64 / denom,
        error_fraction: error_count as f64 / denom,
        p50_ms: lat.p50_ms,
        p95_ms: lat.p95_ms,
        p99_ms: lat.p99_ms,
        min_ms: lat.min_ms,
        max_ms: lat.max_ms,
        mean_ms: lat.mean_ms,
        run_medians_ms: lat.run_medians_ms,
        repeated_run_stddev_ms: lat.repeated_run_stddev_ms,
        repeated_run_iqr_ms: lat.repeated_run_iqr_ms,
        repeated_run_min_p50_ms: lat.repeated_run_min_p50_ms,
        repeated_run_max_p50_ms: lat.repeated_run_max_p50_ms,
        rows_returned_total,
        full_blob_fetches,
        bytes_decoded,
        rejected_candidates,
        explain,
    }
}

async fn execute_query_class(
    pool: &PgPool,
    class: QueryClass,
    targets: &WorkloadTargets,
    timeout: Duration,
) -> Result<QueryExecutionOutcome> {
    let reader = Reader::until(pool, Instant::now() + timeout);
    match class {
        QueryClass::ExactIdLookup => {
            let pk = hex::decode(&targets.exact_pk_hex).unwrap_or_default();
            let v1 = hex::decode(&targets.exact_v1_alias_hex).unwrap_or_default();
            let v2 = hex::decode(&targets.exact_v2_hex).unwrap_or_default();
            let rows = reader
                .fetch_all(
                    sqlx::query(
                        "SELECT info_hash
                         FROM torrents
                         WHERE info_hash = $1
                            OR info_hash_v1 = ANY($2::bytea[])
                            OR info_hash_v2 = ANY($3::bytea[])",
                    )
                    .bind(&pk)
                    .bind(vec![v1])
                    .bind(vec![v2]),
                )
                .await?;
            Ok(QueryExecutionOutcome {
                rows_returned: rows.len() as u64,
                ..Default::default()
            })
        }
        QueryClass::BroadTerm => {
            let rows = reader
                .fetch_all(
                    sqlx::query(
                        "SELECT id, info_hash, published_at, seeders
                         FROM torrent_contents
                         WHERE tsv @@ plainto_tsquery('simple', $1)
                         ORDER BY COALESCE(seeders, -1) DESC, id DESC
                         LIMIT 21",
                    )
                    .bind(&targets.broad_term),
                )
                .await?;
            Ok(QueryExecutionOutcome {
                rows_returned: rows.len() as u64,
                ..Default::default()
            })
        }
        QueryClass::RareTerm => {
            let rows = reader
                .fetch_all(
                    sqlx::query(
                        "SELECT id, info_hash, published_at, seeders
                         FROM torrent_contents
                         WHERE tsv @@ plainto_tsquery('simple', $1)
                         ORDER BY published_at DESC, id DESC
                         LIMIT 21",
                    )
                    .bind(&targets.rare_term),
                )
                .await?;
            Ok(QueryExecutionOutcome {
                rows_returned: rows.len() as u64,
                ..Default::default()
            })
        }
        QueryClass::CjkSearch => {
            let like = format!("%{}%", targets.cjk_term);
            let rows = reader
                .fetch_all(
                    sqlx::query(
                        "SELECT tc.id, tc.info_hash
                         FROM torrent_contents tc
                         JOIN torrents t ON t.info_hash = tc.info_hash
                         WHERE tc.tsv @@ plainto_tsquery('simple', $1)
                            OR t.name ILIKE $2
                         ORDER BY tc.published_at DESC, tc.id DESC
                         LIMIT 21",
                    )
                    .bind(&targets.cjk_term)
                    .bind(like),
                )
                .await?;
            Ok(QueryExecutionOutcome {
                rows_returned: rows.len() as u64,
                ..Default::default()
            })
        }
        QueryClass::ExtensionOnly => {
            let ext_common_json = serde_json::json!([targets.common_extension]);
            let ext_rare_json = serde_json::json!([targets.rare_extension]);
            let rows_common = reader
                .fetch_all(
                    sqlx::query(
                        "SELECT tc.id, tc.info_hash
                         FROM torrent_contents tc
                         JOIN torrents t ON t.info_hash = tc.info_hash
                         WHERE (t.files_status = 'single' AND t.extension = $1)
                            OR (t.files_status = 'multi' AND t.file_extensions @> $2::jsonb)
                         ORDER BY tc.published_at DESC, tc.id DESC
                         LIMIT 21",
                    )
                    .bind(&targets.common_extension)
                    .bind(&ext_common_json),
                )
                .await?;
            let rows_rare = Reader::until(pool, Instant::now() + timeout)
                .fetch_all(
                    sqlx::query(
                        "SELECT tc.id, tc.info_hash
                         FROM torrent_contents tc
                         JOIN torrents t ON t.info_hash = tc.info_hash
                         WHERE (t.files_status = 'single' AND t.extension = $1)
                            OR (t.files_status = 'multi' AND t.file_extensions @> $2::jsonb)
                         ORDER BY tc.published_at DESC, tc.id DESC
                         LIMIT 21",
                    )
                    .bind(&targets.rare_extension)
                    .bind(&ext_rare_json),
                )
                .await?;
            Ok(QueryExecutionOutcome {
                rows_returned: (rows_common.len() + rows_rare.len()) as u64,
                ..Default::default()
            })
        }
        QueryClass::SameFileSizeRange => {
            let ext_json = serde_json::json!([targets.same_file_ext]);
            let rows = reader
                .fetch_all(
                    sqlx::query(
                        "SELECT t.info_hash, t.files_status::text AS files_status, t.size, t.files_data
                         FROM torrents t
                         WHERE (t.files_status = 'single' AND t.extension = $1 AND t.size BETWEEN $2 AND $3)
                            OR (t.files_status = 'multi' AND t.file_extensions @> $4::jsonb AND t.files_data IS NOT NULL)
                         ORDER BY t.updated_at DESC, t.info_hash DESC
                         LIMIT 200",
                    )
                    .bind(&targets.same_file_ext)
                    .bind(i64::try_from(targets.same_file_min_bytes).unwrap_or(0))
                    .bind(i64::try_from(targets.same_file_max_bytes).unwrap_or(i64::MAX))
                    .bind(&ext_json),
                )
                .await?;
            let mut out = QueryExecutionOutcome::default();
            for row in rows {
                let status: String = row.try_get("files_status")?;
                if status == "single" {
                    out.rows_returned += 1;
                    continue;
                }
                let blob: Option<Vec<u8>> = row.try_get("files_data")?;
                if let Some(bytes) = blob {
                    out.full_blob_fetches += 1;
                    let decoded = deserialize_files_bounded(
                        &bytes,
                        MAX_BLOB_DECOMPRESSED_BYTES,
                        MAX_BLOB_FILES,
                    )?;
                    out.bytes_decoded = out
                        .bytes_decoded
                        .saturating_add(decoded.decompressed_bytes as u64);
                    if SyntheticCorpus::matches_same_file_size_range(
                        &decoded.files,
                        &targets.same_file_ext,
                        targets.same_file_min_bytes,
                        targets.same_file_max_bytes,
                    ) {
                        out.rows_returned += 1;
                    } else {
                        out.rejected_candidates += 1;
                    }
                } else {
                    out.rejected_candidates += 1;
                }
            }
            Ok(out)
        }
        QueryClass::PathRefinement => {
            let ext_json = serde_json::json!([targets.path_extension]);
            let rows = reader
                .fetch_all(
                    sqlx::query(
                        "SELECT t.info_hash, t.files_data
                         FROM torrents t
                         WHERE t.files_status = 'multi'
                           AND t.file_extensions @> $1::jsonb
                           AND t.files_data IS NOT NULL
                         ORDER BY t.updated_at DESC, t.info_hash DESC
                         LIMIT 200",
                    )
                    .bind(&ext_json),
                )
                .await?;
            let mut out = QueryExecutionOutcome::default();
            for row in rows {
                let blob: Option<Vec<u8>> = row.try_get("files_data")?;
                if let Some(bytes) = blob {
                    out.full_blob_fetches += 1;
                    let decoded = deserialize_files_bounded(
                        &bytes,
                        MAX_BLOB_DECOMPRESSED_BYTES,
                        MAX_BLOB_FILES,
                    )?;
                    out.bytes_decoded = out
                        .bytes_decoded
                        .saturating_add(decoded.decompressed_bytes as u64);
                    if SyntheticCorpus::matches_path_refinement(
                        &decoded.files,
                        &targets.path_substring,
                        &targets.path_extension,
                    ) {
                        out.rows_returned += 1;
                    } else {
                        out.rejected_candidates += 1;
                    }
                }
            }
            Ok(out)
        }
        QueryClass::CommonTermZeroPassingCategory => {
            let rows = reader
                .fetch_all(
                    sqlx::query(
                        "SELECT id, info_hash
                         FROM torrent_contents
                         WHERE tsv @@ plainto_tsquery('simple', $1)
                           AND content_type = $2
                         ORDER BY published_at DESC, id DESC
                         LIMIT 21",
                    )
                    .bind(&targets.broad_term)
                    .bind(&targets.zero_passing_category),
                )
                .await?;
            Ok(QueryExecutionOutcome {
                rows_returned: rows.len() as u64,
                ..Default::default()
            })
        }
        QueryClass::DeepTies => {
            let rows = reader
                .fetch_all(
                    sqlx::query(
                        "SELECT id, info_hash, published_at, seeders
                         FROM torrent_contents
                         ORDER BY published_at DESC, id DESC
                         LIMIT $1 OFFSET $2",
                    )
                    .bind(targets.deep_ties_limit)
                    .bind(targets.deep_ties_offset),
                )
                .await?;
            Ok(QueryExecutionOutcome {
                rows_returned: rows.len() as u64,
                ..Default::default()
            })
        }
        QueryClass::ExactAndEstimatedCounts => {
            let exact_sql = format!(
                "SELECT 1 FROM torrent_contents WHERE tsv @@ plainto_tsquery('simple', '{}')",
                targets.broad_term.replace('\'', "''")
            );
            let row_exact = reader
                .fetch_one(
                    sqlx::query("SELECT count, cost, budget_exceeded FROM budgeted_count($1, $2)")
                        .bind(&exact_sql)
                        .bind(1_000_000_000.0_f64),
                )
                .await?;
            let exact_count: i32 = row_exact.try_get("count")?;
            let _row_est = Reader::until(pool, Instant::now() + timeout)
                .fetch_one(
                    sqlx::query("SELECT count, cost, budget_exceeded FROM budgeted_count($1, $2)")
                        .bind(&exact_sql)
                        .bind(0.01_f64),
                )
                .await?;
            Ok(QueryExecutionOutcome {
                rows_returned: u64::try_from(exact_count).unwrap_or(0),
                ..Default::default()
            })
        }
        QueryClass::FallbackQuery => {
            let rows = reader
                .fetch_all(sqlx::query(
                    "SELECT t.info_hash, t.files_data
                         FROM torrents t
                         WHERE t.files_data IS NOT NULL
                         ORDER BY t.updated_at DESC, t.info_hash DESC
                         LIMIT 100",
                ))
                .await?;
            let mut out = QueryExecutionOutcome::default();
            for row in rows {
                let blob: Option<Vec<u8>> = row.try_get("files_data")?;
                if let Some(bytes) = blob {
                    out.full_blob_fetches += 1;
                    let decoded = deserialize_files_bounded(
                        &bytes,
                        MAX_BLOB_DECOMPRESSED_BYTES,
                        MAX_BLOB_FILES,
                    )?;
                    out.bytes_decoded = out
                        .bytes_decoded
                        .saturating_add(decoded.decompressed_bytes as u64);
                    let matched = SyntheticCorpus::matches_path_refinement(
                        &decoded.files,
                        &targets.path_substring,
                        &targets.path_extension,
                    ) && SyntheticCorpus::matches_same_file_size_range(
                        &decoded.files,
                        &targets.same_file_ext,
                        targets.same_file_min_bytes,
                        targets.same_file_max_bytes,
                    );
                    if matched {
                        out.rows_returned += 1;
                    } else {
                        out.rejected_candidates += 1;
                    }
                }
            }
            Ok(out)
        }
        QueryClass::TorznabNewest => {
            let window_plus_one = targets.torznab_ranked_window.saturating_add(1);
            let rows = reader
                .fetch_all(
                    sqlx::query(
                        "WITH hits AS MATERIALIZED (
                            SELECT tc.id, tc.info_hash, tc.published_at, tc.tsv
                            FROM torrent_contents tc
                            WHERE tc.tsv @@ plainto_tsquery('simple', $1)
                            ORDER BY tc.published_at DESC, tc.id DESC
                            LIMIT $2
                         ), newest AS (
                            SELECT * FROM hits ORDER BY published_at DESC, id DESC LIMIT $3
                         )
                         SELECT id, info_hash,
                                ts_rank_cd(tsv, plainto_tsquery('simple', $1)) AS rank,
                                (SELECT count(*) FROM hits) AS total_hits
                         FROM newest
                         ORDER BY rank DESC, published_at DESC, id DESC
                         LIMIT 21",
                    )
                    .bind(&targets.broad_term)
                    .bind(window_plus_one)
                    .bind(targets.torznab_ranked_window),
                )
                .await?;
            Ok(QueryExecutionOutcome {
                rows_returned: rows.len() as u64,
                ..Default::default()
            })
        }
    }
}

async fn capture_explain_for_class(
    pool: &PgPool,
    phase_label: &str,
    class: QueryClass,
    targets: &WorkloadTargets,
    timeout: Duration,
    explain_dir: Option<&Path>,
) -> Result<ExplainSummary> {
    let reader = Reader::until(pool, Instant::now() + timeout);
    let row = match class {
        QueryClass::ExactIdLookup => {
            let pk = hex::decode(&targets.exact_pk_hex).unwrap_or_default();
            let v1 = hex::decode(&targets.exact_v1_alias_hex).unwrap_or_default();
            let v2 = hex::decode(&targets.exact_v2_hex).unwrap_or_default();
            reader
                .fetch_one(
                    sqlx::query(
                        "EXPLAIN (ANALYZE, BUFFERS, WAL, FORMAT JSON)
                         SELECT info_hash
                         FROM torrents
                         WHERE info_hash = $1
                            OR info_hash_v1 = ANY($2::bytea[])
                            OR info_hash_v2 = ANY($3::bytea[])",
                    )
                    .bind(&pk)
                    .bind(vec![v1])
                    .bind(vec![v2]),
                )
                .await?
        }
        QueryClass::BroadTerm => {
            reader
                .fetch_one(
                    sqlx::query(
                        "EXPLAIN (ANALYZE, BUFFERS, WAL, FORMAT JSON)
                         SELECT id, info_hash, published_at, seeders
                         FROM torrent_contents
                         WHERE tsv @@ plainto_tsquery('simple', $1)
                         ORDER BY COALESCE(seeders, -1) DESC, id DESC
                         LIMIT 21",
                    )
                    .bind(&targets.broad_term),
                )
                .await?
        }
        QueryClass::RareTerm => {
            reader
                .fetch_one(
                    sqlx::query(
                        "EXPLAIN (ANALYZE, BUFFERS, WAL, FORMAT JSON)
                         SELECT id, info_hash, published_at, seeders
                         FROM torrent_contents
                         WHERE tsv @@ plainto_tsquery('simple', $1)
                         ORDER BY published_at DESC, id DESC
                         LIMIT 21",
                    )
                    .bind(&targets.rare_term),
                )
                .await?
        }
        QueryClass::CjkSearch => {
            let like = format!("%{}%", targets.cjk_term);
            reader
                .fetch_one(
                    sqlx::query(
                        "EXPLAIN (ANALYZE, BUFFERS, WAL, FORMAT JSON)
                         SELECT tc.id, tc.info_hash
                         FROM torrent_contents tc
                         JOIN torrents t ON t.info_hash = tc.info_hash
                         WHERE tc.tsv @@ plainto_tsquery('simple', $1)
                            OR t.name ILIKE $2
                         ORDER BY tc.published_at DESC, tc.id DESC
                         LIMIT 21",
                    )
                    .bind(&targets.cjk_term)
                    .bind(like),
                )
                .await?
        }
        QueryClass::ExtensionOnly => {
            let ext_json = serde_json::json!([targets.common_extension]);
            reader
                .fetch_one(
                    sqlx::query(
                        "EXPLAIN (ANALYZE, BUFFERS, WAL, FORMAT JSON)
                         SELECT tc.id, tc.info_hash
                         FROM torrent_contents tc
                         JOIN torrents t ON t.info_hash = tc.info_hash
                         WHERE (t.files_status = 'single' AND t.extension = $1)
                            OR (t.files_status = 'multi' AND t.file_extensions @> $2::jsonb)
                         ORDER BY tc.published_at DESC, tc.id DESC
                         LIMIT 21",
                    )
                    .bind(&targets.common_extension)
                    .bind(&ext_json),
                )
                .await?
        }
        QueryClass::SameFileSizeRange => {
            let ext_json = serde_json::json!([targets.same_file_ext]);
            reader
                .fetch_one(
                    sqlx::query(
                        "EXPLAIN (ANALYZE, BUFFERS, WAL, FORMAT JSON)
                         SELECT t.info_hash, t.files_status::text AS files_status, t.size, t.files_data
                         FROM torrents t
                         WHERE (t.files_status = 'single' AND t.extension = $1 AND t.size BETWEEN $2 AND $3)
                            OR (t.files_status = 'multi' AND t.file_extensions @> $4::jsonb AND t.files_data IS NOT NULL)
                         ORDER BY t.updated_at DESC, t.info_hash DESC
                         LIMIT 200",
                    )
                    .bind(&targets.same_file_ext)
                    .bind(i64::try_from(targets.same_file_min_bytes).unwrap_or(0))
                    .bind(i64::try_from(targets.same_file_max_bytes).unwrap_or(i64::MAX))
                    .bind(&ext_json),
                )
                .await?
        }
        QueryClass::PathRefinement => {
            let ext_json = serde_json::json!([targets.path_extension]);
            reader
                .fetch_one(
                    sqlx::query(
                        "EXPLAIN (ANALYZE, BUFFERS, WAL, FORMAT JSON)
                         SELECT t.info_hash, t.files_data
                         FROM torrents t
                         WHERE t.files_status = 'multi'
                           AND t.file_extensions @> $1::jsonb
                           AND t.files_data IS NOT NULL
                         ORDER BY t.updated_at DESC, t.info_hash DESC
                         LIMIT 200",
                    )
                    .bind(&ext_json),
                )
                .await?
        }
        QueryClass::CommonTermZeroPassingCategory => {
            reader
                .fetch_one(
                    sqlx::query(
                        "EXPLAIN (ANALYZE, BUFFERS, WAL, FORMAT JSON)
                         SELECT id, info_hash
                         FROM torrent_contents
                         WHERE tsv @@ plainto_tsquery('simple', $1)
                           AND content_type = $2
                         ORDER BY published_at DESC, id DESC
                         LIMIT 21",
                    )
                    .bind(&targets.broad_term)
                    .bind(&targets.zero_passing_category),
                )
                .await?
        }
        QueryClass::DeepTies => {
            reader
                .fetch_one(
                    sqlx::query(
                        "EXPLAIN (ANALYZE, BUFFERS, WAL, FORMAT JSON)
                         SELECT id, info_hash, published_at, seeders
                         FROM torrent_contents
                         ORDER BY published_at DESC, id DESC
                         LIMIT $1 OFFSET $2",
                    )
                    .bind(targets.deep_ties_limit)
                    .bind(targets.deep_ties_offset),
                )
                .await?
        }
        QueryClass::ExactAndEstimatedCounts => {
            reader
                .fetch_one(
                    sqlx::query(
                        "EXPLAIN (ANALYZE, BUFFERS, WAL, FORMAT JSON)
                         SELECT count(*)
                         FROM torrent_contents
                         WHERE tsv @@ plainto_tsquery('simple', $1)",
                    )
                    .bind(&targets.broad_term),
                )
                .await?
        }
        QueryClass::FallbackQuery => {
            reader
                .fetch_one(sqlx::query(
                    "EXPLAIN (ANALYZE, BUFFERS, WAL, FORMAT JSON)
                         SELECT t.info_hash, t.files_data
                         FROM torrents t
                         WHERE t.files_data IS NOT NULL
                         ORDER BY t.updated_at DESC, t.info_hash DESC
                         LIMIT 100",
                ))
                .await?
        }
        QueryClass::TorznabNewest => {
            let window_plus_one = targets.torznab_ranked_window.saturating_add(1);
            reader
                .fetch_one(
                    sqlx::query(
                        "EXPLAIN (ANALYZE, BUFFERS, WAL, FORMAT JSON)
                         WITH hits AS MATERIALIZED (
                            SELECT tc.id, tc.info_hash, tc.published_at, tc.tsv
                            FROM torrent_contents tc
                            WHERE tc.tsv @@ plainto_tsquery('simple', $1)
                            ORDER BY tc.published_at DESC, tc.id DESC
                            LIMIT $2
                         ), newest AS (
                            SELECT * FROM hits ORDER BY published_at DESC, id DESC LIMIT $3
                         )
                         SELECT id, info_hash,
                                ts_rank_cd(tsv, plainto_tsquery('simple', $1)) AS rank,
                                (SELECT count(*) FROM hits) AS total_hits
                         FROM newest
                         ORDER BY rank DESC, published_at DESC, id DESC
                         LIMIT 21",
                    )
                    .bind(&targets.broad_term)
                    .bind(window_plus_one)
                    .bind(targets.torznab_ranked_window),
                )
                .await?
        }
    };

    let raw: Value = row.try_get(0)?;
    let explain_file = if let Some(dir) = explain_dir {
        let filename = format!("{phase_label}__{}.explain.json", class.as_str());
        let path = dir.join(&filename);
        let serialized = serde_json::to_string_pretty(&raw)?;
        std::fs::write(&path, serialized)?;
        Some(filename)
    } else {
        None
    };

    parse_explain_json(&raw, explain_file).map_err(|e| anyhow::anyhow!(e))
}

/// Runs concurrent synthetic saves, deletes, and index-catchup visibility reads
/// until `stop_rx` signals `true`.
async fn run_concurrent_writer(
    pool: PgPool,
    seed: u64,
    timeout: Duration,
    stop_rx: watch::Receiver<bool>,
) -> ConcurrentIngestionMetrics {
    let started = StdInstant::now();
    let mut rng = fastrand::Rng::with_seed(seed);
    let mut committed_saves = 0_u64;
    let mut committed_deletes = 0_u64;
    let mut catchup_checks = 0_u64;
    let mut write_errors = 0_u64;
    let mut freshness_lags_ms = Vec::new();
    let mut created_hashes: Vec<Vec<u8>> = Vec::new();
    let mut seq = 0_u32;

    loop {
        if *stop_rx.borrow() && committed_saves > 0 {
            break;
        }
        seq = seq.wrapping_add(1);
        let mut hash = vec![0_u8; 20];
        hash[0] = 0xEE;
        hash[1..5].copy_from_slice(&seq.to_be_bytes());
        for b in &mut hash[5..] {
            *b = rng.u8(..);
        }

        let files = vec![BlobFile {
            index: 0,
            path: format!("live_ingest_{seq}/video.mkv"),
            extension: "mkv".to_owned(),
            size: 1_200_000_000,
        }];
        let blob = serialize_files(&files).ok();
        let now = Utc::now();
        let item = SyntheticTorrent {
            info_hash: hash.clone(),
            info_hash_v1: Some(hash.clone()),
            info_hash_v2: None,
            meta_version: 1,
            name: format!("Live Synthetic Ingest 1080p #{seq}"),
            size: 1_200_000_000,
            files_status: FilesStatus::Multi,
            files_count: Some(1),
            files,
            files_data: blob,
            file_extensions: vec!["mkv".to_owned()],
            content_type: Some("movie".to_owned()),
            seeders: 12,
            leechers: 3,
            published_at: now,
            tsv_source_text: format!("live synthetic ingest 1080p {seq}"),
        };

        let commit_done = persist_synthetic_batch(&pool, std::slice::from_ref(&item), timeout)
            .await
            .is_ok();

        if commit_done {
            let committed_at = StdInstant::now();
            committed_saves += 1;
            created_hashes.push(hash.clone());

            // Measure immediate catchup visibility on the follower read contract.
            let visible = Reader::until(&pool, Instant::now() + timeout)
                .fetch_all(
                    sqlx::query(
                        "SELECT info_hash FROM torrents WHERE info_hash = $1 AND updated_at IS NOT NULL",
                    )
                    .bind(&hash),
                )
                .await
                .is_ok_and(|rows| !rows.is_empty());
            if visible {
                catchup_checks += 1;
                freshness_lags_ms.push(committed_at.elapsed().as_secs_f64() * 1_000.0);
            }
        } else {
            write_errors += 1;
        }

        // Delete every 4th synthetic live-ingest torrent to exercise concurrent deletes.
        if created_hashes.len() >= 4 {
            let victim = created_hashes.remove(0);
            let del_ok = delete_synthetic_torrent(&pool, &victim, timeout).await;
            if del_ok {
                committed_deletes += 1;
            } else {
                write_errors += 1;
            }
        }

        if *stop_rx.borrow() {
            break;
        }
        tokio::task::yield_now().await;
    }

    // Clean up remaining live-ingest synthetic torrents so the disposable restore stays tidy.
    for victim in created_hashes {
        let _ = delete_synthetic_torrent(&pool, &victim, timeout).await;
    }

    let duration_seconds = started.elapsed().as_secs_f64().max(1e-6);
    freshness_lags_ms.sort_by(f64::total_cmp);

    ConcurrentIngestionMetrics {
        duration_seconds,
        committed_saves,
        committed_deletes,
        committed_saves_per_hour: (committed_saves as f64 / duration_seconds) * 3600.0,
        catchup_checks,
        freshness_lag_p50_ms: percentile_sorted(&freshness_lags_ms, 50.0),
        freshness_lag_p95_ms: percentile_sorted(&freshness_lags_ms, 95.0),
        write_errors,
    }
}

async fn delete_synthetic_torrent(pool: &PgPool, info_hash: &[u8], timeout: Duration) -> bool {
    let Ok(hash) = to_model_info_hash(info_hash) else {
        return false;
    };
    let Ok(snapshot) = Reader::until(pool, Instant::now() + timeout)
        .snapshot()
        .await
    else {
        return false;
    };
    let Ok((versions_by_hash, snapshot)) = snapshot
        .work(async |mut open| {
            input_versions(&mut open, &[hash])
                .await
                .map_err(BoundedError::from)
        })
        .await
    else {
        return false;
    };
    let _ = snapshot.end().await;
    let Some(version) = versions_by_hash.get(&hash) else {
        return false;
    };
    let hash_hex = hex::encode(info_hash);
    let write_set = WriteSet {
        delete_info_hashes: vec![hash_hex.clone()],
        ..Default::default()
    };
    let mut versions = BTreeMap::new();
    versions.insert(hash_hex, version.clone());
    persist_write_set(
        pool,
        &write_set,
        &BTreeMap::new(),
        &BTreeMap::new(),
        &versions,
    )
    .await
    .is_ok_and(|changed| changed.is_empty())
}
