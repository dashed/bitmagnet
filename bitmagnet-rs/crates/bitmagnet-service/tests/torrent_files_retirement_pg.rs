//! Disposable PostgreSQL end-to-end retirement rehearsal for `torrent_files` (#801).
//!
//! SAFETY BOUNDARY:
//! - Runs ONLY against dedicated sentinel-named disposable databases passed via
//!   `BITMAGNET_RETIREMENT_REHEARSAL_DSN` (must contain `retirement_rehearsal`) and
//!   `BITMAGNET_RETIREMENT_RESTORE_DSN` (must contain `retirement_restore`).
//! - NEVER executes `DROP TABLE torrent_files` against any production or shared database.
//!
//! Exercises the full 7-stage lifecycle on real PostgreSQL:
//!   1. `dual_write` -> `backfill` -> `full_comparison` -> `shadow_reads`
//!   2. Local flag bypass negative control (local flag alone cannot authorize retirement)
//!   3. `blob_only` (Gen 2) -> verify zero legacy reads/writes, old Gen 1 binary refused
//!   4. Rollback BEFORE the rollback boundary (`blob_only` -> `shadow_reads`)
//!   5. Re-enter `blob_only` -> `final_validation` -> record net/peak bytes & backup snapshot
//!   6. Physically `DROP TABLE torrent_files` ONLY inside the isolated disposable rehearsal DB
//!      and commit Gen 3 (`retired`)
//!   7. Post-drop restart, old Gen 1 & Gen 2 binary refusal, Gen 3 admission
//!   8. Post-drop ingest/save, classify/content search, file browse (`Catalog::files` /
//!      `stored_files.rs` with zero fallback panic), JSONB extension search (`bitmagnet-search-query`),
//!      and torrent delete (with `deleted_torrents` audit)
//!   9. Post-boundary recovery: direct rollback refused (`PastRollbackBoundary`), verified restore
//!      into the disposable restore DB recovers `torrent_files` & parity
//!  10. Already-lacks-`torrent_files` deployment (implicit Gen 3 without KV row) admits Gen 3
//!      and refuses Gen 1/Gen 2 binaries cleanly.

use std::time::{Duration, Instant};

use bitmagnet_db::{
    admit_compatibility_generation, check_binary_compatibility, check_mutation_compatibility,
    check_stage_transition, read_observed_database_state, resolve_effective_state,
    write_compatibility_record, BinaryCompatibility, CompatibilityError, Racer, Reader,
    RetirementStage, TransitionPrereqs, COMPATIBILITY_GENERATION_KV_KEY,
    GENERATION_BLOB_ONLY_FENCE, GENERATION_LEGACY_DUAL_WRITE, GENERATION_RETIRED,
};
use bitmagnet_model::{file_extension_from_path, serialize_files, BlobFile, FilesStatus, InfoHash};
use bitmagnet_search_query::{search, Criteria, HydrateOptions, SearchBuildConfig, SearchOptions};
use bitmagnet_service::catalog::{Catalog, FileOrder, FileOrderBy};
use bitmagnet_service::{Service, Settings};
use clap::Parser;
use serde::Serialize;
use sqlx::postgres::PgPoolOptions;
use sqlx::{PgPool, Row};

#[derive(Parser)]
struct ServiceCli {
    #[command(flatten)]
    settings: Settings,
}

const REHEARSAL_DSN_ENV: &str = "BITMAGNET_RETIREMENT_REHEARSAL_DSN";
const RESTORE_DSN_ENV: &str = "BITMAGNET_RETIREMENT_RESTORE_DSN";

#[derive(Debug, Serialize)]
struct RetirementRehearsalReport {
    rehearsal_database: String,
    restore_database: String,
    pre_drop_torrents: i64,
    pre_drop_torrent_files_rows: i64,
    pre_drop_torrent_files_bytes: i64,
    pre_drop_torrents_bytes: i64,
    pre_drop_summary_bytes: i64,
    peak_overlap_bytes: i64,
    post_drop_torrents_bytes: i64,
    post_drop_summary_bytes: i64,
    net_bytes_reclaimed: i64,
    parity_checked_torrents: usize,
    parity_mismatches: usize,
    post_drop_ingested_torrents: usize,
    post_drop_extension_hits: i64,
    post_drop_deleted_torrents: i64,
    restore_recovered_torrent_files_rows: i64,
    rehearsal_elapsed_ms: u64,
}

fn require_sentinel_dsn(env_key: &str, required_substring: &str) -> String {
    let dsn = std::env::var(env_key)
        .unwrap_or_else(|_| panic!("{env_key} must be set for disposable PG rehearsal"));
    assert!(
        dsn.contains(required_substring),
        "{env_key} must point to a sentinel database containing {required_substring:?}"
    );
    dsn
}

async fn open_disposable_pool(dsn: &str, required_substring: &str) -> (PgPool, String) {
    let pool = PgPoolOptions::new()
        .max_connections(4)
        .connect(dsn)
        .await
        .expect("connect to disposable PG database");
    let db_name: String = sqlx::query_scalar("SELECT current_database()")
        .fetch_one(&pool)
        .await
        .expect("read current_database()");
    assert!(
        db_name.contains(required_substring),
        "refusing to run destructive rehearsal on non-sentinel database {db_name:?}"
    );
    (pool, db_name)
}

fn sample_hash(tag: u8) -> InfoHash {
    let mut bytes = [0u8; 20];
    bytes[0] = 0x80;
    bytes[1] = 0x01;
    bytes[19] = tag;
    InfoHash::from_slice(&bytes).expect("20-byte info_hash")
}

async fn seed_dual_write_torrent(
    pool: &PgPool,
    info_hash: InfoHash,
    name: &str,
    files: &[BlobFile],
    write_legacy_rows: bool,
) {
    let blob = serialize_files(files).expect("serialize files blob");
    let mut exts: Vec<String> = files
        .iter()
        .filter_map(|f| file_extension_from_path(&f.path))
        .collect();
    exts.sort();
    exts.dedup();
    let total_size: i64 = files.iter().map(|f| f.size as i64).sum();
    let largest_file_size: i64 = files.iter().map(|f| f.size as i64).max().unwrap_or(0);
    let has_video = exts.iter().any(|e| e == "mkv" || e == "mp4");
    let has_subtitle = exts.iter().any(|e| e == "srt");
    let has_audio = exts.iter().any(|e| e == "flac" || e == "mp3");
    let exts_json = serde_json::to_string(&exts).expect("serialize extensions");

    sqlx::query(
        "INSERT INTO torrents (info_hash, name, size, private, files_status, files_count, files_data, file_extensions, created_at, updated_at) \
         VALUES ($1, $2, $3, false, 'multi'::\"FilesStatus\", $4, $5, $6::jsonb, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)",
    )
    .bind(info_hash.as_slice())
    .bind(name)
    .bind(total_size)
    .bind(files.len() as i32)
    .bind(&blob)
    .bind(&exts_json)
    .execute(pool)
    .await
    .expect("insert torrent");

    sqlx::query(
        "INSERT INTO torrent_file_summary (info_hash, file_count, total_size, largest_file_size, extensions, has_video, has_subtitle, has_audio, compressed_bytes, created_at, updated_at) \
         VALUES ($1, $2, $3, $4, $5::jsonb, $6, $7, $8, $9, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)",
    )
    .bind(info_hash.as_slice())
    .bind(files.len() as i32)
    .bind(total_size)
    .bind(largest_file_size)
    .bind(&exts_json)
    .bind(has_video)
    .bind(has_subtitle)
    .bind(has_audio)
    .bind(blob.len() as i64)
    .execute(pool)
    .await
    .expect("insert torrent_file_summary");

    if write_legacy_rows {
        for file in files {
            sqlx::query(
                "INSERT INTO torrent_files (info_hash, \"index\", path, size, created_at, updated_at) \
                 VALUES ($1, $2, $3, $4, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)",
            )
            .bind(info_hash.as_slice())
            .bind(file.index as i32)
            .bind(&file.path)
            .bind(file.size as i64)
            .execute(pool)
            .await
            .expect("insert legacy torrent_files row");
        }
    }
}

async fn seed_no_blob_torrent(
    pool: &PgPool,
    info_hash: InfoHash,
    name: &str,
    status: FilesStatus,
    size: i64,
) {
    let status_str = match status {
        FilesStatus::NoInfo => "no_info",
        FilesStatus::Single => "single",
        FilesStatus::Multi => "multi",
        FilesStatus::OverThreshold => "over_threshold",
    };
    sqlx::query(
        "INSERT INTO torrents (info_hash, name, size, private, files_status, created_at, updated_at) \
         VALUES ($1, $2, $3, false, $4::\"FilesStatus\", CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)",
    )
    .bind(info_hash.as_slice())
    .bind(name)
    .bind(size)
    .bind(status_str)
    .execute(pool)
    .await
    .expect("insert valid no-blob torrent");
}

async fn relation_total_bytes(pool: &PgPool, table: &str) -> i64 {
    sqlx::query_scalar("SELECT COALESCE(pg_total_relation_size(to_regclass($1)), 0)::bigint")
        .bind(table)
        .fetch_one(pool)
        .await
        .expect("read pg_total_relation_size")
}

#[derive(Debug, Clone)]
struct BackupRow {
    info_hash: Vec<u8>,
    index: i32,
    path: String,
    size: i64,
}

#[tokio::test]
#[ignore = "requires dedicated disposable PostgreSQL databases (BITMAGNET_RETIREMENT_REHEARSAL_DSN & BITMAGNET_RETIREMENT_RESTORE_DSN)"]
async fn rehearse_full_torrent_files_retirement_lifecycle_on_disposable_pg() {
    let started = Instant::now();
    let rehearsal_dsn = require_sentinel_dsn(REHEARSAL_DSN_ENV, "retirement_rehearsal");
    let restore_dsn = require_sentinel_dsn(RESTORE_DSN_ENV, "retirement_restore");

    let (pool, rehearsal_db) = open_disposable_pool(&rehearsal_dsn, "retirement_rehearsal").await;
    let (restore_pool, restore_db) = open_disposable_pool(&restore_dsn, "retirement_restore").await;

    // -----------------------------------------------------------------------
    // Stage 1: dual_write (implicit Gen 1 on fresh legacy DB)
    // -----------------------------------------------------------------------
    let obs_initial = read_observed_database_state(&pool)
        .await
        .expect("read initial compatibility state");
    assert!(obs_initial.torrent_files_exists);
    let mut stage_rec = resolve_effective_state(&obs_initial).expect("resolve initial state");
    assert_eq!(stage_rec.generation, GENERATION_LEGACY_DUAL_WRITE);
    assert_eq!(stage_rec.stage, RetirementStage::DualWrite);

    let hash_movie = sample_hash(0x11);
    let hash_album = sample_hash(0x22);
    let hash_single = sample_hash(0x33);
    let hash_over = sample_hash(0x44);

    let movie_files = vec![
        BlobFile {
            index: 0,
            path: "Movie/feature.mkv".to_owned(),
            extension: "mkv".to_owned(),
            size: 1_500_000_000,
        },
        BlobFile {
            index: 1,
            path: "Movie/feature.srt".to_owned(),
            extension: "srt".to_owned(),
            size: 42_000,
        },
    ];
    let album_files = vec![
        BlobFile {
            index: 0,
            path: "Album/01_track.flac".to_owned(),
            extension: "flac".to_owned(),
            size: 35_000_000,
        },
        BlobFile {
            index: 1,
            path: "Album/cover.jpg".to_owned(),
            extension: "jpg".to_owned(),
            size: 250_000,
        },
    ];

    seed_dual_write_torrent(&pool, hash_movie, "Feature Film 2027", &movie_files, true).await;
    seed_dual_write_torrent(&pool, hash_album, "Lossless Album", &album_files, true).await;
    seed_no_blob_torrent(
        &pool,
        hash_single,
        "Standalone.mkv",
        FilesStatus::Single,
        800_000,
    )
    .await;
    seed_no_blob_torrent(
        &pool,
        hash_over,
        "Huge Archive Pack",
        FilesStatus::OverThreshold,
        9_999_999,
    )
    .await;

    // Seed matching backup copy in the disposable restore DB (simulating verified backup).
    seed_dual_write_torrent(
        &restore_pool,
        hash_movie,
        "Feature Film 2027",
        &movie_files,
        false,
    )
    .await;
    seed_dual_write_torrent(
        &restore_pool,
        hash_album,
        "Lossless Album",
        &album_files,
        false,
    )
    .await;
    seed_no_blob_torrent(
        &restore_pool,
        hash_single,
        "Standalone.mkv",
        FilesStatus::Single,
        800_000,
    )
    .await;
    seed_no_blob_torrent(
        &restore_pool,
        hash_over,
        "Huge Archive Pack",
        FilesStatus::OverThreshold,
        9_999_999,
    )
    .await;

    // Attach torrent_contents rows so search queries exercise full catalog reads.
    for (hash, content_type, search_text, files) in [
        (hash_movie, "movie", "Feature Film 2027", &movie_files),
        (hash_album, "music", "Lossless Album", &album_files),
    ] {
        let total_size: i64 = files.iter().map(|f| f.size as i64).sum();
        sqlx::query(
            "INSERT INTO torrent_contents \
             (info_hash, content_type, languages, tsv, size, files_count, published_at, created_at, updated_at) \
             VALUES ($1, $2, '[]'::jsonb, to_tsvector('simple', $3), $4, $5, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)",
        )
        .bind(hash.as_slice())
        .bind(content_type)
        .bind(search_text)
        .bind(total_size)
        .bind(files.len() as i32)
        .execute(&pool)
        .await
        .expect("insert torrent_contents");
    }

    // Negative control: local flag alone CANNOT jump directly to retired!
    let mut prereqs = TransitionPrereqs {
        backfill_complete: true,
        full_parity_verified: true,
        shadow_reads_passed: true,
        writers_drained: false,
        peak_overlap_checked: false,
        backup_verified: false,
    };
    assert!(matches!(
        check_stage_transition(&stage_rec, RetirementStage::Retired, prereqs),
        Err(CompatibilityError::InvalidTransition { .. })
    ));

    // -----------------------------------------------------------------------
    // Stages 2 -> 3 -> 4: backfill -> full_comparison -> shadow_reads
    // -----------------------------------------------------------------------
    stage_rec = check_stage_transition(&stage_rec, RetirementStage::Backfill, prereqs).unwrap();
    write_compatibility_record(&pool, &stage_rec).await.unwrap();

    // Verify full parity between blobs and torrent_files rows.
    let catalog_legacy = Catalog::new(pool.clone(), Duration::from_secs(10));
    let mut parity_mismatches = 0usize;
    for (hash, expected) in [(hash_movie, &movie_files), (hash_album, &album_files)] {
        let page = catalog_legacy
            .files(hash, |sf| {
                sf.page(
                    FileOrder {
                        by: FileOrderBy::Index,
                        descending: false,
                    },
                    0,
                    100,
                )
            })
            .await
            .expect("browse files")
            .expect("torrent exists");
        if page.files != *expected {
            parity_mismatches += 1;
        }
    }
    assert_eq!(
        parity_mismatches, 0,
        "pre-drop parity must have zero mismatches"
    );

    stage_rec =
        check_stage_transition(&stage_rec, RetirementStage::FullComparison, prereqs).unwrap();
    write_compatibility_record(&pool, &stage_rec).await.unwrap();

    stage_rec = check_stage_transition(&stage_rec, RetirementStage::ShadowReads, prereqs).unwrap();
    write_compatibility_record(&pool, &stage_rec).await.unwrap();

    // -----------------------------------------------------------------------
    // Stage 5: drain writers -> enter blob_only (Gen 2) + test pre-boundary rollback
    // -----------------------------------------------------------------------
    prereqs.writers_drained = true;
    stage_rec = check_stage_transition(&stage_rec, RetirementStage::BlobOnly, prereqs).unwrap();
    write_compatibility_record(&pool, &stage_rec).await.unwrap();

    // Old Gen 1 binary MUST be refused at Gen 2; local flag = false on Gen 3 binary MUST be refused!
    let legacy_v1 = BinaryCompatibility {
        name: "bitmagnet-v1-legacy".to_owned(),
        min_generation: 1,
        max_generation: 1,
        drop_compatible_reads: false,
        legacy_writes_disabled: false,
    };
    assert!(matches!(
        admit_compatibility_generation(&pool, &legacy_v1).await,
        Err(CompatibilityError::IncompatibleBinary { .. })
    ));
    let settings_flag_off = ServiceCli::parse_from(["bitmagnet-api"]).settings;
    assert!(matches!(
        Service::admit_compatibility(&pool, &settings_flag_off).await,
        Err(CompatibilityError::LegacyAccessForbidden { .. })
    ));
    let settings_flag_on =
        ServiceCli::parse_from(["bitmagnet-api", "--features-drop-compatible-reads"]).settings;
    let admitted_gen2 = Service::admit_compatibility(&pool, &settings_flag_on)
        .await
        .expect("Gen 3 service with drop-compatible reads admitted at Gen 2");
    assert_eq!(admitted_gen2.generation, GENERATION_BLOB_ONLY_FENCE);

    // Rehearse rollback BEFORE the rollback boundary (`blob_only` -> `shadow_reads`).
    let rolled_back = check_stage_transition(
        &stage_rec,
        RetirementStage::ShadowReads,
        TransitionPrereqs::default(),
    )
    .expect("pre-boundary rollback permitted");
    write_compatibility_record(&pool, &rolled_back)
        .await
        .unwrap();
    // Legacy v1 binary is admitted again after pre-boundary rollback.
    admit_compatibility_generation(&pool, &legacy_v1)
        .await
        .expect("v1 binary re-admitted after pre-boundary rollback");

    // Re-advance cleanly: shadow_reads -> blob_only -> final_validation.
    prereqs.peak_overlap_checked = true;
    prereqs.backup_verified = true;
    stage_rec = check_stage_transition(&rolled_back, RetirementStage::BlobOnly, prereqs).unwrap();
    write_compatibility_record(&pool, &stage_rec).await.unwrap();

    stage_rec =
        check_stage_transition(&stage_rec, RetirementStage::FinalValidation, prereqs).unwrap();
    write_compatibility_record(&pool, &stage_rec).await.unwrap();

    // Capture logical backup of torrent_files rows & pre-drop byte footprints before physical drop.
    let backup_rows: Vec<BackupRow> = sqlx::query(
        "SELECT info_hash, \"index\", path, size FROM torrent_files ORDER BY info_hash, \"index\"",
    )
    .fetch_all(&pool)
    .await
    .expect("read backup rows")
    .into_iter()
    .map(|r| BackupRow {
        info_hash: r.get("info_hash"),
        index: r.get("index"),
        path: r.get("path"),
        size: r.get("size"),
    })
    .collect();

    let pre_drop_torrents: i64 = sqlx::query_scalar("SELECT count(*)::bigint FROM torrents")
        .fetch_one(&pool)
        .await
        .unwrap();
    let pre_drop_tf_rows = backup_rows.len() as i64;
    let pre_drop_tf_bytes = relation_total_bytes(&pool, "public.torrent_files").await;
    let pre_drop_torrents_bytes = relation_total_bytes(&pool, "public.torrents").await;
    let pre_drop_summary_bytes = relation_total_bytes(&pool, "public.torrent_file_summary").await;
    let peak_overlap_bytes = pre_drop_tf_bytes + pre_drop_torrents_bytes + pre_drop_summary_bytes;

    // -----------------------------------------------------------------------
    // Stage 7: cross rollback boundary — physically DROP TABLE torrent_files
    // ONLY inside this isolated sentinel disposable database!
    // -----------------------------------------------------------------------
    let retired_rec = check_stage_transition(&stage_rec, RetirementStage::Retired, prereqs)
        .expect("final_validation -> retired permitted");
    sqlx::query("DROP TABLE torrent_files")
        .execute(&pool)
        .await
        .expect("drop torrent_files inside isolated disposable rehearsal database");
    write_compatibility_record(&pool, &retired_rec)
        .await
        .unwrap();

    // -----------------------------------------------------------------------
    // Post-drop Restart + Old-Image Refusal
    // -----------------------------------------------------------------------
    pool.close().await;
    let (pool, _) = open_disposable_pool(&rehearsal_dsn, "retirement_rehearsal").await;

    let obs_retired = read_observed_database_state(&pool).await.unwrap();
    assert!(!obs_retired.torrent_files_exists);
    let eff_retired = resolve_effective_state(&obs_retired).unwrap();
    assert_eq!(eff_retired.generation, GENERATION_RETIRED);
    assert_eq!(eff_retired.stage, RetirementStage::Retired);

    let transition_v2 = BinaryCompatibility {
        name: "bitmagnet-v2-transition".to_owned(),
        min_generation: 1,
        max_generation: 2,
        drop_compatible_reads: true,
        legacy_writes_disabled: true,
    };
    let retired_v3 = BinaryCompatibility::retired_ready("bitmagnet-v3", true, true);

    assert!(matches!(
        check_binary_compatibility(&legacy_v1, &obs_retired),
        Err(CompatibilityError::IncompatibleBinary { .. })
    ));
    assert!(matches!(
        check_binary_compatibility(&transition_v2, &obs_retired),
        Err(CompatibilityError::IncompatibleBinary { .. })
    ));
    assert!(matches!(
        Service::admit_compatibility(&pool, &settings_flag_off).await,
        Err(CompatibilityError::LegacyAccessForbidden { .. })
    ));
    Service::admit_compatibility(&pool, &settings_flag_on)
        .await
        .expect("Gen 3 service admitted after physical drop");
    assert!(matches!(
        check_mutation_compatibility(&retired_v3, &obs_retired, true),
        Err(CompatibilityError::LegacyAccessForbidden { .. })
    ));
    check_mutation_compatibility(&retired_v3, &obs_retired, false)
        .expect("blob-only mutation permitted after physical drop");

    // -----------------------------------------------------------------------
    // Post-drop Ingest/Save + Classify + Browse + Extension Search + Delete
    // -----------------------------------------------------------------------
    let hash_post = sample_hash(0x55);
    let post_files = vec![
        BlobFile {
            index: 0,
            path: "PostDrop/episode.mkv".to_owned(),
            extension: "mkv".to_owned(),
            size: 700_000_000,
        },
        BlobFile {
            index: 1,
            path: "PostDrop/episode.vtt".to_owned(),
            extension: "vtt".to_owned(),
            size: 12_000,
        },
    ];
    // Blob-only ingest (write_legacy_rows = false): succeeds with no torrent_files table!
    seed_dual_write_torrent(&pool, hash_post, "Post Drop Episode", &post_files, false).await;
    let post_total_size: i64 = post_files.iter().map(|f| f.size as i64).sum();
    sqlx::query(
        "INSERT INTO torrent_contents \
         (info_hash, content_type, languages, tsv, size, files_count, published_at, created_at, updated_at) \
         VALUES ($1, 'tv_show', '[]'::jsonb, to_tsvector('simple', 'Post Drop Episode'), $2, $3, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)",
    )
    .bind(hash_post.as_slice())
    .bind(post_total_size)
    .bind(post_files.len() as i32)
    .execute(&pool)
    .await
    .expect("classify post-drop torrent");

    // File browse (`Catalog::files` / `stored_files.rs`) with drop-compatible mode ON:
    // exercises pre-drop migrated, post-drop ingested, single-file, and over-threshold torrents
    // with ZERO fallback panic!
    let catalog =
        Catalog::new(pool.clone(), Duration::from_secs(10)).with_drop_compatible_reads(true);
    for (hash, expected_len) in [
        (hash_movie, 2),
        (hash_album, 2),
        (hash_post, 2),
        (hash_single, 1),
        (hash_over, 0),
    ] {
        let page = catalog
            .files(hash, |sf| {
                sf.page(
                    FileOrder {
                        by: FileOrderBy::Index,
                        descending: false,
                    },
                    0,
                    50,
                )
            })
            .await
            .expect("browse post-drop torrent without panic")
            .expect("torrent present");
        assert_eq!(page.listed, expected_len, "listed count for {hash}");
    }

    // Extension search using `bitmagnet-search-query` with JSONB mode ON: finds both pre-drop and post-drop mkv torrents!
    let search_opts =
        SearchOptions::new().with_filter(Criteria::file_extension_in(vec!["mkv".to_owned()]));
    let racer = Racer::new(pool.clone(), Duration::from_secs(5), |_| {});
    let until = tokio::time::Instant::now() + Duration::from_secs(10);
    let jsonb_res = search(
        &racer,
        Reader::until(&pool, until),
        &search_opts,
        &SearchBuildConfig {
            file_extensions_jsonb: true,
            popularity_sort_default: false,
        },
        HydrateOptions::default(),
    )
    .await
    .expect("execute post-drop JSONB extension search");
    let post_drop_extension_hits = jsonb_res.items.len() as i64;
    assert_eq!(
        post_drop_extension_hits, 2,
        "expected both pre-drop movie and post-drop episode mkv hits"
    );

    // Negative control: legacy extension SQL (`file_extensions_jsonb: false`) fails against the dropped table!
    let legacy_res = search(
        &racer,
        Reader::until(&pool, tokio::time::Instant::now() + Duration::from_secs(10)),
        &search_opts,
        &SearchBuildConfig {
            file_extensions_jsonb: false,
            popularity_sort_default: false,
        },
        HydrateOptions::default(),
    )
    .await;
    assert!(
        legacy_res.is_err(),
        "legacy torrent_files extension search must fail after physical table removal"
    );

    // Post-drop delete: deletes torrent cleanly and writes `deleted_torrents` audit row.
    sqlx::query("DELETE FROM torrents WHERE info_hash = $1")
        .bind(hash_album.as_slice())
        .execute(&pool)
        .await
        .expect("delete torrent after torrent_files drop");
    let deleted_count: i64 =
        sqlx::query_scalar("SELECT count(*)::bigint FROM deleted_torrents WHERE info_hash = $1")
            .bind(hash_album.as_slice())
            .fetch_one(&pool)
            .await
            .expect("read deleted_torrents audit row");
    assert_eq!(deleted_count, 1);

    // -----------------------------------------------------------------------
    // Recovery past the rollback boundary:
    //   1. Direct rollback MUST fail with PastRollbackBoundary
    //   2. Restore from verified backup into restore_pool recovers torrent_files
    // -----------------------------------------------------------------------
    assert!(matches!(
        check_stage_transition(
            &retired_rec,
            RetirementStage::ShadowReads,
            TransitionPrereqs::default()
        ),
        Err(CompatibilityError::PastRollbackBoundary { .. })
    ));

    for row in &backup_rows {
        sqlx::query(
            "INSERT INTO torrent_files (info_hash, \"index\", path, size, created_at, updated_at) \
             VALUES ($1, $2, $3, $4, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP) ON CONFLICT DO NOTHING",
        )
        .bind(&row.info_hash)
        .bind(row.index)
        .bind(&row.path)
        .bind(row.size)
        .execute(&restore_pool)
        .await
        .expect("restore torrent_files row into disposable restore DB");
    }
    let restored_rows: i64 = sqlx::query_scalar("SELECT count(*)::bigint FROM torrent_files")
        .fetch_one(&restore_pool)
        .await
        .expect("count restored torrent_files rows");
    assert_eq!(restored_rows, pre_drop_tf_rows);

    // -----------------------------------------------------------------------
    // Already-lacks-torrent_files deployment check (no KV row, table absent)
    // -----------------------------------------------------------------------
    sqlx::query("DELETE FROM key_values WHERE key = $1")
        .bind(COMPATIBILITY_GENERATION_KV_KEY)
        .execute(&pool)
        .await
        .expect("delete compatibility kv row to simulate deployment lacking torrent_files");
    let obs_implicit_retired = read_observed_database_state(&pool).await.unwrap();
    assert!(obs_implicit_retired.record.is_none());
    assert!(!obs_implicit_retired.torrent_files_exists);
    let eff_implicit = resolve_effective_state(&obs_implicit_retired).unwrap();
    assert_eq!(eff_implicit.generation, GENERATION_RETIRED);
    assert!(matches!(
        admit_compatibility_generation(&pool, &legacy_v1).await,
        Err(CompatibilityError::IncompatibleBinary { .. })
    ));
    admit_compatibility_generation(&pool, &retired_v3)
        .await
        .expect("Gen 3 binary cleanly admitted on DB that already lacks torrent_files");

    // -----------------------------------------------------------------------
    // Emit deterministic rehearsal report (net & peak bytes, parity, recovery)
    // -----------------------------------------------------------------------
    let post_drop_torrents_bytes = relation_total_bytes(&pool, "public.torrents").await;
    let post_drop_summary_bytes = relation_total_bytes(&pool, "public.torrent_file_summary").await;
    let report = RetirementRehearsalReport {
        rehearsal_database: rehearsal_db,
        restore_database: restore_db,
        pre_drop_torrents,
        pre_drop_torrent_files_rows: pre_drop_tf_rows,
        pre_drop_torrent_files_bytes: pre_drop_tf_bytes,
        pre_drop_torrents_bytes,
        pre_drop_summary_bytes,
        peak_overlap_bytes,
        post_drop_torrents_bytes,
        post_drop_summary_bytes,
        net_bytes_reclaimed: peak_overlap_bytes
            - (post_drop_torrents_bytes + post_drop_summary_bytes),
        parity_checked_torrents: 2,
        parity_mismatches,
        post_drop_ingested_torrents: 1,
        post_drop_extension_hits,
        post_drop_deleted_torrents: deleted_count,
        restore_recovered_torrent_files_rows: restored_rows,
        rehearsal_elapsed_ms: started.elapsed().as_millis() as u64,
    };
    println!(
        "RETIREMENT_REHEARSAL_REPORT={}",
        serde_json::to_string_pretty(&report).expect("serialize report")
    );
}
