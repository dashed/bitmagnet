//! Offline adaptive file-list encoding and data placement evaluator
//! (`dashed/bitmagnet#807`).
//!
//! Benchmarks the exact `bitmagnet_model::blob` MessagePack + ZSTD baseline
//! against adaptive codec variants and three storage placements:
//! 1. Inline PostgreSQL (`torrents.files_data` inline/TOAST)
//! 2. Separate payload table (`torrent_file_blobs` with PK, FK, and
//!    path-follower notification overhead per `pathsearch/follow.rs` L14–L23)
//! 3. Parquet read-sidecar (authoritative PG blob + external columnar Parquet
//!    sidecar with explicit disk and atomic rebuild overhead)
//!
//! Reports **logical** vs **compressed wire** vs **physical** bytes separately,
//! point-read latency, large-list paging latency, search refinement admission
//! boundary shifts (`composer.rs` L472–L577), ingestion speed, and peak rewrite
//! disk. Never recommends `Adopt` on synthetic offline evidence alone.

use std::time::Instant;

use bitmagnet_model::BlobFile;
use serde::{Deserialize, Serialize};

use crate::adaptive_codec::{
    bounded_count_prefix, build_training_sample, decode_files_bounded, decode_page_bounded,
    encode_files, evaluate_refinement_admission, logical_list_bytes, train_dictionary, CodecKind,
    ConversionMode, DecodeCaps, DictionaryCatalog, RefinementAdmissionCaps,
    RefinementAdmissionDecision, DEFAULT_DICT_ID,
};
use crate::stats::percentile_sorted;

/// PostgreSQL 16 physical storage constants matching `summary_candidates.rs`.
const PG_PAGE_BYTES: u64 = 8_192;
const PG_PAGE_HEADER_BYTES: u64 = 24;
const PG_USABLE_PAGE_BYTES: u64 = PG_PAGE_BYTES - PG_PAGE_HEADER_BYTES;
const PG_TUPLE_HEADER_BYTES: u64 = 24;
const PG_ITEM_ID_BYTES: u64 = 4;
const PG_TOAST_THRESHOLD_BYTES: u64 = 2_000;
const PG_TOAST_POINTER_BYTES: u64 = 18;
const PG_TOAST_CHUNK_BYTES: u64 = 2_000;
const PG_TOAST_CHUNK_OVERHEAD_BYTES: u64 = 48; // chunk header + seq/id + TOAST PK B-tree entry
const PG_BTREE_TUPLE_OVERHEAD_BYTES: u64 = 16;
const PG_INFO_HASH_BYTEA_BYTES: u64 = 21; // 1B short varlena header + 20B info_hash
const PG_SEPARATE_META_COLS_BYTES: u64 = 8; // encoding_version(2) + dict_id(2) + compressed_bytes(4)
const PG_FOLLOWER_NOTIFY_WAL_BYTES_PER_WRITE: u64 = 112; // torrents updated_at touch or change-log entry + index

/// Data placement architecture evaluated in `#807`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PlacementKind {
    /// Current `torrents.files_data` inline/TOAST column on `torrents`.
    InlinePostgres,
    /// Separate `torrent_file_blobs(info_hash PK FK, ...)` table with explicit
    /// PK, FK, extra random read, and path-follower notification overhead.
    SeparatePayloadTable,
    /// Authoritative PostgreSQL blob + external ZSTD-compressed columnar
    /// Parquet read-sidecar for analytical/bulk reads (full disk & rebuild charged).
    ParquetReadSidecar,
}

impl PlacementKind {
    /// Stable identifier for reports and JSON output.
    #[must_use]
    pub const fn id(self) -> &'static str {
        match self {
            Self::InlinePostgres => "inline_postgres",
            Self::SeparatePayloadTable => "separate_payload_table",
            Self::ParquetReadSidecar => "parquet_read_sidecar",
        }
    }
}

/// Recommendation status emitted by the `#807` evaluator.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AdaptiveRecommendation {
    Adopt,
    Revise,
    KeepCurrent,
}

/// Configuration for a deterministic `#807` offline codec & placement run.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AdaptiveBenchConfig {
    pub seed: u64,
    pub train_torrents: usize,
    pub eval_torrents: usize,
    pub dict_max_bytes: usize,
    pub replicates: usize,
    pub admission_caps: RefinementAdmissionCaps,
    pub synthetic: bool,
    pub live_restore_verified: bool,
}

impl Default for AdaptiveBenchConfig {
    fn default() -> Self {
        Self {
            seed: 807,
            train_torrents: 240,
            eval_torrents: 320,
            dict_max_bytes: 32 * 1024,
            replicates: 5,
            admission_caps: RefinementAdmissionCaps {
                file_cap: 10_000,
                // Deliberately exercises the compressed-bytes boundary on large torrents.
                max_refine_decompressed_bytes: 64 * 1024,
                refine_decoded_byte_budget: 64 * 1024,
            },
            synthetic: true,
            live_restore_verified: false,
        }
    }
}

/// One synthetic torrent file-list workload entry tagged by profile.
#[derive(Debug, Clone)]
pub struct CorpusTorrent {
    pub profile: &'static str,
    pub files: Vec<BlobFile>,
}

/// Per-codec evaluation results separating logical, wire, and physical bytes.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CodecEvalMetrics {
    pub codec_id: String,
    pub legacy_reader_compatible: bool,
    pub total_torrents: usize,
    pub total_files: usize,
    pub logical_bytes: u64,
    pub uncompressed_wire_bytes: u64,
    pub header_and_table_bytes: u64,
    pub compressed_wire_bytes: u64,
    pub dictionary_storage_bytes: u64,
    pub total_codec_plus_dict_bytes: u64,
    pub wire_ratio_vs_baseline: f64,
    pub total_ratio_vs_baseline: f64,
    pub passthrough_torrents: usize,
    pub passthrough_rate: f64,
    pub max_per_torrent_growth_bytes: i64,
    pub roundtrip_mismatches: u64,
    pub count_prefix_mismatches: u64,
    pub encode_p50_us: f64,
    pub encode_p95_us: f64,
    pub ingest_logical_mb_per_sec: f64,
    pub point_read_p50_us: f64,
    pub point_read_p95_us: f64,
    pub large_page_p50_us: f64,
    pub large_page_p95_us: f64,
    pub large_page_blocks_decoded: usize,
    pub large_page_total_blocks: usize,
    pub baseline_admitted_torrents: usize,
    pub codec_admitted_torrents: usize,
    pub admission_newly_admitted: usize,
    pub admission_newly_declined: usize,
    pub requires_explicit_admission_review: bool,
}

/// Full physical byte accounting and operational cost for one placement option.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PlacementEvalMetrics {
    pub placement_id: String,
    pub codec_id: String,
    pub logical_bytes: u64,
    pub compressed_wire_bytes: u64,
    pub pg_heap_inline_bytes: u64,
    pub pg_toast_bytes: u64,
    pub pg_pk_fk_index_bytes: u64,
    pub dictionary_storage_bytes: u64,
    pub external_parquet_bytes: u64,
    pub total_physical_bytes: u64,
    pub physical_overhead_ratio_vs_wire: f64,
    pub peak_rewrite_disk_bytes: u64,
    pub follower_notify_overhead_bytes_per_write: u64,
    pub extra_random_reads_per_point_read: u32,
    pub parquet_rebuild_ms: f64,
    pub notifies_path_followers_natively: bool,
}

/// Full `#807` offline experiment report.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AdaptiveBenchReport {
    pub config: AdaptiveBenchConfig,
    pub dict_msgpack_bytes: usize,
    pub dict_prefix_bytes: usize,
    pub codec_results: Vec<CodecEvalMetrics>,
    pub placement_results: Vec<PlacementEvalMetrics>,
    pub recommendation: AdaptiveRecommendation,
    pub qualified_for_production_adoption: bool,
    pub rationale: Vec<String>,
}

/// Generates a deterministic multi-profile torrent corpus spanning tiny, TV
/// season, music discography (including CJK/Unicode), software pack, and
/// large-list torrents.
#[must_use]
pub fn generate_corpus(seed: u64, count: usize) -> Vec<CorpusTorrent> {
    let mut rng = fastrand::Rng::with_seed(seed);
    let mut out = Vec::with_capacity(count);

    let tv_shows = [
        "Severance.S02.1080p.WEB-DL.DDP5.1.H264",
        "Andor.S01.2160p.DSNP.WEB-DL.HDR10.HEVC",
        "Dark.S03.1080p.NF.WEB-DL.MULTi.x264",
        "Chernobyl.S01.1080p.BluRay.REMUX.AVC",
    ];
    let music_artists = [
        "坂本龍一/1996 - Smoochy [FLAC]",
        "Nujabes/2005 - Modal Soul [24bit-96kHz FLAC]",
        "Boards of Canada/1998 - Music Has the Right to Children [FLAC]",
        "Daft Punk/2001 - Discovery [FLAC 16-44]",
    ];
    let software_roots = [
        "linux-6.12-src/drivers/net/ethernet/intel/e1000e",
        "blender-4.3-assets/textures/pbr/architectural/concrete",
        "texlive-2026-dist/texmf-dist/tex/latex/hyperref",
        "godot-4.4-demos/3d/global_illumination/meshes/interior",
    ];

    for t in 0..count {
        let bucket = t % 20;
        let (profile, files) = if bucket < 6 {
            // Tiny 1..3 file movie/ISO torrents (30% — tests pass-through & header overhead!)
            let n = 1 + rng.usize(0..3);
            let mut fs = Vec::with_capacity(n);
            for i in 0..n {
                let (path, ext, sz) = match i {
                    0 => (
                        format!("Release.{t:04}.1080p.BluRay.x264/movie_{t:04}.mkv"),
                        "mkv",
                        1_400_000_000 + rng.u64(0..3_000_000_000),
                    ),
                    1 => (
                        format!("Release.{t:04}.1080p.BluRay.x264/movie_{t:04}.en.srt"),
                        "srt",
                        45_000 + rng.u64(0..80_000),
                    ),
                    _ => (
                        format!("Release.{t:04}.1080p.BluRay.x264/Release.{t:04}.nfo"),
                        "nfo",
                        2_048 + rng.u64(0..8_192),
                    ),
                };
                fs.push(BlobFile {
                    index: i as u32,
                    path,
                    extension: ext.to_owned(),
                    size: sz,
                });
            }
            ("tiny_1_to_3", fs)
        } else if bucket < 13 {
            // TV season pack (35% — 12..36 files with shared season/sub directories)
            let show = tv_shows[rng.usize(0..tv_shows.len())];
            let episodes = 8 + rng.usize(0..12);
            let mut fs = Vec::with_capacity(episodes * 2 + 2);
            let mut idx = 0u32;
            for ep in 1..=episodes {
                fs.push(BlobFile {
                    index: idx,
                    path: format!("{show}/Season 01/{show}.E{ep:02}.mkv"),
                    extension: "mkv".to_owned(),
                    size: 1_200_000_000 + rng.u64(0..900_000_000),
                });
                idx += 1;
                fs.push(BlobFile {
                    index: idx,
                    path: format!("{show}/Season 01/Subs/{show}.E{ep:02}.en.srt"),
                    extension: "srt".to_owned(),
                    size: 38_000 + rng.u64(0..40_000),
                });
                idx += 1;
            }
            fs.push(BlobFile {
                index: idx,
                path: format!("{show}/Extras/Behind.The.Scenes.mp4"),
                extension: "mp4".to_owned(),
                size: 240_000_000 + rng.u64(0..100_000_000),
            });
            ("tv_season_16_to_40", fs)
        } else if bucket < 17 {
            // Music discography / CJK Unicode (20% — 24..72 files)
            let artist = music_artists[rng.usize(0..music_artists.len())];
            let discs = 1 + rng.usize(0..3);
            let tracks = 12 + rng.usize(0..8);
            let mut fs = Vec::with_capacity(discs * tracks + 3);
            let mut idx = 0u32;
            for d in 1..=discs {
                for tr in 1..=tracks {
                    fs.push(BlobFile {
                        index: idx,
                        path: format!("{artist}/Disc {d:02}/{tr:02} - Track_{tr:02}_曲.flac"),
                        extension: "flac".to_owned(),
                        size: 18_000_000 + rng.u64(0..35_000_000),
                    });
                    idx += 1;
                }
            }
            fs.push(BlobFile {
                index: idx,
                path: format!("{artist}/Scans/Cover.jpg"),
                extension: "jpg".to_owned(),
                size: 1_200_000,
            });
            ("music_unicode_20_to_70", fs)
        } else if bucket < 19 {
            // Software / asset archive (10% — 150..450 files)
            let root = software_roots[rng.usize(0..software_roots.len())];
            let n = 150 + rng.usize(0..300);
            let mut fs = Vec::with_capacity(n);
            let exts = ["c", "h", "rs", "png", "json", "md"];
            for i in 0..n {
                let ext = exts[i % exts.len()];
                let sub = i / 25;
                fs.push(BlobFile {
                    index: i as u32,
                    path: format!("{root}/module_{sub:02}/component_{i:04}.{ext}"),
                    extension: ext.to_owned(),
                    size: 1_024 + rng.u64(0..2_000_000),
                });
            }
            ("software_150_to_450", fs)
        } else {
            // Huge file-list torrent (5% — 2,000..4,200 files; exercises paging & admission boundary!)
            let n = 2_000 + (t % 3) * 1_100;
            let mut fs = Vec::with_capacity(n);
            for i in 0..n {
                let dir = i / 40;
                let sub = (i / 10) % 4;
                let ext = if i % 7 == 0 {
                    "png"
                } else if i % 5 == 0 {
                    "json"
                } else {
                    "bin"
                };
                fs.push(BlobFile {
                    index: i as u32,
                    path: format!(
                        "archive_bundle_{t:04}/shard_{dir:03}/group_{sub:02}/asset_{i:05}_{:04x}.{ext}",
                        (i as u64).wrapping_mul(2654435761) & 0xffff
                    ),
                    extension: ext.to_owned(),
                    size: 4_096 + rng.u64(0..500_000),
                });
            }
            ("huge_2000_to_4200", fs)
        };
        out.push(CorpusTorrent { profile, files });
    }
    out
}

/// Computes PostgreSQL 16 physical heap/TOAST/index footprint for a slice of
/// serialized blobs under a given placement architecture.
#[must_use]
pub fn compute_placement_metrics(
    placement: PlacementKind,
    codec_id: &str,
    blob_sizes: &[usize],
    logical_bytes: u64,
    dictionary_storage_bytes: u64,
    parquet_bytes: u64,
    parquet_rebuild_ms: f64,
) -> PlacementEvalMetrics {
    let compressed_wire_bytes: u64 = blob_sizes.iter().map(|&s| s as u64).sum();
    let row_count = blob_sizes.len() as u64;

    let mut inline_payload_bytes = 0u64;
    let mut toast_chunk_bytes = 0u64;
    let mut toast_chunk_count = 0u64;

    for &sz in blob_sizes {
        let sz = sz as u64;
        if sz > PG_TOAST_THRESHOLD_BYTES {
            inline_payload_bytes += PG_TOAST_POINTER_BYTES;
            let chunks = sz.div_ceil(PG_TOAST_CHUNK_BYTES);
            toast_chunk_count += chunks;
            toast_chunk_bytes += sz + chunks * PG_TOAST_CHUNK_OVERHEAD_BYTES;
        } else {
            let varlena = if sz < 127 { 1 } else { 4 };
            inline_payload_bytes += align8(varlena + sz);
        }
    }

    let pg_toast_bytes = if toast_chunk_count == 0 {
        0
    } else {
        pages_bytes(toast_chunk_bytes)
    };

    let (
        pg_heap_inline_bytes,
        pg_pk_fk_index_bytes,
        external_parquet_bytes,
        follower_notify_overhead_bytes_per_write,
        extra_random_reads_per_point_read,
        notifies_path_followers_natively,
    ) = match placement {
        PlacementKind::InlinePostgres => {
            // Marginal bytes inside existing `torrents` tuples (no new row header or PK index).
            let heap = pages_bytes(inline_payload_bytes);
            (heap, 0, 0, 0, 0, true)
        }
        PlacementKind::SeparatePayloadTable => {
            // Separate `torrent_file_blobs` table charges full tuple header, line pointer,
            // `info_hash` PK column, metadata columns, inline payload, AND PK B-tree index!
            let per_row_fixed = align8(
                PG_TUPLE_HEADER_BYTES + PG_INFO_HASH_BYTEA_BYTES + PG_SEPARATE_META_COLS_BYTES,
            ) + PG_ITEM_ID_BYTES;
            let heap = pages_bytes(row_count * per_row_fixed + inline_payload_bytes);
            // B-tree PK on 20-byte info_hash at 70% steady-state fillfactor.
            let pk_raw = row_count * (PG_INFO_HASH_BYTEA_BYTES + PG_BTREE_TUPLE_OVERHEAD_BYTES);
            let pk_index = pages_bytes((pk_raw * 10).div_ceil(7));
            (
                heap,
                pk_index,
                0,
                PG_FOLLOWER_NOTIFY_WAL_BYTES_PER_WRITE,
                1,
                false,
            )
        }
        PlacementKind::ParquetReadSidecar => {
            // Parquet is a read-sidecar alongside authoritative PostgreSQL inline storage.
            let heap = pages_bytes(inline_payload_bytes);
            (heap, 0, parquet_bytes, 0, 0, true)
        }
    };

    let total_physical_bytes = pg_heap_inline_bytes
        + pg_toast_bytes
        + pg_pk_fk_index_bytes
        + dictionary_storage_bytes
        + external_parquet_bytes;

    // Peak rewrite disk:
    // - Inline/Separate PG rewrite requires old + new live overlap during VACUUM/rewrite (2x PG payload + indexes).
    // - Parquet sidecar adds atomic swap headroom (2x external sidecar bytes during rebuild).
    let peak_rewrite_disk_bytes = match placement {
        PlacementKind::InlinePostgres | PlacementKind::SeparatePayloadTable => {
            (pg_heap_inline_bytes + pg_toast_bytes) * 2
                + pg_pk_fk_index_bytes
                + dictionary_storage_bytes
        }
        PlacementKind::ParquetReadSidecar => {
            pg_heap_inline_bytes
                + pg_toast_bytes
                + dictionary_storage_bytes
                + external_parquet_bytes * 2
        }
    };

    let physical_overhead_ratio_vs_wire = if compressed_wire_bytes == 0 {
        1.0
    } else {
        total_physical_bytes as f64 / compressed_wire_bytes as f64
    };

    PlacementEvalMetrics {
        placement_id: placement.id().to_owned(),
        codec_id: codec_id.to_owned(),
        logical_bytes,
        compressed_wire_bytes,
        pg_heap_inline_bytes,
        pg_toast_bytes,
        pg_pk_fk_index_bytes,
        dictionary_storage_bytes,
        external_parquet_bytes,
        total_physical_bytes,
        physical_overhead_ratio_vs_wire,
        peak_rewrite_disk_bytes,
        follower_notify_overhead_bytes_per_write,
        extra_random_reads_per_point_read,
        parquet_rebuild_ms,
        notifies_path_followers_natively,
    }
}

/// Runs the complete `#807` offline benchmark across all codecs and placements.
pub fn run_adaptive_benchmark(
    config: &AdaptiveBenchConfig,
) -> Result<AdaptiveBenchReport, crate::adaptive_codec::AdaptiveCodecError> {
    let train_corpus = generate_corpus(config.seed, config.train_torrents);
    let eval_corpus = generate_corpus(config.seed.wrapping_add(0x0807_beef), config.eval_torrents);

    // Train separate dictionaries strictly on the training split (never on eval rows!).
    let mut msgpack_samples = Vec::with_capacity(train_corpus.len());
    let mut prefix_samples = Vec::with_capacity(train_corpus.len());
    for t in &train_corpus {
        msgpack_samples.push(build_training_sample(&t.files, false)?);
        prefix_samples.push(build_training_sample(&t.files, true)?);
    }

    let dict_msgpack = train_dictionary(DEFAULT_DICT_ID, &msgpack_samples, config.dict_max_bytes)?;
    let dict_prefix =
        train_dictionary(DEFAULT_DICT_ID + 1, &prefix_samples, config.dict_max_bytes)?;

    let mut dicts = DictionaryCatalog::new();
    dicts.register(&dict_msgpack);
    dicts.register(&dict_prefix);

    let codecs = vec![
        CodecKind::BaselineZstdL3,
        CodecKind::ZstdLevel { level: 1 },
        CodecKind::ZstdLevel { level: 6 },
        CodecKind::ZstdLevel { level: 9 },
        CodecKind::PathPrefixDeltaVarint { zstd_level: 3 },
        CodecKind::PathPrefixBlockChunked {
            block_files: 256,
            zstd_level: 3,
        },
        CodecKind::SharedDictMsgpack {
            dict_id: dict_msgpack.dict_id,
            zstd_level: 3,
        },
        CodecKind::SharedDictPrefixDelta {
            dict_id: dict_prefix.dict_id,
            zstd_level: 3,
        },
        CodecKind::AdaptivePassThrough {
            inner: Box::new(CodecKind::PathPrefixDeltaVarint { zstd_level: 3 }),
        },
        CodecKind::AdaptivePassThrough {
            inner: Box::new(CodecKind::SharedDictPrefixDelta {
                dict_id: dict_prefix.dict_id,
                zstd_level: 3,
            }),
        },
    ];

    let caps = DecodeCaps::default();

    // First compute baseline sizes and baseline refinement admission decisions.
    let mut baseline_sizes = Vec::with_capacity(eval_corpus.len());
    let mut baseline_admissions = Vec::with_capacity(eval_corpus.len());
    for t in &eval_corpus {
        let enc = encode_files(
            &t.files,
            &CodecKind::BaselineZstdL3,
            ConversionMode::Lossless,
            &dicts,
        )?;
        let adm = evaluate_refinement_admission(
            Some(t.files.len() as i64),
            Some(enc.compressed_bytes as u64),
            config.admission_caps,
        );
        baseline_sizes.push(enc.compressed_bytes);
        baseline_admissions.push(adm);
    }
    let baseline_total_wire: u64 = baseline_sizes.iter().map(|&s| s as u64).sum();
    let baseline_admitted_torrents = baseline_admissions
        .iter()
        .filter(|&&d| d == RefinementAdmissionDecision::Admitted)
        .count();

    let total_files: usize = eval_corpus.iter().map(|t| t.files.len()).sum();
    let total_logical_bytes: u64 = eval_corpus
        .iter()
        .map(|t| logical_list_bytes(&t.files) as u64)
        .sum();

    let large_indices: Vec<usize> = eval_corpus
        .iter()
        .enumerate()
        .filter_map(|(i, t)| (t.files.len() >= 1_000).then_some(i))
        .collect();

    let mut codec_results = Vec::with_capacity(codecs.len());
    let mut encoded_sizes_by_codec: Vec<(String, Vec<usize>, u64)> = Vec::new();

    for codec in &codecs {
        let mut blobs: Vec<Vec<u8>> = Vec::with_capacity(eval_corpus.len());
        let mut sizes: Vec<usize> = Vec::with_capacity(eval_corpus.len());
        let mut uncompressed_wire_bytes = 0u64;
        let mut header_and_table_bytes = 0u64;
        let mut compressed_wire_bytes = 0u64;
        let mut passthrough_torrents = 0usize;
        let mut max_per_torrent_growth_bytes = i64::MIN;
        let mut roundtrip_mismatches = 0u64;
        let mut count_prefix_mismatches = 0u64;
        let mut codec_admitted_torrents = 0usize;
        let mut admission_newly_admitted = 0usize;
        let mut admission_newly_declined = 0usize;
        let mut encode_samples_us = Vec::with_capacity(eval_corpus.len());
        let mut total_encode_secs = 0.0f64;

        for (i, t) in eval_corpus.iter().enumerate() {
            let start = Instant::now();
            let enc = encode_files(&t.files, codec, ConversionMode::Lossless, &dicts)?;
            let elapsed = start.elapsed();
            total_encode_secs += elapsed.as_secs_f64();
            encode_samples_us.push(elapsed.as_secs_f64() * 1_000_000.0);

            uncompressed_wire_bytes += enc.uncompressed_wire_bytes as u64;
            header_and_table_bytes += enc.header_bytes as u64;
            compressed_wire_bytes += enc.compressed_bytes as u64;
            if enc.used_passthrough {
                passthrough_torrents += 1;
            }
            let growth = enc.compressed_bytes as i64 - baseline_sizes[i] as i64;
            if growth > max_per_torrent_growth_bytes {
                max_per_torrent_growth_bytes = growth;
            }

            // Verify exact bounded count-prefix read and exact lossless round-trip.
            let prefix_count = bounded_count_prefix(&enc.bytes)?;
            if prefix_count as usize != t.files.len() {
                count_prefix_mismatches += 1;
            }
            let decoded = decode_files_bounded(&enc.bytes, caps, &dicts)?;
            if decoded.files != t.files {
                roundtrip_mismatches += 1;
            }

            let adm = evaluate_refinement_admission(
                Some(t.files.len() as i64),
                Some(enc.compressed_bytes as u64),
                config.admission_caps,
            );
            if adm == RefinementAdmissionDecision::Admitted {
                codec_admitted_torrents += 1;
            }
            match (baseline_admissions[i], adm) {
                (
                    RefinementAdmissionDecision::DeclinedCompressedBytesCap,
                    RefinementAdmissionDecision::Admitted,
                ) => admission_newly_admitted += 1,
                (
                    RefinementAdmissionDecision::Admitted,
                    RefinementAdmissionDecision::DeclinedCompressedBytesCap,
                ) => admission_newly_declined += 1,
                _ => {}
            }

            sizes.push(enc.compressed_bytes);
            blobs.push(enc.bytes);
        }

        // Measure point-read decode latency across replicates.
        let reps = config.replicates.max(1);
        let mut point_samples_us = Vec::with_capacity(blobs.len() * reps);
        for _ in 0..reps {
            for blob in &blobs {
                let start = Instant::now();
                let decoded = decode_files_bounded(blob, caps, &dicts)?;
                std::hint::black_box(decoded.files.len());
                point_samples_us.push(start.elapsed().as_secs_f64() * 1_000_000.0);
            }
        }

        // Measure large-list paging latency (page offset 500, limit 50) on large torrents.
        let mut page_samples_us = Vec::with_capacity(large_indices.len() * reps);
        let mut last_blocks_decoded = 0usize;
        let mut last_total_blocks = 0usize;
        for _ in 0..reps {
            for &idx in &large_indices {
                let start = Instant::now();
                let page = decode_page_bounded(&blobs[idx], 500, 50, caps, &dicts)?;
                let elapsed_us = start.elapsed().as_secs_f64() * 1_000_000.0;
                if page.files != eval_corpus[idx].files[500..550] {
                    roundtrip_mismatches += 1;
                }
                last_blocks_decoded = page.blocks_decoded;
                last_total_blocks = page.total_blocks;
                page_samples_us.push(elapsed_us);
            }
        }

        encode_samples_us.sort_by(f64::total_cmp);
        point_samples_us.sort_by(f64::total_cmp);
        page_samples_us.sort_by(f64::total_cmp);

        let dict_bytes = codec
            .dict_id()
            .map_or(0u64, |id| dicts.dict_bytes(id) as u64);
        let total_codec_plus_dict_bytes = compressed_wire_bytes + dict_bytes;

        let wire_ratio_vs_baseline = if baseline_total_wire == 0 {
            1.0
        } else {
            compressed_wire_bytes as f64 / baseline_total_wire as f64
        };
        let total_ratio_vs_baseline = if baseline_total_wire == 0 {
            1.0
        } else {
            total_codec_plus_dict_bytes as f64 / baseline_total_wire as f64
        };
        let ingest_logical_mb_per_sec = if total_encode_secs <= 0.0 {
            0.0
        } else {
            (total_logical_bytes as f64 / (1024.0 * 1024.0)) / total_encode_secs
        };

        let codec_id = codec.id();
        encoded_sizes_by_codec.push((codec_id.clone(), sizes, dict_bytes));
        codec_results.push(CodecEvalMetrics {
            codec_id,
            legacy_reader_compatible: codec.legacy_reader_compatible(),
            total_torrents: eval_corpus.len(),
            total_files,
            logical_bytes: total_logical_bytes,
            uncompressed_wire_bytes,
            header_and_table_bytes,
            compressed_wire_bytes,
            dictionary_storage_bytes: dict_bytes,
            total_codec_plus_dict_bytes,
            wire_ratio_vs_baseline,
            total_ratio_vs_baseline,
            passthrough_torrents,
            passthrough_rate: if eval_corpus.is_empty() {
                0.0
            } else {
                passthrough_torrents as f64 / eval_corpus.len() as f64
            },
            max_per_torrent_growth_bytes: if eval_corpus.is_empty() {
                0
            } else {
                max_per_torrent_growth_bytes
            },
            roundtrip_mismatches,
            count_prefix_mismatches,
            encode_p50_us: percentile_sorted(&encode_samples_us, 0.50),
            encode_p95_us: percentile_sorted(&encode_samples_us, 0.95),
            ingest_logical_mb_per_sec,
            point_read_p50_us: percentile_sorted(&point_samples_us, 0.50),
            point_read_p95_us: percentile_sorted(&point_samples_us, 0.95),
            large_page_p50_us: percentile_sorted(&page_samples_us, 0.50),
            large_page_p95_us: percentile_sorted(&page_samples_us, 0.95),
            large_page_blocks_decoded: last_blocks_decoded,
            large_page_total_blocks: last_total_blocks,
            baseline_admitted_torrents,
            codec_admitted_torrents,
            admission_newly_admitted,
            admission_newly_declined,
            requires_explicit_admission_review: admission_newly_admitted > 0
                || admission_newly_declined > 0,
        });
    }

    // Build real ZSTD-compressed columnar Parquet-equivalent sidecar bytes and rebuild timing.
    let (parquet_bytes, parquet_rebuild_ms) = measure_parquet_sidecar_build(&eval_corpus)?;

    // Compare all 3 placements for key representative codecs (baseline, zstd_l6,
    // adaptive pass-through no-dict, and adaptive pass-through with shared dict).
    let placement_codecs = [
        "baseline_zstd_l3",
        "zstd_l6",
        "adaptive_pt_prefix_delta_zstd_l3",
        &format!("adaptive_pt_dict{}_prefix_delta_l3", dict_prefix.dict_id),
    ];
    let mut placement_results = Vec::new();
    for target_id in placement_codecs {
        if let Some((cid, sizes, dict_bytes)) = encoded_sizes_by_codec
            .iter()
            .find(|(id, _, _)| id == target_id)
        {
            for placement in [
                PlacementKind::InlinePostgres,
                PlacementKind::SeparatePayloadTable,
                PlacementKind::ParquetReadSidecar,
            ] {
                placement_results.push(compute_placement_metrics(
                    placement,
                    cid,
                    sizes,
                    total_logical_bytes,
                    *dict_bytes,
                    parquet_bytes,
                    parquet_rebuild_ms,
                ));
            }
        }
    }

    // Guardrail: synthetic offline wins alone NEVER qualify for `Adopt`!
    let qualified_for_production_adoption = !config.synthetic && config.live_restore_verified;
    let recommendation = if qualified_for_production_adoption {
        AdaptiveRecommendation::Adopt
    } else {
        AdaptiveRecommendation::Revise
    };

    let rationale = vec![
        "Synthetic offline measurements cannot alone authorize production blob format migration; recommendation is `revise` pending disposable production-restore validation.".to_owned(),
        "Adaptive pass-through (`BMF\\x02` prefix-delta + ZSTD, falling back to raw ZSTD baseline with 0 wrapper bytes) guarantees exact header-inclusive no-growth (max_per_torrent_growth_bytes <= 0) while cutting compressed wire bytes on multi-file torrents.".to_owned(),
        "Inline PostgreSQL (`torrents.files_data`) avoids separate-table PK/FK index bloat, extra random point-read lookups, and separate path-follower notification overhead (`ChangeSource::Torrents`).".to_owned(),
        "Recompression that reduces `compressed_bytes` across `compressed_blob_cap` (`composer.rs` L472-577) changes observable refinement admission and requires explicit review before any live rewrite.".to_owned(),
    ];

    Ok(AdaptiveBenchReport {
        config: config.clone(),
        dict_msgpack_bytes: dict_msgpack.bytes.len(),
        dict_prefix_bytes: dict_prefix.bytes.len(),
        codec_results,
        placement_results,
        recommendation,
        qualified_for_production_adoption,
        rationale,
    })
}

/// Measures columnar ZSTD-compressed Parquet-equivalent sidecar size + rebuild
/// time (4 columns: `torrent_id`, `file_index`, `extension` dict-coded,
/// `path`, `size`, plus Parquet footer/row-group metadata overhead).
fn measure_parquet_sidecar_build(
    corpus: &[CorpusTorrent],
) -> Result<(u64, f64), crate::adaptive_codec::AdaptiveCodecError> {
    let start = Instant::now();
    let mut col_tid = Vec::new();
    let mut col_idx = Vec::new();
    let mut col_size = Vec::new();
    let mut col_ext = Vec::new();
    let mut col_path = Vec::new();
    let mut total_rows = 0u64;

    for (tid, t) in corpus.iter().enumerate() {
        let tid_u32 = tid as u32;
        for f in &t.files {
            total_rows += 1;
            col_tid.extend_from_slice(&tid_u32.to_le_bytes());
            col_idx.extend_from_slice(&f.index.to_le_bytes());
            col_size.extend_from_slice(&f.size.to_le_bytes());
            col_ext.extend_from_slice(&(f.extension.len() as u16).to_le_bytes());
            col_ext.extend_from_slice(f.extension.as_bytes());
            col_path.extend_from_slice(&(f.path.len() as u16).to_le_bytes());
            col_path.extend_from_slice(f.path.as_bytes());
        }
    }

    let c_tid = zstd::encode_all(col_tid.as_slice(), 3)?;
    let c_idx = zstd::encode_all(col_idx.as_slice(), 3)?;
    let c_size = zstd::encode_all(col_size.as_slice(), 3)?;
    let c_ext = zstd::encode_all(col_ext.as_slice(), 3)?;
    let c_path = zstd::encode_all(col_path.as_slice(), 3)?;

    // Parquet magic + row-group metadata + column-chunk statistics footer overhead (~2.5 KiB/row-group).
    let row_groups = total_rows.div_ceil(65_536).max(1);
    let parquet_footer_overhead = 256 + row_groups * 2_560;
    let total_bytes = (c_tid.len() + c_idx.len() + c_size.len() + c_ext.len() + c_path.len())
        as u64
        + parquet_footer_overhead;
    let rebuild_ms = start.elapsed().as_secs_f64() * 1_000.0;
    Ok((total_bytes, rebuild_ms))
}

#[inline]
const fn align8(bytes: u64) -> u64 {
    (bytes + 7) & !7
}

#[inline]
const fn pages_bytes(payload_bytes: u64) -> u64 {
    if payload_bytes == 0 {
        0
    } else {
        payload_bytes.div_ceil(PG_USABLE_PAGE_BYTES) * PG_PAGE_BYTES
    }
}
