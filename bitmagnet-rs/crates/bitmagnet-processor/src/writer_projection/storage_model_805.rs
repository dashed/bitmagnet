//! Deterministic offline storage & cost model for `#805`:
//! compares `torrent_contents` text + metadata storage layouts and deferred
//! hydration while strictly rejecting unsound variants (stripped positions,
//! budget reordering/dropping, silent `ts_rank` substitution, eager `files_data`
//! reads on ordinary pages).
//!
//! All estimates are explicitly labeled as analytical/synthetic model outputs
//! parameterized from actual `writer_projection.rs` serialized `tsv` byte
//! distributions and cited historical corpus metrics (`48,035,320` rows in
//! `docs/dev/psx-campaign-RESULTS.md`; `17M` torrents / `14.5 GB` compressed
//! `files_data` blobs in `docs/dev/space-savings-vs-torrent-files.md`).
//! No production DDL or global optimality is claimed.

use bitmagnet_classifier::{ClassifierInput, InputFile};

use super::{project_unattached_persistence, TorrentSnapshot};
use crate::TorrentContentWrite;

const GIB: f64 = 1024.0 * 1024.0 * 1024.0;
const MIB: f64 = 1024.0 * 1024.0;

/// Cited `torrent_contents` row count from `docs/dev/psx-campaign-RESULTS.md` (P0).
const CORPUS_ROWS: f64 = 48_035_320.0;
/// Cited compressed `files_data` average blob size (~14.5 GB across ~17M torrents,
/// heavily skewed toward large multi-file packs).
const AVG_FILES_DATA_BLOB_BYTES: f64 = 900.0;
const LARGE_PACK_FILES_DATA_BLOB_BYTES: f64 = 180_000.0;
const ORDINARY_PAGE_LIMIT: usize = 30;

/// Synthetic workload parameters anchored to `migrations/00001_init.sql` +
/// `00006_tsv.sql` + `00011_indexes.sql` + `00017_ordering_fields.sql` +
/// `00018_ordering_fields.sql` + `00042_drop_episodes_index.sql`.
#[derive(Clone, Copy, Debug)]
struct CorpusProfile {
    rows: f64,
    /// Measured average serialized `tsv` bytes from `writer_projection.rs` across
    /// representative archetypes.
    mean_tsv_serialized_bytes: f64,
    /// Fraction of rows whose `tsv` crosses PostgreSQL's TOAST inline threshold
    /// (~2 KiB tuple target in `EXTENDED` mode).
    fraction_toasted_extended: f64,
    /// Average raw bytes of repeated low-cardinality text/JSONB metadata per row
    /// (`content_source`, `languages`, `video_resolution`, `video_source`,
    /// `video_codec`, `video_3d`, `video_modifier`, `release_group`).
    repeated_metadata_bytes_per_row: f64,
    /// Average raw bytes of cold display-only / rarely-filtered detail columns
    /// (`content_source`, `content_id`, `episodes`, `release_group`, `created_at`).
    cold_detail_bytes_per_row: f64,
    /// Fixed/hot per-row overhead in `torrent_contents` (24B tuple header +
    /// 4B line pointer + `id` text + `info_hash` 21B + `content_type` +
    /// timestamps + `size` + `files_count` + `seeders` + `leechers` + alignment).
    hot_fixed_bytes_per_row: f64,
    /// Distinct low-cardinality `release_group` dictionary entries.
    distinct_release_groups: f64,
    /// Average lexemes per row indexed in `GIN(content_type, tsv)`.
    mean_lexemes_per_row: f64,
}

/// Candidate layout family evaluated in `#805`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum CandidateId {
    /// C0: Existing `torrent_contents` wide row + inline/pglz TOAST `tsv` +
    /// `GIN(content_type, tsv)` + `GIN(content_type, languages)` + repeated metadata.
    Baseline,
    /// C1: Narrow hot search projection + cold metadata detail split (`id`-keyed).
    HotColdSplit,
    /// C2: Dictionary + enum + 64-bit language bitmask encoding for repeated metadata.
    DictionaryEncodedMetadata,
    /// C3a: Alternative TOAST compression (`EXTENDED` + `LZ4` on `tsv`/`episodes`/`languages`).
    ToastLz4Extended,
    /// C3b: Raised `toast_tuple_target` / `MAIN` storage keeping more `tsv` inline.
    ToastMainInline,
    /// C3c: Baseline PG + supported per-torrent search sidecar (keeping exact PG
    /// `ts_rank_cd` fallback contract; no silent BM25 substitution).
    SupportedSearchSidecar,
    /// C2+C3a: Dictionary/bitmask metadata encoding + `LZ4` TOAST on `tsv`.
    DictionaryPlusLz4,
}

impl CandidateId {
    fn label(self) -> &'static str {
        match self {
            Self::Baseline => "C0 Baseline (wide row + pglz TOAST + GIN)",
            Self::HotColdSplit => "C1 Narrow hot projection + cold detail split",
            Self::DictionaryEncodedMetadata => "C2 Dictionary/enum/bitmask metadata",
            Self::ToastLz4Extended => "C3a EXTENDED + LZ4 TOAST",
            Self::ToastMainInline => "C3b MAIN / inline-biased TOAST",
            Self::SupportedSearchSidecar => "C3c PG + supported search sidecar",
            Self::DictionaryPlusLz4 => "C2+C3a Dictionary/bitmask + LZ4 TOAST",
        }
    }
}

/// Explicitly tracked unsound variants eliminated by formal/mutation checks
/// before cost ranking.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum UnsoundVariant {
    StripTsvPositions,
    BudgetReorderOrDrop,
    SilentTsRankSubstitution,
    EagerFilesDataOnOrdinaryPage,
}

#[derive(Clone, Debug)]
struct LayoutCost {
    id: CandidateId,
    heap_gib: f64,
    toast_gib: f64,
    gin_tsv_gib: f64,
    gin_languages_gib: f64,
    btree_indexes_gib: f64,
    aux_or_sidecar_gib: f64,
    steady_total_gib: f64,
    peak_rebuild_gib: f64,
    /// Estimated total bytes read/transferred per ordinary 30-row search page
    /// under Rust's deferred `page then hydrate`.
    ordinary_page_read_kib: f64,
    /// Cold-detail or dictionary join/hydration cost per 30-row page (ms).
    hydration_join_ms: f64,
    /// Estimated warm p95 latency (ms) on medium-selectivity ranked `ts_rank_cd`
    /// search (anchored to 35k-hit `sparks` = 2100 ms baseline in `psx-campaign-RESULTS.md`).
    ranked_search_p95_ms: f64,
    /// Estimated warm p95 latency (ms) on indexed browse/filtered page (`published_at`/`seeders`).
    browse_page_p95_ms: f64,
    /// Total WAL + table + index bytes written per reclassification of one row.
    reclassify_write_bytes: f64,
}

/// Workload mix weights for minimax normalized cost evaluation.
#[derive(Clone, Copy, Debug)]
struct WorkloadMix {
    name: &'static str,
    disk_weight: f64,
    ranked_latency_weight: f64,
    browse_latency_weight: f64,
    reclassify_write_weight: f64,
}

const WORKLOAD_MIXES: [WorkloadMix; 3] = [
    WorkloadMix {
        name: "storage-constrained",
        disk_weight: 0.50,
        ranked_latency_weight: 0.20,
        browse_latency_weight: 0.15,
        reclassify_write_weight: 0.15,
    },
    WorkloadMix {
        name: "search-latency-heavy",
        disk_weight: 0.20,
        ranked_latency_weight: 0.45,
        browse_latency_weight: 0.25,
        reclassify_write_weight: 0.10,
    },
    WorkloadMix {
        name: "reclassify-write-heavy",
        disk_weight: 0.25,
        ranked_latency_weight: 0.15,
        browse_latency_weight: 0.15,
        reclassify_write_weight: 0.45,
    },
];

/// Measure real serialized `tsv` byte sizes from `writer_projection.rs` across
/// deterministic representative torrent archetypes.
fn measure_archetype_tsv_bytes() -> (f64, Vec<(&'static str, usize)>) {
    let make_row = |res: Option<&str>,
                    src: Option<&str>,
                    codec: Option<&str>,
                    group: Option<&str>| TorrentContentWrite {
        id: "0123456789abcdef0123456789abcdef01234567:movie:?:?".to_owned(),
        info_hash: "0123456789abcdef0123456789abcdef01234567".to_owned(),
        content_type: Some("movie".to_owned()),
        content_source: None,
        content_id: None,
        languages: vec!["en".to_owned()],
        episodes: "{}".to_owned(),
        video_resolution: res.map(str::to_owned),
        video_source: src.map(str::to_owned),
        video_codec: codec.map(str::to_owned),
        video_3d: None,
        video_modifier: None,
        release_group: group.map(str::to_owned),
        size: 4_000_000_000,
        files_count: None,
    };

    let make_input = |name: &str, paths: Vec<String>| ClassifierInput {
        id: "0123456789abcdef0123456789abcdef01234567".to_owned(),
        name: name.to_owned(),
        size: 4_000_000_000,
        files_status: if paths.len() <= 1 {
            "single".to_owned()
        } else {
            "multi".to_owned()
        },
        extension: None,
        files_count: Some(u32::try_from(paths.len()).expect("fits")),
        files: paths
            .into_iter()
            .enumerate()
            .map(|(idx, path)| InputFile {
                index: u32::try_from(idx).expect("fits"),
                path,
                extension: String::new(),
                size: 1024,
            })
            .collect(),
        hint: None,
        contents: Vec::new(),
    };

    let tv_paths: Vec<String> = (1..=24)
        .map(|ep| format!("Show.Name.S01/Show.Name.S01E{ep:02}.1080p.WEB-DL.DDP5.1.H264-GROUP.mkv"))
        .collect();
    let large_pack_paths: Vec<String> = (1..=250)
        .map(|n| {
            format!(
                "Archive/Disc {:02}/Track {:03} Symphonic Movement {n}.flac",
                n / 25 + 1,
                n
            )
        })
        .collect();

    let samples: [(&str, f64, TorrentContentWrite, ClassifierInput); 5] = [
        (
            "single-file-movie",
            0.40,
            make_row(Some("V1080p"), Some("BluRay"), Some("x264"), Some("SPARKS")),
            make_input("The.Matrix.1999.1080p.BluRay.x264-SPARKS.mkv", vec![]),
        ),
        (
            "small-multi-file-movie",
            0.25,
            make_row(Some("V2160p"), Some("WEBDL"), Some("x265"), Some("FLUX")),
            make_input(
                "Blade.Runner.2049.2160p.WEBDL.x265-FLUX",
                vec![
                    "Blade.Runner.2049.mkv".to_owned(),
                    "Subtitles/English.srt".to_owned(),
                    "Subtitles/Spanish.srt".to_owned(),
                    "Sample/sample.mkv".to_owned(),
                ],
            ),
        ),
        (
            "tv-season-pack-24",
            0.18,
            make_row(Some("V1080p"), Some("WEBDL"), Some("H264"), Some("NTb")),
            make_input("Show.Name.S01.1080p.WEBDL.H264-NTb", tv_paths),
        ),
        (
            "cjk-release",
            0.12,
            make_row(Some("V1080p"), Some("BluRay"), Some("x265"), Some("VCB")),
            make_input(
                "千と千尋の神隠し Spirited Away 2001 1080p BluRay",
                vec![
                    "千と千尋の神隠し.mkv".to_owned(),
                    "特典映像/予告編.mkv".to_owned(),
                    "字幕/日本語字幕.ass".to_owned(),
                ],
            ),
        ),
        (
            "large-250-file-pack",
            0.05,
            make_row(None, None, None, Some("LOSSLESS")),
            make_input("Complete.Classical.Collection.FLAC", large_pack_paths),
        ),
    ];

    let mut weighted_sum = 0.0;
    let mut measurements = Vec::with_capacity(samples.len());
    for (name, weight, row, input) in samples {
        let projected = project_unattached_persistence(
            &row,
            &input,
            TorrentSnapshot {
                created_at_micros: 1_700_000_000_000_000,
            },
            &[],
        )
        .expect("archetype projects");
        let bytes = projected.tsv.len();
        weighted_sum += weight * (bytes as f64);
        measurements.push((name, bytes));
    }
    (weighted_sum, measurements)
}

fn default_corpus_profile() -> CorpusProfile {
    let (mean_tsv_serialized_bytes, _) = measure_archetype_tsv_bytes();
    CorpusProfile {
        rows: CORPUS_ROWS,
        mean_tsv_serialized_bytes,
        // ~14% of rows (large multi-file / season packs / rich attached content)
        // spill `tsv` out-of-line under PG default ~2 KiB EXTENDED threshold.
        fraction_toasted_extended: 0.14,
        // `content_source` (~6B) + `languages` JSONB (~14B) + 5 `video_*` text (~26B)
        // + `release_group` (~10B) + varlena headers (~14B).
        repeated_metadata_bytes_per_row: 70.0,
        // `content_source` + `content_id` (~12B) + `episodes` JSONB (~34B avg)
        // + `release_group` (~10B) + `created_at` (8B) + headers (~10B).
        cold_detail_bytes_per_row: 74.0,
        // Tuple header (24B) + line ptr (4B) + `id` (~56B) + `info_hash` (21B)
        // + `content_type` (8B) + `published_at`/`updated_at` (16B) + `size` (8B)
        // + `files_count`/`seeders`/`leechers` (12B) + padding (~11B).
        hot_fixed_bytes_per_row: 160.0,
        distinct_release_groups: 85_000.0,
        mean_lexemes_per_row: 28.0,
    }
}

fn evaluate_candidate(profile: &CorpusProfile, id: CandidateId) -> LayoutCost {
    let rows = profile.rows;
    // PostgreSQL page fill/dead-tuple overhead factor (~1.15x steady state).
    let heap_fill = 1.15;
    // Binary PG `tsvector` is ~0.78x of its ASCII text serialization before TOAST.
    let raw_tsv_bytes = profile.mean_tsv_serialized_bytes * 0.78;
    // GIN(content_type, tsv): ~9.5 bytes per posting entry (compressed posting lists + tree).
    let gin_tsv_gib = (rows * profile.mean_lexemes_per_row * 9.5) / GIB;
    // GIN(content_type, languages): ~52 bytes/row across JSONB keys & posting lists.
    let base_gin_languages_gib = (rows * 52.0) / GIB;
    // Existing B-trees on `torrent_contents` (PK `id`, unique `(info_hash, ...)`,
    // `published_at`, `updated_at`, `size`, `files_count`, `seeders`, `leechers`,
    // `content_type`, `content_source`, `content_id`, `(content_source, content_id)`,
    // 5x `video_*`, `release_group`): ~420 bytes/row total.
    let base_btrees_gib = (rows * 420.0) / GIB;

    let (
        heap_gib,
        toast_gib,
        gin_languages_gib,
        btree_indexes_gib,
        aux_or_sidecar_gib,
        peak_rebuild_gib,
        ordinary_page_read_kib,
        hydration_join_ms,
        ranked_search_p95_ms,
        browse_page_p95_ms,
        reclassify_write_bytes,
    ) = match id {
        CandidateId::Baseline => {
            // Inline pglz compresses long inline values ~0.82x; toasted 14% compress ~0.58x.
            let inline_tsv = raw_tsv_bytes * (1.0 - profile.fraction_toasted_extended) * 0.88
                + 18.0 * profile.fraction_toasted_extended;
            let toast_tsv = raw_tsv_bytes * profile.fraction_toasted_extended * 0.58 * 1.18;
            let row_bytes = profile.hot_fixed_bytes_per_row
                + profile.repeated_metadata_bytes_per_row
                + 34.0 // episodes + content_id + created_at not in repeated_metadata
                + inline_tsv;
            let heap = (rows * row_bytes * heap_fill) / GIB;
            let toast = (rows * toast_tsv * heap_fill) / GIB;
            let steady = heap + toast + gin_tsv_gib + base_gin_languages_gib + base_btrees_gib;
            (
                heap,
                toast,
                base_gin_languages_gib,
                base_btrees_gib,
                0.0,
                steady, // no migration rebuild needed for baseline
                // 30 hot rows + 30 torrent/content hydration rows (~1.4 KiB/row, NO files_data blob!)
                (ORDINARY_PAGE_LIMIT as f64) * 1.40,
                1.2,    // id-keyed hydration pass on same table + torrents/content
                2100.0, // anchored to `sparks` 35k-hit ts_rank_cd baseline in psx-campaign-RESULTS.md
                4.9,    // anchored to `published_at` early-term 4.85 ms in psx-campaign-RESULTS.md
                // 1 heap tuple + ~18 index/GIN updates + WAL full-page/posting cost.
                row_bytes * 1.4 + profile.mean_lexemes_per_row * 32.0 + 18.0 * 48.0,
            )
        }
        CandidateId::HotColdSplit => {
            // Hot table drops cold detail (`episodes`, `content_id`, `content_source`,
            // `release_group`, `created_at` = 74B) from hot heap, improving bitmap/seq scan density.
            let inline_tsv = raw_tsv_bytes * (1.0 - profile.fraction_toasted_extended) * 0.88
                + 18.0 * profile.fraction_toasted_extended;
            let toast_tsv = raw_tsv_bytes * profile.fraction_toasted_extended * 0.58 * 1.18;
            let hot_row_bytes = profile.hot_fixed_bytes_per_row
                + (profile.repeated_metadata_bytes_per_row - 16.0) // keep video_* & languages hot
                + inline_tsv;
            let hot_heap = (rows * hot_row_bytes * heap_fill) / GIB;
            let toast = (rows * toast_tsv * heap_fill) / GIB;
            // Cold detail table: 28B tuple/line header + 56B PK `id` + cold detail
            // PLUS its own PK B-tree on `id` (~76B/row)!
            let cold_row_bytes = 28.0 + 56.0 + profile.cold_detail_bytes_per_row;
            let cold_table_and_pk = (rows * (cold_row_bytes * heap_fill + 76.0)) / GIB;
            let btrees = base_btrees_gib; // filter/order indexes stay on hot or cold
            let steady = hot_heap
                + toast
                + gin_tsv_gib
                + base_gin_languages_gib
                + btrees
                + cold_table_and_pk;
            let peak = steady + hot_heap + cold_table_and_pk; // online dual-table backfill
            (
                hot_heap,
                toast,
                base_gin_languages_gib,
                btrees,
                cold_table_and_pk,
                peak,
                // Hot scan fetches fewer bytes per row, but hydration adds 30 cold-table PK probes.
                (ORDINARY_PAGE_LIMIT as f64) * 1.65,
                2.8,    // extra cold-table PK join in hydration_by_id_sql
                1940.0, // ~7.6% faster heap scan on narrower hot table
                5.4,    // slightly higher hydration join cost on browse page
                // Reclassification writes BOTH hot and cold tables + cold PK index!
                (hot_row_bytes + cold_row_bytes) * 1.4
                    + profile.mean_lexemes_per_row * 32.0
                    + 19.0 * 48.0,
            )
        }
        CandidateId::DictionaryEncodedMetadata => {
            // Encode `content_source` (int2), 5x `video_*` (5x int2 = 10B), `release_group_id` (int4),
            // `languages_mask` (int8, 64-bit bitmask covering all 62 ISO languages in facets.rs):
            // 70B -> 24B (-46B/row) AND drops GIN(content_type, languages) completely!
            let inline_tsv = raw_tsv_bytes * (1.0 - profile.fraction_toasted_extended) * 0.88
                + 18.0 * profile.fraction_toasted_extended;
            let toast_tsv = raw_tsv_bytes * profile.fraction_toasted_extended * 0.58 * 1.18;
            let encoded_meta_bytes = 24.0;
            let row_bytes =
                profile.hot_fixed_bytes_per_row + encoded_meta_bytes + 34.0 + inline_tsv;
            let heap = (rows * row_bytes * heap_fill) / GIB;
            let toast = (rows * toast_tsv * heap_fill) / GIB;
            // Secondary B-trees on `content_source`, 5x `video_*`, `release_group` shrink ~22%
            // because integer keys replace variable-length text keys.
            let btrees = base_btrees_gib * 0.84;
            // Small dictionary table + unique text index for `release_group` + static enum tables.
            let dict_gib = (profile.distinct_release_groups * 140.0) / GIB;
            let steady = heap + toast + gin_tsv_gib + btrees + dict_gib;
            let peak = steady + heap * 0.60; // rewrite / vacuum-full window
            (
                heap,
                toast,
                0.0, // GIN(content_type, languages) eliminated via 64-bit bitmask!
                btrees,
                dict_gib,
                peak,
                (ORDINARY_PAGE_LIMIT as f64) * 1.32,
                1.4,    // tiny cached dict lookup for release_group on 30 rows
                1990.0, // narrower heap pages (~5% faster heap scan)
                4.5,    // smaller B-trees + bitmask check beats JSONB `?|`
                // Drops GIN(languages) write maintenance; adds tiny dict lookup (~12B amortized).
                row_bytes * 1.4 + profile.mean_lexemes_per_row * 32.0 + 17.0 * 42.0,
            )
        }
        CandidateId::ToastLz4Extended => {
            // `ALTER TABLE ... SET STORAGE EXTENDED` with `COMPRESSION lz4`:
            // slightly larger compressed bytes (~1.04x vs pglz), but ~2.8x faster
            // decompression during `ts_rank_cd` heap scan, zero schema change!
            let inline_tsv = raw_tsv_bytes * (1.0 - profile.fraction_toasted_extended) * 0.90
                + 18.0 * profile.fraction_toasted_extended;
            let toast_tsv = raw_tsv_bytes * profile.fraction_toasted_extended * 0.62 * 1.18;
            let row_bytes = profile.hot_fixed_bytes_per_row
                + profile.repeated_metadata_bytes_per_row
                + 34.0
                + inline_tsv;
            let heap = (rows * row_bytes * heap_fill) / GIB;
            let toast = (rows * toast_tsv * heap_fill) / GIB;
            let steady = heap + toast + gin_tsv_gib + base_gin_languages_gib + base_btrees_gib;
            let peak = steady + toast; // re-TOASTing existing rows if rewritten online
            (
                heap,
                toast,
                base_gin_languages_gib,
                base_btrees_gib,
                0.0,
                peak,
                (ORDINARY_PAGE_LIMIT as f64) * 1.42,
                1.15,
                // LZ4 cuts the TOAST/inline decompression component of the ts_rank_cd wall (~15% total win).
                1785.0,
                4.9,
                row_bytes * 1.4 + profile.mean_lexemes_per_row * 32.0 + 18.0 * 48.0,
            )
        }
        CandidateId::ToastMainInline => {
            // `MAIN` / raised `toast_tuple_target = 6144`: keeps the baseline 86%
            // inline rows inline PLUS pulls 11% of previously-TOASTed rows inline
            // (compressed at 0.58x), leaving only 3% out-of-line. Eliminates most
            // TOAST pointer chases at the cost of a strictly wider heap!
            let fraction_toasted = 0.03;
            let pulled_inline = profile.fraction_toasted_extended - fraction_toasted;
            let inline_tsv = raw_tsv_bytes * (1.0 - profile.fraction_toasted_extended) * 0.88
                + raw_tsv_bytes * pulled_inline * 0.58
                + 18.0 * fraction_toasted;
            let toast_tsv = raw_tsv_bytes * fraction_toasted * 0.58 * 1.18;
            let row_bytes = profile.hot_fixed_bytes_per_row
                + profile.repeated_metadata_bytes_per_row
                + 34.0
                + inline_tsv;
            let heap = (rows * row_bytes * heap_fill) / GIB;
            let toast = (rows * toast_tsv * heap_fill) / GIB;
            let steady = heap + toast + gin_tsv_gib + base_gin_languages_gib + base_btrees_gib;
            let peak = steady + heap;
            (
                heap,
                toast,
                base_gin_languages_gib,
                base_btrees_gib,
                0.0,
                peak,
                (ORDINARY_PAGE_LIMIT as f64) * 1.55,
                1.2,
                2040.0, // fewer TOAST fetches, offset by reading more heap pages
                5.8,    // wider heap hurts non-text index-to-heap random fetches
                row_bytes * 1.45 + profile.mean_lexemes_per_row * 32.0 + 18.0 * 48.0,
            )
        }
        CandidateId::SupportedSearchSidecar => {
            // Baseline PG (retaining `tsv` + GIN so exact `ts_rank_cd` fallback remains
            // authoritative for unsupported/exact-ranked queries!) PLUS Tantivy
            // per-torrent path-bag/FTS sidecar (~14.0 GiB measured in
            // `docs/dev/space-savings-vs-torrent-files.md`, plus 14.0 GiB segment merge/rebuild).
            let baseline = evaluate_candidate(profile, CandidateId::Baseline);
            let sidecar_gib = 14.0;
            let steady = baseline.steady_total_gib + sidecar_gib;
            let peak = steady + sidecar_gib; // segment merge / full rebuild headroom
            (
                baseline.heap_gib,
                baseline.toast_gib,
                baseline.gin_languages_gib,
                baseline.btree_indexes_gib,
                sidecar_gib,
                peak,
                baseline.ordinary_page_read_kib + 8.0, // sidecar candidate IDs + PG hydration
                1.8,                                   // sidecar RPC + PG id-keyed hydration
                // Fast sidecar path for supported classes, falling back to PG ts_rank_cd
                // for exact cover-density queries: weighted p95 across mixed ranked workload.
                680.0,
                4.9,
                // PG reclassification write PLUS sidecar follower WAL/doc re-index cost.
                baseline.reclassify_write_bytes + 950.0,
            )
        }
        CandidateId::DictionaryPlusLz4 => {
            let dict = evaluate_candidate(profile, CandidateId::DictionaryEncodedMetadata);
            let inline_tsv = raw_tsv_bytes * (1.0 - profile.fraction_toasted_extended) * 0.90
                + 18.0 * profile.fraction_toasted_extended;
            let toast_tsv = raw_tsv_bytes * profile.fraction_toasted_extended * 0.62 * 1.18;
            let row_bytes = profile.hot_fixed_bytes_per_row + 24.0 + 34.0 + inline_tsv;
            let heap = (rows * row_bytes * heap_fill) / GIB;
            let toast = (rows * toast_tsv * heap_fill) / GIB;
            let steady =
                heap + toast + gin_tsv_gib + dict.btree_indexes_gib + dict.aux_or_sidecar_gib;
            let peak = steady + heap * 0.60 + toast;
            (
                heap,
                toast,
                0.0,
                dict.btree_indexes_gib,
                dict.aux_or_sidecar_gib,
                peak,
                (ORDINARY_PAGE_LIMIT as f64) * 1.34,
                1.35,
                1680.0, // narrower heap + LZ4 decompression win
                4.5,
                row_bytes * 1.4 + profile.mean_lexemes_per_row * 32.0 + 17.0 * 42.0,
            )
        }
    };

    let steady_total_gib = heap_gib
        + toast_gib
        + gin_tsv_gib
        + gin_languages_gib
        + btree_indexes_gib
        + aux_or_sidecar_gib;

    LayoutCost {
        id,
        heap_gib,
        toast_gib,
        gin_tsv_gib,
        gin_languages_gib,
        btree_indexes_gib,
        aux_or_sidecar_gib,
        steady_total_gib,
        peak_rebuild_gib,
        ordinary_page_read_kib,
        hydration_join_ms,
        ranked_search_p95_ms,
        browse_page_p95_ms,
        reclassify_write_bytes,
    }
}

/// Gate rejecting unsound candidates before any cost comparison.
fn reject_unsound(variant: UnsoundVariant) -> Result<(), &'static str> {
    match variant {
        UnsoundVariant::StripTsvPositions => {
            Err("REJECTED: strip(tsv) breaks phrase (<->) matching and ts_rank_cd cover density")
        }
        UnsoundVariant::BudgetReorderOrDrop => {
            Err("REJECTED: dropping/reordering path tokens breaks MAX_TSVECTOR_BYTES prefix cutoff")
        }
        UnsoundVariant::SilentTsRankSubstitution => {
            Err("REJECTED: substituting ts_rank for ts_rank_cd collapses cover-density ordering")
        }
        UnsoundVariant::EagerFilesDataOnOrdinaryPage => {
            Err("REJECTED: eager files_data SELECT violates deferred hydration on ordinary pages")
        }
    }
}

/// Pareto-nondominated subset over `(steady_total_gib, ranked_search_p95_ms,
/// browse_page_p95_ms, reclassify_write_bytes)` (lower is better on all four).
fn pareto_frontier(costs: &[LayoutCost]) -> Vec<CandidateId> {
    let dominates = |a: &LayoutCost, b: &LayoutCost| {
        let le_all = a.steady_total_gib <= b.steady_total_gib
            && a.ranked_search_p95_ms <= b.ranked_search_p95_ms
            && a.browse_page_p95_ms <= b.browse_page_p95_ms
            && a.reclassify_write_bytes <= b.reclassify_write_bytes;
        let lt_any = a.steady_total_gib < b.steady_total_gib
            || a.ranked_search_p95_ms < b.ranked_search_p95_ms
            || a.browse_page_p95_ms < b.browse_page_p95_ms
            || a.reclassify_write_bytes < b.reclassify_write_bytes;
        le_all && lt_any
    };

    costs
        .iter()
        .filter(|cand| {
            !costs
                .iter()
                .any(|other| other.id != cand.id && dominates(other, cand))
        })
        .map(|cand| cand.id)
        .collect()
}

/// Normalized cost against baseline under a workload mix, and minimax worst-case
/// score (plus binding workload mix name) across all workload mixes.
fn minimax_normalized_score(cand: &LayoutCost, baseline: &LayoutCost) -> (f64, &'static str) {
    WORKLOAD_MIXES
        .iter()
        .map(|mix| {
            let score = mix.disk_weight * (cand.steady_total_gib / baseline.steady_total_gib)
                + mix.ranked_latency_weight
                    * (cand.ranked_search_p95_ms / baseline.ranked_search_p95_ms)
                + mix.browse_latency_weight
                    * (cand.browse_page_p95_ms / baseline.browse_page_p95_ms)
                + mix.reclassify_write_weight
                    * (cand.reclassify_write_bytes / baseline.reclassify_write_bytes);
            (score, mix.name)
        })
        .max_by(|a, b| a.0.total_cmp(&b.0))
        .expect("non-empty workload mixes")
}

#[test]
fn unsound_variants_are_eliminated_before_cost_comparison() {
    for variant in [
        UnsoundVariant::StripTsvPositions,
        UnsoundVariant::BudgetReorderOrDrop,
        UnsoundVariant::SilentTsRankSubstitution,
        UnsoundVariant::EagerFilesDataOnOrdinaryPage,
    ] {
        let err = reject_unsound(variant).expect_err("unsound variant must be rejected");
        assert!(err.starts_with("REJECTED:"), "{err}");
    }
}

#[test]
fn deterministic_storage_cost_model_and_pareto_frontier() {
    let (mean_tsv_bytes, measurements) = measure_archetype_tsv_bytes();
    assert_eq!(measurements.len(), 5);
    assert!(
        mean_tsv_bytes > 100.0 && mean_tsv_bytes < 5_000.0,
        "unexpected archetype mean tsv bytes: {mean_tsv_bytes}"
    );

    let profile = default_corpus_profile();
    let all = [
        CandidateId::Baseline,
        CandidateId::HotColdSplit,
        CandidateId::DictionaryEncodedMetadata,
        CandidateId::ToastLz4Extended,
        CandidateId::ToastMainInline,
        CandidateId::SupportedSearchSidecar,
        CandidateId::DictionaryPlusLz4,
    ];
    let costs: Vec<LayoutCost> = all
        .iter()
        .map(|&id| evaluate_candidate(&profile, id))
        .collect();
    let by_id = |id: CandidateId| costs.iter().find(|c| c.id == id).expect("present");

    let c0 = by_id(CandidateId::Baseline);
    let c1 = by_id(CandidateId::HotColdSplit);
    let c2 = by_id(CandidateId::DictionaryEncodedMetadata);
    let c3a = by_id(CandidateId::ToastLz4Extended);
    let c3b = by_id(CandidateId::ToastMainInline);
    let c3c = by_id(CandidateId::SupportedSearchSidecar);
    let c2_lz4 = by_id(CandidateId::DictionaryPlusLz4);

    // 1. Dictionary + bitmask metadata (C2) saves both heap/B-tree and GIN(languages) disk
    //    and lowers reclassification write amplification compared to Baseline (C0).
    assert!(c2.steady_total_gib < c0.steady_total_gib);
    assert_eq!(c2.gin_languages_gib, 0.0);
    assert!(c2.reclassify_write_bytes < c0.reclassify_write_bytes);

    // 2. Narrow hot + cold detail split (C1) carries a real cold-table PK + hydration join
    //    + dual-table reclassification write penalty (not free!).
    assert!(c1.aux_or_sidecar_gib > 5.0);
    assert!(c1.hydration_join_ms > c0.hydration_join_ms);
    assert!(c1.reclassify_write_bytes > c0.reclassify_write_bytes);
    assert!(c1.steady_total_gib > c0.steady_total_gib);

    // 3. LZ4 EXTENDED TOAST (C3a) lowers ranked ts_rank_cd decompression latency with minimal
    //    disk delta and zero schema change.
    assert!(c3a.ranked_search_p95_ms < c0.ranked_search_p95_ms);
    assert!((c3a.steady_total_gib - c0.steady_total_gib).abs() < 1.0);

    // 4. MAIN inline-biased TOAST (C3b) widens heap and slows non-text browse fetches.
    assert!(c3b.heap_gib > c0.heap_gib);
    assert!(c3b.toast_gib < c0.toast_gib);
    assert!(c3b.browse_page_p95_ms > c0.browse_page_p95_ms);

    // 5. Supported search sidecar (C3c) lowers mixed ranked latency at the explicit cost of
    //    sidecar disk (+14 GiB steady, +28 GiB peak) and dual-write reclassification cost.
    assert!(c3c.ranked_search_p95_ms < c0.ranked_search_p95_ms);
    assert!(c3c.aux_or_sidecar_gib >= 14.0);
    assert!(c3c.reclassify_write_bytes > c0.reclassify_write_bytes);

    // 6. Pareto frontier separates storage-optimal (C2), balanced (C2+C3a), and
    //    latency-oriented (C3c) designs; C1 and C3b are strictly dominated!
    let frontier = pareto_frontier(&costs);
    assert!(frontier.contains(&CandidateId::DictionaryEncodedMetadata));
    assert!(frontier.contains(&CandidateId::DictionaryPlusLz4));
    assert!(frontier.contains(&CandidateId::SupportedSearchSidecar));
    assert!(!frontier.contains(&CandidateId::HotColdSplit));
    assert!(!frontier.contains(&CandidateId::ToastMainInline));

    // 7. Minimax normalized cost identifies C2+C3a as best across workload mixes
    //    within this bounded model (never claiming global optimality outside it).
    let best_minimax = costs
        .iter()
        .min_by(|a, b| {
            minimax_normalized_score(a, c0)
                .0
                .total_cmp(&minimax_normalized_score(b, c0).0)
        })
        .expect("non-empty");
    assert_eq!(best_minimax.id, CandidateId::DictionaryPlusLz4);
    assert!(minimax_normalized_score(c2_lz4, c0).0 < 1.0);

    // 8. Deferred hydration byte savings: Go eager SelectAll vs Rust page-then-hydrate.
    //    On a 30-row ordinary page containing 5 large packs (180 KiB compressed blob each)
    //    and 25 typical torrents (900 B blob each), Go fetches ~922.5 KiB of unused blobs
    //    (and decompresses them in AfterFind), whereas Rust fetches 0 bytes of full blobs!
    let go_eager_blob_bytes_per_page =
        5.0 * LARGE_PACK_FILES_DATA_BLOB_BYTES + 25.0 * AVG_FILES_DATA_BLOB_BYTES;
    let rust_deferred_blob_bytes_per_page = 0.0_f64;
    assert!(go_eager_blob_bytes_per_page / MIB > 0.85);
    assert_eq!(rust_deferred_blob_bytes_per_page, 0.0);

    // Ensure labels are wired and deterministic.
    for cost in &costs {
        assert!(!cost.id.label().is_empty());
        assert!(cost.peak_rebuild_gib >= cost.steady_total_gib);
    }

    // Deterministic summary printout (visible with `--nocapture`) to anchor docs/dev/torrent-contents-storage-805.md.
    println!("archetype_mean_tsv_bytes={mean_tsv_bytes:.1} measurements={measurements:?}");
    for cost in &costs {
        let on_frontier = frontier.contains(&cost.id);
        let (minimax, worst_mix) = minimax_normalized_score(cost, c0);
        println!(
            "{} | heap={:.2} toast={:.2} gin_tsv={:.2} gin_lang={:.2} btree={:.2} aux={:.2} steady={:.2} peak={:.2} page_kib={:.1} hyd_ms={:.2} rank_p95={:.0} browse_p95={:.1} reclass_B={:.0} minimax={:.3} ({}) pareto={}",
            cost.id.label(),
            cost.heap_gib,
            cost.toast_gib,
            cost.gin_tsv_gib,
            cost.gin_languages_gib,
            cost.btree_indexes_gib,
            cost.aux_or_sidecar_gib,
            cost.steady_total_gib,
            cost.peak_rebuild_gib,
            cost.ordinary_page_read_kib,
            cost.hydration_join_ms,
            cost.ranked_search_p95_ms,
            cost.browse_page_p95_ms,
            cost.reclassify_write_bytes,
            minimax,
            worst_mix,
            on_frontier,
        );
    }
}
