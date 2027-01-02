//! Deterministic synthetic smoke corpus generator (`synthetic: true`) and
//! workload definitions covering all 12 required query classes from `#795`.

use std::collections::BTreeSet;

use bitmagnet_model::{file_extension_from_path, serialize_files, BlobFile, FilesStatus};
use chrono::{DateTime, Duration, TimeZone, Utc};
use serde::{Deserialize, Serialize};

#[cfg(test)]
use crate::schema::QueryClass;

/// Fixed epoch base used by the deterministic synthetic corpus generator so
/// repeated runs with identical seeds emit byte-identical timestamps.
const SYNTHETIC_EPOCH_SECS: i64 = 1_767_225_600; // 2026-01-01T00:00:00Z

/// Unique rare token seeded on exactly one synthetic torrent.
pub(crate) const RARE_TERM_TOKEN: &str = "zephyrus9941";

/// Broad high-frequency token seeded across ~60% of synthetic torrents.
pub(crate) const BROAD_TERM_TOKEN: &str = "1080p";

/// CJK search term seeded across synthetic CJK releases and file paths.
pub(crate) const CJK_TERM_TOKEN: &str = "東京物語";

/// Category guaranteed to have zero matches when combined with [`BROAD_TERM_TOKEN`].
pub(crate) const ZERO_MATCH_CATEGORY: &str = "audiobook";

/// Path substring used for `path_refinement` and `fallback_query`.
pub(crate) const PATH_REFINEMENT_SUBSTRING: &str = "extras/commentary";

/// One deterministic synthetic torrent row + associated content/source/summary/files.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct SyntheticTorrent {
    pub(crate) info_hash: Vec<u8>,
    pub(crate) info_hash_v1: Option<Vec<u8>>,
    pub(crate) info_hash_v2: Option<Vec<u8>>,
    pub(crate) meta_version: i16,
    pub(crate) name: String,
    pub(crate) size: i64,
    pub(crate) files_status: FilesStatus,
    pub(crate) files_count: Option<i32>,
    pub(crate) files: Vec<BlobFile>,
    pub(crate) files_data: Option<Vec<u8>>,
    pub(crate) file_extensions: Vec<String>,
    pub(crate) content_type: Option<String>,
    pub(crate) seeders: i32,
    pub(crate) leechers: i32,
    pub(crate) published_at: DateTime<Utc>,
    pub(crate) tsv_source_text: String,
}

/// Parameters extracted from the corpus to drive all 12 query classes deterministically.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct WorkloadTargets {
    pub(crate) exact_pk_hex: String,
    pub(crate) exact_v1_alias_hex: String,
    pub(crate) exact_v2_hex: String,
    pub(crate) broad_term: String,
    pub(crate) rare_term: String,
    pub(crate) cjk_term: String,
    pub(crate) common_extension: String,
    pub(crate) rare_extension: String,
    pub(crate) same_file_ext: String,
    pub(crate) same_file_min_bytes: u64,
    pub(crate) same_file_max_bytes: u64,
    pub(crate) path_substring: String,
    pub(crate) path_extension: String,
    pub(crate) zero_passing_category: String,
    pub(crate) deep_ties_offset: i64,
    pub(crate) deep_ties_limit: i64,
    pub(crate) torznab_ranked_window: i64,
}

/// Complete deterministic synthetic smoke dataset.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct SyntheticCorpus {
    pub(crate) synthetic: bool,
    pub(crate) seed: u64,
    pub(crate) torrents: Vec<SyntheticTorrent>,
    pub(crate) targets: WorkloadTargets,
}

impl SyntheticCorpus {
    /// Generates a deterministic synthetic corpus of `count` torrents (clamped to `>= 24`
    /// so every edge case across all 12 query classes is guaranteed to be populated).
    pub(crate) fn generate(seed: u64, requested_count: usize) -> Self {
        let count = requested_count.max(24);
        let mut rng = fastrand::Rng::with_seed(seed);
        let mut torrents = Vec::with_capacity(count);
        let base_time = Utc
            .timestamp_opt(SYNTHETIC_EPOCH_SECS, 0)
            .single()
            .expect("valid synthetic epoch");
        let tied_time = base_time + Duration::seconds(3600);

        let mut exact_pk_hex = String::new();
        let mut exact_v1_alias_hex = String::new();
        let mut exact_v2_hex = String::new();

        for idx in 0..count {
            let (info_hash, info_hash_v1, info_hash_v2, meta_version) = match idx % 10 {
                // Pure v2 torrent (BEP-52: 20-byte PK is truncated SHA-256, no v1 hash)
                0 => {
                    let v2 = make_hash(&mut rng, 32, idx as u32, 0x22);
                    let pk = v2[..20].to_vec();
                    (pk, None, Some(v2), 2_i16)
                }
                // Alias v1 (BEP-52 hybrid discovered under truncated v2 PK, distinct v1 hash)
                1 => {
                    let v2 = make_hash(&mut rng, 32, idx as u32, 0x23);
                    let pk = v2[..20].to_vec();
                    let v1 = make_hash(&mut rng, 20, idx as u32, 0x11);
                    (pk, Some(v1), Some(v2), 2_i16)
                }
                // Hybrid under v1 PK (`v1 == pk` + full 32-byte `v2`)
                2 => {
                    let pk = make_hash(&mut rng, 20, idx as u32, 0x01);
                    let v2 = make_hash(&mut rng, 32, idx as u32, 0x24);
                    (pk.clone(), Some(pk), Some(v2), 2_i16)
                }
                // Standard v1-only (`v1 == pk`)
                _ => {
                    let pk = make_hash(&mut rng, 20, idx as u32, 0x01);
                    (pk.clone(), Some(pk), None, 1_i16)
                }
            };

            if idx == 3 {
                exact_pk_hex = hex::encode(&info_hash);
            }
            if idx == 1 {
                exact_v1_alias_hex = hex::encode(info_hash_v1.as_ref().expect("alias v1 present"));
                exact_v2_hex = hex::encode(info_hash_v2.as_ref().expect("v2 present"));
            }

            // Guarantee deterministic coverage of all files_status states + edge cases:
            // - idx == 4: deliberate false-positive trap for `same_file_size_range`
            //   (has `.mkv` of 50 MB AND `.bin` of 2 GB — must be REJECTED for mkv in [1GB, 4GB]!)
            // - idx == 5: true positive for `same_file_size_range`
            //   (has `.mkv` of 1.5 GB — must MATCH mkv in [1GB, 4GB]!)
            // - idx == 6: rare term (`zephyrus9941`) + path refinement (`extras/commentary/clip.mkv`)
            // - idx == 7, 8: CJK titles and CJK file paths
            // - idx == 9: rare `.vob` extension
            // - idx in 10..22: tied `published_at` timestamp for `deep_ties` pagination
            // - idx == 22: `over_threshold` status (files_count > 10000, no blob)
            // - idx == 23: `no_info` status (no blob)
            let (files_status, files, files_count, name, content_type, tsv_extra) = match idx {
                4 => {
                    let f = vec![
                        blob_file(0, "trap_release/sample.mkv", 50 * 1024 * 1024),
                        blob_file(1, "trap_release/payload.bin", 2_100_000_000),
                    ];
                    (
                        FilesStatus::Multi,
                        f,
                        Some(2),
                        format!("Synthetic Trap Release {BROAD_TERM_TOKEN} x264 #{idx}"),
                        Some("movie".to_owned()),
                        format!("trap release {BROAD_TERM_TOKEN} x264"),
                    )
                }
                5 => {
                    let f = vec![
                        blob_file(0, "exact_match/feature.mkv", 1_600_000_000),
                        blob_file(1, "exact_match/extras/commentary/notes.srt", 45_000),
                    ];
                    (
                        FilesStatus::Multi,
                        f,
                        Some(2),
                        format!("Synthetic Match Feature {BROAD_TERM_TOKEN} x264 #{idx}"),
                        Some("movie".to_owned()),
                        format!("exact match feature {BROAD_TERM_TOKEN} x264"),
                    )
                }
                6 => {
                    let f = vec![
                        blob_file(
                            0,
                            "rare_pack/extras/commentary/director_cut.mkv",
                            1_800_000_000,
                        ),
                        blob_file(1, "rare_pack/readme.txt", 4_096),
                    ];
                    (
                        FilesStatus::Multi,
                        f,
                        Some(2),
                        format!("Archive {RARE_TERM_TOKEN} Collector Edition #{idx}"),
                        Some("movie".to_owned()),
                        format!("archive {RARE_TERM_TOKEN} collector edition"),
                    )
                }
                7 | 8 => {
                    let f = vec![
                        blob_file(0, "東京物語/disc1/本編.mkv", 1_450_000_000),
                        blob_file(1, "東京物語/disc1/字幕.ass", 120_000),
                    ];
                    (
                        FilesStatus::Multi,
                        f,
                        Some(2),
                        format!("{CJK_TERM_TOKEN} Remastered #{idx}"),
                        Some("movie".to_owned()),
                        format!("{CJK_TERM_TOKEN} remastered tokyo story"),
                    )
                }
                9 => {
                    let f = vec![
                        blob_file(0, "dvd_rip/VIDEO_TS/VTS_01_1.vob", 1_073_741_824),
                        blob_file(1, "dvd_rip/VIDEO_TS/VIDEO_TS.ifo", 32_768),
                    ];
                    (
                        FilesStatus::Multi,
                        f,
                        Some(2),
                        format!("Classic DVD Archive #{idx}"),
                        Some("movie".to_owned()),
                        "classic dvd archive vob".to_owned(),
                    )
                }
                22 => (
                    FilesStatus::OverThreshold,
                    Vec::new(),
                    Some(12_500),
                    format!("Huge Pack Over Threshold #{idx}"),
                    Some("software".to_owned()),
                    "huge pack over threshold".to_owned(),
                ),
                23 => (
                    FilesStatus::NoInfo,
                    Vec::new(),
                    None,
                    format!("No File Info Torrent #{idx}"),
                    Some("music".to_owned()),
                    "no file info torrent".to_owned(),
                ),
                _ => {
                    let is_single = idx % 4 == 0;
                    let include_broad = idx % 5 != 0; // ~80% have broad term, NEVER on audiobook
                    let cat = if include_broad {
                        if idx % 2 == 0 {
                            "movie"
                        } else {
                            "tv_show"
                        }
                    } else {
                        ZERO_MATCH_CATEGORY
                    };
                    let broad_piece = if include_broad {
                        format!(" {BROAD_TERM_TOKEN} x264")
                    } else {
                        " narrated flac".to_owned()
                    };
                    if is_single {
                        let ext = if include_broad { "mkv" } else { "mp3" };
                        let name = format!("Synthetic Single {idx}{broad_piece}.{ext}");
                        (
                            FilesStatus::Single,
                            Vec::new(),
                            Some(1),
                            name.clone(),
                            Some(cat.to_owned()),
                            name.to_lowercase(),
                        )
                    } else {
                        let file_count = 2 + (rng.usize(0..4));
                        let mut f = Vec::with_capacity(file_count);
                        for fi in 0..file_count {
                            let ext = if include_broad {
                                match fi % 3 {
                                    0 => "mkv",
                                    1 => "srt",
                                    _ => "nfo",
                                }
                            } else {
                                "flac"
                            };
                            let sub = if idx % 11 == 0 && fi == 0 {
                                format!("pack_{idx}/{PATH_REFINEMENT_SUBSTRING}/track_{fi}.{ext}")
                            } else {
                                format!("pack_{idx}/disc1/file_{fi}.{ext}")
                            };
                            let sz = if ext == "mkv" {
                                400_000_000 + rng.u64(0..2_500_000_000)
                            } else {
                                10_000 + rng.u64(0..50_000_000)
                            };
                            f.push(blob_file(fi as u32, &sub, sz));
                        }
                        let name = format!("Synthetic Multi {idx}{broad_piece}");
                        (
                            FilesStatus::Multi,
                            f,
                            Some(file_count as i32),
                            name.clone(),
                            Some(cat.to_owned()),
                            name.to_lowercase(),
                        )
                    }
                }
            };

            let (files_data, file_extensions, size) = if files_status == FilesStatus::Multi {
                let blob = serialize_files(&files).expect("serialize synthetic blob");
                let exts: BTreeSet<String> = files
                    .iter()
                    .filter_map(|f| file_extension_from_path(&f.path))
                    .collect();
                let total_sz: i64 = files
                    .iter()
                    .map(|f| i64::try_from(f.size).unwrap_or(i64::MAX))
                    .fold(0_i64, i64::saturating_add);
                (Some(blob), exts.into_iter().collect(), total_sz.max(1))
            } else {
                let sz = 100_000_000 + rng.i64(0..900_000_000);
                (None, Vec::new(), sz)
            };

            let published_at = if (10..22).contains(&idx) {
                tied_time
            } else {
                base_time + Duration::seconds((idx as i64) * 60)
            };

            let seeders = if (10..22).contains(&idx) {
                50
            } else {
                rng.i32(1..500)
            };
            let leechers = rng.i32(0..200);

            torrents.push(SyntheticTorrent {
                info_hash,
                info_hash_v1,
                info_hash_v2,
                meta_version,
                name,
                size,
                files_status,
                files_count,
                files,
                files_data,
                file_extensions,
                content_type,
                seeders,
                leechers,
                published_at,
                tsv_source_text: tsv_extra,
            });
        }

        let targets = WorkloadTargets {
            exact_pk_hex,
            exact_v1_alias_hex,
            exact_v2_hex,
            broad_term: BROAD_TERM_TOKEN.to_owned(),
            rare_term: RARE_TERM_TOKEN.to_owned(),
            cjk_term: CJK_TERM_TOKEN.to_owned(),
            common_extension: "mkv".to_owned(),
            rare_extension: "vob".to_owned(),
            same_file_ext: "mkv".to_owned(),
            same_file_min_bytes: 1_000_000_000,
            same_file_max_bytes: 4_000_000_000,
            path_substring: PATH_REFINEMENT_SUBSTRING.to_owned(),
            path_extension: "mkv".to_owned(),
            zero_passing_category: ZERO_MATCH_CATEGORY.to_owned(),
            deep_ties_offset: 5,
            deep_ties_limit: 5,
            torznab_ranked_window: 50,
        };

        Self {
            synthetic: true,
            seed,
            torrents,
            targets,
        }
    }

    /// Evaluates the same-file extension + inclusive size range predicate directly
    /// over decoded [`BlobFile`] rows (authoritative oracle for fallback verification).
    pub(crate) fn matches_same_file_size_range(
        files: &[BlobFile],
        ext: &str,
        min_bytes: u64,
        max_bytes: u64,
    ) -> bool {
        let target_ext = ext.to_ascii_lowercase();
        files.iter().any(|f| {
            file_extension_from_path(&f.path).as_deref() == Some(target_ext.as_str())
                && f.size >= min_bytes
                && f.size <= max_bytes
        })
    }

    /// Evaluates path substring + extension refinement over decoded [`BlobFile`] rows.
    pub(crate) fn matches_path_refinement(files: &[BlobFile], substring: &str, ext: &str) -> bool {
        let needle = substring.to_ascii_lowercase();
        let target_ext = ext.to_ascii_lowercase();
        files.iter().any(|f| {
            f.path.to_ascii_lowercase().contains(&needle)
                && file_extension_from_path(&f.path).as_deref() == Some(target_ext.as_str())
        })
    }
}

/// Human-readable description for each of the 12 required query classes.
#[cfg(test)]
pub(crate) fn query_class_count() -> usize {
    QueryClass::ALL.len()
}

fn blob_file(index: u32, path: &str, size: u64) -> BlobFile {
    let ext = file_extension_from_path(path).unwrap_or_default();
    BlobFile {
        index,
        path: path.to_owned(),
        extension: ext,
        size,
    }
}

fn make_hash(rng: &mut fastrand::Rng, len: usize, idx: u32, salt: u8) -> Vec<u8> {
    let mut out = vec![0_u8; len];
    // Prefix with deterministic index bytes so hashes are collision-free across `idx`.
    let idx_bytes = idx.to_be_bytes();
    out[0] = salt;
    out[1..5].copy_from_slice(&idx_bytes);
    for byte in &mut out[5..] {
        *byte = rng.u8(..);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn identical_seeds_produce_byte_identical_json() {
        let a = SyntheticCorpus::generate(795, 48);
        let b = SyntheticCorpus::generate(795, 48);
        assert!(a.synthetic);
        assert_eq!(a, b);
        let json_a = serde_json::to_string(&a).expect("serialize a");
        let json_b = serde_json::to_string(&b).expect("serialize b");
        assert_eq!(json_a, json_b);
        assert_eq!(query_class_count(), 12);
    }

    #[test]
    fn same_file_size_range_rejects_cross_file_false_positive() {
        let corpus = SyntheticCorpus::generate(795, 48);
        let trap = &corpus.torrents[4];
        let matched = &corpus.torrents[5];
        assert!(
            !SyntheticCorpus::matches_same_file_size_range(
                &trap.files,
                "mkv",
                1_000_000_000,
                4_000_000_000
            ),
            "trap torrent has small .mkv + large .bin and MUST NOT match same-file mkv in [1GB, 4GB]"
        );
        assert!(
            SyntheticCorpus::matches_same_file_size_range(
                &matched.files,
                "mkv",
                1_000_000_000,
                4_000_000_000
            ),
            "matched torrent has 1.6GB .mkv and MUST match"
        );
    }

    #[test]
    fn synthetic_corpus_covers_all_statuses_and_identity_variants() {
        let corpus = SyntheticCorpus::generate(795, 48);
        assert!(corpus
            .torrents
            .iter()
            .any(|t| t.files_status == FilesStatus::NoInfo));
        assert!(corpus
            .torrents
            .iter()
            .any(|t| t.files_status == FilesStatus::Single));
        assert!(corpus
            .torrents
            .iter()
            .any(|t| t.files_status == FilesStatus::Multi));
        assert!(corpus
            .torrents
            .iter()
            .any(|t| t.files_status == FilesStatus::OverThreshold));
        assert!(corpus
            .torrents
            .iter()
            .any(|t| t.info_hash_v1.is_none() && t.info_hash_v2.is_some()));
        assert!(corpus
            .torrents
            .iter()
            .any(|t| t.info_hash_v1.as_ref().is_some_and(|v1| v1 != &t.info_hash)));
    }
}
