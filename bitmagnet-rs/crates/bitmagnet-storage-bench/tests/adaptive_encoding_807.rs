//! Ephyra (`bitmagnet-campaign`) differential verification, cap `±1` boundary
//! probes, real Go/Rust fixture decoding, fail-closed corruption handling, and
//! planted negative-control mutations for `dashed/bitmagnet#807`.

use std::ops::ControlFlow;

use bitmagnet_campaign::prelude::{gens, Config, Gen, GenExt, Source};
use bitmagnet_campaign::{assert_seen, reason_of, Refusal, Seen};
use bitmagnet_model::{deserialize_files, serialize_files, BlobFile};
use bitmagnet_storage_bench::adaptive_bench::{
    compute_placement_metrics, generate_corpus, run_adaptive_benchmark, AdaptiveBenchConfig,
    AdaptiveRecommendation, PlacementKind,
};
use bitmagnet_storage_bench::adaptive_codec::{
    bounded_count_prefix, build_training_sample, decode_files_bounded, decode_page_bounded,
    encode_files, encode_files_with_fault, evaluate_refinement_admission, logical_list_bytes,
    train_dictionary, AdaptiveCodecError, CodecFault, CodecKind, ConversionMode, DecodeCaps,
    DictionaryCatalog, RefinementAdmissionCaps, RefinementAdmissionDecision, ADAPTIVE_HEADER_BYTES,
    ADAPTIVE_MAGIC, DEFAULT_DICT_ID, ZSTD_MAGIC,
};

const GO_BASIC_BLOB: &[u8] = include_bytes!("../../bitmagnet-model/tests/fixtures/basic.blob");
const GO_EDGE_BLOB: &[u8] = include_bytes!("../../bitmagnet-model/tests/fixtures/edge.blob");
const GO_SINGLE_BLOB: &[u8] = include_bytes!("../../bitmagnet-model/tests/fixtures/single.blob");
const GO_EMPTY_BLOB: &[u8] = include_bytes!("../../bitmagnet-model/tests/fixtures/empty.blob");

fn build_test_dictionaries() -> DictionaryCatalog {
    let corpus = generate_corpus(80701, 48);
    let msgpack_samples: Vec<Vec<u8>> = corpus
        .iter()
        .map(|t| build_training_sample(&t.files, false).expect("msgpack sample"))
        .collect();
    let prefix_samples: Vec<Vec<u8>> = corpus
        .iter()
        .map(|t| build_training_sample(&t.files, true).expect("prefix sample"))
        .collect();
    let d1 = train_dictionary(DEFAULT_DICT_ID, &msgpack_samples, 16 * 1024).expect("train d1");
    let d2 = train_dictionary(DEFAULT_DICT_ID + 1, &prefix_samples, 16 * 1024).expect("train d2");
    let mut catalog = DictionaryCatalog::new();
    catalog.register(&d1);
    catalog.register(&d2);
    catalog
}

fn gen_file_list(src: &mut Source) -> Vec<BlobFile> {
    let mode = gens::int(0..10usize).generate(src);
    if mode == 0 {
        return Vec::new();
    }
    let count = match mode {
        1 => 1,
        2 => gens::int(2..=5usize).generate(src),
        3 => gens::int(6..=30usize).generate(src),
        _ => gens::int(1..=18usize).generate(src),
    };
    let dirs = [
        "Season 01",
        "Season 01/Subs",
        "音楽/アルバム",
        "日本語/字幕/UTF8",
        "linux/drivers/net",
        "",
    ];
    let exts = ["mkv", "srt", "flac", "mp4", "", "txt", "bin"];
    let mut files: Vec<BlobFile> = Vec::with_capacity(count);
    for i in 0..count {
        // Deliberately inject duplicate entries, out-of-order indices, huge sizes,
        // CJK/Unicode paths, and occasional stale declared extensions!
        if i > 0 && gens::int(0..6usize).generate(src) == 0 {
            files.push(files[i - 1].clone());
            continue;
        }
        let dir = dirs[gens::int(0..dirs.len()).generate(src)];
        let ext = exts[gens::int(0..exts.len()).generate(src)];
        let stem = match gens::int(0..4usize).generate(src) {
            0 => format!("ep_{i:02}"),
            1 => format!("曲_{i:02}_Ω"),
            2 => format!("file with spaces ({i})"),
            _ => format!("z_{}", count - i),
        };
        let path = match (dir.is_empty(), ext.is_empty()) {
            (true, true) => stem,
            (true, false) => format!("{stem}.{ext}"),
            (false, true) => format!("{dir}/{stem}"),
            (false, false) => format!("{dir}/{stem}.{ext}"),
        };
        let declared_ext = if gens::int(0..5usize).generate(src) == 0 {
            // Historical stale/mismatched extension preserved under ConversionMode::Lossless!
            "stale_ext".to_owned()
        } else {
            ext.to_owned()
        };
        let index = match gens::int(0..5usize).generate(src) {
            0 => u32::MAX - (i as u32),
            1 => (count - 1 - i) as u32,
            _ => i as u32,
        };
        let size = match gens::int(0..6usize).generate(src) {
            0 => 0,
            1 => u64::MAX,
            2 => u64::MAX / 2,
            _ => gens::int(1..10_000_000_000u64).generate(src),
        };
        files.push(BlobFile {
            index,
            path,
            extension: declared_ext,
            size,
        });
    }
    files
}

#[allow(clippy::ptr_arg)]
fn shrink_file_list(
    files: &Vec<BlobFile>,
    emit: &mut dyn FnMut(Vec<BlobFile>) -> ControlFlow<()>,
) -> ControlFlow<()> {
    if files.len() > 1 {
        let mut shorter = files.clone();
        shorter.pop();
        emit(shorter)?;
        let mut tail = files.clone();
        tail.remove(0);
        emit(tail)?;
    }
    ControlFlow::Continue(())
}

fn all_test_codecs() -> Vec<CodecKind> {
    vec![
        CodecKind::BaselineZstdL3,
        CodecKind::ZstdLevel { level: 1 },
        CodecKind::ZstdLevel { level: 6 },
        CodecKind::ZstdLevel { level: 9 },
        CodecKind::PathPrefixDeltaVarint { zstd_level: 3 },
        CodecKind::PathPrefixBlockChunked {
            block_files: 4,
            zstd_level: 3,
        },
        CodecKind::SharedDictMsgpack {
            dict_id: DEFAULT_DICT_ID,
            zstd_level: 3,
        },
        CodecKind::SharedDictPrefixDelta {
            dict_id: DEFAULT_DICT_ID + 1,
            zstd_level: 3,
        },
        CodecKind::AdaptivePassThrough {
            inner: Box::new(CodecKind::PathPrefixDeltaVarint { zstd_level: 3 }),
        },
        CodecKind::AdaptivePassThrough {
            inner: Box::new(CodecKind::SharedDictPrefixDelta {
                dict_id: DEFAULT_DICT_ID + 1,
                zstd_level: 3,
            }),
        },
    ]
}

#[test]
fn ephyra_roundtrip_header_inclusive_nogrowth_and_prefix_count() {
    let dicts = build_test_dictionaries();
    let codecs = all_test_codecs();
    let caps = DecodeCaps::default();

    let cfg = Config::default()
        .name("adaptive_encoding_roundtrip_807")
        .seed(20_270_807)
        .tests(120)
        .no_regressions();
    let gen = gen_file_list.with_shrink(shrink_file_list);

    let report = bitmagnet_campaign::run(&cfg, gen, |files| {
        let mut seen = Seen::nothing();
        seen.mark(files.is_empty(), "empty file list");
        seen.mark(files.len() == 1, "single file list");
        seen.mark(files.len() > 1, "multi file list");
        seen.mark(
            files.iter().any(|f| !f.path.is_ascii()),
            "unicode or cjk path",
        );
        seen.mark(
            files
                .iter()
                .any(|f| f.extension != f.effective_extension().unwrap_or_default()),
            "historical stale extension preserved losslessly",
        );
        seen.mark(
            files.windows(2).any(|w| w[0] == w[1]),
            "duplicate file entry preserved",
        );

        let baseline = encode_files(
            &files,
            &CodecKind::BaselineZstdL3,
            ConversionMode::Lossless,
            &dicts,
        )
        .map_err(|e| Refusal::new("baseline encode failed", e.to_string()))?;
        assert_eq!(baseline.logical_bytes, logical_list_bytes(&files));
        assert_eq!(&baseline.bytes[..4], &ZSTD_MAGIC);

        for codec in &codecs {
            let encoded = encode_files(&files, codec, ConversionMode::Lossless, &dicts)
                .map_err(|e| Refusal::new("codec encode failed", format!("{}: {e}", codec.id())))?;
            assert_eq!(encoded.compressed_bytes, encoded.bytes.len());

            // Bounded count-prefix read MUST match exact logical length.
            let prefix_len = encoded
                .bytes
                .len()
                .min(ADAPTIVE_HEADER_BYTES.max(64 * 1024));
            let count = bounded_count_prefix(&encoded.bytes[..prefix_len])
                .map_err(|e| Refusal::new("count prefix failed", format!("{}: {e}", codec.id())))?;
            if count as usize != files.len() {
                return Err(Refusal::new(
                    "count prefix mismatch",
                    format!("{}: got {count}, want {}", codec.id(), files.len()),
                ));
            }

            // Full bounded decode MUST preserve exact order, index, size, path,
            // duplicate occurrences, and declared extension!
            let decoded = decode_files_bounded(&encoded.bytes, caps, &dicts)
                .map_err(|e| Refusal::new("decode failed", format!("{}: {e}", codec.id())))?;
            if decoded.files != files {
                return Err(Refusal::new("lossless roundtrip diverged", codec.id()));
            }

            // Adaptive pass-through MUST satisfy exact header-inclusive no-growth!
            if matches!(codec, CodecKind::AdaptivePassThrough { .. }) {
                if encoded.compressed_bytes > baseline.compressed_bytes {
                    return Err(Refusal::new(
                        "header-inclusive no-growth violated",
                        format!(
                            "{}: {} > {}",
                            codec.id(),
                            encoded.compressed_bytes,
                            baseline.compressed_bytes
                        ),
                    ));
                }
                seen.mark(
                    encoded.used_passthrough,
                    "adaptive passthrough kept raw baseline",
                );
                seen.mark(
                    !encoded.used_passthrough,
                    "adaptive codec beat baseline including header",
                );
                if encoded.used_passthrough {
                    if encoded.bytes != baseline.bytes {
                        return Err(Refusal::new(
                            "passthrough bytes differed from raw baseline",
                            codec.id(),
                        ));
                    }
                    // Pass-through bytes MUST remain readable by legacy bitmagnet_model!
                    let legacy = deserialize_files(&encoded.bytes).map_err(|e| {
                        Refusal::new("legacy reader failed on passthrough", e.to_string())
                    })?;
                    if legacy != files {
                        return Err(Refusal::new(
                            "legacy reader decoded different list on passthrough",
                            codec.id(),
                        ));
                    }
                } else {
                    assert_eq!(&encoded.bytes[..4], &ADAPTIVE_MAGIC);
                }
            }

            // Page decode MUST match exact slice `[offset..offset+limit)`.
            if !files.is_empty() {
                let offset = files.len() / 2;
                let limit = 3;
                let page = decode_page_bounded(&encoded.bytes, offset, limit, caps, &dicts)
                    .map_err(|e| {
                        Refusal::new("page decode failed", format!("{}: {e}", codec.id()))
                    })?;
                let expected_end = (offset + limit).min(files.len());
                if page.files != files[offset..expected_end] {
                    return Err(Refusal::new("page decode mismatch", codec.id()));
                }
            }
        }
        Ok(seen)
    });

    assert_seen(
        &report,
        [
            ("empty file list", 1),
            ("single file list", 1),
            ("multi file list", 1),
            ("unicode or cjk path", 1),
            ("historical stale extension preserved losslessly", 1),
            ("duplicate file entry preserved", 1),
            ("adaptive passthrough kept raw baseline", 1),
            ("adaptive codec beat baseline including header", 1),
        ],
    );
    assert_eq!(report.tests, 120);
}

#[test]
fn real_go_fixtures_roundtrip_and_repair_distinct_from_lossless() {
    let dicts = build_test_dictionaries();
    let caps = DecodeCaps::default();

    for (name, go_blob) in [
        ("basic", GO_BASIC_BLOB),
        ("edge", GO_EDGE_BLOB),
        ("single", GO_SINGLE_BLOB),
        ("empty", GO_EMPTY_BLOB),
    ] {
        let expected = deserialize_files(go_blob).expect("decode real Go fixture");
        // Bounded count prefix directly on the real Go blob matches exact count.
        assert_eq!(
            bounded_count_prefix(go_blob).expect("go blob count prefix") as usize,
            expected.len(),
            "Go fixture {name} count prefix"
        );
        // Bounded adaptive decoder decodes the real Go blob directly.
        let decoded_go = decode_files_bounded(go_blob, caps, &dicts).expect("decode go blob");
        assert_eq!(
            decoded_go.files, expected,
            "Go fixture {name} direct decode"
        );

        // Every adaptive variant round-trips every real Go fixture losslessly.
        for codec in all_test_codecs() {
            let enc = encode_files(&expected, &codec, ConversionMode::Lossless, &dicts)
                .expect("encode go fixture");
            let dec = decode_files_bounded(&enc.bytes, caps, &dicts).expect("decode go fixture");
            assert_eq!(
                dec.files,
                expected,
                "Go fixture {name} failed roundtrip for {}",
                codec.id()
            );
        }
    }

    // Historical repair vs lossless conversion separation:
    let stale_input = vec![BlobFile {
        index: 0,
        path: "Season 1/Episode 1.MKV".to_owned(),
        extension: "avi".to_owned(), // historical stale extension
        size: 1_234_567,
    }];
    let lossless = encode_files(
        &stale_input,
        &CodecKind::PathPrefixDeltaVarint { zstd_level: 3 },
        ConversionMode::Lossless,
        &dicts,
    )
    .expect("lossless encode");
    assert_eq!(lossless.repaired_extensions, 0);
    let dec_lossless = decode_files_bounded(&lossless.bytes, caps, &dicts).expect("decode");
    assert_eq!(dec_lossless.files[0].extension, "avi");

    let repaired = encode_files(
        &stale_input,
        &CodecKind::BaselineZstdL3,
        ConversionMode::HistoricalRepair,
        &dicts,
    )
    .expect("repair encode");
    assert_eq!(repaired.repaired_extensions, 1);
    let dec_repaired = decode_files_bounded(&repaired.bytes, caps, &dicts).expect("decode");
    assert_eq!(dec_repaired.files[0].extension, "mkv");
    assert_eq!(
        repaired.bytes,
        serialize_files(&stale_input).expect("model serialize")
    );
}

#[test]
fn cap_plus_minus_one_boundary_probes_for_decode_alloc_and_admission() {
    let dicts = build_test_dictionaries();
    let files: Vec<BlobFile> = (0..12)
        .map(|i| BlobFile {
            index: i,
            path: format!("Season 01/Episode_{i:02}.mkv"),
            extension: "mkv".to_owned(),
            size: 1_000_000 + u64::from(i) * 4096,
        })
        .collect();

    let codec = CodecKind::PathPrefixDeltaVarint { zstd_level: 3 };
    let enc = encode_files(&files, &codec, ConversionMode::Lossless, &dicts).expect("encode");
    let exact = decode_files_bounded(&enc.bytes, DecodeCaps::default(), &dicts).expect("exact");

    // 1. Compressed bytes cap ±1:
    let comp_len = enc.bytes.len();
    assert!(matches!(
        decode_files_bounded(
            &enc.bytes,
            DecodeCaps {
                max_compressed_bytes: comp_len - 1,
                ..DecodeCaps::default()
            },
            &dicts
        ),
        Err(AdaptiveCodecError::CompressedLimitExceeded { .. })
    ));
    assert!(decode_files_bounded(
        &enc.bytes,
        DecodeCaps {
            max_compressed_bytes: comp_len,
            ..DecodeCaps::default()
        },
        &dicts
    )
    .is_ok());
    assert!(decode_files_bounded(
        &enc.bytes,
        DecodeCaps {
            max_compressed_bytes: comp_len + 1,
            ..DecodeCaps::default()
        },
        &dicts
    )
    .is_ok());

    // 2. Decompressed bytes cap ±1:
    let decomp_len = exact.decompressed_bytes;
    assert!(matches!(
        decode_files_bounded(
            &enc.bytes,
            DecodeCaps {
                max_decompressed_bytes: decomp_len - 1,
                ..DecodeCaps::default()
            },
            &dicts
        ),
        Err(AdaptiveCodecError::DecompressedLimitExceeded { .. })
    ));
    assert!(decode_files_bounded(
        &enc.bytes,
        DecodeCaps {
            max_decompressed_bytes: decomp_len,
            ..DecodeCaps::default()
        },
        &dicts
    )
    .is_ok());
    assert!(decode_files_bounded(
        &enc.bytes,
        DecodeCaps {
            max_decompressed_bytes: decomp_len + 1,
            ..DecodeCaps::default()
        },
        &dicts
    )
    .is_ok());

    // 3. File count cap ±1:
    let n = files.len();
    assert!(matches!(
        decode_files_bounded(
            &enc.bytes,
            DecodeCaps {
                max_files: n - 1,
                ..DecodeCaps::default()
            },
            &dicts
        ),
        Err(AdaptiveCodecError::FileCountLimitExceeded { .. })
    ));
    assert!(decode_files_bounded(
        &enc.bytes,
        DecodeCaps {
            max_files: n,
            ..DecodeCaps::default()
        },
        &dicts
    )
    .is_ok());
    assert!(decode_files_bounded(
        &enc.bytes,
        DecodeCaps {
            max_files: n + 1,
            ..DecodeCaps::default()
        },
        &dicts
    )
    .is_ok());

    // 4. Owned string bytes cap ±1:
    let owned = exact.owned_string_bytes;
    assert!(matches!(
        decode_files_bounded(
            &enc.bytes,
            DecodeCaps {
                max_owned_string_bytes: owned - 1,
                ..DecodeCaps::default()
            },
            &dicts
        ),
        Err(AdaptiveCodecError::OwnedStringLimitExceeded { .. })
    ));
    assert!(decode_files_bounded(
        &enc.bytes,
        DecodeCaps {
            max_owned_string_bytes: owned,
            ..DecodeCaps::default()
        },
        &dicts
    )
    .is_ok());
    assert!(decode_files_bounded(
        &enc.bytes,
        DecodeCaps {
            max_owned_string_bytes: owned + 1,
            ..DecodeCaps::default()
        },
        &dicts
    )
    .is_ok());

    // 5. `compressed_bytes` composer refinement admission boundary ±1:
    let adm_caps = RefinementAdmissionCaps {
        file_cap: 100,
        max_refine_decompressed_bytes: 50_000,
        refine_decoded_byte_budget: 40_000, // min = 40_000
    };
    let cap = adm_caps.compressed_blob_cap();
    assert_eq!(cap, 40_000);
    assert_eq!(
        evaluate_refinement_admission(Some(100), Some(cap - 1), adm_caps),
        RefinementAdmissionDecision::Admitted
    );
    assert_eq!(
        evaluate_refinement_admission(Some(100), Some(cap), adm_caps),
        RefinementAdmissionDecision::Admitted
    );
    assert_eq!(
        evaluate_refinement_admission(Some(100), Some(cap + 1), adm_caps),
        RefinementAdmissionDecision::DeclinedCompressedBytesCap
    );
    assert_eq!(
        evaluate_refinement_admission(Some(101), Some(cap - 1), adm_caps),
        RefinementAdmissionDecision::DeclinedFileCap
    );
}

#[test]
fn missing_dict_truncated_stale_and_malformed_inputs_fail_closed_without_panics() {
    let mut dicts = build_test_dictionaries();
    let caps = DecodeCaps::default();
    let files = generate_corpus(99, 1).pop().expect("torrent").files;

    // 1. Dictionary loss: removing dictionary causes explicit MissingDictionary error (never panic!).
    let dict_blob = encode_files(
        &files,
        &CodecKind::SharedDictPrefixDelta {
            dict_id: DEFAULT_DICT_ID + 1,
            zstd_level: 3,
        },
        ConversionMode::Lossless,
        &dicts,
    )
    .expect("encode with dict");
    dicts.remove(DEFAULT_DICT_ID + 1);
    assert!(matches!(
        decode_files_bounded(&dict_blob.bytes, caps, &dicts),
        Err(AdaptiveCodecError::MissingDictionary { dict_id }) if dict_id == DEFAULT_DICT_ID + 1
    ));

    // 2. Every truncation prefix `0..len` fails closed cleanly with zero panics!
    let prefix_blob = encode_files(
        &files,
        &CodecKind::PathPrefixDeltaVarint { zstd_level: 3 },
        ConversionMode::Lossless,
        &dicts,
    )
    .expect("prefix blob");
    for cut in 0..prefix_blob.bytes.len() {
        let truncated = &prefix_blob.bytes[..cut];
        assert!(
            decode_files_bounded(truncated, caps, &dicts).is_err(),
            "truncated prefix at {cut} must fail closed"
        );
    }

    let block_blob = encode_files(
        &files,
        &CodecKind::PathPrefixBlockChunked {
            block_files: 8,
            zstd_level: 3,
        },
        ConversionMode::Lossless,
        &dicts,
    )
    .expect("block blob");
    for cut in 0..block_blob.bytes.len() {
        assert!(
            decode_page_bounded(&block_blob.bytes[..cut], 0, 5, caps, &dicts).is_err(),
            "truncated block blob at {cut} must fail closed"
        );
    }

    // 3. Stale/tampered header fields (count mismatch, uncompressed length mismatch, unknown tag, bad magic).
    let mut bad_count = prefix_blob.bytes.clone();
    let wrong_count = (files.len() as u32).wrapping_add(1);
    bad_count[7..11].copy_from_slice(&wrong_count.to_le_bytes());
    assert!(decode_files_bounded(&bad_count, caps, &dicts).is_err());

    let mut bad_raw_len = prefix_blob.bytes.clone();
    let wrong_len = 1u32;
    bad_raw_len[11..15].copy_from_slice(&wrong_len.to_le_bytes());
    assert!(matches!(
        decode_files_bounded(&bad_raw_len, caps, &dicts),
        Err(AdaptiveCodecError::DeclaredLengthMismatch { .. })
    ));

    let mut bad_tag = prefix_blob.bytes.clone();
    bad_tag[4] = 99;
    assert!(matches!(
        decode_files_bounded(&bad_tag, caps, &dicts),
        Err(AdaptiveCodecError::UnknownCodecTag(99))
    ));

    assert!(matches!(
        decode_files_bounded(b"XXXX01234567890", caps, &dicts),
        Err(AdaptiveCodecError::InvalidMagic)
    ));
    assert!(matches!(
        bounded_count_prefix(b"BAD"),
        Err(AdaptiveCodecError::TruncatedHeader)
    ));
}

#[test]
fn planted_negative_controls_catch_lossy_header_growth_and_stale_admission() {
    let dicts = build_test_dictionaries();
    let caps = DecodeCaps::default();

    // Control 1: Lossy reorder (dropping explicit order table) is caught immediately!
    let unordered = vec![
        BlobFile {
            index: 0,
            path: "z_last.mkv".to_owned(),
            extension: "mkv".to_owned(),
            size: 100,
        },
        BlobFile {
            index: 1,
            path: "a_first.mkv".to_owned(),
            extension: "mkv".to_owned(),
            size: 200,
        },
    ];
    let bad_reorder = encode_files_with_fault(
        &unordered,
        &CodecKind::PathPrefixDeltaVarint { zstd_level: 3 },
        ConversionMode::Lossless,
        &dicts,
        CodecFault::LossyReorder,
    )
    .expect("fault encode");
    let dec_reorder = decode_files_bounded(&bad_reorder.bytes, caps, &dicts).expect("decode");
    assert_ne!(
        dec_reorder.files, unordered,
        "planted lossy reorder MUST diverge from original file order"
    );

    // Control 2: Lossy deduplication is caught immediately!
    let duplicated = vec![unordered[0].clone(), unordered[0].clone()];
    let bad_dedup = encode_files_with_fault(
        &duplicated,
        &CodecKind::PathPrefixDeltaVarint { zstd_level: 3 },
        ConversionMode::Lossless,
        &dicts,
        CodecFault::LossyDedup,
    )
    .expect("fault encode");
    let dec_dedup = decode_files_bounded(&bad_dedup.bytes, caps, &dicts).expect("decode");
    assert_ne!(
        dec_dedup.files.len(),
        duplicated.len(),
        "planted lossy dedup MUST be caught by length/duplicate check"
    );

    // Control 3: Uncounted header growth in AdaptivePassThrough violates no-growth!
    // Use Ephyra to find a concrete small torrent where `payload <= baseline < header + payload`!
    let cfg = Config::default()
        .name("planted_uncounted_header_growth")
        .seed(80_703)
        .tests(120)
        .no_regressions();
    let gen = gen_file_list.with_shrink(shrink_file_list);
    let report =
        bitmagnet_campaign::run_for("uncounted header violated no-growth", &cfg, gen, |files| {
            let base = encode_files(
                &files,
                &CodecKind::BaselineZstdL3,
                ConversionMode::Lossless,
                &dicts,
            )
            .map_err(|e| Refusal::new("encode failed", e.to_string()))?;
            let faulty = encode_files_with_fault(
                &files,
                &CodecKind::AdaptivePassThrough {
                    inner: Box::new(CodecKind::PathPrefixDeltaVarint { zstd_level: 3 }),
                },
                ConversionMode::Lossless,
                &dicts,
                CodecFault::UncountedHeaderGrowth,
            )
            .map_err(|e| Refusal::new("encode failed", e.to_string()))?;
            if faulty.compressed_bytes > base.compressed_bytes {
                return Err(Refusal::new(
                    "uncounted header violated no-growth",
                    format!("{} > {}", faulty.compressed_bytes, base.compressed_bytes),
                ));
            }
            Ok(Seen::nothing())
        });
    assert_eq!(
        reason_of(&report),
        Some("uncounted header violated no-growth"),
        "planted UncountedHeaderGrowth MUST be refuted by Ephyra"
    );

    // Control 4: Adding a 1-byte wrapper tag onto pass-through bytes violates no-growth!
    let tiny = vec![BlobFile {
        index: 0,
        path: "a.mkv".to_owned(),
        extension: "mkv".to_owned(),
        size: 1,
    }];
    let base_tiny = encode_files(
        &tiny,
        &CodecKind::BaselineZstdL3,
        ConversionMode::Lossless,
        &dicts,
    )
    .expect("base");
    let wrapped_tiny = encode_files_with_fault(
        &tiny,
        &CodecKind::AdaptivePassThrough {
            inner: Box::new(CodecKind::PathPrefixDeltaVarint { zstd_level: 3 }),
        },
        ConversionMode::Lossless,
        &dicts,
        CodecFault::PassthroughWrapperTag,
    )
    .expect("wrapped");
    assert_eq!(
        wrapped_tiny.compressed_bytes,
        base_tiny.compressed_bytes + 1,
        "1-byte pass-through wrapper MUST violate no-growth"
    );

    // Control 5: Stale `compressed_bytes` metadata shifts admission boundary!
    let adm_caps = RefinementAdmissionCaps {
        file_cap: 5_000,
        max_refine_decompressed_bytes: 50_000,
        refine_decoded_byte_budget: 50_000,
    };
    let actual_admitted = evaluate_refinement_admission(Some(100), Some(42_000), adm_caps);
    let stale_declined = evaluate_refinement_admission(Some(100), Some(61_000), adm_caps);
    assert_eq!(actual_admitted, RefinementAdmissionDecision::Admitted);
    assert_eq!(
        stale_declined,
        RefinementAdmissionDecision::DeclinedCompressedBytesCap
    );
}

#[test]
fn offline_adaptive_benchmark_invariants_and_placement_accounting() {
    let cfg = AdaptiveBenchConfig {
        seed: 807,
        train_torrents: 60,
        eval_torrents: 80,
        dict_max_bytes: 16 * 1024,
        replicates: 2,
        ..AdaptiveBenchConfig::default()
    };
    let report = run_adaptive_benchmark(&cfg).expect("run adaptive benchmark");

    // Synthetic guardrail: never recommends `Adopt` without live restore verification.
    assert_eq!(report.recommendation, AdaptiveRecommendation::Revise);
    assert!(!report.qualified_for_production_adoption);

    // Every codec has 0 round-trip and 0 count-prefix mismatches.
    for m in &report.codec_results {
        assert_eq!(
            m.roundtrip_mismatches, 0,
            "roundtrip mismatch on {}",
            m.codec_id
        );
        assert_eq!(
            m.count_prefix_mismatches, 0,
            "count prefix mismatch on {}",
            m.codec_id
        );
        // Header-inclusive no-growth holds strictly on every adaptive pass-through codec!
        if m.codec_id.starts_with("adaptive_pt_") {
            assert!(
                m.max_per_torrent_growth_bytes <= 0,
                "adaptive passthrough {} grew by {} bytes",
                m.codec_id,
                m.max_per_torrent_growth_bytes
            );
        }
        // Block-chunked codec must decode strictly fewer blocks than total on large-list page!
        if m.codec_id.starts_with("prefix_block") && m.large_page_total_blocks > 1 {
            assert!(
                m.large_page_blocks_decoded < m.large_page_total_blocks,
                "block-chunked paging decoded all blocks ({}/{})",
                m.large_page_blocks_decoded,
                m.large_page_total_blocks
            );
        }
    }

    // Placement accounting checks: separate table charges PK index + follower notify overhead;
    // Parquet read-sidecar charges external Parquet bytes + atomic swap peak rebuild disk!
    let inline_base = report
        .placement_results
        .iter()
        .find(|p| p.codec_id == "baseline_zstd_l3" && p.placement_id == "inline_postgres")
        .expect("inline baseline");
    let separate_base = report
        .placement_results
        .iter()
        .find(|p| p.codec_id == "baseline_zstd_l3" && p.placement_id == "separate_payload_table")
        .expect("separate baseline");
    let parquet_base = report
        .placement_results
        .iter()
        .find(|p| p.codec_id == "baseline_zstd_l3" && p.placement_id == "parquet_read_sidecar")
        .expect("parquet baseline");

    assert!(separate_base.pg_pk_fk_index_bytes > 0);
    assert!(separate_base.follower_notify_overhead_bytes_per_write > 0);
    assert!(!separate_base.notifies_path_followers_natively);
    assert!(separate_base.total_physical_bytes > inline_base.total_physical_bytes);

    assert!(parquet_base.external_parquet_bytes > 0);
    assert!(parquet_base.total_physical_bytes > inline_base.total_physical_bytes);

    // Direct sanity check on compute_placement_metrics.
    let single_sep = compute_placement_metrics(
        PlacementKind::SeparatePayloadTable,
        "test",
        &[3_000],
        10_000,
        0,
        0,
        0.0,
    );
    assert!(single_sep.pg_toast_bytes > 0);
    assert_eq!(single_sep.extra_random_reads_per_point_read, 1);
}
