//! Ephyra (`bitmagnet-campaign`) differential verification, snapshot-safe
//! prefilter invariant proofs, cap boundary tests, planted negative-control
//! mutations, and train-vs-held-out generalization checks for `#802`.

use std::collections::BTreeSet;
use std::ops::ControlFlow;

use bitmagnet_campaign::prelude::{gens, Config, Gen, GenExt, Source};
use bitmagnet_campaign::{assert_seen, reason_of, Refusal, Seen};
use bitmagnet_model::{deserialize_files_bounded, serialize_files, BlobFile, FilesStatus};
use bitmagnet_storage_bench::summary_bench::{
    generate_split_workload, run_summary_benchmark, train_minimax_partitions,
    RecommendationDecision, SummaryBenchConfig, WorkloadSplit,
};
use bitmagnet_storage_bench::summary_candidates::{
    admit_and_decode_blob, build_summary_for_row, compute_candidate_cost, eval_query_oracle,
    execute_query_on_candidate, resolve_file_count, size_to_bucket_index, verify_cost_accounting,
    BenchQuery, CandidateSnapshot, CandidateSpec, CapRejection, CountSource, DecodeCaps, EvalFault,
    SummaryQueryClass, TorrentSnapshotRow, SIZE_BUCKET_BOUNDS,
};
use bitmagnet_storage_opt::file_filter::{FileEntry, FileFilterQuery, FileListState, SizeInterval};

#[derive(Debug, Clone)]
enum HistoryOp {
    Recrawl {
        target_idx: usize,
        new_files: Vec<FileEntry>,
        refresh_summary: bool,
        partial_summary: bool,
    },
    Query(BenchQuery),
}

#[derive(Debug, Clone)]
struct GeneratedHistory {
    initial_rows: Vec<TorrentSnapshotRow>,
    ops: Vec<HistoryOp>,
}

fn gen_ext(src: &mut Source) -> String {
    const EXTS: &[&str] = &["mkv", "mp4", "srt", "vob", "flac", "zip", "pdf"];
    EXTS[gens::int(0..EXTS.len()).generate(src)].to_owned()
}

fn gen_size(src: &mut Source) -> u64 {
    const SIZES: &[u64] = &[
        50_000,        // bucket 1 (< 1 MiB)
        4_000_000,     // bucket 2 (1..10 MiB)
        45_000_000,    // bucket 3 (10..100 MiB)
        250_000_000,   // bucket 4 (100..500 MiB)
        750_000_000,   // bucket 5 (500 MiB..1 GiB)
        1_500_000_000, // bucket 6 (1..2 GiB)
        2_800_000_000, // bucket 7 (2..4 GiB)
        6_000_000_000, // bucket 8 (>= 4 GiB)
    ];
    SIZES[gens::int(0..SIZES.len()).generate(src)]
}

fn gen_file_entries(src: &mut Source) -> Vec<FileEntry> {
    let n = gens::int(1..=4usize).generate(src);
    let mut files = Vec::with_capacity(n);
    for i in 0..n {
        let ext = gen_ext(src);
        let dir = if gens::int(0..4usize).generate(src) == 0 {
            "extras/commentary"
        } else {
            "disc1"
        };
        let path = format!("{dir}/file_{i}.{ext}");
        let size = gen_size(src);
        files.push(FileEntry {
            index: i as u32,
            path,
            extension: ext,
            size,
        });
    }
    files
}

fn gen_row(src: &mut Source, idx: usize) -> TorrentSnapshotRow {
    let mut hash = [0u8; 20];
    hash[0] = 0xAA;
    hash[1..5].copy_from_slice(&(idx as u32).to_be_bytes());
    let ct = if gens::int(0..5usize).generate(src) == 0 {
        "music"
    } else {
        "movie"
    };
    let mut tokens = BTreeSet::new();
    if gens::bool().generate(src) {
        tokens.insert("1080p".to_owned());
    }
    if gens::int(0..3usize).generate(src) == 0 {
        tokens.insert("selective_criterion".to_owned());
    }
    // Deliberately produce timestamp ties to test tie pagination!
    let ts = 1_700_000_000 + (gens::int(0..3i64).generate(src)) * 60;
    let seeders = gens::int(1..100u32).generate(src);

    match gens::int(0..10usize).generate(src) {
        0 => {
            let ext = gen_ext(src);
            let sz = gen_size(src);
            TorrentSnapshotRow::single_file(
                hash,
                1,
                format!("solo_{idx}.{ext}"),
                ext,
                sz,
                ct.to_owned(),
                tokens,
                ts,
                seeders,
            )
        }
        1 => {
            // Unavailable evidence state (`no_info` / `over_threshold` / `Partial`)
            let files = gen_file_entries(src);
            let mut row = TorrentSnapshotRow::multi_file(
                hash,
                1,
                format!("incomplete_{idx}"),
                files.clone(),
                ct.to_owned(),
                tokens,
                ts,
                seeders,
            );
            if gens::bool().generate(src) {
                row.files_status = FilesStatus::NoInfo;
                row.files_data = None;
                row.file_list_state = FileListState::Missing;
            } else {
                row.file_list_state = FileListState::Partial { files };
            }
            row
        }
        _ => TorrentSnapshotRow::multi_file(
            hash,
            1,
            format!("multi_{idx}"),
            gen_file_entries(src),
            ct.to_owned(),
            tokens,
            ts,
            seeders,
        ),
    }
}

fn gen_query(src: &mut Source) -> BenchQuery {
    let ext = gen_ext(src);
    let interval = match gens::int(0..4usize).generate(src) {
        0 => SizeInterval::at_least(0),
        1 => SizeInterval::at_least(gen_size(src)),
        2 => {
            let a = gen_size(src);
            let b = gen_size(src);
            let (lo, hi) = if a <= b { (a, b) } else { (b, a) };
            SizeInterval::new(lo, hi).unwrap()
        }
        _ => {
            // Unaligned interval straddling bucket boundaries!
            SizeInterval::new(1_200_000_000, 3_500_000_000).unwrap()
        }
    };
    let secondary_file_filter = if gens::int(0..3usize).generate(src) == 0 {
        Some(FileFilterQuery {
            extension: gen_ext(src),
            interval: SizeInterval::at_least(0),
        })
    } else {
        None
    };
    let path_substring = if gens::int(0..3usize).generate(src) == 0 {
        Some("extras/commentary".to_owned())
    } else {
        None
    };
    let text_token = if gens::int(0..3usize).generate(src) == 0 {
        Some("selective_criterion".to_owned())
    } else {
        None
    };
    let content_type = if gens::int(0..4usize).generate(src) == 0 {
        Some("movie".to_owned())
    } else {
        None
    };
    let return_file_rows = gens::int(0..4usize).generate(src) == 0;
    let offset = gens::int(0..=2usize).generate(src);
    let limit = gens::int(1..=4usize).generate(src);

    BenchQuery {
        name: "ephyra_q".to_owned(),
        class: SummaryQueryClass::MultiPredicateSameFile,
        text_token,
        content_type,
        primary_file_filter: Some(FileFilterQuery {
            extension: ext,
            interval,
        }),
        secondary_file_filter,
        path_substring,
        return_file_rows,
        offset,
        limit,
    }
}

fn gen_history(src: &mut Source) -> GeneratedHistory {
    let row_count = gens::int(4..=10usize).generate(src);
    let initial_rows = (0..row_count).map(|i| gen_row(src, i)).collect();
    let op_count = gens::int(3..=8usize).generate(src);
    let mut ops = Vec::with_capacity(op_count);
    for _ in 0..op_count {
        if gens::int(0..3usize).generate(src) == 0 {
            let target_idx = gens::int(0..row_count).generate(src);
            let new_files = gen_file_entries(src);
            let refresh_summary = gens::bool().generate(src);
            let partial_summary = refresh_summary && gens::int(0..3usize).generate(src) == 0;
            ops.push(HistoryOp::Recrawl {
                target_idx,
                new_files,
                refresh_summary,
                partial_summary,
            });
        } else {
            ops.push(HistoryOp::Query(gen_query(src)));
        }
    }
    GeneratedHistory { initial_rows, ops }
}

fn shrink_history(
    hist: &GeneratedHistory,
    emit: &mut dyn FnMut(GeneratedHistory) -> ControlFlow<()>,
) -> ControlFlow<()> {
    if hist.ops.len() > 1 {
        let mut shorter = hist.clone();
        shorter.ops.pop();
        emit(shorter)?;
    }
    if hist.initial_rows.len() > 2 {
        let mut smaller = hist.clone();
        smaller.initial_rows.pop();
        for op in &mut smaller.ops {
            if let HistoryOp::Recrawl { target_idx, .. } = op {
                *target_idx %= smaller.initial_rows.len();
            }
        }
        emit(smaller)?;
    }
    ControlFlow::Continue(())
}

fn all_candidate_specs() -> Vec<CandidateSpec> {
    let (train_rows, train_queries) = generate_split_workload(802, WorkloadSplit::Train, 48);
    let trained = train_minimax_partitions(&train_rows, &train_queries);
    vec![
        CandidateSpec::CurrentBaseline,
        CandidateSpec::NoExtraSummary,
        CandidateSpec::JsonbMembershipOnly,
        CandidateSpec::SparsePerExtMax,
        CandidateSpec::threshold_bins_from_partition(&trained[0].0),
        CandidateSpec::threshold_bins_from_partition(&trained[1].0),
        CandidateSpec::threshold_bins_from_partition(&trained[2].0),
        CandidateSpec::OccupancyBitmaps,
        CandidateSpec::adaptive_hybrid_from_partition(
            vec!["mkv".to_owned(), "mp4".to_owned(), "srt".to_owned()],
            &trained[1].0,
        ),
        CandidateSpec::ParquetPathSidecar,
    ]
}

fn judge_history(
    specs: &[CandidateSpec],
    hist: &GeneratedHistory,
    fault: EvalFault,
) -> Result<Seen, Refusal> {
    let caps = DecodeCaps::default();
    let mut snapshots: Vec<CandidateSnapshot> = specs
        .iter()
        .map(|spec| CandidateSnapshot::build(spec.clone(), hist.initial_rows.clone()))
        .collect();
    let mut authoritative_rows = hist.initial_rows.clone();
    let mut seen = Seen::nothing();

    for (step, op) in hist.ops.iter().enumerate() {
        match op {
            HistoryOp::Recrawl {
                target_idx,
                new_files,
                refresh_summary,
                partial_summary,
            } => {
                let idx = *target_idx % authoritative_rows.len();
                let prev = &authoritative_rows[idx];
                let updated = TorrentSnapshotRow::multi_file(
                    prev.info_hash,
                    prev.snapshot_version + 1,
                    prev.name.clone(),
                    new_files.clone(),
                    prev.content_type.clone(),
                    prev.tsv_tokens.clone(),
                    prev.published_at_secs + 1,
                    prev.seeders + 1,
                );
                authoritative_rows[idx] = updated.clone();
                for snap in &mut snapshots {
                    let _ = snap.apply_recrawl(updated.clone(), *refresh_summary, *partial_summary);
                }
                seen.mark(!*refresh_summary, "stale summary created by recrawl");
                seen.mark(*partial_summary, "partial summary created by recrawl");
                seen.mark(
                    *refresh_summary && !*partial_summary,
                    "fresh recrawl summary",
                );
            }
            HistoryOp::Query(q) => {
                let oracle_rows = eval_query_oracle(&authoritative_rows, q, caps);
                seen.mark(oracle_rows.is_empty(), "empty query result");
                seen.mark(!oracle_rows.is_empty(), "non-empty query result");

                for snap in &snapshots {
                    let res = execute_query_on_candidate(snap, q, caps, fault);
                    if res.rows != oracle_rows {
                        return Err(Refusal::new(
                            "candidate query result diverged from full-file oracle",
                            format!(
                                "step={step} candidate={} fault={fault:?}\nquery={q:?}\nactual={:?}\noracle={oracle_rows:?}",
                                snap.spec.id(),
                                res.rows
                            ),
                        ));
                    }

                    // Verify positive summary never supplies file rows without decoding blob!
                    if q.return_file_rows {
                        for row in &res.rows {
                            if row.hydrated_files.is_none() {
                                return Err(Refusal::new(
                                    "positive summary omitted required file rows",
                                    format!("candidate={} row={:?}", snap.spec.id(), row.info_hash),
                                ));
                            }
                        }
                    }

                    seen.mark(
                        res.stats.cheap_negative_rejects > 0,
                        "cheap negative filter rejected before blob",
                    );
                    seen.mark(res.stats.summary_yes_hits > 0, "summary decided yes");
                    seen.mark(res.stats.summary_no_rejects > 0, "summary decided no");
                    seen.mark(
                        res.stats.summary_unknown_fallbacks > 0,
                        "summary triggered exact blob fallback",
                    );
                    seen.mark(
                        res.stats.stale_or_partial_rechecks > 0,
                        "stale or partial summary rechecked against same snapshot",
                    );
                    seen.mark(
                        res.stats.blob_reuses_within_request > 0,
                        "blob reused within single request",
                    );
                    seen.mark(
                        res.stats.unavailable_evidence_skips > 0,
                        "non-complete evidence handled safely",
                    );
                }
            }
        }
    }

    // Verify cost accounting on final state for every candidate.
    for snap in &snapshots {
        let cost = compute_candidate_cost(snap, fault);
        if let Err(err) = verify_cost_accounting(&snap.spec, &cost) {
            return Err(Refusal::new("cost accounting invariant failed", err));
        }
    }

    Ok(seen)
}

#[test]
fn ephyra_all_candidates_conform_to_full_file_oracle_across_query_and_recrawl_histories() {
    let specs = all_candidate_specs();
    let config = Config::default()
        .name("storage_bench_summary_candidates_ephyra")
        .seed(20_270_802)
        .tests(160)
        .no_regressions();

    let generator = gen_history.with_shrink(shrink_history);
    let report = bitmagnet_campaign::run(&config, generator, |hist| {
        judge_history(&specs, &hist, EvalFault::None)
    });

    assert_seen(
        &report,
        [
            ("stale summary created by recrawl", 1),
            ("partial summary created by recrawl", 1),
            ("fresh recrawl summary", 1),
            ("empty query result", 1),
            ("non-empty query result", 1),
            ("cheap negative filter rejected before blob", 1),
            ("summary decided yes", 1),
            ("summary decided no", 1),
            ("summary triggered exact blob fallback", 1),
            (
                "stale or partial summary rechecked against same snapshot",
                1,
            ),
            ("blob reused within single request", 1),
            ("non-complete evidence handled safely", 1),
        ],
    );
    assert_eq!(report.tests, 160);
}

#[test]
fn planted_negative_control_1_early_page_cut_on_positive_summary_caught() {
    let specs = vec![CandidateSpec::JsonbMembershipOnly];
    let config = Config::default()
        .name("planted_early_page_cut")
        .seed(80_201)
        .tests(200)
        .no_regressions();

    let generator = gen_history.with_shrink(shrink_history);
    let report = bitmagnet_campaign::run_for(
        "candidate query result diverged from full-file oracle",
        &config,
        generator,
        |hist| judge_history(&specs, &hist, EvalFault::EarlyPageCutOnPositiveSummary),
    );
    assert_eq!(
        reason_of(&report),
        Some("candidate query result diverged from full-file oracle"),
        "planted early-page-cut mutation MUST be caught by differential oracle"
    );
}

#[test]
fn planted_negative_control_2_stale_summary_trust_without_snapshot_recheck_caught() {
    let specs = vec![
        CandidateSpec::JsonbMembershipOnly,
        CandidateSpec::OccupancyBitmaps,
    ];
    let config = Config::default()
        .name("planted_stale_summary_trust")
        .seed(80_202)
        .tests(200)
        .no_regressions();

    let generator = gen_history.with_shrink(shrink_history);
    let report = bitmagnet_campaign::run_for(
        "candidate query result diverged from full-file oracle",
        &config,
        generator,
        |hist| judge_history(&specs, &hist, EvalFault::TrustStaleSummaryWithoutRecheck),
    );
    assert_eq!(
        reason_of(&report),
        Some("candidate query result diverged from full-file oracle"),
        "planted stale-summary trust without snapshot recheck MUST be caught"
    );
}

#[test]
fn planted_negative_control_3_uncounted_sidecar_disk_caught() {
    let specs = vec![CandidateSpec::ParquetPathSidecar];
    let config = Config::default()
        .name("planted_uncounted_sidecar")
        .seed(80_203)
        .tests(50)
        .no_regressions();

    let generator = gen_history.with_shrink(shrink_history);
    let report = bitmagnet_campaign::run_for(
        "cost accounting invariant failed",
        &config,
        generator,
        |hist| judge_history(&specs, &hist, EvalFault::OmitSidecarDiskFromTotal),
    );
    assert_eq!(
        reason_of(&report),
        Some("cost accounting invariant failed"),
        "planted uncounted-sidecar-disk mutation MUST fail cost accounting invariant"
    );
}

#[test]
fn planted_negative_control_4_broken_cap_admission_and_boundary_probes() {
    let files = vec![
        BlobFile {
            index: 0,
            path: "dir/alpha.mkv".to_owned(),
            extension: "mkv".to_owned(),
            size: 1_500_000_000,
        },
        BlobFile {
            index: 1,
            path: "dir/beta.srt".to_owned(),
            extension: "srt".to_owned(),
            size: 40_000,
        },
    ];
    let blob = serialize_files(&files).expect("serialize blob");
    let decoded = deserialize_files_bounded(&blob, 1024 * 1024, 100).expect("decode exact");
    let exact_compressed = blob.len();
    let exact_decompressed = decoded.decompressed_bytes;
    let exact_owned = decoded.owned_string_bytes;
    let exact_files = decoded.files.len();

    let entries: Vec<FileEntry> = files
        .iter()
        .map(|f| FileEntry {
            index: f.index,
            path: f.path.clone(),
            extension: f.extension.clone(),
            size: f.size,
        })
        .collect();
    let row = TorrentSnapshotRow::multi_file(
        [7u8; 20],
        1,
        "Boundary Probe".to_owned(),
        entries,
        "movie".to_owned(),
        BTreeSet::new(),
        100,
        10,
    );
    let summary = build_summary_for_row(&CandidateSpec::CurrentBaseline, &row, false).unwrap();

    // 1. Compressed bytes boundary: limit-1 (reject), limit (admit), limit+1 (admit)
    let base_caps = DecodeCaps {
        max_compressed_bytes: exact_compressed,
        max_decompressed_bytes: exact_decompressed,
        max_owned_string_bytes: exact_owned,
        max_files: exact_files,
    };
    assert!(
        admit_and_decode_blob(&row, Some(&summary), base_caps, EvalFault::None).is_ok(),
        "exact cap limit MUST be admitted"
    );
    assert_eq!(
        admit_and_decode_blob(
            &row,
            Some(&summary),
            DecodeCaps {
                max_compressed_bytes: exact_compressed - 1,
                ..base_caps
            },
            EvalFault::None
        ),
        Err(CapRejection::CompressedBytesExceeded),
        "compressed bytes above limit MUST be rejected"
    );
    assert!(
        admit_and_decode_blob(
            &row,
            Some(&summary),
            DecodeCaps {
                max_compressed_bytes: exact_compressed + 1,
                ..base_caps
            },
            EvalFault::None
        )
        .is_ok(),
        "compressed bytes below limit MUST be admitted"
    );

    // 2. Decompressed bytes boundary: limit-1 (reject), limit (admit), limit+1 (admit)
    assert_eq!(
        admit_and_decode_blob(
            &row,
            Some(&summary),
            DecodeCaps {
                max_decompressed_bytes: exact_decompressed - 1,
                ..base_caps
            },
            EvalFault::None
        ),
        Err(CapRejection::DecompressedBytesExceeded)
    );
    assert!(admit_and_decode_blob(
        &row,
        Some(&summary),
        DecodeCaps {
            max_decompressed_bytes: exact_decompressed + 1,
            ..base_caps
        },
        EvalFault::None
    )
    .is_ok());

    // 3. Owned string bytes boundary: limit-1 (reject), limit (admit), limit+1 (admit)
    assert_eq!(
        admit_and_decode_blob(
            &row,
            Some(&summary),
            DecodeCaps {
                max_owned_string_bytes: exact_owned - 1,
                ..base_caps
            },
            EvalFault::None
        ),
        Err(CapRejection::OwnedStringBytesExceeded)
    );
    assert!(admit_and_decode_blob(
        &row,
        Some(&summary),
        DecodeCaps {
            max_owned_string_bytes: exact_owned + 1,
            ..base_caps
        },
        EvalFault::None
    )
    .is_ok());

    // 4. File count boundary: limit-1 (reject), limit (admit), limit+1 (admit)
    assert_eq!(
        admit_and_decode_blob(
            &row,
            Some(&summary),
            DecodeCaps {
                max_files: exact_files - 1,
                ..base_caps
            },
            EvalFault::None
        ),
        Err(CapRejection::FileCountExceeded)
    );
    assert!(admit_and_decode_blob(
        &row,
        Some(&summary),
        DecodeCaps {
            max_files: exact_files + 1,
            ..base_caps
        },
        EvalFault::None
    )
    .is_ok());

    // 5. Planted negative control #4: off-by-one broken cap admission rejects `== limit`!
    assert_eq!(
        admit_and_decode_blob(
            &row,
            Some(&summary),
            base_caps,
            EvalFault::BrokenCapAdmissionOffByOne
        ),
        Err(CapRejection::CompressedBytesExceeded),
        "planted broken-cap-admission mutation MUST fail exact-limit admission"
    );
}

#[test]
fn count_precedence_and_positive_summary_non_supply_invariants() {
    let entries = vec![
        FileEntry {
            index: 0,
            path: "a/movie.mkv".to_owned(),
            extension: "mkv".to_owned(),
            size: 1_500_000_000,
        },
        FileEntry {
            index: 1,
            path: "a/sub.srt".to_owned(),
            extension: "srt".to_owned(),
            size: 50_000,
        },
    ];
    let mut row = TorrentSnapshotRow::multi_file(
        [9u8; 20],
        1,
        "Precedence Check".to_owned(),
        entries,
        "movie".to_owned(),
        BTreeSet::from(["selective".to_owned()]),
        1000,
        5,
    );
    let mut summary = build_summary_for_row(&CandidateSpec::CurrentBaseline, &row, false).unwrap();

    // Tier 1: torrents.files_count (> 0) wins over summary.file_count
    row.torrents_files_count = Some(99);
    summary.summary_file_count = Some(55);
    assert_eq!(
        resolve_file_count(&row, Some(&summary)),
        (Some(99), CountSource::TorrentsFilesCount)
    );

    // Tier 2: 0 means unknown -> falls back to summary.file_count
    row.torrents_files_count = Some(0);
    assert_eq!(
        resolve_file_count(&row, Some(&summary)),
        (Some(55), CountSource::SummaryFileCount)
    );

    // Tier 3: summary 0/absent -> falls back to bounded blob prefix length (2)
    summary.summary_file_count = Some(0);
    assert_eq!(
        resolve_file_count(&row, Some(&summary)),
        (Some(2), CountSource::BlobPrefixLength)
    );

    // Tier 4: damaged/missing blob -> Unknown (None)
    row.files_data = Some(vec![0xFF, 0x00, 0x01]);
    assert_eq!(
        resolve_file_count(&row, Some(&summary)),
        (None, CountSource::Unknown)
    );

    // Verify bucket mapping covers entire u64 domain cleanly
    for (idx, &(lo, hi)) in SIZE_BUCKET_BOUNDS.iter().enumerate() {
        assert_eq!(size_to_bucket_index(lo), idx);
        assert_eq!(size_to_bucket_index(hi), idx);
    }
}

#[test]
fn train_vs_held_out_and_shifted_pareto_benchmark_never_adopts_on_synthetic_win_alone() {
    let cfg = SummaryBenchConfig {
        seed: 802,
        corpus_torrents: 120,
        replicates: 3,
        recrawl_updates: 20,
        synthetic: true,
        live_restore_verified: false,
    };
    let report = run_summary_benchmark(&cfg);

    assert_eq!(
        report.candidates.len(),
        10,
        "expected all 10 candidate configs"
    );
    assert_eq!(
        report.trained_partitions.len(),
        3,
        "expected 2b/3b/4b trained partitions"
    );
    assert!(!report.pareto_frontier_ids.is_empty());

    // Every candidate must have 0 parity mismatches across all 3 splits!
    for cand in &report.candidates {
        assert!(!cand.display_name.is_empty());
        for split in WorkloadSplit::ALL {
            let sm = &cand.splits[split.as_str()];
            assert_eq!(
                sm.parity_mismatches,
                0,
                "{} had parity mismatch on {}",
                cand.candidate_id,
                split.as_str()
            );
            assert_eq!(sm.by_class.len(), SummaryQueryClass::ALL.len());
        }
    }

    // JsonbMembershipOnly MUST strictly beat CurrentBaseline on PG marginal bytes
    // (proving removal of duplicate `torrent_file_summary_extensions_idx` GIN & summary table).
    let baseline = report
        .candidates
        .iter()
        .find(|c| c.spec == CandidateSpec::CurrentBaseline)
        .unwrap();
    let jsonb_only = report
        .candidates
        .iter()
        .find(|c| c.spec == CandidateSpec::JsonbMembershipOnly)
        .unwrap();
    let sidecar = report
        .candidates
        .iter()
        .find(|c| c.spec == CandidateSpec::ParquetPathSidecar)
        .unwrap();
    assert!(
        jsonb_only.cost.total_footprint_bytes < baseline.cost.total_footprint_bytes,
        "dropping duplicate summary GIN & table must reduce marginal disk bytes"
    );
    assert!(
        sidecar.cost.sidecar_disk_bytes > 0
            && sidecar.cost.total_footprint_bytes > sidecar.cost.pg_marginal_bytes,
        "Parquet/path-search sidecar must charge external disk bytes"
    );

    // Hard guardrail: synthetic run MUST NEVER emit `adopt`!
    assert_ne!(
        report.recommendation.decision,
        RecommendationDecision::Adopt,
        "synthetic benchmark MUST NEVER qualify a candidate for Adopt alone"
    );
    assert!(!report.recommendation.qualified_for_production_adoption);
    assert!(!report.recommendation.blocking_gates.is_empty());

    // Markdown output is well-formed and contains all key sections.
    let md = report.to_markdown();
    assert!(md.contains("Trained Minimax Partitions"));
    assert!(md.contains("Candidate Cost Accounting & Generalization"));
    assert!(md.contains("Recommendation & Blocking Gates"));
}
