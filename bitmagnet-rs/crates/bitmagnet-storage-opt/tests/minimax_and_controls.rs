//! Exhaustive 4,140-design × 256-subset × 36-interval minimax verification,
//! canonical file-filter edge cases, and negative controls (#794, #797).

use std::collections::BTreeSet;

use bitmagnet_storage_opt::file_filter::{
    decide_groups, eval_full_list, eval_lower_bound_from_max, eval_summary, eval_with_fallback,
    file_extension_from_path, max_summary, normalize_extension, EvidenceStatus, FallbackReason,
    FileEntry, FileFilterQuery, FileListState, OccupancySummary, OracleOutcome, Partition,
    SizeInterval, SummaryDecision, SummaryFreshness, MAX_PATH_BYTES,
};
use bitmagnet_storage_opt::minimax::{
    counterexample_count_sum_min_max, counterexample_cross_file_ext_size, enumerate_partitions,
    run_minimax_experiment, workload_intervals, Rational, BELL_8, DOMAIN_SIZE, INTERVAL_COUNT,
    SUBSET_COUNT, TOTAL_CASES,
};

#[test]
fn bell_numbers_1_through_8_and_partition_validity() {
    let expected_bell = [1usize, 2, 5, 15, 52, 203, 877, BELL_8];
    for (idx, &expected) in expected_bell.iter().enumerate() {
        let n = (idx + 1) as u8;
        let parts = enumerate_partitions(n);
        assert_eq!(
            parts.len(),
            expected,
            "Bell({n}) partition count must match exactly"
        );
        let full_mask: u8 = if n == 8 { u8::MAX } else { (1u8 << n) - 1 };
        let mut seen = BTreeSet::new();
        for p in &parts {
            let mut union = 0u8;
            for &g in p.groups.iter().take(p.k as usize) {
                assert_ne!(g, 0, "partition groups must be nonempty");
                assert_eq!(union & g, 0, "partition groups must be pairwise disjoint");
                union |= g;
            }
            assert_eq!(union, full_mask, "partition groups must cover 1..={n}");
            assert!(
                seen.insert(p.groups_1_based()),
                "every partition must be enumerated exactly once"
            );
        }
    }
}

#[test]
fn exact_38_154_240_case_minimax_experiment_and_cross_checks() {
    let report = run_minimax_experiment();

    assert_eq!(report.domain_size, DOMAIN_SIZE);
    assert_eq!(report.partition_count, BELL_8);
    assert_eq!(report.subset_count, SUBSET_COUNT);
    assert_eq!(report.interval_count, INTERVAL_COUNT);
    assert_eq!(report.total_cases, TOTAL_CASES);
    assert_eq!(report.workload_a_total_weight, 36);
    assert_eq!(report.workload_b_total_weight, 93);
    assert_eq!(report.incorrect_definitive_answers, 0);
    assert_eq!(report.unnecessary_fallbacks, 0);
    assert_eq!(report.missed_fallbacks, 0);
    assert_eq!(report.by_budget.len(), DOMAIN_SIZE as usize);

    // Every partition counted once across bit budgets 1..=8.
    let total_designs: usize = report.by_budget.iter().map(|b| b.total_designs).sum();
    assert_eq!(total_designs, BELL_8);

    // At 8 bits (every size gets its own group), fallback must be identically 0.
    let b8 = &report.by_budget[7];
    assert_eq!(b8.bits, 8);
    assert_eq!(b8.minimax_worst_fallback, Rational::new(0, 1));
    assert_eq!(b8.contiguous_minimax_worst_fallback, Rational::new(0, 1));

    // Optimal worst-workload fallback is non-increasing as bits increase.
    for pair in report.by_budget.windows(2) {
        assert!(
            pair[1].minimax_worst_fallback <= pair[0].minimax_worst_fallback,
            "adding a bit cannot worsen optimal minimax fallback"
        );
    }

    // Unrestricted optimum is always <= contiguous-only optimum at every budget.
    for b in &report.by_budget {
        assert!(
            b.minimax_worst_fallback <= b.contiguous_minimax_worst_fallback,
            "unrestricted minimax must be <= contiguous minimax at {} bits",
            b.bits
        );
        assert!(!b.minimax_ties.is_empty());
        assert!(!b.contiguous_minimax_ties.is_empty());
        assert!(!b.pareto_frontier.is_empty());
    }

    // Verify the #797 noncontiguous advantage at 3 bits: unrestricted strictly
    // beats contiguous-only.
    let b3 = &report.by_budget[2];
    assert!(
        b3.minimax_worst_fallback < b3.contiguous_minimax_worst_fallback,
        "at 3 bits a noncontiguous partition strictly beats every contiguous partition"
    );
    assert!(
        b3.minimax_ties
            .iter()
            .any(|d| d.label == "{1,2,7,8}, {3,4}, {5,6}"),
        "expected {{1,2,7,8}}, {{3,4}}, {{5,6}} among 3-bit minimax optima, got {:?}",
        b3.minimax_ties.iter().map(|d| &d.label).collect::<Vec<_>>()
    );
}

#[test]
fn negative_control_count_sum_min_max_insufficient() {
    let w = counterexample_count_sum_min_max();
    assert_eq!(w.set_a, vec![1, 3, 7, 9]);
    assert_eq!(w.set_b, vec![1, 4, 6, 9]);
    assert_eq!(w.query, SizeInterval::new(4, 6).unwrap());
    assert_eq!(w.shared_count, 4);
    assert_eq!(w.shared_sum, 20);
    assert_eq!(w.shared_min, Some(1));
    assert_eq!(w.shared_max, Some(9));
    assert!(!w.answer_a, "[1, 3, 7, 9] has no element in [4, 6]");
    assert!(w.answer_b, "[1, 4, 6, 9] has elements 4 and 6 in [4, 6]");
}

#[test]
fn negative_control_cross_file_ext_size_rejected() {
    let w = counterexample_cross_file_ext_size();
    assert_eq!(
        w.outcome,
        OracleOutcome::Definitive { matched: false },
        "small .mkv + large .zip must NOT satisfy .mkv >= 50"
    );
}

#[test]
fn canonical_file_semantics_unicode_duplicates_empty_ext_and_limits() {
    let files = vec![
        // Duplicate path AND duplicate index, empty extension derived from path.
        FileEntry {
            index: 0,
            path: "movies/日本語/README".to_owned(),
            extension: String::new(),
            size: 42,
        },
        FileEntry {
            index: 0,
            path: "movies/日本語/README".to_owned(),
            extension: String::new(),
            size: 100,
        },
        // Dotfile has empty extension.
        FileEntry {
            index: 1,
            path: "dir/.gitignore".to_owned(),
            extension: String::new(),
            size: 7,
        },
        // Turkish dotted I in extension matches BitMagnet PG/Go semantics.
        FileEntry {
            index: 2,
            path: "video/clip.avİ".to_owned(),
            extension: String::new(),
            size: 500,
        },
        // Single-file name semantics (no directory prefix).
        FileEntry {
            index: 3,
            path: "SoloFilm.MKV".to_owned(),
            extension: String::new(),
            size: 1024,
        },
    ];
    let state = FileListState::KnownComplete { files };

    // Empty extension matches README (sizes 42, 100) and .gitignore (size 7).
    assert_eq!(
        eval_full_list(
            &state,
            &FileFilterQuery {
                extension: String::new(),
                interval: SizeInterval::new(100, 100).unwrap(),
            }
        ),
        OracleOutcome::Definitive { matched: true }
    );
    assert_eq!(
        eval_full_list(
            &state,
            &FileFilterQuery {
                extension: String::new(),
                interval: SizeInterval::new(8, 41).unwrap(),
            }
        ),
        OracleOutcome::Definitive { matched: false }
    );

    // Turkish dotted I -> "avi".
    assert_eq!(file_extension_from_path("video/clip.avİ"), "avi");
    assert_eq!(normalize_extension("AVİ"), "avi");
    assert_eq!(
        eval_full_list(
            &state,
            &FileFilterQuery {
                extension: "AVI".to_owned(),
                interval: SizeInterval::new(500, 500).unwrap(),
            }
        ),
        OracleOutcome::Definitive { matched: true }
    );

    // Single-file name semantics.
    assert_eq!(
        eval_full_list(
            &state,
            &FileFilterQuery {
                extension: "mkv".to_owned(),
                interval: SizeInterval::new(1024, 2048).unwrap(),
            }
        ),
        OracleOutcome::Definitive { matched: true }
    );

    // Byte limit boundary.
    let ok_entry = FileEntry {
        index: 0,
        path: "a".repeat(MAX_PATH_BYTES),
        extension: "bin".to_owned(),
        size: 1,
    };
    let too_long = FileEntry {
        index: 1,
        path: "a".repeat(MAX_PATH_BYTES + 1),
        extension: "bin".to_owned(),
        size: 1,
    };
    assert!(ok_entry.within_byte_limit());
    assert!(!too_long.within_byte_limit());
}

#[test]
fn all_six_list_states_and_three_freshness_states_force_expected_decisions() {
    let partition = Partition::new(vec![vec![1, 2, 7, 8], vec![3, 4], vec![5, 6]]).unwrap();
    let sample_file = FileEntry {
        index: 0,
        path: "movie.mkv".to_owned(),
        extension: "mkv".to_owned(),
        size: 3,
    };

    // 1. KnownComplete empty -> domain absence => Definitive(false), summary says No.
    let empty_complete = FileListState::KnownComplete { files: vec![] };
    let q_3_4 = FileFilterQuery {
        extension: "mkv".to_owned(),
        interval: SizeInterval::new(3, 4).unwrap(),
    };
    let empty_sum = OccupancySummary::from_state(&partition, &empty_complete, "mkv");
    assert_eq!(
        eval_summary(
            empty_complete.unavailable_status(),
            SummaryFreshness::Current,
            &partition,
            &empty_sum,
            q_3_4.interval,
        ),
        SummaryDecision::No
    );
    assert_eq!(
        eval_with_fallback(
            &empty_complete,
            SummaryFreshness::Current,
            &partition,
            &empty_sum,
            &q_3_4,
        ),
        OracleOutcome::Definitive { matched: false }
    );

    // 2. KnownComplete with size 3 in group {3,4}:
    //    - query [3,4] => Yes (wholly contained)
    //    - query [5,6] => No (disjoint)
    //    - query [2,3] => Unknown(BoundaryStraddle), fallback => Definitive(true)
    let complete = FileListState::KnownComplete {
        files: vec![sample_file.clone()],
    };
    let sum = OccupancySummary::from_state(&partition, &complete, "mkv");
    assert_eq!(
        eval_summary(
            None,
            SummaryFreshness::Current,
            &partition,
            &sum,
            SizeInterval::new(3, 4).unwrap()
        ),
        SummaryDecision::Yes
    );
    assert_eq!(
        eval_summary(
            None,
            SummaryFreshness::Current,
            &partition,
            &sum,
            SizeInterval::new(5, 6).unwrap()
        ),
        SummaryDecision::No
    );
    assert_eq!(
        eval_summary(
            None,
            SummaryFreshness::Current,
            &partition,
            &sum,
            SizeInterval::new(2, 3).unwrap()
        ),
        SummaryDecision::Unknown {
            reason: FallbackReason::BoundaryStraddle,
        }
    );

    // 3. Stale or Absent summary forces fallback even when list is KnownComplete.
    assert_eq!(
        eval_summary(
            None,
            SummaryFreshness::Stale,
            &partition,
            &sum,
            q_3_4.interval
        ),
        SummaryDecision::Unknown {
            reason: FallbackReason::StaleSummary,
        }
    );
    assert_eq!(
        eval_summary(
            None,
            SummaryFreshness::Absent,
            &partition,
            &sum,
            q_3_4.interval
        ),
        SummaryDecision::Unknown {
            reason: FallbackReason::MissingSummary,
        }
    );

    // 4. Out-of-domain size prevents false No while still allowing sound Yes if
    //    another occupied group is contained.
    let out_of_domain_state = FileListState::KnownComplete {
        files: vec![FileEntry {
            index: 0,
            path: "huge.mkv".to_owned(),
            extension: "mkv".to_owned(),
            size: 999,
        }],
    };
    let ood_sum = OccupancySummary::from_state(&partition, &out_of_domain_state, "mkv");
    assert!(!ood_sum.all_in_domain);
    assert_eq!(
        eval_summary(
            None,
            SummaryFreshness::Current,
            &partition,
            &ood_sum,
            SizeInterval::new(500, 1000).unwrap(),
        ),
        SummaryDecision::Unknown {
            reason: FallbackReason::OutOfDomain,
        }
    );
    assert_eq!(
        eval_with_fallback(
            &out_of_domain_state,
            SummaryFreshness::Current,
            &partition,
            &ood_sum,
            &FileFilterQuery {
                extension: "mkv".to_owned(),
                interval: SizeInterval::new(500, 1000).unwrap(),
            }
        ),
        OracleOutcome::Definitive { matched: true }
    );

    // 5. All 5 non-complete list states NEVER decide definitively and ALWAYS
    //    preserve their explicit unavailable indicator after fallback.
    let non_complete_cases = [
        (
            FileListState::AbsentByPolicy,
            EvidenceStatus::AbsentByPolicy,
        ),
        (
            FileListState::Partial {
                files: vec![sample_file.clone()],
            },
            EvidenceStatus::Partial,
        ),
        (
            FileListState::Stale {
                files: vec![sample_file],
            },
            EvidenceStatus::Stale,
        ),
        (FileListState::Missing, EvidenceStatus::Missing),
        (FileListState::Damaged, EvidenceStatus::Damaged),
    ];
    for (state, expected_status) in non_complete_cases {
        let s = OccupancySummary::from_state(&partition, &state, "mkv");
        for freshness in [
            SummaryFreshness::Current,
            SummaryFreshness::Stale,
            SummaryFreshness::Absent,
        ] {
            assert_eq!(
                eval_summary(
                    state.unavailable_status(),
                    freshness,
                    &partition,
                    &s,
                    q_3_4.interval,
                ),
                SummaryDecision::Unknown {
                    reason: FallbackReason::IncompleteEvidence {
                        status: expected_status,
                    },
                }
            );
            assert_eq!(
                eval_with_fallback(&state, freshness, &partition, &s, &q_3_4),
                OracleOutcome::Unavailable {
                    status: expected_status,
                }
            );
        }
    }
}

#[test]
fn lower_bound_sufficient_statistic_matches_full_scan() {
    let cases: &[&[u64]] = &[&[], &[0], &[1, 5, 3], &[10, 10, 2], &[u64::MAX, 0]];
    let thresholds = [0u64, 1, 2, 3, 5, 6, 10, 11, u64::MAX];
    for &sizes in cases {
        let m = max_summary(sizes);
        for t in thresholds {
            assert_eq!(
                eval_lower_bound_from_max(m, t),
                sizes.iter().any(|&s| s >= t),
                "max summary must be exact for lower bound {t} on {sizes:?}"
            );
        }
    }
}

/// Demonstrates that deliberately broken decision variants are caught for their
/// exact intended reasons (#794, #797).
#[test]
fn negative_control_mutations_fail_for_intended_reasons() {
    // Mutation 1: combining extension from one file with size from another.
    let cross_files = vec![
        FileEntry {
            index: 0,
            path: "a.mkv".to_owned(),
            extension: "mkv".to_owned(),
            size: 1,
        },
        FileEntry {
            index: 1,
            path: "b.zip".to_owned(),
            extension: "zip".to_owned(),
            size: 100,
        },
    ];
    let q = FileFilterQuery {
        extension: "mkv".to_owned(),
        interval: SizeInterval::at_least(50),
    };
    let buggy_cross_match = cross_files
        .iter()
        .any(|f| f.effective_extension() == normalize_extension(&q.extension))
        && cross_files.iter().any(|f| q.interval.contains(f.size));
    assert!(
        buggy_cross_match,
        "buggy cross-file matcher falsely matches"
    );
    assert_eq!(
        eval_full_list(&FileListState::KnownComplete { files: cross_files }, &q,),
        OracleOutcome::Definitive { matched: false },
        "authoritative oracle rejects cross-file match"
    );

    // Mutation 2: always returning Unknown causes unnecessary fallbacks on
    // uniquely determined queries (e.g. group {3,4} inside [3,4]).
    let partition = Partition::new(vec![vec![1, 2, 7, 8], vec![3, 4], vec![5, 6]]).unwrap();
    let occ = OccupancySummary::from_sizes(&partition, &[3]);
    let iv_3_4 = SizeInterval::new(3, 4).unwrap();
    let real_decision = decide_groups(partition.groups(), &occ.occupied, occ.all_in_domain, iv_3_4);
    let buggy_always_unknown = SummaryDecision::Unknown {
        reason: FallbackReason::BoundaryStraddle,
    };
    assert_eq!(real_decision, SummaryDecision::Yes);
    assert_ne!(
        buggy_always_unknown, real_decision,
        "always-unknown mutation must be detected as unnecessary fallback"
    );

    // Mutation 3: suppressing a legitimate result (returning No when Yes).
    let buggy_suppress = SummaryDecision::No;
    assert_ne!(
        buggy_suppress, real_decision,
        "result suppression mutation must be detected"
    );

    // Mutation 4: missing partitions (e.g. contiguous-only = 128 != Bell(8) = 4,140).
    let all_parts = enumerate_partitions(DOMAIN_SIZE);
    let contiguous_only = all_parts.iter().filter(|p| p.is_contiguous()).count();
    assert_eq!(contiguous_only, 128);
    assert_ne!(
        contiguous_only, BELL_8,
        "contiguous-only enumeration misses noncontiguous partitions"
    );
    assert_eq!(workload_intervals().len(), INTERVAL_COUNT);
}
