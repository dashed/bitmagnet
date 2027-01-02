//! Conforming Rust ↔ Lean 4 executable oracle differential testing with Ephyra
//! (`dashed/bitmagnet#794`, `#797`).
//!
//! Compares the production Rust canonical evaluator in `bitmagnet_storage_opt::file_filter`
//! against the executable Lean 4 specification built from
//! `bitmagnet-lean/Bitmagnet/StorageOpt/FileFilter.lean` + `Conformance/FileFilter.lean`.
//!
//! ```sh
//! (cd bitmagnet-lean && lake build file-filter-oracle)
//! BITMAGNET_LEAN_FILE_FILTER_ORACLE=$PWD/bitmagnet-lean/.lake/build/bin/file-filter-oracle \
//!   cargo test -p bitmagnet-storage-opt --test lean_file_filter -- --ignored --nocapture
//! ```

use std::io::{BufRead, BufReader, Write};
use std::ops::ControlFlow;
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};

use bitmagnet_campaign::prelude::{gens, Config, Gen, GenExt, Source};
use bitmagnet_campaign::{assert_seen, Refusal, Seen};
use bitmagnet_storage_opt::file_filter::{
    eval_full_list, eval_summary, eval_with_fallback, FallbackReason, FileEntry, FileFilterQuery,
    FileListState, OccupancySummary, OracleOutcome, Partition, SizeInterval, SummaryDecision,
    SummaryFreshness,
};
use serde_json::{json, Value};

#[derive(Debug, Clone)]
struct GeneratedCase {
    state: FileListState,
    freshness: SummaryFreshness,
    groups: Vec<Vec<u64>>,
    query: FileFilterQuery,
}

struct LeanFileFilterOracle {
    child: Child,
    stdin: ChildStdin,
    stdout: BufReader<ChildStdout>,
}

impl LeanFileFilterOracle {
    fn start() -> Self {
        let program = std::env::var("BITMAGNET_LEAN_FILE_FILTER_ORACLE").expect(
            "BITMAGNET_LEAN_FILE_FILTER_ORACLE must point to the `file-filter-oracle` binary built by `lake build`",
        );
        let mut child = Command::new(&program)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap_or_else(|err| panic!("failed to start Lean oracle {program}: {err}"));
        let stdin = child.stdin.take().expect("piped stdin");
        let stdout = BufReader::new(child.stdout.take().expect("piped stdout"));
        Self {
            child,
            stdin,
            stdout,
        }
    }

    fn evaluate(&mut self, case: &GeneratedCase) -> Value {
        let request = json!({
            "state": case.state,
            "freshness": case.freshness,
            "groups": case.groups,
            "query": case.query,
        });
        writeln!(self.stdin, "{request}").expect("write request to Lean oracle");
        self.stdin.flush().expect("flush Lean oracle stdin");
        let mut line = String::new();
        let n = self
            .stdout
            .read_line(&mut line)
            .expect("read response from Lean oracle");
        assert!(n > 0, "Lean oracle exited unexpectedly without replying");
        serde_json::from_str(&line)
            .unwrap_or_else(|err| panic!("Lean oracle emitted invalid JSON {line:?}: {err}"))
    }
}

impl Drop for LeanFileFilterOracle {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn gen_extension(src: &mut Source) -> String {
    const EXTS: &[&str] = &["", "mkv", "MKV", "zip", "avİ", "mp4", "txt", "bin"];
    let idx = gens::int(0..EXTS.len()).generate(src);
    EXTS[idx].to_owned()
}

fn gen_path(src: &mut Source) -> String {
    const PATHS: &[&str] = &[
        "movie.mkv",
        "dir/clip.avİ",
        "日本語/README",
        "dir/.gitignore",
        "a..mkv",
        "archive/big.zip",
        "solo.MP4",
        "nested/dup.mkv",
        "plainfile",
        "docs/notes.txt",
    ];
    let idx = gens::int(0..PATHS.len()).generate(src);
    PATHS[idx].to_owned()
}

fn gen_file_entry(src: &mut Source) -> FileEntry {
    // Allow duplicate indices (0..3), duplicate paths, empty stored extensions,
    // in-domain sizes (1..=8), and out-of-domain sizes (0, 9, 50, 100).
    let index = gens::int(0..3u32).generate(src);
    let path = gen_path(src);
    let stored_ext_present = gens::bool().generate(src);
    let extension = if stored_ext_present {
        gen_extension(src)
    } else {
        String::new()
    };
    const SIZES: &[u64] = &[0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 50, 100];
    let size = SIZES[gens::int(0..SIZES.len()).generate(src)];
    FileEntry {
        index,
        path,
        extension,
        size,
    }
}

fn gen_files(src: &mut Source) -> Vec<FileEntry> {
    let len = gens::int(0..6usize).generate(src);
    let mut files = Vec::with_capacity(len);
    for _ in 0..len {
        files.push(gen_file_entry(src));
    }
    files
}

fn gen_partition_groups(src: &mut Source) -> Vec<Vec<u64>> {
    // Generate a random valid partition of {1..=8} (contiguous or noncontiguous).
    let k = gens::int(1..=6usize).generate(src);
    let mut raw: Vec<Vec<u64>> = vec![Vec::new(); k];
    for elem in 1..=8u64 {
        let bucket = gens::int(0..k).generate(src);
        raw[bucket].push(elem);
    }
    raw.into_iter().filter(|g| !g.is_empty()).collect()
}

fn gen_case(src: &mut Source) -> GeneratedCase {
    // Bias toward KnownComplete (50%) so all summary branches trigger heavily,
    // while covering all 5 non-complete states thoroughly (10% each).
    let state_roll = gens::int(0..10usize).generate(src);
    let state = match state_roll {
        0..=4 => FileListState::KnownComplete {
            files: gen_files(src),
        },
        5 => FileListState::AbsentByPolicy,
        6 => FileListState::Partial {
            files: gen_files(src),
        },
        7 => FileListState::Stale {
            files: gen_files(src),
        },
        8 => FileListState::Missing,
        _ => FileListState::Damaged,
    };

    let freshness = match gens::int(0..10usize).generate(src) {
        0..=5 => SummaryFreshness::Current,
        6..=7 => SummaryFreshness::Stale,
        _ => SummaryFreshness::Absent,
    };

    let groups = gen_partition_groups(src);

    let a = gens::int(1..=9u64).generate(src);
    let b = gens::int(1..=9u64).generate(src);
    let (min, max) = if a <= b { (a, b) } else { (b, a) };
    let query = FileFilterQuery {
        extension: gen_extension(src),
        interval: SizeInterval::new(min, max).expect("min <= max"),
    };

    GeneratedCase {
        state,
        freshness,
        groups,
        query,
    }
}

fn shrink_case(
    case: &GeneratedCase,
    emit: &mut dyn FnMut(GeneratedCase) -> ControlFlow<()>,
) -> ControlFlow<()> {
    match &case.state {
        FileListState::KnownComplete { files } if !files.is_empty() => {
            for i in 0..files.len() {
                let mut smaller = files.clone();
                smaller.remove(i);
                let mut next = case.clone();
                next.state = FileListState::KnownComplete { files: smaller };
                emit(next)?;
            }
        }
        FileListState::Partial { files } if !files.is_empty() => {
            let mut next = case.clone();
            next.state = FileListState::Partial { files: Vec::new() };
            emit(next)?;
        }
        FileListState::Stale { files } if !files.is_empty() => {
            let mut next = case.clone();
            next.state = FileListState::Stale { files: Vec::new() };
            emit(next)?;
        }
        _ => {}
    }
    if case.groups.len() > 1 {
        let mut next = case.clone();
        next.groups = vec![(1..=8).collect()];
        emit(next)?;
    }
    ControlFlow::Continue(())
}

fn evaluate_rust(case: &GeneratedCase) -> (Value, Seen) {
    let partition = Partition::new(case.groups.clone()).expect("generated partition is valid");
    let summary = OccupancySummary::from_state(&partition, &case.state, &case.query.extension);
    let full = eval_full_list(&case.state, &case.query);
    let decision = eval_summary(
        case.state.unavailable_status(),
        case.freshness,
        &partition,
        &summary,
        case.query.interval,
    );
    let combined = eval_with_fallback(
        &case.state,
        case.freshness,
        &partition,
        &summary,
        &case.query,
    );

    let mut seen = Seen::nothing();
    match decision {
        SummaryDecision::Yes => seen.mark(true, "summary decided yes"),
        SummaryDecision::No => seen.mark(true, "summary decided no"),
        SummaryDecision::Unknown { reason } => match reason {
            FallbackReason::BoundaryStraddle => seen.mark(true, "fallback on boundary straddle"),
            FallbackReason::StaleSummary => seen.mark(true, "fallback on stale summary"),
            FallbackReason::MissingSummary => seen.mark(true, "fallback on missing summary"),
            FallbackReason::OutOfDomain => seen.mark(true, "fallback on out of domain size"),
            FallbackReason::IncompleteEvidence { status } => {
                seen.mark(true, format!("fallback on incomplete evidence {status:?}"));
            }
        },
    }
    match full {
        OracleOutcome::Definitive { matched: true } => seen.mark(true, "full list definitive true"),
        OracleOutcome::Definitive { matched: false } => {
            seen.mark(true, "full list definitive false");
        }
        OracleOutcome::Unavailable { .. } => seen.mark(true, "full list unavailable"),
    }
    if let FileListState::KnownComplete { files } = &case.state {
        seen.mark(files.is_empty(), "empty known complete list");
        seen.mark(
            files.iter().any(|f| !f.path.is_ascii()),
            "unicode path evaluated",
        );
        seen.mark(case.query.extension.is_empty(), "empty extension queried");
    }

    let response = json!({
        "full_list": full,
        "occupancy": summary.occupied,
        "all_in_domain": summary.all_in_domain,
        "summary_decision": decision,
        "with_fallback": combined,
    });
    (response, seen)
}

#[test]
#[ignore = "needs BITMAGNET_LEAN_FILE_FILTER_ORACLE built by `cd bitmagnet-lean && lake build file-filter-oracle`"]
fn rust_file_filter_conforms_to_lean_oracle() {
    let mut oracle = LeanFileFilterOracle::start();
    let config = Config::default()
        .name("storage_opt_file_filter_lean")
        .seed(20_261_224)
        .tests(2_000)
        .no_regressions();

    let generator = gen_case.with_shrink(shrink_case);
    let report = bitmagnet_campaign::run(&config, generator, |case| {
        let (rust_out, seen) = evaluate_rust(&case);
        let lean_out = oracle.evaluate(&case);

        if rust_out != lean_out {
            return Err(Refusal::new(
                "Rust file-filter decision diverged from Lean 4 oracle",
                format!("case={case:?}\nrust={rust_out}\nlean={lean_out}"),
            ));
        }

        // Exact fallback invariant must hold on both sides simultaneously.
        if rust_out["with_fallback"] != rust_out["full_list"] {
            return Err(Refusal::new(
                "fallback outcome disagreed with full-list oracle",
                format!("case={case:?}\noutput={rust_out}"),
            ));
        }

        Ok(seen)
    });

    assert_seen(
        &report,
        [
            ("summary decided yes", 1),
            ("summary decided no", 1),
            ("fallback on boundary straddle", 1),
            ("fallback on stale summary", 1),
            ("fallback on missing summary", 1),
            ("fallback on out of domain size", 1),
            ("fallback on incomplete evidence AbsentByPolicy", 1),
            ("fallback on incomplete evidence Partial", 1),
            ("fallback on incomplete evidence Stale", 1),
            ("fallback on incomplete evidence Missing", 1),
            ("fallback on incomplete evidence Damaged", 1),
            ("full list definitive true", 1),
            ("full list definitive false", 1),
            ("full list unavailable", 1),
            ("empty known complete list", 1),
            ("unicode path evaluated", 1),
            ("empty extension queried", 1),
        ],
    );
    assert_eq!((report.tests, report.iterations), (2_000, 2_000));
    assert!(!report.stopped_by_budget && report.discarded == 0);
}
