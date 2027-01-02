//! CLI runner for the exact 4,140-design minimax experiment, negative controls,
//! and canonical file-filter evaluator (`dashed/bitmagnet#794`, `#797`).

use std::io::{self, BufRead, Write};
use std::process::ExitCode;

use bitmagnet_storage_opt::file_filter::{
    decide_groups, eval_full_list, eval_guarded_bitmask, eval_lower_bound_from_max, eval_summary,
    eval_two_files_same_file, eval_with_fallback, file_extension_from_path, file_matches,
    max_summary, normalize_extension, sizes_for_extension, FileFilterQuery, FileListState,
    OccupancySummary, OracleOutcome, Partition, SizeInterval, SummaryDecision, SummaryFreshness,
    MAX_PATH_BYTES,
};
use bitmagnet_storage_opt::minimax::{
    counterexample_count_sum_min_max, counterexample_cross_file_ext_size, run_minimax_experiment,
    BELL_8, INTERVAL_COUNT, SUBSET_COUNT, TOTAL_CASES,
};
use serde::{Deserialize, Serialize};

#[derive(Debug, Deserialize)]
struct EvalRequest {
    state: FileListState,
    freshness: SummaryFreshness,
    groups: Vec<Vec<u64>>,
    query: FileFilterQuery,
}

#[derive(Debug, Serialize)]
struct EvalResponse {
    full_list: OracleOutcome,
    occupancy: Vec<bool>,
    all_in_domain: bool,
    summary_decision: SummaryDecision,
    with_fallback: OracleOutcome,
    max_size: Option<u64>,
    lower_bound_match: bool,
    normalized_extension: String,
    paths_within_limit: bool,
}

fn run_eval_stdin() -> Result<(), String> {
    let stdin = io::stdin();
    let mut stdout = io::stdout().lock();
    for line in stdin.lock().lines() {
        let line = line.map_err(|err| format!("read stdin: {err}"))?;
        if line.trim().is_empty() {
            continue;
        }
        let req: EvalRequest =
            serde_json::from_str(&line).map_err(|err| format!("invalid JSON request: {err}"))?;
        let partition = Partition::new(req.groups)
            .ok_or_else(|| "invalid partition: empty or overlapping groups".to_owned())?;
        let summary = OccupancySummary::from_state(&partition, &req.state, &req.query.extension);
        let full_list = eval_full_list(&req.state, &req.query);
        let summary_decision = eval_summary(
            req.state.unavailable_status(),
            req.freshness,
            &partition,
            &summary,
            req.query.interval,
        );
        let with_fallback =
            eval_with_fallback(&req.state, req.freshness, &partition, &summary, &req.query);
        let (max_size, paths_within_limit) = match &req.state {
            FileListState::KnownComplete { files } => {
                let sizes = sizes_for_extension(files, &req.query.extension);
                let _ = file_extension_from_path(files.first().map_or("", |f| f.path.as_str()));
                let _ = files.first().map(|f| file_matches(f, &req.query));
                let within = files
                    .iter()
                    .all(|f| f.within_byte_limit() && f.path.len() <= MAX_PATH_BYTES);
                (max_summary(&sizes), within)
            }
            _ => (None, true),
        };
        let _ = decide_groups(
            partition.groups(),
            &summary.occupied,
            summary.all_in_domain,
            req.query.interval,
        );
        let lower_bound_match = eval_lower_bound_from_max(max_size, req.query.interval.min);
        let response = EvalResponse {
            full_list,
            occupancy: summary.occupied,
            all_in_domain: summary.all_in_domain,
            summary_decision,
            with_fallback,
            max_size,
            lower_bound_match,
            normalized_extension: normalize_extension(&req.query.extension),
            paths_within_limit,
        };
        let encoded =
            serde_json::to_string(&response).map_err(|err| format!("serialize response: {err}"))?;
        writeln!(stdout, "{encoded}").map_err(|err| format!("write stdout: {err}"))?;
        stdout
            .flush()
            .map_err(|err| format!("flush stdout: {err}"))?;
    }
    Ok(())
}

fn run_controls() -> Result<(), String> {
    let w1 = counterexample_count_sum_min_max();
    let w2 = counterexample_cross_file_ext_size();
    let singleton = SizeInterval::singleton(4);
    let _ = eval_two_files_same_file(1, 1, 2, 100, 1, SizeInterval::at_least(50));
    let _ = eval_guarded_bitmask(None, SummaryFreshness::Current, &[0xFF; 8], 1, 1, 1);
    let payload = serde_json::json!({
        "count_sum_min_max": w1,
        "cross_file_ext_size": w2,
        "singleton_4_contains_4": singleton.contains(4),
        "constants": {
            "bell_8": BELL_8,
            "subset_count": SUBSET_COUNT,
            "interval_count": INTERVAL_COUNT,
            "total_cases": TOTAL_CASES,
        }
    });
    println!(
        "{}",
        serde_json::to_string_pretty(&payload).map_err(|err| format!("serialize: {err}"))?
    );
    Ok(())
}

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match args.first().map(String::as_str) {
        None | Some("minimax") => {
            let report = run_minimax_experiment();
            let as_json = args.iter().any(|a| a == "--json");
            if as_json {
                match serde_json::to_string_pretty(&report) {
                    Ok(text) => println!("{text}"),
                    Err(err) => {
                        eprintln!("failed to serialize report: {err}");
                        return ExitCode::FAILURE;
                    }
                }
            } else {
                print!("{}", report.to_markdown());
            }
            ExitCode::SUCCESS
        }
        Some("controls") => match run_controls() {
            Ok(()) => ExitCode::SUCCESS,
            Err(err) => {
                eprintln!("{err}");
                ExitCode::FAILURE
            }
        },
        Some("eval") => match run_eval_stdin() {
            Ok(()) => ExitCode::SUCCESS,
            Err(err) => {
                eprintln!("{err}");
                ExitCode::FAILURE
            }
        },
        Some(other) => {
            eprintln!(
                "unknown subcommand {other:?}; expected `minimax [--json]`, `controls`, or `eval`"
            );
            ExitCode::FAILURE
        }
    }
}
