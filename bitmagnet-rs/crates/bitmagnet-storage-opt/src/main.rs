//! CLI runner for the exact 4,140-design minimax experiment, negative controls,
//! canonical file-filter evaluator, and CEGIS + Pareto/Minimax offline storage
//! optimizer (`dashed/bitmagnet#794`, `#796`, `#797`).

use std::fs;
use std::io::{self, BufRead, Write};
use std::process::ExitCode;

use bitmagnet_storage_opt::design::{CalibrationProfile, StorageDesign};
use bitmagnet_storage_opt::file_filter::{
    decide_groups, eval_full_list, eval_guarded_bitmask, eval_lower_bound_from_max, eval_summary,
    eval_two_files_same_file, eval_with_fallback, file_extension_from_path, file_matches,
    max_summary, normalize_extension, sizes_for_extension, FileFilterQuery, FileListState,
    OccupancySummary, OracleOutcome, Partition, SizeInterval, SummaryDecision, SummaryFreshness,
    MAX_PATH_BYTES,
};
use bitmagnet_storage_opt::manifest::{
    run_storage_optimization, OptimizationRunConfig, OPTIMIZER_MANIFEST_SCHEMA_VERSION,
};
use bitmagnet_storage_opt::minimax::{
    counterexample_count_sum_min_max, counterexample_cross_file_ext_size, run_minimax_experiment,
    BELL_8, INTERVAL_COUNT, SUBSET_COUNT, TOTAL_CASES,
};
use bitmagnet_storage_opt::optimizer::{
    ConstraintSpec, NormalizationBaseline, OptimizationPolicy, WorkloadMix,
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
        "optimizer_manifest_schema": OPTIMIZER_MANIFEST_SCHEMA_VERSION,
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

fn flag_value<'a>(args: &'a [String], name: &str) -> Option<&'a str> {
    args.windows(2)
        .find(|pair| pair[0] == name)
        .map(|pair| pair[1].as_str())
}

fn run_optimize(args: &[String]) -> Result<(), String> {
    let policy_name = flag_value(args, "--policy").unwrap_or("balanced-minimax");
    let profile_name = flag_value(args, "--profile").unwrap_or("default");
    let inventory_path = flag_value(args, "--inventory");
    let benchmark_path = flag_value(args, "--benchmark");
    let max_disk_override = flag_value(args, "--max-disk-bytes")
        .map(|raw| {
            raw.parse::<u64>()
                .map_err(|err| format!("invalid --max-disk-bytes {raw:?}: {err}"))
        })
        .transpose()?;
    let with_z3 = args.iter().any(|a| a == "--with-z3");
    let as_json = args.iter().any(|a| a == "--json");

    let profile = match (inventory_path, benchmark_path) {
        (Some(inv_p), Some(bench_p)) => {
            let inv_text = fs::read_to_string(inv_p)
                .map_err(|err| format!("read inventory {inv_p}: {err}"))?;
            let bench_text = fs::read_to_string(bench_p)
                .map_err(|err| format!("read benchmark {bench_p}: {err}"))?;
            CalibrationProfile::from_bench_json(&inv_text, &bench_text)?
        }
        (Some(_), None) | (None, Some(_)) => {
            return Err("both --inventory and --benchmark must be provided together".to_owned());
        }
        (None, None) => match profile_name {
            "default" => CalibrationProfile::default_pilot(),
            "tight-disk" => CalibrationProfile::tight_disk_pilot(),
            "baseline-favorable" => CalibrationProfile::baseline_favorable_pilot(),
            other => {
                return Err(format!(
                    "unknown --profile {other:?}; expected default, tight-disk, or baseline-favorable"
                ));
            }
        },
    };

    let baseline_design = StorageDesign::current_layout_baseline();
    let baseline_metrics = profile.evaluate_design(&baseline_design);
    let norm = NormalizationBaseline::from_metrics(&baseline_metrics);

    let mut constraints = ConstraintSpec {
        max_total_disk_bytes: max_disk_override,
        max_peak_disk_bytes: None,
        max_p95_us_by_class: std::collections::BTreeMap::new(),
        max_p99_us_by_class: std::collections::BTreeMap::new(),
        max_memory_mib: None,
        max_wal_bytes_per_commit: None,
        min_ingest_ops_per_sec: None,
        min_query_ops_per_sec: None,
        max_freshness_lag_ms: None,
    };

    let policy = match policy_name {
        "disk-budget" => {
            if constraints.max_total_disk_bytes.is_none() {
                constraints.max_total_disk_bytes =
                    Some(baseline_metrics.disk.total_persistent_bytes().hi);
            }
            OptimizationPolicy::DiskBudgetWithGoals {
                constraints,
                baseline: norm,
            }
        }
        "min-disk" => {
            constraints.max_p95_us_by_class.insert(
                "same_file_size_range".to_owned(),
                baseline_metrics
                    .latencies_us
                    .get("same_file_size_range")
                    .map_or(250_000, |l| l.p95_us.hi),
            );
            OptimizationPolicy::MinDiskUnderLimits {
                constraints,
                baseline: norm,
            }
        }
        "balanced-minimax" => OptimizationPolicy::BalancedMinimax {
            constraints,
            mixes: WorkloadMix::default_mixes(),
            baseline: norm,
        },
        other => {
            return Err(format!(
                "unknown --policy {other:?}; expected disk-budget, min-disk, or balanced-minimax"
            ));
        }
    };

    let mut replay_parts = vec![
        "cargo run -p bitmagnet-storage-opt -- optimize".to_owned(),
        format!("--policy {policy_name}"),
    ];
    if let (Some(inv_p), Some(bench_p)) = (inventory_path, benchmark_path) {
        replay_parts.push(format!("--inventory {inv_p}"));
        replay_parts.push(format!("--benchmark {bench_p}"));
    } else {
        replay_parts.push(format!("--profile {profile_name}"));
    }
    if let Some(budget) = max_disk_override {
        replay_parts.push(format!("--max-disk-bytes {budget}"));
    }
    if with_z3 {
        replay_parts.push("--with-z3".to_owned());
    }
    if as_json {
        replay_parts.push("--json".to_owned());
    }

    let run_cfg = OptimizationRunConfig {
        replay_command: replay_parts.join(" "),
        run_z3_cross_check: with_z3,
        ..OptimizationRunConfig::default()
    };

    let manifest = run_storage_optimization(&profile, &policy, &run_cfg)?;
    if as_json {
        let text = serde_json::to_string_pretty(&manifest)
            .map_err(|err| format!("serialize manifest: {err}"))?;
        println!("{text}");
    } else {
        print!("{}", manifest.to_markdown());
    }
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
        Some("optimize") => match run_optimize(&args[1..]) {
            Ok(()) => ExitCode::SUCCESS,
            Err(err) => {
                eprintln!("{err}");
                ExitCode::FAILURE
            }
        },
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
                "unknown subcommand {other:?}; expected `minimax [--json]`, `optimize [--policy ...] [--profile ...] [--with-z3] [--json]`, `controls`, or `eval`"
            );
            ExitCode::FAILURE
        }
    }
}
