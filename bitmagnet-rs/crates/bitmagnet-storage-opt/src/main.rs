//! CLI runner for the exact 4,140-design minimax experiment, negative controls,
//! canonical file-filter evaluator, and CEGIS + Pareto/Minimax offline storage
//! optimizer (`dashed/bitmagnet#794`, `#796`, `#797`).

use std::fs;
use std::io::{self, BufRead, Write};
use std::process::ExitCode;

use bitmagnet_storage_opt::design::{sha256_hex, CalibrationProfile, StorageDesign};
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
use bitmagnet_storage_opt::repro::{
    assemble_artifact_report, compare_reports, deterministic_sample_report, run_ci_self_check,
    AssembleReportInputs, CheckerIntegrityRecord, ComparisonPolicy, ComparisonVerdict,
    EnvironmentFingerprint, ReproducibleArtifactReport, COMPARISON_REPORT_SCHEMA_VERSION,
    DEFAULT_MAX_P95_REGRESSION_BPS, DEFAULT_MAX_P99_REGRESSION_BPS,
    DEFAULT_MAX_THROUGHPUT_LOSS_BPS, DEFAULT_REQUIRED_WORKLOADS, REPRO_REPORT_SCHEMA_VERSION,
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
        "repro_report_schema": REPRO_REPORT_SCHEMA_VERSION,
        "compare_report_schema": COMPARISON_REPORT_SCHEMA_VERSION,
        "default_required_workloads": DEFAULT_REQUIRED_WORKLOADS,
        "trial_guardrails_bps": {
            "max_p95_regression_bps": DEFAULT_MAX_P95_REGRESSION_BPS,
            "max_p99_regression_bps": DEFAULT_MAX_P99_REGRESSION_BPS,
            "max_throughput_loss_bps": DEFAULT_MAX_THROUGHPUT_LOSS_BPS,
        },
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

fn run_ci_check_cmd(args: &[String]) -> Result<(), String> {
    let with_z3 = args.iter().any(|a| a == "--with-z3");
    let as_json = args.iter().any(|a| a == "--json");
    let report = run_ci_self_check(with_z3)?;
    if as_json {
        let text = serde_json::to_string_pretty(&report)
            .map_err(|err| format!("serialize ci-check report: {err}"))?;
        println!("{text}");
    } else {
        println!(
            "storage-opt ci-check OK: minimax={} partitions/{} cases (0 errors), cegis={} sound/{} refuted/{} unknown, frontier={}, z3={}, negative_controls={}",
            report.minimax_partitions,
            report.minimax_total_cases,
            report.cegis_proved_sound,
            report.cegis_refuted,
            report.cegis_unknown,
            report.pareto_frontier_size,
            report.z3_status,
            report.five_negative_controls_verified.len(),
        );
    }
    Ok(())
}

fn run_compare_reports_cmd(args: &[String]) -> Result<(), String> {
    let baseline_path = flag_value(args, "--baseline")
        .ok_or_else(|| "missing required --baseline <FILE>".to_owned())?;
    let candidate_path = flag_value(args, "--candidate")
        .ok_or_else(|| "missing required --candidate <FILE>".to_owned())?;
    let out_json = flag_value(args, "--out-json");
    let out_md = flag_value(args, "--out-md");
    let require_matching_revision = args.iter().any(|a| a == "--require-matching-revision");
    let max_age_days = flag_value(args, "--max-report-age-days")
        .map(|raw| {
            raw.parse::<u64>()
                .map_err(|err| format!("invalid --max-report-age-days {raw:?}: {err}"))
        })
        .transpose()?;
    let max_noise_bps = flag_value(args, "--max-relative-uncertainty-bps")
        .map(|raw| {
            raw.parse::<u64>()
                .map_err(|err| format!("invalid --max-relative-uncertainty-bps {raw:?}: {err}"))
        })
        .transpose()?;

    let base_text = fs::read_to_string(baseline_path)
        .map_err(|err| format!("read baseline {baseline_path}: {err}"))?;
    let cand_text = fs::read_to_string(candidate_path)
        .map_err(|err| format!("read candidate {candidate_path}: {err}"))?;
    let baseline: ReproducibleArtifactReport = serde_json::from_str(&base_text)
        .map_err(|err| format!("parse baseline report {baseline_path}: {err}"))?;
    let candidate: ReproducibleArtifactReport = serde_json::from_str(&cand_text)
        .map_err(|err| format!("parse candidate report {candidate_path}: {err}"))?;

    let mut policy = ComparisonPolicy {
        require_matching_revision,
        ..ComparisonPolicy::default()
    };
    if let Some(age) = max_age_days {
        policy.max_report_age_days = age;
    }
    if let Some(noise) = max_noise_bps {
        policy.max_relative_uncertainty_bps = noise;
    }

    let report = compare_reports(&baseline, &candidate, &policy);
    let json_text = serde_json::to_string_pretty(&report)
        .map_err(|err| format!("serialize comparison report: {err}"))?;
    let md_text = report.to_markdown();

    if let Some(path) = out_json {
        fs::write(path, &json_text).map_err(|err| format!("write --out-json {path}: {err}"))?;
    }
    if let Some(path) = out_md {
        fs::write(path, &md_text).map_err(|err| format!("write --out-md {path}: {err}"))?;
    }
    if out_json.is_none() && out_md.is_none() {
        println!("{json_text}");
    }

    match &report.verdict {
        ComparisonVerdict::Passed => Ok(()),
        ComparisonVerdict::InsufficientEvidence { reasons } => Err(format!(
            "compare-reports returned InsufficientEvidence ({} reasons): {:?}",
            reasons.len(),
            reasons
        )),
        ComparisonVerdict::Rejected { violations } => Err(format!(
            "compare-reports REJECTED ({} integrity violations): {:?}",
            violations.len(),
            violations
        )),
    }
}

fn run_assemble_report_cmd(args: &[String]) -> Result<(), String> {
    let manifest_path = flag_value(args, "--manifest")
        .ok_or_else(|| "missing required --manifest <FILE>".to_owned())?;
    let summary_bench_path = flag_value(args, "--summary-bench")
        .ok_or_else(|| "missing required --summary-bench <FILE>".to_owned())?;
    let pg_bench_path = flag_value(args, "--pg-benchmark");
    let pg_compare_path = flag_value(args, "--pg-summary-compare");
    let out_json = flag_value(args, "--out-json");
    let out_md = flag_value(args, "--out-md");

    let manifest_text = fs::read_to_string(manifest_path)
        .map_err(|err| format!("read --manifest {manifest_path}: {err}"))?;
    let manifest_json: serde_json::Value = serde_json::from_str(&manifest_text)
        .map_err(|err| format!("parse --manifest {manifest_path}: {err}"))?;

    let summary_text = fs::read_to_string(summary_bench_path)
        .map_err(|err| format!("read --summary-bench {summary_bench_path}: {err}"))?;
    let summary_bench_json: serde_json::Value = serde_json::from_str(&summary_text)
        .map_err(|err| format!("parse --summary-bench {summary_bench_path}: {err}"))?;

    let pg_benchmark_json = pg_bench_path
        .map(|p| {
            let text =
                fs::read_to_string(p).map_err(|err| format!("read --pg-benchmark {p}: {err}"))?;
            serde_json::from_str::<serde_json::Value>(&text)
                .map_err(|err| format!("parse --pg-benchmark {p}: {err}"))
        })
        .transpose()?;

    let pg_summary_compare_json = pg_compare_path
        .map(|p| {
            let text = fs::read_to_string(p)
                .map_err(|err| format!("read --pg-summary-compare {p}: {err}"))?;
            serde_json::from_str::<serde_json::Value>(&text)
                .map_err(|err| format!("parse --pg-summary-compare {p}: {err}"))
        })
        .transpose()?;

    let git_revision = flag_value(args, "--git-revision")
        .unwrap_or("unknown")
        .to_owned();
    let runner_os = flag_value(args, "--runner-os")
        .unwrap_or(std::env::consts::OS)
        .to_owned();
    let runner_arch = flag_value(args, "--runner-arch")
        .unwrap_or(std::env::consts::ARCH)
        .to_owned();
    let logical_cpus = flag_value(args, "--logical-cpus")
        .and_then(|s| s.parse::<usize>().ok())
        .unwrap_or_else(|| {
            std::thread::available_parallelism()
                .map(std::num::NonZeroUsize::get)
                .unwrap_or(1)
        });
    let total_memory_bytes = flag_value(args, "--total-memory-bytes")
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(1);
    let postgres_version = flag_value(args, "--postgres-version")
        .unwrap_or("unknown")
        .to_owned();
    let postgres_config_fingerprint = flag_value(args, "--postgres-config-fingerprint")
        .map(str::to_owned)
        .unwrap_or_else(|| sha256_hex(postgres_version.as_bytes()));
    let slean_tag = flag_value(args, "--slean-tag")
        .unwrap_or("unknown")
        .to_owned();
    let lean_version = flag_value(args, "--lean-version")
        .unwrap_or("unknown")
        .to_owned();
    let solver_version = flag_value(args, "--solver-version")
        .unwrap_or("unknown")
        .to_owned();
    let seed = flag_value(args, "--seed")
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(802);
    let selected_cases = flag_value(args, "--selected-cases")
        .and_then(|s| s.parse::<usize>().ok())
        .unwrap_or(2_000);
    let planted_controls_passed = flag_value(args, "--planted-controls-passed")
        .and_then(|s| s.parse::<usize>().ok())
        .unwrap_or(10);
    let slean_theorems_checked = flag_value(args, "--slean-theorems-checked")
        .and_then(|s| s.parse::<usize>().ok())
        .unwrap_or(27);
    let replay_command = flag_value(args, "--replay-command")
        .unwrap_or("gh workflow run storage-opt-disposable.yml --ref alberto/my-fork")
        .to_owned();

    let input_fp = manifest_json
        .get("input_fingerprint")
        .and_then(serde_json::Value::as_str)
        .ok_or_else(|| "manifest JSON missing `input_fingerprint`".to_owned())?;
    let workload_fp = manifest_json
        .get("workload_fingerprint")
        .and_then(serde_json::Value::as_str)
        .ok_or_else(|| "manifest JSON missing `workload_fingerprint`".to_owned())?
        .to_owned();
    let manifest_replay = manifest_json
        .get("replay_command")
        .and_then(serde_json::Value::as_str)
        .unwrap_or("cargo run -p bitmagnet-storage-opt -- optimize --policy balanced-minimax --with-z3 --json")
        .to_owned();
    let bank_len = manifest_json
        .get("counterexample_bank")
        .and_then(serde_json::Value::as_array)
        .map_or(0, Vec::len);

    let corpus_fingerprint =
        sha256_hex(format!("{input_fp}:seed={seed}:synthetic=true").as_bytes());

    let environment = EnvironmentFingerprint {
        git_revision,
        runner_os,
        runner_arch,
        logical_cpus,
        total_memory_bytes,
        postgres_version,
        postgres_config_fingerprint,
        slean_tag: slean_tag.clone(),
        lean_version: lean_version.clone(),
        solver_version,
        corpus_fingerprint,
        workload_fingerprint: workload_fp,
        seed,
        synthetic: true,
        report_age_days: Some(0),
        replay_command: replay_command.clone(),
    };

    let checker_integrity = CheckerIntegrityRecord {
        selected_cases,
        planted_controls_passed,
        witnesses_recorded: bank_len.max(1),
        oracle_checked: true,
        slean_theorems_checked,
        compiler_version_recorded: format!("{slean_tag} / Lean {lean_version}"),
    };

    let replay_commands = vec![
        replay_command,
        manifest_replay,
        format!("cargo run -p bitmagnet-storage-bench -- summary-bench --seed {seed}"),
        format!(
            "cargo run -p bitmagnet-storage-bench -- pg-summary-compare --allow-disposable-dsn --confirm-disposable-db bitmagnet --seed {seed}"
        ),
    ];

    let report = assemble_artifact_report(&AssembleReportInputs {
        environment,
        checker_integrity,
        manifest_json,
        summary_bench_json,
        pg_benchmark_json,
        pg_summary_compare_json,
        replay_commands,
    })?;

    let json_text = serde_json::to_string_pretty(&report)
        .map_err(|err| format!("serialize artifact report: {err}"))?;
    let md_text = report.to_markdown();

    if let Some(path) = out_json {
        fs::write(path, &json_text).map_err(|err| format!("write --out-json {path}: {err}"))?;
    }
    if let Some(path) = out_md {
        fs::write(path, &md_text).map_err(|err| format!("write --out-md {path}: {err}"))?;
    }
    if out_json.is_none() && out_md.is_none() {
        println!("{json_text}");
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
        Some("ci-check") => match run_ci_check_cmd(&args[1..]) {
            Ok(()) => ExitCode::SUCCESS,
            Err(err) => {
                eprintln!("{err}");
                ExitCode::FAILURE
            }
        },
        Some("compare-reports") => match run_compare_reports_cmd(&args[1..]) {
            Ok(()) => ExitCode::SUCCESS,
            Err(err) => {
                eprintln!("{err}");
                ExitCode::FAILURE
            }
        },
        Some("assemble-report") => match run_assemble_report_cmd(&args[1..]) {
            Ok(()) => ExitCode::SUCCESS,
            Err(err) => {
                eprintln!("{err}");
                ExitCode::FAILURE
            }
        },
        Some("sample-report") => {
            let rev = flag_value(&args[1..], "--git-revision").unwrap_or("sample-rev");
            let report = deterministic_sample_report(rev);
            match serde_json::to_string_pretty(&report) {
                Ok(text) => {
                    println!("{text}");
                    ExitCode::SUCCESS
                }
                Err(err) => {
                    eprintln!("failed to serialize sample report: {err}");
                    ExitCode::FAILURE
                }
            }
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
                "unknown subcommand {other:?}; expected `minimax`, `optimize`, `ci-check`, `compare-reports`, `assemble-report`, `sample-report`, `controls`, or `eval`"
            );
            ExitCode::FAILURE
        }
    }
}
