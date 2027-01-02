//! Command-line interface for `bitmagnet-storage-bench` (#795).
//!
//! Exposes:
//! - `inventory`: Command 1 — strictly read-only snapshot storage footprint inventory
//! - `benchmark` (alias `smoke`): Command 2 — repeatable disposable-restore benchmark &
//!   deterministic synthetic smoke workload
//! - `validate`: Fail-closed validation of saved inventory or benchmark JSON artifacts
//! - `reconcile`: Compare a fresh inventory JSON artifact against historical baselines

use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Duration;

use anyhow::{bail, Context, Result};
use bitmagnet_db::{connect, DbConfig};
use clap::{Args, Parser, Subcommand, ValueEnum};

use crate::adaptive_bench::{run_adaptive_benchmark, AdaptiveBenchConfig};
use crate::benchmark::{inspect_target_database, run_benchmark, BenchmarkMode, BenchmarkOptions};
use crate::internal_keys::{evaluate_key_representations, KeyCorpusProfile};
use crate::inventory::{run_inventory, InventoryOptions};
use crate::pg_summary_compare::run_pg_candidate_comparison;
use crate::reconcile::compare_against_historical_baselines;
use crate::safety::{check_pre_connect, verify_disposable_target, DisposableGuardConfig};
use crate::schema::{BenchmarkReport, CacheState, InventoryReport, SidecarKind};
use crate::summary_bench::{run_summary_benchmark, SummaryBenchConfig};
use crate::validation::{validate_benchmark_report, validate_inventory_report};
use crate::workload::WorkloadTargets;

/// Offline storage footprint inventory (read-only snapshot) and repeatable
/// disposable-restore benchmark + deterministic smoke workload harness (#795).
#[derive(Debug, Parser)]
#[command(name = "bitmagnet-storage-bench", version, about)]
pub struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Command 1: strictly read-only snapshot storage footprint inventory.
    Inventory(InventoryArgs),
    /// Command 2: repeatable disposable-restore benchmark & deterministic smoke workload.
    #[command(alias = "smoke")]
    Benchmark(BenchmarkArgs),
    /// Fail-closed validation of an inventory or benchmark JSON report.
    Validate(ValidateArgs),
    /// Reconcile a fresh inventory JSON report against historical deployment baselines.
    Reconcile(ReconcileArgs),
    /// Run the #802 physical file-summary candidate benchmark (train vs held-out vs shifted + Pareto).
    SummaryBench(SummaryBenchArgs),
    /// Run live disposable PostgreSQL footprint & EXPLAIN comparison across file-summary candidates (#802).
    PgSummaryCompare(PgSummaryCompareArgs),
    /// Run the #808 offline narrower internal keys cost & tradeoff evaluator.
    InternalKeysEval(InternalKeysEvalArgs),
    /// Run the #807 offline adaptive file-list encoding and data placement evaluator.
    AdaptiveBench(AdaptiveBenchArgs),
}

#[derive(Debug, Clone, Copy, ValueEnum)]
enum CliCacheState {
    Unknown,
    Cold,
    Warm,
    Mixed,
}

impl From<CliCacheState> for CacheState {
    fn from(value: CliCacheState) -> Self {
        match value {
            CliCacheState::Unknown => Self::Unknown,
            CliCacheState::Cold => Self::Cold,
            CliCacheState::Warm => Self::Warm,
            CliCacheState::Mixed => Self::Mixed,
        }
    }
}

#[derive(Debug, Clone, Copy, ValueEnum)]
enum CliBenchmarkMode {
    Smoke,
    Replay,
}

impl From<CliBenchmarkMode> for BenchmarkMode {
    fn from(value: CliBenchmarkMode) -> Self {
        match value {
            CliBenchmarkMode::Smoke => Self::Smoke,
            CliBenchmarkMode::Replay => Self::Replay,
        }
    }
}

#[derive(Debug, Args)]
struct InventoryArgs {
    /// PostgreSQL DSN for the read-only snapshot (falls back to BITMAGNET_POSTGRES_* env).
    #[arg(long, env = "BITMAGNET_POSTGRES_DSN")]
    dsn: Option<String>,
    /// Output JSON path (prints to stdout when omitted).
    #[arg(long)]
    out: Option<PathBuf>,
    /// Mark this snapshot as synthetic (explicitly labeled in JSON output).
    #[arg(long, default_value_t = false)]
    synthetic: bool,
    /// Optional RNG seed associated with a synthetic snapshot.
    #[arg(long)]
    seed: Option<u64>,
    /// Cache state label to record in metadata.
    #[arg(long, value_enum, default_value_t = CliCacheState::Unknown)]
    cache_state: CliCacheState,
    /// Enabled search backends to record (repeatable, e.g. --search-backend postgres --search-backend parquet).
    #[arg(long = "search-backend", default_values_t = vec!["postgres".to_owned()])]
    search_backends: Vec<String>,
    /// Optional sidecar directory to measure read-only, formatted as `kind=path`
    /// where kind is tantivy|parquet|pathsearch|other (repeatable).
    #[arg(long = "sidecar-dir")]
    sidecar_dirs: Vec<String>,
    /// Optional explicit git revision label.
    #[arg(long)]
    git_revision: Option<String>,
    /// Optional fixed RFC-3339 timestamp for deterministic output comparison.
    #[arg(long)]
    deterministic_timestamp: Option<String>,
    /// Read-only snapshot query timeout in seconds.
    #[arg(long, default_value_t = 300)]
    timeout_secs: u64,
}

#[derive(Debug, Args)]
struct BenchmarkArgs {
    /// PostgreSQL DSN for the disposable restore (falls back to BITMAGNET_POSTGRES_* env).
    #[arg(long, env = "BITMAGNET_POSTGRES_DSN")]
    dsn: Option<String>,
    /// Benchmark mode: `smoke` seeds a deterministic synthetic corpus; `replay` queries an existing disposable restore.
    #[arg(long, value_enum, default_value_t = CliBenchmarkMode::Smoke)]
    mode: CliBenchmarkMode,
    /// Required safety opt-in confirming the target DSN is a disposable database.
    #[arg(long, default_value_t = false)]
    allow_disposable_dsn: bool,
    /// Optional exact database name confirmation when the disposable DB lacks a disposable name/comment marker.
    #[arg(long)]
    confirm_disposable_db: Option<String>,
    /// Optional exact Goose migration head required on the target database.
    #[arg(long)]
    expected_goose_version: Option<i64>,
    /// Deterministic RNG seed for synthetic smoke generation and live writes.
    #[arg(long, default_value_t = 795)]
    seed: u64,
    /// Number of synthetic torrents to seed in `smoke` mode (minimum 24).
    #[arg(long, default_value_t = 200)]
    smoke_torrents: usize,
    /// Number of cold-labeled repeated runs per query class.
    #[arg(long, default_value_t = 1)]
    cold_runs: usize,
    /// Number of warm-labeled repeated runs per query class.
    #[arg(long, default_value_t = 3)]
    warm_runs: usize,
    /// Also run a warm phase with concurrent writes, deletes, and catchup reads.
    #[arg(long, default_value_t = false)]
    concurrent_writes: bool,
    /// Per-query statement timeout in seconds.
    #[arg(long, default_value_t = 30)]
    query_timeout_secs: u64,
    /// Directory where raw `EXPLAIN (ANALYZE, BUFFERS, WAL, FORMAT JSON)` files are preserved.
    #[arg(long)]
    explain_dir: Option<PathBuf>,
    /// Optional sanitized workload targets JSON file for `replay` mode.
    #[arg(long)]
    targets_file: Option<PathBuf>,
    /// Optional sidecar directory `kind=path` to include in post-run inventory.
    #[arg(long = "sidecar-dir")]
    sidecar_dirs: Vec<String>,
    /// Enabled search backends to record.
    #[arg(long = "search-backend", default_values_t = vec!["postgres".to_owned()])]
    search_backends: Vec<String>,
    /// Optional explicit git revision label.
    #[arg(long)]
    git_revision: Option<String>,
    /// Optional fixed RFC-3339 timestamp for deterministic output comparison.
    #[arg(long)]
    deterministic_timestamp: Option<String>,
    /// Output JSON path (prints to stdout when omitted).
    #[arg(long)]
    out: Option<PathBuf>,
    /// Fail closed if any individual query class records a query error or timeout.
    #[arg(long, default_value_t = true)]
    fail_on_query_errors: bool,
}

#[derive(Debug, Clone, Copy, ValueEnum)]
enum ReportKind {
    Inventory,
    Benchmark,
}

#[derive(Debug, Args)]
struct ValidateArgs {
    /// Report type to validate fail-closed.
    #[arg(long, value_enum)]
    kind: ReportKind,
    /// Path to JSON report file.
    #[arg(long)]
    input: PathBuf,
    /// Fail if a benchmark report recorded any query errors or timeouts.
    #[arg(long, default_value_t = true)]
    fail_on_query_errors: bool,
}

#[derive(Debug, Args)]
struct ReconcileArgs {
    /// Path to a fresh inventory JSON report produced by `inventory`.
    #[arg(long)]
    input: PathBuf,
    /// Output JSON path (prints to stdout when omitted).
    #[arg(long)]
    out: Option<PathBuf>,
}

#[derive(Debug, Args)]
struct SummaryBenchArgs {
    /// Deterministic RNG seed.
    #[arg(long, default_value_t = 802)]
    seed: u64,
    /// Number of torrents per split (Train, HeldOut, ShiftedDistribution).
    #[arg(long, default_value_t = 240)]
    corpus_torrents: usize,
    /// Number of repeated measurement replicates per split.
    #[arg(long, default_value_t = 5)]
    replicates: usize,
    /// Number of recrawl maintenance updates applied per candidate.
    #[arg(long, default_value_t = 40)]
    recrawl_updates: usize,
    /// Optional JSON output path (prints JSON to stdout when neither --out nor --markdown is set).
    #[arg(long)]
    out: Option<PathBuf>,
    /// Optional Markdown summary output path.
    #[arg(long)]
    markdown: Option<PathBuf>,
}

#[derive(Debug, Args)]
struct PgSummaryCompareArgs {
    /// PostgreSQL DSN for the disposable database (falls back to BITMAGNET_POSTGRES_DSN).
    #[arg(long, env = "BITMAGNET_POSTGRES_DSN")]
    dsn: Option<String>,
    /// Required safety opt-in confirming the target DSN is a disposable database.
    #[arg(long, default_value_t = false)]
    allow_disposable_dsn: bool,
    /// Optional exact database name confirmation when the disposable DB lacks a marker.
    #[arg(long)]
    confirm_disposable_db: Option<String>,
    /// Deterministic RNG seed.
    #[arg(long, default_value_t = 802)]
    seed: u64,
    /// Number of torrents to seed into isolated disposable `bench802_*` tables.
    #[arg(long, default_value_t = 96)]
    corpus_torrents: usize,
    /// Per-query statement timeout in seconds.
    #[arg(long, default_value_t = 30)]
    timeout_secs: u64,
    /// Output JSON path (prints to stdout when omitted).
    #[arg(long)]
    out: Option<PathBuf>,
}

#[derive(Debug, Clone, Copy, ValueEnum)]
enum CliKeyProfile {
    Pre801Legacy,
    Post804Primary48m,
    Post804Compact20m,
}

#[derive(Debug, Args)]
struct InternalKeysEvalArgs {
    /// Corpus profile to evaluate.
    #[arg(long, value_enum, default_value_t = CliKeyProfile::Post804Primary48m)]
    profile: CliKeyProfile,
    /// Output JSON path (prints to stdout when omitted).
    #[arg(long)]
    out: Option<PathBuf>,
}

#[derive(Debug, Args)]
struct AdaptiveBenchArgs {
    /// Deterministic RNG seed.
    #[arg(long, default_value_t = 807)]
    seed: u64,
    /// Number of training torrents used to train shared ZSTD dictionaries.
    #[arg(long, default_value_t = 240)]
    train_torrents: usize,
    /// Number of unseen evaluation torrents measured across all codecs and placements.
    #[arg(long, default_value_t = 320)]
    eval_torrents: usize,
    /// Maximum shared dictionary size in bytes.
    #[arg(long, default_value_t = 32_768)]
    dict_max_bytes: usize,
    /// Repeated decode/paging measurement replicates.
    #[arg(long, default_value_t = 5)]
    replicates: usize,
    /// Output JSON path (prints to stdout when omitted).
    #[arg(long)]
    out: Option<PathBuf>,
}

/// Runs the parsed CLI command and returns a process [`ExitCode`].
pub async fn run_cli(cli: Cli) -> ExitCode {
    match execute(cli).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("error: {err:#}");
            ExitCode::FAILURE
        }
    }
}

async fn execute(cli: Cli) -> Result<()> {
    match cli.command {
        Command::Inventory(args) => {
            let sidecar_dirs = parse_sidecar_specs(&args.sidecar_dirs)?;
            let pool = open_pool(args.dsn.as_deref()).await?;
            let opts = InventoryOptions {
                synthetic: args.synthetic,
                seed: args.seed,
                cache_state: args.cache_state.into(),
                enabled_search_backends: args.search_backends,
                sidecar_dirs,
                git_revision: args.git_revision,
                deterministic_timestamp: args.deterministic_timestamp,
                timeout: Duration::from_secs(args.timeout_secs.max(5)),
            };
            let report = run_inventory(&pool, &opts).await?;
            if let Err(errors) = validate_inventory_report(&report) {
                bail!("inventory validation failed: {}", errors.join("; "));
            }
            emit_json(&report, args.out.as_deref())
        }
        Command::Benchmark(args) => {
            let guard = DisposableGuardConfig {
                allow_disposable_dsn: args.allow_disposable_dsn,
                confirm_disposable_db: args.confirm_disposable_db,
                expected_goose_version: args.expected_goose_version,
            };
            check_pre_connect(&guard, args.dsn.as_deref())
                .context("disposable database pre-connect guard refused execution")?;
            let sidecar_dirs = parse_sidecar_specs(&args.sidecar_dirs)?;
            let targets_override = match &args.targets_file {
                Some(path) => {
                    let raw = std::fs::read_to_string(path).with_context(|| {
                        format!("read workload targets file {}", path.display())
                    })?;
                    let parsed: WorkloadTargets =
                        serde_json::from_str(&raw).context("parse workload targets JSON")?;
                    Some(parsed)
                }
                None => None,
            };
            let pool = open_pool(args.dsn.as_deref()).await?;
            let opts = BenchmarkOptions {
                mode: args.mode.into(),
                guard,
                seed: args.seed,
                smoke_torrents: args.smoke_torrents,
                cold_runs: args.cold_runs,
                warm_runs: args.warm_runs,
                concurrent_writes: args.concurrent_writes,
                query_timeout: Duration::from_secs(args.query_timeout_secs.max(5)),
                explain_dir: args.explain_dir,
                sidecar_dirs,
                enabled_search_backends: args.search_backends,
                git_revision: args.git_revision,
                deterministic_timestamp: args.deterministic_timestamp,
                include_post_inventory: true,
                fail_on_query_errors: args.fail_on_query_errors,
                targets_override,
            };
            let report = run_benchmark(&pool, &opts).await?;
            emit_json(&report, args.out.as_deref())
        }
        Command::Validate(args) => {
            let raw = std::fs::read_to_string(&args.input)
                .with_context(|| format!("read {}", args.input.display()))?;
            match args.kind {
                ReportKind::Inventory => {
                    let report: InventoryReport =
                        serde_json::from_str(&raw).context("parse InventoryReport JSON")?;
                    if let Err(errors) = validate_inventory_report(&report) {
                        bail!(
                            "inventory validation failed:\n  - {}",
                            errors.join("\n  - ")
                        );
                    }
                    println!(
                        "OK: inventory report valid ({} tables reconciled, grand_total_bytes={})",
                        report.reconciliation.tables_reconciled,
                        report.reconciliation.grand_total_bytes
                    );
                }
                ReportKind::Benchmark => {
                    let report: BenchmarkReport =
                        serde_json::from_str(&raw).context("parse BenchmarkReport JSON")?;
                    let v = validate_benchmark_report(&report, args.fail_on_query_errors);
                    if !v.passed {
                        bail!(
                            "benchmark validation failed:\n  - {}",
                            v.errors.join("\n  - ")
                        );
                    }
                    println!(
                        "OK: benchmark report valid ({} phases, synthetic={}, seed={})",
                        report.phases.len(),
                        report.synthetic,
                        report.seed
                    );
                }
            }
            Ok(())
        }
        Command::Reconcile(args) => {
            let raw = std::fs::read_to_string(&args.input)
                .with_context(|| format!("read {}", args.input.display()))?;
            let report: InventoryReport =
                serde_json::from_str(&raw).context("parse InventoryReport JSON")?;
            if let Err(errors) = validate_inventory_report(&report) {
                bail!(
                    "refusing to compare invalid inventory report: {}",
                    errors.join("; ")
                );
            }
            let comparison = compare_against_historical_baselines(&report);
            emit_json(&comparison, args.out.as_deref())
        }
        Command::SummaryBench(args) => {
            let cfg = SummaryBenchConfig {
                seed: args.seed,
                corpus_torrents: args.corpus_torrents,
                replicates: args.replicates,
                recrawl_updates: args.recrawl_updates,
                synthetic: true,
                live_restore_verified: false,
            };
            let report = run_summary_benchmark(&cfg);
            if let Some(md_path) = args.markdown.as_deref() {
                if let Some(parent) = md_path.parent().filter(|p| !p.as_os_str().is_empty()) {
                    std::fs::create_dir_all(parent)
                        .with_context(|| format!("create parent dir {}", parent.display()))?;
                }
                std::fs::write(md_path, report.to_markdown())
                    .with_context(|| format!("write markdown to {}", md_path.display()))?;
            }
            if args.out.is_some() || args.markdown.is_none() {
                emit_json(&report, args.out.as_deref())?;
            }
            Ok(())
        }
        Command::PgSummaryCompare(args) => {
            let guard = DisposableGuardConfig {
                allow_disposable_dsn: args.allow_disposable_dsn,
                confirm_disposable_db: args.confirm_disposable_db,
                expected_goose_version: None,
            };
            check_pre_connect(&guard, args.dsn.as_deref())
                .context("disposable database pre-connect guard refused execution")?;
            let pool = open_pool(args.dsn.as_deref()).await?;
            let timeout = Duration::from_secs(args.timeout_secs.max(5));
            let facts = inspect_target_database(&pool, timeout).await?;
            verify_disposable_target(&guard, &facts)
                .context("disposable database safety guard refused pg-summary-compare")?;
            let report =
                run_pg_candidate_comparison(&pool, args.seed, args.corpus_torrents, timeout)
                    .await?;
            emit_json(&report, args.out.as_deref())
        }
        Command::InternalKeysEval(args) => {
            let corpus = match args.profile {
                CliKeyProfile::Pre801Legacy => KeyCorpusProfile::pre_801_legacy(),
                CliKeyProfile::Post804Primary48m => {
                    KeyCorpusProfile::post_801_802_804_primary_48m()
                }
                CliKeyProfile::Post804Compact20m => {
                    KeyCorpusProfile::post_801_802_804_compact_20m()
                }
            };
            let report = evaluate_key_representations(&corpus);
            emit_json(&report, args.out.as_deref())
        }
        Command::AdaptiveBench(args) => {
            let cfg = AdaptiveBenchConfig {
                seed: args.seed,
                train_torrents: args.train_torrents,
                eval_torrents: args.eval_torrents,
                dict_max_bytes: args.dict_max_bytes,
                replicates: args.replicates,
                ..AdaptiveBenchConfig::default()
            };
            let report = run_adaptive_benchmark(&cfg)?;
            emit_json(&report, args.out.as_deref())
        }
    }
}

async fn open_pool(dsn: Option<&str>) -> Result<bitmagnet_db::PgPool> {
    let mut cfg = DbConfig::from_env().context("load PostgreSQL config")?;
    if let Some(url) = dsn.filter(|s| !s.is_empty()) {
        cfg.dsn = url.to_owned();
    }
    connect(&cfg).await.context("connect to PostgreSQL")
}

fn parse_sidecar_specs(raw: &[String]) -> Result<Vec<(SidecarKind, String)>> {
    let mut out = Vec::with_capacity(raw.len());
    for entry in raw {
        let Some((kind_str, path)) = entry.split_once('=') else {
            bail!(
                "invalid --sidecar-dir {entry:?}; expected kind=path (e.g. parquet=/data/parquet)"
            );
        };
        let kind: SidecarKind = kind_str.parse().map_err(|e: String| anyhow::anyhow!(e))?;
        if path.is_empty() {
            bail!("empty path in --sidecar-dir {entry:?}");
        }
        out.push((kind, path.to_owned()));
    }
    Ok(out)
}

fn emit_json<T: serde::Serialize>(value: &T, out: Option<&std::path::Path>) -> Result<()> {
    let json = serde_json::to_string_pretty(value).context("serialize JSON report")?;
    if let Some(path) = out {
        if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
            std::fs::create_dir_all(parent)
                .with_context(|| format!("create parent dir {}", parent.display()))?;
        }
        std::fs::write(path, format!("{json}\n"))
            .with_context(|| format!("write report to {}", path.display()))?;
    } else {
        println!("{json}");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_sidecar_specs_and_rejects_malformed() {
        let parsed = parse_sidecar_specs(&[
            "parquet=/tmp/pq".to_owned(),
            "pathsearch=/tmp/ps".to_owned(),
        ])
        .expect("valid sidecars");
        assert_eq!(parsed.len(), 2);
        assert_eq!(parsed[0].0, SidecarKind::Parquet);
        assert_eq!(parsed[1].0, SidecarKind::Pathsearch);

        assert!(parse_sidecar_specs(&["missing_equals".to_owned()]).is_err());
        assert!(parse_sidecar_specs(&["unknown=/tmp/x".to_owned()]).is_err());
        assert!(parse_sidecar_specs(&["parquet=".to_owned()]).is_err());
    }

    #[tokio::test]
    async fn cli_refuses_benchmark_without_disposable_flag() {
        let cli = Cli::try_parse_from([
            "bitmagnet-storage-bench",
            "benchmark",
            "--dsn",
            "postgres://postgres@localhost:5432/bitmagnet_prod",
        ])
        .expect("parse args");
        assert_eq!(run_cli(cli).await, ExitCode::FAILURE);
    }

    #[tokio::test]
    async fn cli_validate_passes_and_fails_closed_on_negative_controls() {
        let dir = tempfile::tempdir().expect("tempdir");
        let valid_inv = crate::reconcile::tests::sample_valid_inventory(true);
        let valid_path = dir.path().join("valid_inv.json");
        std::fs::write(
            &valid_path,
            serde_json::to_string_pretty(&valid_inv).expect("json"),
        )
        .expect("write");

        let cli_ok = Cli::try_parse_from([
            "bitmagnet-storage-bench",
            "validate",
            "--kind",
            "inventory",
            "--input",
            valid_path.to_str().unwrap(),
        ])
        .expect("parse");
        assert_eq!(run_cli(cli_ok).await, ExitCode::SUCCESS);

        // Negative control: double-counted TOAST fails closed with non-zero ExitCode.
        let mut bad_inv = valid_inv.clone();
        bad_inv.tables[0].table_total_bytes += bad_inv.tables[0].toast_bytes;
        let bad_path = dir.path().join("bad_inv.json");
        std::fs::write(
            &bad_path,
            serde_json::to_string_pretty(&bad_inv).expect("json"),
        )
        .expect("write");

        let cli_bad = Cli::try_parse_from([
            "bitmagnet-storage-bench",
            "validate",
            "--kind",
            "inventory",
            "--input",
            bad_path.to_str().unwrap(),
        ])
        .expect("parse");
        assert_eq!(run_cli(cli_bad).await, ExitCode::FAILURE);

        // Reconcile subcommand produces deterministic baseline comparison JSON.
        let out_path = dir.path().join("reconciled.json");
        let cli_rec = Cli::try_parse_from([
            "bitmagnet-storage-bench",
            "reconcile",
            "--input",
            valid_path.to_str().unwrap(),
            "--out",
            out_path.to_str().unwrap(),
        ])
        .expect("parse");
        assert_eq!(run_cli(cli_rec).await, ExitCode::SUCCESS);
        let text = std::fs::read_to_string(&out_path).expect("read reconciled");
        assert!(text.contains("historical_deployment_2026_06"));
        assert!(text.contains("docs/dev/space-savings-vs-torrent-files.md"));
        assert!(text.contains("docs/dev/fba1-jsonb-dropgate-results.md"));
    }
}
