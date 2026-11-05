//! Standalone, non-deployed persisting Rust `process_torrent` queue worker.
//!
//! It claims only admitted supported-subset jobs (explicit `default` workflow,
//! all three attach flags explicitly false) with Go's `FOR UPDATE SKIP LOCKED`
//! order, so it can run beside the Go worker on the same queue: every other
//! row, and every claimed row the Rust kernel cannot reproduce, is left to Go.
//!
//! With `--admit-flags-on` it also claims the explicit flags-on payload (all
//! three attach flags true), classifying through PostgreSQL local search and
//! the TMDB API, and abstains from any job whose resolver calls fail.
//!
//! With `--admit-organic` as well it instead claims organic payloads (the DHT,
//! importer, batch, CLI and retry shapes) up to `--organic-max-priority`.
//!
//! With `--sole` as well it is the queue's only consumer: it claims every
//! payload up to that priority. What it cannot process it no longer leaves to
//! Go: it carves the torrent out of its job, splits the job into one job per
//! torrent, or settles the job failed. Only a TMDB 401 still abstains. A
//! failed TMDB key check is retried after a backoff of 15 seconds, doubling
//! to 5 minutes, instead of failing every later call.
//!
//! Its metrics listener (`BITMAGNET_METRICS_ADDR`) also serves `GET /livez`:
//! 200 while the poll loop keeps to its waits' bounds, 503 once a wait
//! outlives its bound by `--liveness-slack-seconds`.
//!
//! Its panic hook prints what Rust's default hook does with every `api_key`
//! query value redacted, since its stderr goes to the log store.

use std::fmt;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use bitmagnet_blocking::BlockingManager as PersistentBlockingManager;
use bitmagnet_classifier::core_config_digest;
use bitmagnet_content_search::PgContentSearch;
use bitmagnet_processor::{
    install_redacting_panic_hook, register_blocking_failure_metrics, register_progress_metrics,
    register_sole_metrics, register_tmdb_request_metrics, register_worker_metrics,
    CountingTransport, Materializer, ProcessTorrentWorker, ProcessTorrentWorkerConfig, SoleMetrics,
};
use bitmagnet_queue::{QueueStore, PROCESS_TORRENT};
use bitmagnet_resolver::LiveContentResolver;
use bitmagnet_tmdb::{KeyCheckRetry, ReqwestTransport, TmdbClient, TmdbConfig};
use clap::Parser;
use sqlx::postgres::PgPoolOptions;
use sqlx::PgPool;

/// Oldest Goose head the worker runs against: the partial index that serves the
/// admitted claim (`00035_queue_admitted_process_torrent_claim_index.sql`).
/// Without it every poll reads the whole organic `process_torrent` backlog. The
/// loader, writer kernel, and generic queue SQL need head 26.
const MIN_GOOSE_VERSION: i64 = 35;

/// Oldest Goose head with `--admit-flags-on`: the partial index that serves
/// that claim (`00036_queue_admitted_flags_on_process_torrent_claim_index.sql`).
const MIN_FLAGS_ON_GOOSE_VERSION: i64 = 36;

const DEFAULT_CLASSIFY_PARALLELISM: usize = 4;

/// Go `tmdb.NewDefaultConfig`'s base URL.
const DEFAULT_TMDB_BASE_URL: &str = "https://api.themoviedb.org/3";

/// With `--sole`, how long after a failed TMDB key check the next call checks
/// again, doubling with each consecutive failure up to
/// [`SOLE_KEY_CHECK_RETRY_MAX`]. A 401 is never retried.
const SOLE_KEY_CHECK_RETRY_INITIAL: Duration = Duration::from_secs(15);
const SOLE_KEY_CHECK_RETRY_MAX: Duration = Duration::from_secs(300);

/// A TMDB API key, redacted from `Debug` so `Args` can never print it.
#[derive(Clone)]
struct TmdbApiKey(String);

impl std::str::FromStr for TmdbApiKey {
    type Err = std::convert::Infallible;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Ok(Self(value.to_owned()))
    }
}

impl fmt::Debug for TmdbApiKey {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("TmdbApiKey(<redacted>)")
    }
}

#[derive(Debug, Parser)]
#[command(name = "bitmagnet-process-torrent-worker")]
struct Args {
    #[arg(long, env = "BITMAGNET_POSTGRES_DSN")]
    postgres_dsn: String,
    #[arg(long, env = "BITMAGNET_POSTGRES_MAX_CONNECTIONS", default_value_t = 3)]
    postgres_max_connections: u32,
    /// Connections the pool keeps open while idle (at most the maximum), so a
    /// poll does not reconnect after sqlx closes an idle one.
    #[arg(long, env = "BITMAGNET_POSTGRES_MIN_CONNECTIONS", default_value_t = 1)]
    postgres_min_connections: u32,
    #[arg(
        long,
        env = "BITMAGNET_POSTGRES_ACQUIRE_TIMEOUT_SECONDS",
        default_value_t = 5
    )]
    postgres_acquire_timeout_seconds: u64,
    /// Digest logged by the live Go processor (`classifier runner initialized`).
    #[arg(
        long,
        env = "BITMAGNET_PROCESS_TORRENT_WORKER_EXPECTED_CLASSIFIER_CONFIG_DIGEST"
    )]
    expected_classifier_config_digest: Option<String>,
    #[arg(long, default_value_t = 30)]
    check_interval_seconds: u64,
    /// Spread each idle poll uniformly over `--check-interval-seconds` ± this,
    /// keeping the mean (default 0: Go's fixed interval). Without it, a
    /// whole-minute interval phase-locks onto Go's crawler, which queues one
    /// job a minute at a fixed second. Must be less than the interval.
    #[arg(long, default_value_t = 0)]
    check_jitter_seconds: u64,
    #[arg(long, default_value_t = 600)]
    job_timeout_seconds: u64,
    #[arg(long, default_value_t = 600)]
    abstain_cooloff_seconds: u64,
    /// How long an in-flight job may run after SIGTERM before it is abandoned
    /// (0 abandons it at once). Keep it, plus the blocking-manager flush,
    /// under the pod's `terminationGracePeriodSeconds`.
    #[arg(long, default_value_t = 20)]
    shutdown_grace_seconds: u64,
    /// What `/livez` allows beyond each wait's own bound (the claim's pool
    /// acquire timeout, the job timeout, the idle sleep, the flush timeout)
    /// for the claim and settle statements, which have no client-side bound.
    /// It then answers 503 until the loop moves on.
    #[arg(long, default_value_t = 60)]
    liveness_slack_seconds: u64,
    /// Threads that classify one job's torrents. Jobs stay serial; only the
    /// CPU-bound classification within a job is spread. Sized explicitly
    /// because `available_parallelism` sees the node's cores, not the pod's
    /// CPU request, and the worker shares its node with PostgreSQL.
    #[arg(
        long,
        env = "BITMAGNET_PROCESS_TORRENT_WORKER_CLASSIFY_PARALLELISM",
        default_value_t = DEFAULT_CLASSIFY_PARALLELISM
    )]
    classify_parallelism: usize,
    /// Also claim explicit flags-on payloads (all three attach flags true),
    /// classifying them through local search and TMDB. Requires Goose head 36,
    /// a TMDB API key, and three PostgreSQL connections.
    #[arg(long, env = "BITMAGNET_PROCESS_TORRENT_WORKER_ADMIT_FLAGS_ON")]
    admit_flags_on: bool,
    /// TMDB API key; required with `--admit-flags-on` and refused without it.
    /// There is no fallback key: Go's default key is not used.
    #[arg(long, env = "BITMAGNET_TMDB_API_KEY")]
    tmdb_api_key: Option<TmdbApiKey>,
    /// TMDB API base URL (Go's `tmdb.base_url`); used only with
    /// `--admit-flags-on`.
    #[arg(long, env = "BITMAGNET_TMDB_BASE_URL", default_value = DEFAULT_TMDB_BASE_URL)]
    tmdb_base_url: String,
    /// Claim organic payloads (workflow empty or `default`, attach flags
    /// omitted or booleans) up to `--organic-max-priority`, instead of only
    /// the explicit flags-on ones. Requires `--admit-flags-on`.
    #[arg(long, env = "BITMAGNET_PROCESS_TORRENT_WORKER_ADMIT_ORGANIC")]
    admit_organic: bool,
    /// Highest job priority claimed with `--admit-organic` (default 0: DHT
    /// and retry jobs); refused without it. An explicit flags-on payload
    /// above it stays with Go.
    #[arg(
        long,
        env = "BITMAGNET_PROCESS_TORRENT_WORKER_ORGANIC_MAX_PRIORITY",
        allow_negative_numbers = true
    )]
    organic_max_priority: Option<i32>,
    /// Be the queue's only consumer: claim every payload up to
    /// `--organic-max-priority`, and carve out, split or fail what the worker
    /// cannot process instead of leaving it to Go. Requires
    /// `--admit-organic` and an explicit `--organic-max-priority`: for no
    /// priority bound, pass `2147483647`.
    #[arg(long, env = "BITMAGNET_PROCESS_TORRENT_WORKER_SOLE")]
    sole: bool,
}

fn main() -> Result<()> {
    runtime()?.block_on(run())
}

/// The runtime `#[tokio::main]` would build, after the redacting panic hook:
/// first, before anything that can panic, the runtime's construction
/// included, and under every admission, since stderr is no parity surface.
fn runtime() -> Result<tokio::runtime::Runtime> {
    install_redacting_panic_hook();
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .context("building the tokio runtime")
}

async fn run() -> Result<()> {
    bitmagnet_common::init_tracing();
    let args = Args::parse();
    validate_args(&args)?;
    let expected = args
        .expected_classifier_config_digest
        .as_deref()
        .map(str::trim)
        .unwrap_or_default();
    let actual = core_config_digest().context("digesting embedded classifier configuration")?;
    anyhow::ensure!(
        expected == actual,
        "classifier configuration mismatch: expected live Go digest {expected}, Rust embedded digest {actual}"
    );

    let pool = pool_options(&args)
        .connect(&args.postgres_dsn)
        .await
        .context("connecting process_torrent worker to PostgreSQL")?;
    let head = bitmagnet_db::read_goose_applied_head(&pool)
        .await
        .context("reading Goose migration head")?
        .context("database has no applied Goose migration")?;
    let min_goose_version = if args.admit_flags_on {
        MIN_FLAGS_ON_GOOSE_VERSION
    } else {
        MIN_GOOSE_VERSION
    };
    anyhow::ensure!(
        head.version >= min_goose_version,
        "Goose migration head is {}; the process_torrent worker requires at least {min_goose_version}{}",
        head.version,
        if args.admit_flags_on { " with --admit-flags-on" } else { "" }
    );

    let metrics = register_worker_metrics(bitmagnet_common::metrics::registry())
        .context("registering worker metrics")?;
    let blocking_failures =
        register_blocking_failure_metrics(bitmagnet_common::metrics::registry())
            .context("registering blocking-failure metrics")?;
    let progress = register_progress_metrics(bitmagnet_common::metrics::registry())
        .context("registering worker progress metrics")?;

    let blocking_manager = PersistentBlockingManager::new(pool.clone());
    let config = worker_config(&args);
    let flush_timeout = config.flush_timeout;
    let mut worker = ProcessTorrentWorker::new(
        QueueStore::new(pool.clone()),
        materializer(&args, &pool)?
            .with_classify_parallelism(classify_parallelism(&args)?)
            .context("starting the classify thread pool")?,
        Arc::new(blocking_manager.clone()),
        config,
    )
    .with_metrics(metrics)
    .with_blocking_failure_metrics(blocking_failures)
    .with_progress_metrics(progress)
    .with_timed_blocking_flush(
        Arc::new(blocking_manager.clone()),
        blocking_manager.max_flush_wait(),
    );
    if let Some(sole) = sole_metrics(&args, bitmagnet_common::metrics::registry())? {
        worker = worker.with_sole_metrics(sole);
    }
    // Built armed `starting`: the loop must poll within the slack of `new`.
    let liveness = worker.liveness();
    let _metrics_server =
        bitmagnet_common::metrics::maybe_spawn_metrics_server_with_liveness(move || {
            liveness.check()
        })
        .await
        .context("starting process_torrent worker metrics listener")?;

    tracing::info!(
        queue = PROCESS_TORRENT,
        admission = ?worker.admission(),
        tmdb_base_url = args.admit_flags_on.then_some(args.tmdb_base_url.as_str()),
        goose_version = head.version,
        classifier_config_digest = %actual,
        postgres_max_connections = args.postgres_max_connections,
        postgres_min_connections = args.postgres_min_connections,
        classify_parallelism = args.classify_parallelism,
        check_interval_seconds = args.check_interval_seconds,
        check_jitter_seconds = args.check_jitter_seconds,
        job_timeout_seconds = args.job_timeout_seconds,
        shutdown_grace_seconds = args.shutdown_grace_seconds,
        liveness_slack_seconds = args.liveness_slack_seconds,
        blocking_flush_interval_seconds = blocking_manager.max_flush_wait().as_secs(),
        blocking_flush_timeout_seconds = flush_timeout.as_secs(),
        "starting persisting Rust process_torrent worker"
    );
    // The flush runs before the pool closes. Its error reads `flushing blocked
    // info hashes on shutdown`, which the rollback runbook searches for.
    worker
        .run_then_flush(
            bitmagnet_common::serve::shutdown_signal(),
            &blocking_manager,
        )
        .await?;
    Ok(())
}

/// The worker's pool, which keeps `--postgres-min-connections` open while
/// idle.
///
/// sqlx 0.9 closes a connection from its maintenance task once it is past its
/// idle timeout (10 minutes) or lifetime (30 minutes), and on release once it
/// is past its lifetime; an acquire only pings. With no floor, either close
/// can leave the pool empty, and the next poll connects (DNS, TCP, SCRAM)
/// inside the acquire timeout. With a floor, sqlx refills the pool in the
/// background, at the maintenance tick or right after the release, so a poll
/// only pings.
fn pool_options(args: &Args) -> PgPoolOptions {
    PgPoolOptions::new()
        .max_connections(args.postgres_max_connections)
        .min_connections(args.postgres_min_connections)
        .acquire_timeout(Duration::from_secs(args.postgres_acquire_timeout_seconds))
}

/// The core classifier, over a live local-search + TMDB resolver with
/// `--admit-flags-on`.
fn materializer(args: &Args, pool: &PgPool) -> Result<Materializer> {
    if !args.admit_flags_on {
        return Materializer::from_core().context("compiling embedded classifier");
    }
    let api_key = args
        .tmdb_api_key
        .as_ref()
        .context("--admit-flags-on requires a TMDB API key")?;
    // Go validates the key lazily, on the first TMDB call, and so does the
    // client: a process that never reaches TMDB never calls it.
    let config = tmdb_config(args, api_key);
    // Counts every HTTP attempt by endpoint and outcome: each retry of a
    // transport error, and the key check, too.
    let requests = register_tmdb_request_metrics(bitmagnet_common::metrics::registry())
        .context("registering TMDB request metrics")?;
    let transport = CountingTransport::new(
        ReqwestTransport::new(config.timeout).context("building the TMDB client")?,
        &config.base_url,
        requests,
    );
    let tmdb = TmdbClient::with_transport(config, transport);
    let resolver = LiveContentResolver::new(
        Arc::new(PgContentSearch::with_associations(pool.clone())),
        Arc::new(tmdb),
    );
    Materializer::from_core_with_resolver(Arc::new(resolver), tokio::runtime::Handle::current())
        .context("compiling embedded classifier")
}

/// Go's TMDB defaults, with `--tmdb-base-url` and, with `--sole`, the key
/// check's retry.
fn tmdb_config(args: &Args, api_key: &TmdbApiKey) -> TmdbConfig {
    TmdbConfig {
        base_url: args.tmdb_base_url.clone(),
        key_check_retry: key_check_retry(args),
        ..TmdbConfig::new(api_key.0.as_str())
    }
}

/// With `--sole`, the sole counters, registered on `registry`; without it,
/// none.
fn sole_metrics(args: &Args, registry: &prometheus::Registry) -> Result<Option<SoleMetrics>> {
    args.sole
        .then(|| register_sole_metrics(registry).context("registering sole metrics"))
        .transpose()
}

fn validate_args(args: &Args) -> Result<()> {
    anyhow::ensure!(
        args.postgres_max_connections >= 2,
        "process_torrent worker requires at least two PostgreSQL connections: one held by the claimed queue row and one for loading and persisting"
    );
    anyhow::ensure!(
        args.postgres_min_connections <= args.postgres_max_connections,
        "postgres-min-connections must not exceed postgres-max-connections"
    );
    if args.admit_flags_on {
        // Within one job the stages are sequential, so two suffice. But a
        // composition abandoned at its job timeout keeps running read-only on
        // the blocking pool, and its local search (one query at a time per
        // process) can hold a connection while the next job claims and loads.
        anyhow::ensure!(
            args.postgres_max_connections >= 3,
            "process_torrent worker requires at least three PostgreSQL connections with --admit-flags-on: the claimed queue row, loading and persisting, and local content search"
        );
        anyhow::ensure!(
            args.tmdb_api_key
                .as_ref()
                .is_some_and(|key| !key.0.trim().is_empty()),
            "process_torrent worker requires --tmdb-api-key (or BITMAGNET_TMDB_API_KEY) with --admit-flags-on"
        );
        anyhow::ensure!(
            args.tmdb_base_url.starts_with("https://") || args.tmdb_base_url.starts_with("http://"),
            "tmdb-base-url must be an http(s) URL"
        );
    } else {
        anyhow::ensure!(
            args.tmdb_api_key
                .as_ref()
                .is_none_or(|key| key.0.trim().is_empty()),
            "--tmdb-api-key (or BITMAGNET_TMDB_API_KEY) is refused without --admit-flags-on"
        );
    }
    if args.admit_organic {
        anyhow::ensure!(
            args.admit_flags_on,
            "--admit-organic (or BITMAGNET_PROCESS_TORRENT_WORKER_ADMIT_ORGANIC) requires --admit-flags-on"
        );
        anyhow::ensure!(
            args.organic_max_priority
                .is_none_or(|priority| priority >= 0),
            "organic-max-priority must not be negative"
        );
    } else {
        anyhow::ensure!(
            args.organic_max_priority.is_none(),
            "--organic-max-priority (or BITMAGNET_PROCESS_TORRENT_WORKER_ORGANIC_MAX_PRIORITY) is refused without --admit-organic"
        );
    }
    anyhow::ensure!(
        !args.sole || args.admit_organic,
        "--sole (or BITMAGNET_PROCESS_TORRENT_WORKER_SOLE) requires --admit-organic"
    );
    // The organic default, 0, would leave every job above priority 0 pending
    // with no one to claim it.
    anyhow::ensure!(
        !args.sole || args.organic_max_priority.is_some(),
        "--sole (or BITMAGNET_PROCESS_TORRENT_WORKER_SOLE) requires an explicit --organic-max-priority (or BITMAGNET_PROCESS_TORRENT_WORKER_ORGANIC_MAX_PRIORITY); pass 2147483647 for no bound"
    );
    anyhow::ensure!(
        args.expected_classifier_config_digest
            .as_deref()
            .is_some_and(|value| !value.trim().is_empty()),
        "process_torrent worker requires --expected-classifier-config-digest (or BITMAGNET_PROCESS_TORRENT_WORKER_EXPECTED_CLASSIFIER_CONFIG_DIGEST)"
    );
    classify_parallelism(args)?;
    for (name, value) in [
        (
            "postgres-acquire-timeout-seconds",
            args.postgres_acquire_timeout_seconds,
        ),
        ("check-interval-seconds", args.check_interval_seconds),
        ("job-timeout-seconds", args.job_timeout_seconds),
        ("liveness-slack-seconds", args.liveness_slack_seconds),
    ] {
        anyhow::ensure!(value > 0, "{name} must be positive");
    }
    anyhow::ensure!(
        args.check_jitter_seconds < args.check_interval_seconds,
        "check-jitter-seconds must be less than check-interval-seconds"
    );
    Ok(())
}

fn worker_config(args: &Args) -> ProcessTorrentWorkerConfig {
    ProcessTorrentWorkerConfig {
        check_interval: Duration::from_secs(args.check_interval_seconds),
        check_jitter: Duration::from_secs(args.check_jitter_seconds),
        job_timeout: Duration::from_secs(args.job_timeout_seconds),
        abstain_cooloff: Duration::from_secs(args.abstain_cooloff_seconds),
        shutdown_grace: Duration::from_secs(args.shutdown_grace_seconds),
        liveness_slack: Duration::from_secs(args.liveness_slack_seconds),
        organic_max_priority: organic_max_priority(args),
        sole: args.sole,
        ..ProcessTorrentWorkerConfig::default()
    }
}

/// The TMDB key check's retry: only with `--sole`. Otherwise a failed check
/// fails every later call, and the worker abstains from each job that
/// reaches TMDB.
fn key_check_retry(args: &Args) -> Option<KeyCheckRetry> {
    args.sole.then_some(KeyCheckRetry {
        initial: SOLE_KEY_CHECK_RETRY_INITIAL,
        max: SOLE_KEY_CHECK_RETRY_MAX,
    })
}

/// The organic priority bound, 0 unless given, with `--admit-organic`.
fn organic_max_priority(args: &Args) -> Option<i32> {
    args.admit_organic
        .then(|| args.organic_max_priority.unwrap_or(0))
}

fn classify_parallelism(args: &Args) -> Result<NonZeroUsize> {
    NonZeroUsize::new(args.classify_parallelism).context("classify-parallelism must be positive")
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use clap::Parser;

    use bitmagnet_tmdb::KeyCheckRetry;

    use super::{
        key_check_retry, organic_max_priority, pool_options, runtime, sole_metrics, tmdb_config,
        validate_args, worker_config, Args, TmdbApiKey, DEFAULT_TMDB_BASE_URL,
    };

    fn args() -> Args {
        Args {
            postgres_dsn: "postgres://example.invalid/bitmagnet".to_owned(),
            postgres_max_connections: 3,
            postgres_min_connections: 1,
            postgres_acquire_timeout_seconds: 5,
            expected_classifier_config_digest: Some("sha256:test".to_owned()),
            check_interval_seconds: 30,
            check_jitter_seconds: 0,
            job_timeout_seconds: 600,
            abstain_cooloff_seconds: 600,
            shutdown_grace_seconds: 20,
            liveness_slack_seconds: 60,
            classify_parallelism: 4,
            admit_flags_on: false,
            tmdb_api_key: None,
            tmdb_base_url: DEFAULT_TMDB_BASE_URL.to_owned(),
            admit_organic: false,
            organic_max_priority: None,
            sole: false,
        }
    }

    fn flags_on() -> Args {
        Args {
            admit_flags_on: true,
            tmdb_api_key: Some(TmdbApiKey("dummy-key".to_owned())),
            ..args()
        }
    }

    #[test]
    fn runtime_contract_requires_two_connections_a_digest_and_positive_durations() {
        assert!(validate_args(&args()).is_ok());
        let mut serial = args();
        serial.classify_parallelism = 1;
        assert!(validate_args(&serial).is_ok());

        let mut invalid = args();
        invalid.postgres_max_connections = 1;
        assert!(validate_args(&invalid)
            .expect_err("one connection would deadlock the claimed queue row")
            .to_string()
            .contains("at least two"));
        let mut two = args();
        two.postgres_max_connections = 2;
        assert!(validate_args(&two).is_ok());

        for mutate in [
            |args: &mut Args| args.expected_classifier_config_digest = None,
            |args: &mut Args| args.expected_classifier_config_digest = Some("  ".to_owned()),
            |args: &mut Args| args.postgres_acquire_timeout_seconds = 0,
            |args: &mut Args| args.check_interval_seconds = 0,
            |args: &mut Args| args.job_timeout_seconds = 0,
            |args: &mut Args| args.liveness_slack_seconds = 0,
            |args: &mut Args| args.classify_parallelism = 0,
        ] {
            let mut invalid = args();
            mutate(&mut invalid);
            assert!(validate_args(&invalid).is_err());
        }
    }

    #[test]
    fn the_pool_keeps_one_connection_warm_by_default_and_at_most_the_maximum() {
        let parsed = Args::try_parse_from([
            "worker",
            "--postgres-dsn",
            "postgres://example.invalid/bitmagnet",
        ])
        .expect("parse defaults");
        assert_eq!(parsed.postgres_min_connections, 1);
        let options = pool_options(&parsed);
        assert_eq!(options.get_min_connections(), 1);
        assert_eq!(options.get_max_connections(), 3);
        assert_eq!(options.get_acquire_timeout(), Duration::from_secs(5));

        let custom = Args {
            postgres_max_connections: 4,
            postgres_min_connections: 2,
            postgres_acquire_timeout_seconds: 7,
            ..args()
        };
        let options = pool_options(&custom);
        assert_eq!(options.get_min_connections(), 2);
        assert_eq!(options.get_max_connections(), 4);
        assert_eq!(options.get_acquire_timeout(), Duration::from_secs(7));

        for min in [0, 1, 3] {
            let valid = Args {
                postgres_min_connections: min,
                ..args()
            };
            assert!(validate_args(&valid).is_ok(), "{min}");
        }
        let invalid = Args {
            postgres_min_connections: 4,
            ..args()
        };
        assert!(validate_args(&invalid)
            .expect_err("a floor above the maximum")
            .to_string()
            .contains("must not exceed postgres-max-connections"));
    }

    #[test]
    fn the_idle_poll_jitter_defaults_to_none_and_stays_below_the_interval() {
        let parsed = Args::try_parse_from([
            "worker",
            "--postgres-dsn",
            "postgres://example.invalid/bitmagnet",
        ])
        .expect("parse defaults");
        assert_eq!(parsed.check_jitter_seconds, 0);
        let config = worker_config(&parsed);
        assert_eq!(config.check_interval, Duration::from_secs(30));
        assert_eq!(config.check_jitter, Duration::ZERO);

        let jittered = Args {
            check_interval_seconds: 600,
            check_jitter_seconds: 60,
            ..args()
        };
        assert!(validate_args(&jittered).is_ok());
        let config = worker_config(&jittered);
        assert_eq!(config.check_interval, Duration::from_secs(600));
        assert_eq!(config.check_jitter, Duration::from_secs(60));

        let widest = Args {
            check_jitter_seconds: 29,
            ..args()
        };
        assert!(validate_args(&widest).is_ok());
        for jitter in [30, 31] {
            let invalid = Args {
                check_jitter_seconds: jitter,
                ..args()
            };
            assert!(validate_args(&invalid)
                .expect_err("a jitter that could make the sleep zero")
                .to_string()
                .contains("must be less than check-interval-seconds"));
        }
    }

    #[test]
    fn the_liveness_slack_defaults_to_a_minute_and_reaches_the_config() {
        let parsed = Args::try_parse_from([
            "worker",
            "--postgres-dsn",
            "postgres://example.invalid/bitmagnet",
        ])
        .expect("parse defaults");
        assert_eq!(parsed.liveness_slack_seconds, 60);
        assert_eq!(
            worker_config(&parsed).liveness_slack,
            bitmagnet_processor::DEFAULT_LIVENESS_SLACK
        );

        let parsed = Args::try_parse_from([
            "worker",
            "--postgres-dsn",
            "postgres://example.invalid/bitmagnet",
            "--liveness-slack-seconds",
            "90",
        ])
        .expect("parse a slack");
        assert_eq!(
            worker_config(&parsed).liveness_slack,
            Duration::from_secs(90)
        );
        let zero = Args {
            liveness_slack_seconds: 0,
            ..args()
        };
        assert!(validate_args(&zero)
            .expect_err("a zero slack")
            .to_string()
            .contains("liveness-slack-seconds must be positive"));
    }

    #[test]
    fn the_tmdb_key_is_refused_without_the_switch_and_required_with_it() {
        let mut keyed = args();
        keyed.tmdb_api_key = Some(TmdbApiKey("dummy-key".to_owned()));
        assert!(validate_args(&keyed)
            .expect_err("a key without the switch is a misconfiguration")
            .to_string()
            .contains("refused without --admit-flags-on"));
        // An empty variable is as good as unset, like the digest's.
        keyed.tmdb_api_key = Some(TmdbApiKey(String::new()));
        assert!(validate_args(&keyed).is_ok());
        // The base URL has a default and is unused without the switch.
        keyed.tmdb_base_url = "not a url".to_owned();
        assert!(validate_args(&keyed).is_ok());

        assert!(validate_args(&flags_on()).is_ok());
        type Mutation = fn(&mut Args);
        let cases: [(Mutation, &str); 5] = [
            (
                |args: &mut Args| args.tmdb_api_key = None,
                "requires --tmdb-api-key",
            ),
            (
                |args: &mut Args| args.tmdb_api_key = Some(TmdbApiKey(" ".to_owned())),
                "requires --tmdb-api-key",
            ),
            (
                |args: &mut Args| args.postgres_max_connections = 2,
                "at least three",
            ),
            (
                |args: &mut Args| "api.themoviedb.org/3".clone_into(&mut args.tmdb_base_url),
                "http(s) URL",
            ),
            (
                |args: &mut Args| args.expected_classifier_config_digest = None,
                "expected-classifier-config-digest",
            ),
        ];
        for (mutate, expected) in cases {
            let mut invalid = flags_on();
            mutate(&mut invalid);
            let error = validate_args(&invalid).expect_err(expected).to_string();
            assert!(error.contains(expected), "{error}");
        }
        let mut local = flags_on();
        "http://127.0.0.1:8080/3".clone_into(&mut local.tmdb_base_url);
        assert!(validate_args(&local).is_ok());
    }

    #[test]
    fn organic_admission_requires_flags_on_and_a_non_negative_bound() {
        let organic = Args {
            admit_organic: true,
            ..flags_on()
        };
        assert!(validate_args(&organic).is_ok());
        assert_eq!(organic_max_priority(&organic), Some(0));
        for priority in [0, 4, 20] {
            let bounded = Args {
                organic_max_priority: Some(priority),
                ..Args {
                    admit_organic: true,
                    ..flags_on()
                }
            };
            assert!(validate_args(&bounded).is_ok());
            assert_eq!(organic_max_priority(&bounded), Some(priority));
        }
        assert_eq!(organic_max_priority(&flags_on()), None);

        type Mutation = fn(&mut Args);
        let cases: [(Mutation, &str); 4] = [
            (
                |args: &mut Args| {
                    args.admit_flags_on = false;
                    args.tmdb_api_key = None;
                },
                "requires --admit-flags-on",
            ),
            (
                |args: &mut Args| args.organic_max_priority = Some(-1),
                "must not be negative",
            ),
            (
                |args: &mut Args| {
                    args.admit_organic = false;
                    args.organic_max_priority = Some(0);
                },
                "refused without --admit-organic",
            ),
            (
                |args: &mut Args| {
                    args.admit_organic = false;
                    args.admit_flags_on = false;
                    args.tmdb_api_key = None;
                    args.organic_max_priority = Some(10);
                },
                "refused without --admit-organic",
            ),
        ];
        for (mutate, expected) in cases {
            let mut invalid = Args {
                admit_organic: true,
                ..flags_on()
            };
            mutate(&mut invalid);
            let error = validate_args(&invalid).expect_err(expected).to_string();
            assert!(error.contains(expected), "{error}");
        }
    }

    #[test]
    fn the_switch_is_a_default_off_flag_and_the_key_never_prints() {
        let base = [
            "worker",
            "--postgres-dsn",
            "postgres://example.invalid/bitmagnet",
        ];
        let parsed = Args::try_parse_from(base).expect("parse defaults");
        assert!(!parsed.admit_flags_on);
        assert!(parsed.tmdb_api_key.is_none());
        assert_eq!(parsed.tmdb_base_url, "https://api.themoviedb.org/3");
        assert!(!parsed.admit_organic);
        assert_eq!(parsed.organic_max_priority, None);
        assert!(!parsed.sole);
        assert!(!worker_config(&parsed).sole);
        assert_eq!(key_check_retry(&parsed), None);

        // A negative bound parses, so validation can refuse it by name.
        let parsed = Args::try_parse_from(base.into_iter().chain([
            "--admit-flags-on",
            "--admit-organic",
            "--organic-max-priority",
            "-1",
        ]))
        .expect("parse a negative bound");
        assert!(parsed.admit_organic);
        assert_eq!(parsed.organic_max_priority, Some(-1));

        let parsed = Args::try_parse_from(base.into_iter().chain([
            "--admit-flags-on",
            "--tmdb-api-key",
            "secret-key-value",
        ]))
        .expect("parse the switch");
        assert!(parsed.admit_flags_on);
        let printed = format!("{parsed:?}");
        assert!(!printed.contains("secret-key-value"), "{printed}");
        assert!(printed.contains("<redacted>"), "{printed}");
    }

    /// `--sole` needs the organic admission and an explicit bound, which it
    /// keeps: 0, 20, or none at all as `i32::MAX`. It alone turns the
    /// key-check retry on, in the TMDB client's configuration too.
    #[test]
    fn sole_requires_the_organic_admission_and_keeps_its_bound() {
        let organic = Args {
            admit_organic: true,
            ..flags_on()
        };
        assert!(!worker_config(&organic).sole);
        assert_eq!(key_check_retry(&organic), None);
        let key = TmdbApiKey("dummy-key".to_owned());
        let config = tmdb_config(&organic, &key);
        assert_eq!(config.key_check_retry, None);
        assert_eq!(config.base_url, DEFAULT_TMDB_BASE_URL);
        let retry = Some(KeyCheckRetry {
            initial: Duration::from_secs(15),
            max: Duration::from_secs(300),
        });
        for bound in [0, 20, i32::MAX] {
            let sole = Args {
                sole: true,
                organic_max_priority: Some(bound),
                tmdb_base_url: "http://127.0.0.1:8080/3".to_owned(),
                ..Args {
                    admit_organic: true,
                    ..flags_on()
                }
            };
            assert!(validate_args(&sole).is_ok(), "{bound}");
            let config = worker_config(&sole);
            assert!(config.sole);
            assert_eq!(config.organic_max_priority, Some(bound));
            assert_eq!(key_check_retry(&sole), retry);
            let config = tmdb_config(&sole, &key);
            assert_eq!(config.key_check_retry, retry);
            assert_eq!(config.base_url, "http://127.0.0.1:8080/3");
        }
        // The organic default bound, 0, is not taken under sole.
        let unbounded = Args {
            sole: true,
            ..Args {
                admit_organic: true,
                ..flags_on()
            }
        };
        let error = validate_args(&unbounded)
            .expect_err("sole without a bound")
            .to_string();
        assert!(
            error.contains("requires an explicit --organic-max-priority"),
            "{error}"
        );
        for invalid in [
            Args {
                sole: true,
                ..flags_on()
            },
            Args {
                sole: true,
                ..args()
            },
        ] {
            let error = validate_args(&invalid)
                .expect_err("sole without organic")
                .to_string();
            assert!(error.contains("--sole"), "{error}");
            assert!(error.contains("requires --admit-organic"), "{error}");
        }

        let parsed = Args::try_parse_from([
            "worker",
            "--postgres-dsn",
            "postgres://example.invalid/bitmagnet",
            "--admit-flags-on",
            "--admit-organic",
            "--organic-max-priority",
            "2147483647",
            "--sole",
        ])
        .expect("parse sole");
        assert!(parsed.sole);
        assert_eq!(organic_max_priority(&parsed), Some(i32::MAX));
    }

    /// The runtime `main` runs on comes with the redacting panic hook: in a
    /// child process this test runs, a panic carrying an API key prints it
    /// redacted, and never the key.
    #[test]
    fn the_runtime_comes_with_the_redacting_panic_hook() {
        const CHILD: &str = "BITMAGNET_WORKER_PANIC_HOOK_TEST_CHILD";
        if std::env::var_os(CHILD).is_some() {
            runtime().expect("runtime").block_on(async {
                panic!("TMDB request http://tmdb.invalid/3/configuration?api_key=k1 fell over")
            });
        }
        let output = std::process::Command::new(std::env::current_exe().expect("the test binary"))
            .args([
                "tests::the_runtime_comes_with_the_redacting_panic_hook",
                "--exact",
                "--nocapture",
                "--test-threads=1",
            ])
            .env(CHILD, "1")
            .output()
            .expect("run the child");
        let stdout = String::from_utf8(output.stdout).expect("utf-8 stdout");
        let stderr = String::from_utf8(output.stderr).expect("utf-8 stderr");
        assert!(!output.status.success(), "{stdout}{stderr}");
        assert!(
            stderr.contains(
                ":\nTMDB request http://tmdb.invalid/3/configuration?api_key=REDACTED fell over\n"
            ),
            "{stderr}"
        );
        assert!(
            !stdout.contains("k1") && !stderr.contains("k1"),
            "{stdout}{stderr}"
        );
    }

    /// The three sole counters are registered with `--sole` and only with
    /// it.
    #[test]
    fn the_sole_counters_exist_only_with_sole() {
        let names = |registry: &prometheus::Registry| {
            registry
                .gather()
                .iter()
                .map(|family| family.name().to_owned())
                .filter(|name| name.contains("_sole_"))
                .collect::<Vec<_>>()
        };
        let organic = Args {
            admit_organic: true,
            organic_max_priority: Some(20),
            ..flags_on()
        };
        let registry = prometheus::Registry::new();
        assert!(sole_metrics(&organic, &registry).unwrap().is_none());
        assert_eq!(names(&registry), Vec::<String>::new());

        let sole = Args {
            sole: true,
            ..organic
        };
        let registry = prometheus::Registry::new();
        assert!(sole_metrics(&sole, &registry).unwrap().is_some());
        assert_eq!(
            names(&registry),
            [
                "bitmagnet_process_torrent_worker_sole_carved_torrents_total",
                "bitmagnet_process_torrent_worker_sole_failed_jobs_total",
                "bitmagnet_process_torrent_worker_sole_split_jobs_total",
            ]
        );
    }
}
