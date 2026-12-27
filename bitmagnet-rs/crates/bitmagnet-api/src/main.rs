//! The server of the JSON API.

mod site;

use std::fmt;
use std::net::SocketAddr;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{ensure, Context as _, Result};
use bitmagnet_api::{Api, Server};
use bitmagnet_common::go::parse_go_duration;
use bitmagnet_db::{admit_pg, DbConfig};
use bitmagnet_importer::Settings as ImportSettings;
use bitmagnet_program::{run, Ended, Program, Start, StopLimit, Work};
use bitmagnet_service::catalog::Catalog;
use bitmagnet_service::health::{Health, HealthConfig};
use bitmagnet_service::{Changes, PathsearchMetrics, Service, Settings};
use clap::Parser;

/// `bitmagnet-api` — the JSON API of the web app.
#[derive(Debug, Parser)]
#[command(
    name = "bitmagnet-api",
    about = "The JSON API of the web app",
    after_help = "Use --version or -v alone to print the version reported by /api/version."
)]
struct Args {
    #[command(subcommand)]
    command: Option<Command>,

    #[command(flatten)]
    serve: Serve,
}

#[derive(Debug, Parser)]
enum Command {
    /// Print the OpenAPI description, and do nothing else.
    Describe,
}

impl Command {
    fn print(self) -> Ended {
        match self {
            Self::Describe => Ended::after_printing(&format!("{:#}", Api::new().description())),
        }
    }
}

#[derive(Debug, clap::Args)]
struct Serve {
    /// Where to listen.
    #[arg(long, env = "LISTEN_ADDR", default_value = "0.0.0.0:3338")]
    listen_addr: SocketAddr,

    /// The limit for an ordinary request or the wait for more input of an import.
    /// It must be longer than `SEARCH_TIME_LIMIT`. A stop
    /// takes up to six seconds more, and a pod's grace period another two.
    #[arg(
        long,
        env = "BITMAGNET_API_TIME_LIMIT",
        default_value = "22s",
        value_parser = parse_go_duration
    )]
    time_limit: Duration,

    /// Other servers to ask how they are, by the address of their GraphQL, with commas between them.
    #[arg(long, env = "HEALTH_PEER_GRAPHQL_URLS", value_delimiter = ',')]
    health_peers: Vec<String>,

    /// Other servers' local JSON snapshots, separated by commas. Leave empty to ask none.
    #[arg(
        long,
        env = "HEALTH_PEER_JSON_URLS",
        default_value = "",
        hide_env_values = true
    )]
    health_peer_json_urls: String,

    /// How long each of them has to answer. All are asked at once.
    #[arg(
        long,
        env = "HEALTH_PEER_TIMEOUT",
        default_value = "1500ms",
        value_parser = parse_go_duration
    )]
    health_peer_limit: Duration,

    /// The version of the schema that the database must have, as the number of its newest migration.
    /// A server needs it to start.
    #[arg(long, env = "BITMAGNET_API_EXPECTED_GOOSE_VERSION")]
    expected_goose_version: Option<i64>,

    #[command(flatten)]
    react: site::ReactSettings,

    #[command(flatten)]
    search: Settings,

    #[command(flatten)]
    changes: ChangeSettings,

    /// The PostgreSQL URL of the import role. Without it this server refuses every import.
    #[arg(
        long,
        env = "BITMAGNET_API_IMPORT_POSTGRES_DSN",
        hide_env_values = true
    )]
    import_postgres_dsn: Option<Secret>,

    /// Name this many refused lines of an import and count the rest.
    #[arg(long, env = "BITMAGNET_API_IMPORT_NAMES", default_value_t = ImportSettings::NAMES)]
    import_names: u64,

    /// Stop an import if it begins with this many refusals.
    #[arg(long, env = "BITMAGNET_API_IMPORT_GIVES_UP_AFTER", default_value_t = ImportSettings::GIVES_UP_AFTER, value_parser = clap::value_parser!(u64).range(1..))]
    import_gives_up_after: u64,
}

#[derive(Debug, clap::Args)]
struct ChangeSettings {
    /// The URL of PostgreSQL for a role that may change what users can change. Without it, this
    /// server refuses every change from the web app.
    #[arg(
        long,
        env = "BITMAGNET_API_CHANGES_POSTGRES_DSN",
        hide_env_values = true
    )]
    changes_postgres_dsn: Option<Secret>,

    /// The longest that a change may take. It must be shorter than `BITMAGNET_API_TIME_LIMIT`.
    #[arg(
        long,
        env = "BITMAGNET_API_CHANGE_TIME_LIMIT",
        default_value = "10s",
        value_parser = parse_go_duration
    )]
    change_time_limit: Duration,
}

/// Nobody can print it by mistake.
#[derive(Clone)]
struct Secret(String);

impl FromStr for Secret {
    type Err = &'static str;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        if value.is_empty() {
            return Err("it is empty. Leave it out for a server that only reads");
        }
        Ok(Self(value.to_owned()))
    }
}

impl fmt::Debug for Secret {
    fn fmt(&self, to: &mut fmt::Formatter<'_>) -> fmt::Result {
        to.write_str("<secret>")
    }
}

/// How many changes are made at once. The others wait for their turn, within their time limit.
const CHANGES_AT_ONCE: u32 = 4;

/// PostgreSQL has to answer in this time.
const START_WITHIN: Duration = Duration::from_secs(30);

fn reported_version() -> String {
    std::env::var("BITMAGNET_VERSION").unwrap_or_else(|_| env!("CARGO_PKG_VERSION").to_owned())
}

fn main() -> Result<Ended> {
    // Neither standalone command needs a valid server configuration.
    let args: Vec<_> = std::env::args_os().collect();
    if let [_, flag] = args.as_slice() {
        if flag == "--version" || flag == "-v" {
            return Ok(Ended::after_printing(&format!(
                "bitmagnet-api version {}",
                reported_version()
            )));
        }
        if let Ok(command) = Command::try_parse_from(&args) {
            return Ok(command.print());
        }
    }

    // Explicit server options before a subcommand must still be checked.
    let Args { command, serve } = Args::parse_from(args);
    if let Some(command) = command {
        return Ok(command.print());
    }

    let api = Api::new();
    bitmagnet_common::init_tracing();
    let program = Program {
        name: "bitmagnet-api",
        http: serve.listen_addr,
        start_within: START_WITHIN,
        stop: StopLimit::for_requests_within(serve.time_limit),
    };
    Ok(run(program, async |start| answer(api, serve, start).await))
}

/// Connects to PostgreSQL, and answers the web app from it.
async fn answer(api: Api, serve: Serve, start: &mut Start) -> Result<Work> {
    let expected = serve.expected_goose_version.context(
        "set BITMAGNET_API_EXPECTED_GOOSE_VERSION to the version of the schema that the database has",
    )?;
    let peers = bitmagnet_api::json_peers(&serve.health_peer_json_urls)?;
    let react = serve.react.routes(start).await?;
    let database = DbConfig::from_compatible_env()?;
    let pool = bitmagnet_db::connect(&database)
        .await
        .context("could not connect to PostgreSQL")?;
    let closes = pool.clone();
    start.close_at_the_end("the PostgreSQL pool", async move { closes.close().await });
    let schema = admit_pg(&pool, expected).await?;
    tracing::info!(
        version = schema.version,
        "the database has the expected schema"
    );
    let metrics = Arc::new(PathsearchMetrics::register());
    let searches = Service::start(pool.clone(), &serve.search, metrics)?;
    let search_limit = searches.time_limit();
    ensure!(
        serve.time_limit > search_limit,
        "BITMAGNET_API_TIME_LIMIT ({:?}) must be longer than SEARCH_TIME_LIMIT ({search_limit:?})",
        serve.time_limit,
    );
    let changes = start_changes(&serve, expected, start).await?;
    let api = match serve.import_postgres_dsn {
        Some(Secret(dsn)) => {
            api.with_imports(
                start,
                dsn,
                expected,
                serve.import_names,
                serve.import_gives_up_after,
            )
            .await?
        }
        None => api,
    };
    let health = Health::start(
        pool.clone(),
        HealthConfig {
            peers: serve.health_peers,
            peer_limit: serve.health_peer_limit,
            ..HealthConfig::default()
        },
    )
    .with_local_peers(peers);
    let router = api.serve(Server {
        search: Arc::new(searches),
        catalog: Catalog::new(pool, search_limit),
        changes,
        health,
        version: reported_version(),
        time_limit: serve.time_limit,
    });
    let router = match react {
        Some(routes) => router.merge(routes),
        None => router,
    };
    Ok(Work::http_only(router, serve.time_limit))
}

/// What makes the changes, or nothing if this server only reads.
async fn start_changes(serve: &Serve, expected: i64, start: &mut Start) -> Result<Option<Changes>> {
    let ChangeSettings {
        changes_postgres_dsn: Some(Secret(dsn)),
        change_time_limit,
    } = &serve.changes
    else {
        if serve.import_postgres_dsn.is_none() {
            tracing::info!("this server only reads: BITMAGNET_API_CHANGES_POSTGRES_DSN is not set");
        }
        return Ok(None);
    };
    ensure!(
        serve.time_limit > *change_time_limit,
        "BITMAGNET_API_TIME_LIMIT ({:?}) must be longer than BITMAGNET_API_CHANGE_TIME_LIMIT \
         ({change_time_limit:?})",
        serve.time_limit,
    );
    let database = DbConfig {
        dsn: dsn.clone(),
        max_connections: CHANGES_AT_ONCE,
        ..DbConfig::default()
    };
    let pool = bitmagnet_db::connect(&database)
        .await
        .context("could not connect to PostgreSQL as the role that changes")?;
    let closes = pool.clone();
    start.close_at_the_end("the pool for changes", async move { closes.close().await });
    // The address is another one than that of the reads, so it can lead to another database.
    admit_pg(&pool, expected)
        .await
        .context("the database for changes")?;
    tracing::info!("this server changes what users ask it to change");
    Ok(Some(Changes::new(pool, *change_time_limit)))
}
