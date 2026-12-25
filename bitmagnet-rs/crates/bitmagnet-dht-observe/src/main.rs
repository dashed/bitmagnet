use bitmagnet_dht_crawler::DhtCrawlerObserveOnlyAppConfig;
use bitmagnet_dht_observe::{observe, DhtObserveShutdownTimeout, DHT_OBSERVE_START_TIMEOUT};
use bitmagnet_program::{run, Ended, Program, StopLimit};
use clap::Parser;

#[derive(Debug, Parser)]
#[command(
    name = "bitmagnet-dht-observe",
    about = "PostgreSQL-nonmutating Rust DHT network observer",
    disable_help_subcommand = true,
    after_long_help = "The optional common metrics listener is configured separately through \
BITMAGNET_METRICS_ADDR; an unset or empty value disables it."
)]
struct Args {
    #[command(flatten)]
    observe: DhtCrawlerObserveOnlyAppConfig,

    /// Whole-process grace period before unfinished owned tasks are forced down.
    #[arg(
        long = "graceful-shutdown-timeout-seconds",
        env = "BITMAGNET_DHT_OBSERVE_GRACEFUL_SHUTDOWN_TIMEOUT_SECONDS",
        default_value_t = DhtObserveShutdownTimeout::DEFAULT
    )]
    graceful_shutdown_timeout: DhtObserveShutdownTimeout,
}

fn main() -> anyhow::Result<Ended> {
    bitmagnet_common::init_tracing();
    let args = Args::parse();
    let (http, graph) = args.observe.projection()?.into_parts();
    let program = Program {
        name: "bitmagnet-dht-observe",
        http,
        start_within: DHT_OBSERVE_START_TIMEOUT,
        stop: StopLimit::Whole(args.graceful_shutdown_timeout.duration()),
    };
    Ok(run(program, async |_| observe(graph).await))
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use clap::{CommandFactory, FromArgMatches};

    use super::*;

    fn try_parse_without_ambient_env<const N: usize>(
        args: [&'static str; N],
    ) -> Result<Args, clap::Error> {
        let command = Args::command().mut_args(|argument| argument.env(None::<&str>));
        let matches = command.try_get_matches_from(args)?;
        Args::from_arg_matches(&matches)
    }

    #[test]
    fn app_cli_flattens_exactly_the_closed_graph_and_bounded_process_grace() {
        let args = try_parse_without_ambient_env([
            "bitmagnet-dht-observe",
            "--http-server-local-address",
            "127.0.0.1:0",
            "--dht-server-port",
            "0",
            "--dht-server-query-timeout",
            "1500ms",
            "--dht-crawler-scaling-factor",
            "2",
            "--dht-crawler-bootstrap-nodes",
            "one.invalid:1,two.invalid:2",
            "--dht-crawler-reseed-bootstrap-nodes-interval",
            "1m30s",
            "--graceful-shutdown-timeout-seconds",
            "7",
        ])
        .expect("observe-only app CLI parses");
        assert_eq!(args.graceful_shutdown_timeout.seconds(), 7);
        let projection = args.observe.projection().unwrap();
        assert_eq!(projection.http_listen_addr, "127.0.0.1:0".parse().unwrap());
        assert_eq!(projection.graph.runtime.bind_addr.port(), 0);
        assert_eq!(projection.graph.runtime.query_timeout.as_millis(), 1_500);
        assert_eq!(projection.graph.runtime.discovery_capacity.get(), 200);
        assert_eq!(projection.graph.maintenance.ping_capacity.get(), 2);
        assert_eq!(
            projection.graph.maintenance.bootstrap_ping.bootstrap_nodes,
            ["one.invalid:1", "two.invalid:2"]
        );
        assert_eq!(
            projection
                .graph
                .maintenance
                .bootstrap_ping
                .reseed_interval
                .as_secs(),
            90
        );

        assert!(try_parse_without_ambient_env([
            "bitmagnet-dht-observe",
            "--graceful-shutdown-timeout-seconds",
            "0",
        ])
        .is_err());
        assert!(try_parse_without_ambient_env([
            "bitmagnet-dht-observe",
            "--graceful-shutdown-timeout-seconds",
            "301",
        ])
        .is_err());
        assert!(try_parse_without_ambient_env([
            "bitmagnet-dht-observe",
            "--expected-goose-version",
            "29",
        ])
        .is_err());
    }

    #[test]
    fn args_have_exactly_seven_environment_assignments() {
        let actual = Args::command()
            .get_arguments()
            .filter_map(|argument| {
                argument.get_env().map(|value| {
                    (
                        argument.get_id().as_str().to_owned(),
                        value.to_string_lossy().into_owned(),
                    )
                })
            })
            .collect::<BTreeMap<_, _>>();
        let expected = [
            ("bootstrap_nodes", "DHT_CRAWLER_BOOTSTRAP_NODES"),
            (
                "graceful_shutdown_timeout",
                "BITMAGNET_DHT_OBSERVE_GRACEFUL_SHUTDOWN_TIMEOUT_SECONDS",
            ),
            ("dht_server_port", "DHT_SERVER_PORT"),
            ("dht_server_query_timeout", "DHT_SERVER_QUERY_TIMEOUT"),
            ("http_server_local_address", "HTTP_SERVER_LOCAL_ADDRESS"),
            ("scaling_factor", "DHT_CRAWLER_SCALING_FACTOR"),
            (
                "reseed_bootstrap_nodes_interval",
                "DHT_CRAWLER_RESEED_BOOTSTRAP_NODES_INTERVAL",
            ),
        ]
        .into_iter()
        .map(|(argument, environment)| (argument.to_owned(), environment.to_owned()))
        .collect();

        assert_eq!(actual, expected);
        assert!(!actual
            .values()
            .any(|value| value == "BITMAGNET_METRICS_ADDR"));
    }
}
