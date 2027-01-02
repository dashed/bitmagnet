use std::collections::BTreeMap;
use std::error::Error;
use std::ffi::OsString;
use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};
use std::num::NonZeroUsize;
use std::sync::Mutex;
use std::time::Duration;

use bitmagnet_dht::{
    DhtBootstrapPingProducerConfig, DhtBootstrapPingProducerConfigError,
    DhtCrawlerMaintenanceConfig, DhtCrawlerMaintenanceConfigError, DhtRuntimeConfig,
    DhtRuntimeConfigError, DhtStagePlaces, DhtWhichHashesRest, DHT_CHANNEL_MAX_CAPACITY,
};
use clap::{CommandFactory, FromArgMatches, Parser};

use super::{
    parse_go_duration, parse_go_http_listen_addr, DhtCrawlerAppConfig,
    DhtCrawlerAppConfigErrorKind, DhtCrawlerAppProjection, DhtCrawlerDownstreamConfig,
    DhtCrawlerDownstreamLaneConfig, DhtCrawlerObserveOnlyAppConfig,
    DhtCrawlerObserveOnlyAppProjection, DhtCrawlerObserveOnlyConfig, DhtInfoHashTriageConfig,
    DhtPeerWireMetaInfoRequesterConfig, DhtPersistTorrentWorkerConfig, DhtTorrentPlanConfig,
    DEFAULT_BLOCK_FILTER_REFRESH_INTERVAL, DEFAULT_BOOTSTRAP_NODES,
    DEFAULT_METAINFO_ENCRYPTED_SECOND_TRY, DEFAULT_METAINFO_KEY_MUTEX_SIZE,
    DEFAULT_METAINFO_REQUEST_TIMEOUT, DEFAULT_RESCRAPE_THRESHOLD, DEFAULT_SAVE_FILES_THRESHOLD,
    DEFAULT_SAVE_PIECES, DEFAULT_SCALING_FACTOR, DHT_CRAWLER_MAX_SCALING_FACTOR,
    EFFECTIVE_BOOTSTRAP_RESEED_INTERVAL,
};

const HTTP_LISTEN_ENV: &str = "HTTP_SERVER_LOCAL_ADDRESS";
static OBSERVE_ENV_LOCK: Mutex<()> = Mutex::new(());

struct EnvironmentRestore {
    name: &'static str,
    original: Option<OsString>,
}

impl EnvironmentRestore {
    fn set(name: &'static str, value: &str) -> Self {
        let original = std::env::var_os(name);
        std::env::set_var(name, value);
        Self { name, original }
    }
}

impl Drop for EnvironmentRestore {
    fn drop(&mut self) {
        match self.original.take() {
            Some(value) => std::env::set_var(self.name, value),
            None => std::env::remove_var(self.name),
        }
    }
}

fn supported_args() -> Vec<&'static str> {
    vec![
        "bitmagnet-dht-crawler",
        "--dht-server-port",
        "4444",
        "--dht-server-query-timeout",
        "1m30.5s",
        "--expected-goose-version",
        "29",
        "--dht-crawler-scaling-factor",
        "10",
        "--dht-crawler-bootstrap-nodes",
        "router.utorrent.com:6881,router.bittorrent.com:6881,dht.transmissionbt.com:6881,dht.aelitis.com:6881,router.silotis.us:6881,dht.libtorrent.org:25401",
        "--dht-crawler-reseed-bootstrap-nodes-interval",
        "10m",
        "--dht-crawler-save-files-threshold",
        "100",
        "--dht-crawler-save-pieces",
        "false",
        "--dht-crawler-rescrape-threshold",
        "720h",
        "--dht-crawler-block-filter-refresh-interval",
        "60s",
        "--metainfo-requester-request-timeout",
        "6s",
        "--metainfo-requester-key-mutex-size",
        "1000",
        "--metainfo-requester-encrypted-second-try",
        "false",
    ]
}

fn parse_without_environment(args: &[&str]) -> DhtCrawlerAppConfig {
    try_parse_without_environment(args).expect("parse config without ambient environment")
}

pub(crate) fn try_parse_without_environment(
    args: &[&str],
) -> Result<DhtCrawlerAppConfig, clap::Error> {
    let command = DhtCrawlerAppConfig::command()
        .mut_args(|argument| argument.env(Option::<&'static str>::None));
    let matches = command.try_get_matches_from(args)?;
    DhtCrawlerAppConfig::from_arg_matches(&matches)
}

fn parse_observe_without_environment(args: &[&str]) -> DhtCrawlerObserveOnlyAppConfig {
    let command = DhtCrawlerObserveOnlyAppConfig::command()
        .mut_args(|argument| argument.env(Option::<&'static str>::None));
    let matches = command
        .try_get_matches_from(args)
        .expect("parse observe-only config without ambient environment");
    DhtCrawlerObserveOnlyAppConfig::from_arg_matches(&matches)
        .expect("build typed observe-only config")
}

#[test]
fn observe_only_defaults_project_only_the_closed_graph_and_http_listener() {
    let config = parse_observe_without_environment(&["bitmagnet-dht-observe"]);
    let projection = config
        .projection()
        .expect("default observe policy is valid");
    let http_listen_addr = "0.0.0.0:3333".parse::<SocketAddr>().unwrap();

    assert_eq!(config.http_server_local_address(), http_listen_addr);
    assert_eq!(
        projection,
        DhtCrawlerObserveOnlyAppProjection {
            http_listen_addr,
            graph: DhtCrawlerObserveOnlyConfig::default(),
        }
    );
    assert_eq!(
        projection.clone().into_parts(),
        (http_listen_addr, DhtCrawlerObserveOnlyConfig::default())
    );
}

#[test]
fn observe_only_cli_projects_scaled_network_policy_without_writer_fields() {
    let config = parse_observe_without_environment(&[
        "bitmagnet-dht-observe",
        "--http-server-local-address",
        ":4445",
        "--dht-server-port",
        "4444",
        "--dht-server-query-timeout",
        "1500ms",
        "--dht-crawler-scaling-factor",
        "2",
        "--dht-crawler-bootstrap-nodes",
        "one.invalid:1,two.invalid:2",
        "--dht-crawler-reseed-bootstrap-nodes-interval",
        "1m30s",
    ]);
    let projection = config
        .projection()
        .expect("explicit observe policy is valid");

    assert_eq!(
        projection.http_listen_addr,
        "0.0.0.0:4445".parse::<SocketAddr>().unwrap()
    );
    assert_eq!(
        projection.graph.runtime.bind_addr,
        SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, 4444)
    );
    assert_eq!(
        projection.graph.runtime.query_timeout,
        Duration::from_millis(1_500)
    );
    assert_eq!(projection.graph.runtime.discovery_capacity.get(), 200);
    assert_eq!(projection.graph.maintenance.ping_capacity.get(), 2);
    assert_eq!(projection.graph.maintenance.find_node_capacity.get(), 20);
    assert_eq!(
        projection
            .graph
            .maintenance
            .sample_infohashes_capacity
            .get(),
        20
    );
    assert_eq!(projection.graph.observation_capacity.get(), 20);
    assert_eq!(
        projection.graph.maintenance.bootstrap_ping.bootstrap_nodes,
        ["one.invalid:1", "two.invalid:2"].map(str::to_owned)
    );
    assert_eq!(
        projection.graph.maintenance.bootstrap_ping.reseed_interval,
        Duration::from_secs(90)
    );

    let forbidden = DhtCrawlerObserveOnlyAppConfig::command()
        .mut_args(|argument| argument.env(Option::<&'static str>::None))
        .try_get_matches_from(["bitmagnet-dht-observe", "--expected-goose-version", "29"]);
    assert!(
        forbidden.is_err(),
        "observe-only CLI must expose no Goose pin"
    );
}

#[test]
fn observe_only_fields_have_exact_environment_keys_and_typed_addresses() {
    let environment_by_id = DhtCrawlerObserveOnlyAppConfig::command()
        .get_arguments()
        .map(|argument| {
            (
                argument.get_id().to_string(),
                argument
                    .get_env()
                    .expect("observe argument has an explicit environment key")
                    .to_string_lossy()
                    .into_owned(),
            )
        })
        .collect::<BTreeMap<_, _>>();
    assert_eq!(
        environment_by_id,
        BTreeMap::from([
            (
                "bootstrap_nodes".to_owned(),
                "DHT_CRAWLER_BOOTSTRAP_NODES".to_owned(),
            ),
            ("dht_server_port".to_owned(), "DHT_SERVER_PORT".to_owned()),
            (
                "dht_server_query_timeout".to_owned(),
                "DHT_SERVER_QUERY_TIMEOUT".to_owned(),
            ),
            (
                "http_server_local_address".to_owned(),
                "HTTP_SERVER_LOCAL_ADDRESS".to_owned(),
            ),
            (
                "reseed_bootstrap_nodes_interval".to_owned(),
                "DHT_CRAWLER_RESEED_BOOTSTRAP_NODES_INTERVAL".to_owned(),
            ),
            (
                "scaling_factor".to_owned(),
                "DHT_CRAWLER_SCALING_FACTOR".to_owned(),
            ),
        ])
    );

    let invalid = DhtCrawlerObserveOnlyAppConfig::command()
        .mut_args(|argument| argument.env(Option::<&'static str>::None))
        .try_get_matches_from([
            "bitmagnet-dht-observe",
            "--http-server-local-address",
            "not-an-address",
        ]);
    assert!(invalid.is_err());
}

#[test]
fn observe_only_go_listener_syntax_is_shared_by_cli_and_environment() {
    assert_eq!(
        parse_go_http_listen_addr(":3333").unwrap(),
        "0.0.0.0:3333".parse::<SocketAddr>().unwrap()
    );

    let _env_lock = OBSERVE_ENV_LOCK
        .lock()
        .unwrap_or_else(|error| error.into_inner());
    let _restore = EnvironmentRestore::set(HTTP_LISTEN_ENV, ":4555");
    let command = DhtCrawlerObserveOnlyAppConfig::command().mut_args(|argument| {
        if argument.get_id() == "http_server_local_address" {
            argument
        } else {
            argument.env(Option::<&'static str>::None)
        }
    });
    let matches = command
        .try_get_matches_from(["bitmagnet-dht-observe"])
        .expect("Go listener environment syntax parses");
    let config = DhtCrawlerObserveOnlyAppConfig::from_arg_matches(&matches)
        .expect("build typed observe-only environment config");
    assert_eq!(
        config.http_server_local_address(),
        "0.0.0.0:4555".parse::<SocketAddr>().unwrap()
    );
}

#[test]
fn observe_only_projection_rejects_invalid_scaling_and_reseed_policy() {
    let mut config = parse_observe_without_environment(&["bitmagnet-dht-observe"]);
    config.scaling_factor = 0;
    assert_eq!(
        config.projection().unwrap_err().into_kind(),
        DhtCrawlerAppConfigErrorKind::ScalingFactorZero
    );

    config.scaling_factor = DHT_CRAWLER_MAX_SCALING_FACTOR + 1;
    let over_max_capacity = NonZeroUsize::new(
        config
            .scaling_factor
            .checked_mul(100)
            .expect("one over Tokio's divided limit still fits usize"),
    )
    .unwrap();
    assert_eq!(
        config.projection().unwrap_err().into_kind(),
        DhtCrawlerAppConfigErrorKind::Runtime(DhtRuntimeConfigError::DiscoveryCapacityOutOfRange {
            capacity: over_max_capacity,
            maximum: DHT_CHANNEL_MAX_CAPACITY,
        })
    );

    config.scaling_factor = DHT_CRAWLER_MAX_SCALING_FACTOR;
    config.reseed_bootstrap_nodes_interval = Duration::MAX;
    assert_eq!(
        config.projection().unwrap_err().into_kind(),
        DhtCrawlerAppConfigErrorKind::Maintenance(DhtCrawlerMaintenanceConfigError::BootstrapPing(
            DhtBootstrapPingProducerConfigError::ReseedIntervalOutOfRange
        ))
    );
}

#[test]
fn clap_defaults_match_the_effective_supported_contract() {
    let config =
        parse_without_environment(&["bitmagnet-dht-crawler", "--expected-goose-version", "29"]);

    let projection = config.projection().expect("default config is supported");
    assert_eq!(config.dht_server_port(), 3334);
    assert_eq!(config.dht_server_query_timeout(), Duration::from_secs(4));
    assert_eq!(
        config.bootstrap_nodes(),
        DEFAULT_BOOTSTRAP_NODES.map(str::to_owned)
    );
    assert_eq!(
        config.reseed_bootstrap_nodes_interval(),
        EFFECTIVE_BOOTSTRAP_RESEED_INTERVAL
    );
    assert_eq!(config.save_files_threshold(), DEFAULT_SAVE_FILES_THRESHOLD);
    assert_eq!(config.save_pieces(), DEFAULT_SAVE_PIECES);
    assert_eq!(config.rescrape_threshold(), DEFAULT_RESCRAPE_THRESHOLD);
    assert_eq!(
        config.block_filter_refresh_interval(),
        DEFAULT_BLOCK_FILTER_REFRESH_INTERVAL
    );
    assert_eq!(
        config.metainfo_request_timeout(),
        DEFAULT_METAINFO_REQUEST_TIMEOUT
    );
    assert_eq!(
        config.metainfo_key_mutex_size(),
        DEFAULT_METAINFO_KEY_MUTEX_SIZE
    );
    assert_eq!(
        config.metainfo_encrypted_second_try(),
        DEFAULT_METAINFO_ENCRYPTED_SECOND_TRY
    );
    assert_eq!(
        projection.clone().into_parts(),
        (
            DhtRuntimeConfig::default(),
            DhtCrawlerMaintenanceConfig::default(),
            DhtCrawlerDownstreamConfig::default(),
        ),
        "the committed three-part decomposition remains source-compatible"
    );
    assert_eq!(
        projection,
        DhtCrawlerAppProjection {
            expected_goose_version: 29,
            runtime: DhtRuntimeConfig::default(),
            maintenance: DhtCrawlerMaintenanceConfig::default(),
            downstream: DhtCrawlerDownstreamConfig::default(),
        },
        "application defaults must preserve every effective graph default"
    );
}

#[test]
fn explicit_supported_cli_is_typed_validated_and_converts_without_side_effects() {
    let config = DhtCrawlerAppConfig::try_parse_from(supported_args()).expect("parse config");
    config.validate().expect("supported config");
    let projection = config.projection().expect("complete projection");

    assert_eq!(config.expected_goose_version(), 29);
    assert_eq!(config.scaling_factor(), DEFAULT_SCALING_FACTOR);
    assert_eq!(
        config.bootstrap_nodes(),
        DEFAULT_BOOTSTRAP_NODES.map(str::to_owned)
    );
    assert_eq!(
        config.reseed_bootstrap_nodes_interval(),
        EFFECTIVE_BOOTSTRAP_RESEED_INTERVAL
    );
    assert_eq!(config.save_files_threshold(), DEFAULT_SAVE_FILES_THRESHOLD);
    assert_eq!(config.save_pieces(), DEFAULT_SAVE_PIECES);
    assert_eq!(config.rescrape_threshold(), DEFAULT_RESCRAPE_THRESHOLD);
    assert_eq!(
        config.block_filter_refresh_interval(),
        DEFAULT_BLOCK_FILTER_REFRESH_INTERVAL
    );
    assert_eq!(
        config.metainfo_request_timeout(),
        DEFAULT_METAINFO_REQUEST_TIMEOUT
    );
    assert_eq!(
        config.metainfo_key_mutex_size(),
        DEFAULT_METAINFO_KEY_MUTEX_SIZE
    );
    assert_eq!(
        config.metainfo_encrypted_second_try(),
        DEFAULT_METAINFO_ENCRYPTED_SECOND_TRY
    );

    let runtime = DhtRuntimeConfig::try_from(&config).expect("runtime config");
    assert_eq!(runtime, projection.runtime);
    assert_eq!(config.dht_runtime_config().unwrap(), projection.runtime);
    assert_eq!(
        DhtCrawlerMaintenanceConfig::try_from(&config).unwrap(),
        projection.maintenance
    );
    assert_eq!(config.maintenance_config().unwrap(), projection.maintenance);
    assert_eq!(
        DhtCrawlerDownstreamConfig::try_from(&config).unwrap(),
        projection.downstream
    );
    assert_eq!(config.downstream_config().unwrap(), projection.downstream);
    assert_eq!(
        runtime.bind_addr,
        SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, 4444)
    );
    assert_eq!(runtime.query_timeout, Duration::from_millis(90_500));
    assert_eq!(
        runtime.sample_infohashes_interval,
        DhtRuntimeConfig::default().sample_infohashes_interval
    );
}

#[test]
fn no_hash_rests_unless_it_is_set() {
    let which = |words: &[&str]| {
        let words = [
            &["bitmagnet-dht-crawler", "--expected-goose-version", "29"],
            words,
        ];
        let config = parse_without_environment(&words.concat());
        config.maintenance_config().unwrap().rest_failed_hashes
    };
    assert_eq!(which(&[]), None);
    for (word, expected) in [
        ("none", None),
        ("count", Some(DhtWhichHashesRest::Count)),
        ("half", Some(DhtWhichHashesRest::Half)),
        ("all", Some(DhtWhichHashesRest::All)),
        ("all_by_address", Some(DhtWhichHashesRest::AllByAddress)),
    ] {
        assert_eq!(which(&["--dht-crawler-rest-failed-hashes", word]), expected);
    }
}

#[test]
fn every_cli_field_has_an_explicit_go_compatible_environment_name() {
    let environment_by_id = DhtCrawlerAppConfig::command()
        .get_arguments()
        .map(|argument| {
            (
                argument.get_id().to_string(),
                argument
                    .get_env()
                    .expect("application argument has explicit environment key")
                    .to_string_lossy()
                    .into_owned(),
            )
        })
        .collect::<BTreeMap<_, _>>();

    assert_eq!(
        environment_by_id,
        BTreeMap::from([
            (
                "block_filter_refresh_interval".to_owned(),
                "DHT_CRAWLER_BLOCK_FILTER_REFRESH_INTERVAL".to_owned()
            ),
            (
                "bootstrap_nodes".to_owned(),
                "DHT_CRAWLER_BOOTSTRAP_NODES".to_owned()
            ),
            ("dht_server_port".to_owned(), "DHT_SERVER_PORT".to_owned()),
            (
                "dht_server_query_timeout".to_owned(),
                "DHT_SERVER_QUERY_TIMEOUT".to_owned()
            ),
            (
                "get_peers_more_nodes".to_owned(),
                "DHT_CRAWLER_GET_PEERS_MORE_NODES".to_owned()
            ),
            (
                "get_peers_places".to_owned(),
                "DHT_CRAWLER_GET_PEERS_PLACES".to_owned()
            ),
            (
                "expected_goose_version".to_owned(),
                "BITMAGNET_DHT_CRAWLER_EXPECTED_GOOSE_VERSION".to_owned()
            ),
            (
                "file_list_write_mode".to_owned(),
                "DHT_CRAWLER_FILE_LIST_WRITE_MODE".to_owned()
            ),
            (
                "metainfo_encrypted_second_try".to_owned(),
                "METAINFO_REQUESTER_ENCRYPTED_SECOND_TRY".to_owned()
            ),
            (
                "metainfo_key_mutex_size".to_owned(),
                "METAINFO_REQUESTER_KEY_MUTEX_SIZE".to_owned()
            ),
            (
                "metainfo_request_timeout".to_owned(),
                "METAINFO_REQUESTER_REQUEST_TIMEOUT".to_owned()
            ),
            ("places".to_owned(), "DHT_CRAWLER_PLACES".to_owned()),
            (
                "request_meta_info_places".to_owned(),
                "DHT_CRAWLER_REQUEST_META_INFO_PLACES".to_owned()
            ),
            (
                "rescrape_threshold".to_owned(),
                "DHT_CRAWLER_RESCRAPE_THRESHOLD".to_owned()
            ),
            (
                "reseed_bootstrap_nodes_interval".to_owned(),
                "DHT_CRAWLER_RESEED_BOOTSTRAP_NODES_INTERVAL".to_owned()
            ),
            (
                "rest_failed_hashes".to_owned(),
                "DHT_CRAWLER_REST_FAILED_HASHES".to_owned()
            ),
            (
                "sample_infohashes_places".to_owned(),
                "DHT_CRAWLER_SAMPLE_INFOHASHES_PLACES".to_owned()
            ),
            (
                "save_files_threshold".to_owned(),
                "DHT_CRAWLER_SAVE_FILES_THRESHOLD".to_owned()
            ),
            (
                "save_pieces".to_owned(),
                "DHT_CRAWLER_SAVE_PIECES".to_owned()
            ),
            (
                "scaling_factor".to_owned(),
                "DHT_CRAWLER_SCALING_FACTOR".to_owned()
            ),
        ])
    );
}

#[test]
fn supported_downstream_nondefaults_project_to_every_consuming_policy() {
    for (threshold, save_pieces) in [("0", "false"), ("500000", "true")] {
        let mut args = supported_args();
        for (flag, replacement) in [
            ("--dht-crawler-scaling-factor", "2"),
            ("--dht-crawler-save-files-threshold", threshold),
            ("--dht-crawler-save-pieces", save_pieces),
            ("--dht-crawler-rescrape-threshold", "48h"),
            ("--dht-crawler-block-filter-refresh-interval", "2m30s"),
            ("--metainfo-requester-request-timeout", "1500ms"),
            ("--metainfo-requester-encrypted-second-try", save_pieces),
        ] {
            let value_index = args
                .iter()
                .position(|value| *value == flag)
                .expect("supported args contain downstream flag")
                + 1;
            args[value_index] = replacement;
        }

        let config = DhtCrawlerAppConfig::try_parse_from(args).expect("typed nondefaults");
        config.validate().expect("wired nondefaults are supported");
        let downstream = config.downstream_config().expect("downstream projection");
        let threshold = threshold.parse::<u64>().unwrap();
        let save_pieces = save_pieces.parse::<bool>().unwrap();

        assert_eq!(
            downstream.get_peers_lane,
            DhtCrawlerDownstreamLaneConfig {
                route_capacity: NonZeroUsize::new(20).unwrap(),
                worker_max_inflight: DhtStagePlaces::new(NonZeroUsize::new(40).unwrap()),
            }
        );
        assert_eq!(
            downstream.scrape_lane,
            DhtCrawlerDownstreamLaneConfig {
                route_capacity: NonZeroUsize::new(20).unwrap(),
                worker_max_inflight: NonZeroUsize::new(40).unwrap(),
            }
        );
        assert_eq!(
            downstream.request_meta_info_lane,
            DhtCrawlerDownstreamLaneConfig {
                route_capacity: NonZeroUsize::new(20).unwrap(),
                worker_max_inflight: DhtStagePlaces::new(NonZeroUsize::new(80).unwrap()),
            }
        );

        assert_eq!(
            downstream.triage,
            DhtInfoHashTriageConfig {
                save_files_threshold: threshold,
                rescrape_threshold: Duration::from_secs(48 * 60 * 60),
                ..DhtInfoHashTriageConfig::default()
            }
        );
        assert_eq!(
            downstream.block_filter_refresh_interval,
            Duration::from_secs(150)
        );
        assert_eq!(
            downstream.persist_torrent,
            DhtPersistTorrentWorkerConfig {
                plan_config: DhtTorrentPlanConfig {
                    save_files_threshold: threshold,
                    save_pieces,
                    file_list_write_mode: crate::FileListWriteMode::DualWrite,
                },
                ..DhtPersistTorrentWorkerConfig::default()
            }
        );
        assert_eq!(
            downstream.metainfo_requester,
            DhtPeerWireMetaInfoRequesterConfig {
                request_timeout: Duration::from_millis(1_500),
                encrypted_second_try: save_pieces,
                ..DhtPeerWireMetaInfoRequesterConfig::default()
            }
        );
        assert_eq!(
            DhtCrawlerDownstreamConfig::try_from(&config).unwrap(),
            downstream,
            "the trait and method projections must be identical"
        );
    }
}

#[test]
fn the_number_of_closer_nodes_reaches_the_lookup_and_is_seven_at_most() {
    let flag = "--dht-crawler-get-peers-more-nodes";
    for (args, nodes) in [
        (vec![], 0),
        (vec![flag, "0"], 0),
        (vec![flag, "3"], 3),
        (vec![flag, "7"], 7),
        (vec![flag, "8"], 7),
        (vec![flag, "18446744073709551615"], 7),
    ] {
        let args = [supported_args(), args].concat();
        let config = parse_without_environment(&args);
        let downstream = config.downstream_config().expect("it is supported");
        assert_eq!(downstream.get_peers_more_nodes.get(), nodes, "{args:?}");
    }
    let negative = [supported_args(), vec![flag, "-1"]].concat();
    assert!(try_parse_without_environment(&negative).is_err());
}

#[test]
fn file_list_write_mode_flag_selects_dual_write_or_blob_only_and_rejects_unknown_values() {
    let flag = "--dht-crawler-file-list-write-mode";
    for (args, expected) in [
        (vec![], crate::FileListWriteMode::DualWrite),
        (
            vec![flag, "dual_write"],
            crate::FileListWriteMode::DualWrite,
        ),
        (vec![flag, "blob_only"], crate::FileListWriteMode::BlobOnly),
    ] {
        let args = [supported_args(), args].concat();
        let config = parse_without_environment(&args);
        assert_eq!(config.file_list_write_mode(), expected, "{args:?}");
        let downstream = config.downstream_config().expect("mode is supported");
        assert_eq!(
            downstream.persist_torrent.plan_config.file_list_write_mode, expected,
            "{args:?}"
        );
    }
    let invalid = [supported_args(), vec![flag, "invalid_mode"]].concat();
    assert!(try_parse_without_environment(&invalid).is_err());
}

#[test]
fn ordered_bootstrap_occurrences_and_positive_reseed_project_without_normalization() {
    let mut args = supported_args();
    for (flag, replacement) in [
        (
            "--dht-crawler-bootstrap-nodes",
            "first.example:1,,third.example:3,first.example:1",
        ),
        ("--dht-crawler-reseed-bootstrap-nodes-interval", "1m30.5s"),
    ] {
        let value_index = args
            .iter()
            .position(|value| *value == flag)
            .expect("supported args contain bootstrap flag")
            + 1;
        args[value_index] = replacement;
    }

    let config = DhtCrawlerAppConfig::try_parse_from(args).expect("typed bootstrap config");
    config
        .validate()
        .expect("wired bootstrap config is supported");
    let expected = DhtCrawlerMaintenanceConfig {
        bootstrap_ping: DhtBootstrapPingProducerConfig {
            bootstrap_nodes: vec![
                "first.example:1".to_owned(),
                String::new(),
                "third.example:3".to_owned(),
                "first.example:1".to_owned(),
            ],
            reseed_interval: Duration::from_millis(90_500),
        },
        ..DhtCrawlerMaintenanceConfig::default()
    };
    assert_eq!(config.maintenance_config().unwrap(), expected);
    assert_eq!(
        DhtCrawlerMaintenanceConfig::try_from(&config).unwrap(),
        expected
    );
}

#[test]
fn scaling_factor_projects_every_graph_budget_and_keeps_unrelated_policy_fixed() {
    for (scaling_factor, discovery, ping, ten_scaling, twenty_scaling, forty_scaling) in
        [(2, 200, 2, 20, 40, 80), (10, 1_000, 10, 100, 200, 400)]
    {
        let mut config =
            parse_without_environment(&["bitmagnet-dht-crawler", "--expected-goose-version", "29"]);
        config.scaling_factor = scaling_factor;
        let projection = config.projection().expect("bounded scaling projection");

        assert_eq!(
            projection.runtime.discovery_capacity,
            NonZeroUsize::new(discovery).unwrap()
        );
        assert_eq!(
            projection.runtime.bind_addr,
            DhtRuntimeConfig::default().bind_addr
        );
        assert_eq!(
            projection.runtime.query_timeout,
            DhtRuntimeConfig::default().query_timeout
        );
        assert_eq!(
            projection.runtime.sample_infohashes_interval,
            DhtRuntimeConfig::default().sample_infohashes_interval
        );

        assert_eq!(
            projection.maintenance.ping_capacity,
            NonZeroUsize::new(ping).unwrap()
        );
        assert_eq!(
            projection.maintenance.find_node_capacity,
            NonZeroUsize::new(ten_scaling).unwrap()
        );
        assert_eq!(
            projection.maintenance.sample_infohashes_capacity,
            NonZeroUsize::new(ten_scaling).unwrap()
        );
        assert_eq!(
            projection.maintenance.sample_infohashes_places.get(),
            NonZeroUsize::new(ten_scaling).unwrap()
        );
        assert_eq!(
            projection.maintenance.bootstrap_ping,
            DhtBootstrapPingProducerConfig::default()
        );

        let ten_scaling = NonZeroUsize::new(ten_scaling).unwrap();
        let twenty_scaling = NonZeroUsize::new(twenty_scaling).unwrap();
        let forty_scaling = NonZeroUsize::new(forty_scaling).unwrap();
        assert_eq!(projection.downstream.root_triage_capacity, ten_scaling);
        assert_eq!(
            projection.downstream.get_peers_lane,
            DhtCrawlerDownstreamLaneConfig {
                route_capacity: ten_scaling,
                worker_max_inflight: DhtStagePlaces::new(twenty_scaling),
            }
        );
        assert_eq!(
            projection.downstream.scrape_lane,
            DhtCrawlerDownstreamLaneConfig {
                route_capacity: ten_scaling,
                worker_max_inflight: twenty_scaling,
            }
        );
        assert_eq!(
            projection.downstream.request_meta_info_lane,
            DhtCrawlerDownstreamLaneConfig {
                route_capacity: ten_scaling,
                worker_max_inflight: DhtStagePlaces::new(forty_scaling),
            }
        );
        assert_eq!(
            projection.downstream.triage,
            DhtInfoHashTriageConfig::default()
        );
        assert_eq!(
            projection.downstream.persist_torrent,
            DhtPersistTorrentWorkerConfig::default()
        );
        assert_eq!(
            projection.downstream.metainfo_requester,
            DhtPeerWireMetaInfoRequesterConfig::default()
        );
    }
}

/// The number, and 1 in its place, so that what else is there can be compared.
fn take<Stage>(places: &mut DhtStagePlaces<Stage>) -> usize {
    let one = DhtStagePlaces::new(NonZeroUsize::MIN);
    std::mem::replace(places, one).get().get()
}

mod budget_histories;

fn take_places(projection: &mut DhtCrawlerAppProjection) -> [usize; 3] {
    let downstream = &mut projection.downstream;
    [
        take(&mut projection.maintenance.sample_infohashes_places),
        take(&mut downstream.get_peers_lane.worker_max_inflight),
        take(&mut downstream.request_meta_info_lane.worker_max_inflight),
    ]
}

#[test]
fn a_budget_replaces_the_places_of_three_stages_and_nothing_else() {
    let places = |more: &[&'static str]| {
        let mut args = supported_args();
        args.extend(more);
        let config = DhtCrawlerAppConfig::try_parse_from(args).expect("typed places");
        let mut projection = config.projection().expect("enough places");
        let three = take_places(&mut projection);
        (three, projection)
    };
    let (today, rest) = places(&[]);
    assert_eq!(today, [100, 200, 400]);

    for (setting, number, expected) in [
        ("--dht-crawler-places", "1000", [606, 52, 342]),
        ("--dht-crawler-places", "4589", [2_784, 236, 1_569]),
        ("--dht-crawler-places", "8000", [4_853, 412, 2_735]),
        ("--dht-crawler-places", "3", [1, 1, 1]),
        ("--dht-crawler-sample-infohashes-places", "7", [7, 200, 400]),
        ("--dht-crawler-get-peers-places", "7", [100, 7, 400]),
        ("--dht-crawler-request-meta-info-places", "7", [100, 200, 7]),
    ] {
        assert_eq!(
            places(&[setting, number]),
            (expected, rest.clone()),
            "{setting} {number}"
        );
    }
}

#[test]
fn a_budget_and_a_number_for_a_stage_exclude_each_other() {
    for (flag, stage) in [
        (
            "--dht-crawler-sample-infohashes-places",
            "DHT_CRAWLER_SAMPLE_INFOHASHES_PLACES",
        ),
        (
            "--dht-crawler-get-peers-places",
            "DHT_CRAWLER_GET_PEERS_PLACES",
        ),
        (
            "--dht-crawler-request-meta-info-places",
            "DHT_CRAWLER_REQUEST_META_INFO_PLACES",
        ),
    ] {
        let mut args = supported_args();
        // Also if the three would stay within the budget.
        args.extend(["--dht-crawler-places", "1000", flag, "1"]);
        let error = DhtCrawlerAppConfig::try_parse_from(args)
            .expect("typed places")
            .projection()
            .expect_err(stage);
        assert_eq!(
            error.to_string(),
            format!(
                "DHT_CRAWLER_PLACES and {stage} exclude each other: \
                 set a budget, or numbers for single stages"
            )
        );
    }
}

#[test]
fn a_stage_without_a_place_is_refused() {
    let config = |more: &[&'static str]| {
        let mut args = supported_args();
        args.extend(more);
        DhtCrawlerAppConfig::try_parse_from(args)
    };
    let error = config(&["--dht-crawler-places", "2"])
        .expect("a number")
        .projection()
        .unwrap_err();
    assert_eq!(
        error.kind(),
        &DhtCrawlerAppConfigErrorKind::PlacesOutOfRange { budget: 2 }
    );
    for stage in [
        "--dht-crawler-sample-infohashes-places",
        "--dht-crawler-get-peers-places",
        "--dht-crawler-request-meta-info-places",
    ] {
        assert!(config(&[stage, "0"]).is_err(), "{stage}");
    }
}

#[test]
fn scaling_failures_are_typed_borrowed_and_have_deterministic_precedence() {
    let mut config =
        parse_without_environment(&["bitmagnet-dht-crawler", "--expected-goose-version", "29"]);
    config.scaling_factor = 0;
    config.metainfo_key_mutex_size = DEFAULT_METAINFO_KEY_MUTEX_SIZE + 1;
    let unchanged = config.clone();
    for error in [
        config.validate().unwrap_err(),
        config.projection().unwrap_err(),
        config.dht_runtime_config().unwrap_err(),
        config.maintenance_config().unwrap_err(),
        config.downstream_config().unwrap_err(),
        DhtRuntimeConfig::try_from(&config).unwrap_err(),
        DhtCrawlerMaintenanceConfig::try_from(&config).unwrap_err(),
        DhtCrawlerDownstreamConfig::try_from(&config).unwrap_err(),
    ] {
        assert_eq!(
            error.kind(),
            &DhtCrawlerAppConfigErrorKind::ScalingFactorZero
        );
    }
    assert_eq!(
        config, unchanged,
        "borrowed failure must preserve all policy"
    );

    config.scaling_factor = usize::MAX;
    assert_eq!(
        config.projection().unwrap_err().into_kind(),
        DhtCrawlerAppConfigErrorKind::ScalingCapacityOverflow {
            scaling_factor: usize::MAX,
            multiplier: 100,
        }
    );

    config.scaling_factor = DHT_CRAWLER_MAX_SCALING_FACTOR + 1;
    let over_max_capacity = NonZeroUsize::new(
        config
            .scaling_factor
            .checked_mul(100)
            .expect("one over Tokio's divided limit still fits usize"),
    )
    .unwrap();
    let error = config.projection().unwrap_err();
    assert_eq!(
        error.kind(),
        &DhtCrawlerAppConfigErrorKind::Runtime(
            DhtRuntimeConfigError::DiscoveryCapacityOutOfRange {
                capacity: over_max_capacity,
                maximum: DHT_CHANNEL_MAX_CAPACITY,
            }
        )
    );
    let kind_source = error
        .source()
        .expect("the public wrapper exposes its typed kind");
    assert!(kind_source
        .downcast_ref::<DhtCrawlerAppConfigErrorKind>()
        .is_some());
    assert_eq!(
        kind_source
            .source()
            .and_then(|source| source.downcast_ref::<DhtRuntimeConfigError>()),
        Some(&DhtRuntimeConfigError::DiscoveryCapacityOutOfRange {
            capacity: over_max_capacity,
            maximum: DHT_CHANNEL_MAX_CAPACITY,
        })
    );
    assert_eq!(
        error.into_kind(),
        DhtCrawlerAppConfigErrorKind::Runtime(DhtRuntimeConfigError::DiscoveryCapacityOutOfRange {
            capacity: over_max_capacity,
            maximum: DHT_CHANNEL_MAX_CAPACITY,
        })
    );

    config.scaling_factor = DHT_CRAWLER_MAX_SCALING_FACTOR;
    config.metainfo_key_mutex_size = DEFAULT_METAINFO_KEY_MUTEX_SIZE;
    let maximum = config
        .projection()
        .expect("maximum safe scaling projection");
    assert_eq!(
        maximum.runtime.discovery_capacity,
        NonZeroUsize::new(DHT_CRAWLER_MAX_SCALING_FACTOR * 100).unwrap()
    );

    config.reseed_bootstrap_nodes_interval = Duration::MAX;
    assert_eq!(
        config.projection().unwrap_err().into_kind(),
        DhtCrawlerAppConfigErrorKind::Maintenance(DhtCrawlerMaintenanceConfigError::BootstrapPing(
            DhtBootstrapPingProducerConfigError::ReseedIntervalOutOfRange
        ))
    );
}

#[test]
fn unsupported_remaining_nondefaults_are_rejected_instead_of_ignored() {
    let cases = [("--metainfo-requester-key-mutex-size", "1001")];

    for (flag, replacement) in cases {
        let mut args = supported_args();
        let value_index = args
            .iter()
            .position(|value| *value == flag)
            .expect("supported args contain flag")
            + 1;
        args[value_index] = replacement;
        let config = DhtCrawlerAppConfig::try_parse_from(args).expect("typed nondefault");
        let error = config.validate().expect_err("nondefault must be rejected");
        assert_eq!(
            error.into_kind(),
            DhtCrawlerAppConfigErrorKind::UnsupportedValue {
                name: "METAINFO_REQUESTER_KEY_MUTEX_SIZE",
                configured: "1001".to_owned(),
                supported: "1000".to_owned(),
            }
        );
    }
}

#[test]
fn goose_version_is_required_and_typed() {
    let command = DhtCrawlerAppConfig::command();
    let expected_goose_version = command
        .get_arguments()
        .find(|argument| argument.get_id() == "expected_goose_version")
        .expect("expected Goose argument");
    assert!(expected_goose_version.is_required_set());
    assert!(expected_goose_version.get_default_values().is_empty());
    assert!(DhtCrawlerAppConfig::try_parse_from(["bitmagnet-dht-crawler"]).is_err());

    let mut args = supported_args();
    let value_index = args
        .iter()
        .position(|value| *value == "--expected-goose-version")
        .expect("supported args contain expected Goose flag")
        + 1;
    args[value_index] = "0";
    let non_positive =
        DhtCrawlerAppConfig::try_parse_from(args).expect_err("Goose version must be positive");
    assert!(non_positive.to_string().contains("must be positive"));
}

#[test]
fn go_duration_parser_covers_documented_units_and_rejects_lossy_inputs() {
    assert!(parse_go_duration("0").is_err());
    assert_eq!(
        parse_go_duration("1h2m3.004005006s").unwrap(),
        Duration::new(3_723, 4_005_006)
    );
    assert_eq!(parse_go_duration("1ms").unwrap(), Duration::from_millis(1));
    assert_eq!(parse_go_duration("1us").unwrap(), Duration::from_micros(1));
    assert_eq!(parse_go_duration("1µs").unwrap(), Duration::from_micros(1));
    assert_eq!(parse_go_duration("1μs").unwrap(), Duration::from_micros(1));
    assert_eq!(parse_go_duration("1ns").unwrap(), Duration::from_nanos(1));
    assert!(parse_go_duration("1500").is_err());
    assert!(parse_go_duration("-1s").is_err());
    assert!(parse_go_duration("0.9ns").is_err());
    assert!(parse_go_duration("9223372036854775808ns").is_err());
    assert!(parse_go_duration(" 4s").is_err());
    assert!(parse_go_duration("4s ").is_err());
}
