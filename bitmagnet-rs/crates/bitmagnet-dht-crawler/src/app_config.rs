use std::fmt::Debug;
use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};
use std::num::NonZeroUsize;
use std::time::Duration;

use bitmagnet_dht::{
    DhtBootstrapPingProducerConfig, DhtCrawlerMaintenanceConfig, DhtCrawlerMaintenanceConfigError,
    DhtRuntimeConfig, DhtRuntimeConfigError, DhtWhichHashesRest,
};
use clap::{Parser, ValueEnum};

use crate::closer_nodes::DhtGetPeersMoreNodes;
use crate::stage_places::StagePlaces;
use crate::{
    DhtCrawlerDownstreamConfig, DhtCrawlerDownstreamConfigError, DhtCrawlerDownstreamLaneConfig,
    DhtCrawlerObserveOnlyConfig, DhtInfoHashTriageConfig, DhtPeerWireMetaInfoRequesterConfig,
    DhtPersistTorrentWorkerConfig, DhtTorrentPlanConfig, FileListWriteMode,
};

/// Go's ordered `dht_crawler.bootstrap_nodes` default.
///
/// Order is application behavior: the bootstrap producer traverses this list in
/// order. Keep this synchronized with `internal/dhtcrawler/config.go`.
#[cfg(test)]
const DEFAULT_BOOTSTRAP_NODES: [&str; 6] = [
    "router.utorrent.com:6881",
    "router.bittorrent.com:6881",
    "dht.transmissionbt.com:6881",
    "dht.aelitis.com:6881",
    "router.silotis.us:6881",
    "dht.libtorrent.org:25401",
];

const DEFAULT_BOOTSTRAP_NODES_CSV: &str = "router.utorrent.com:6881,router.bittorrent.com:6881,dht.transmissionbt.com:6881,dht.aelitis.com:6881,router.silotis.us:6881,dht.libtorrent.org:25401";
const DEFAULT_SCALING_FACTOR: usize = 10;
#[cfg(test)]
const EFFECTIVE_BOOTSTRAP_RESEED_INTERVAL: Duration = Duration::from_secs(10 * 60);
const DEFAULT_SAVE_FILES_THRESHOLD: u64 = 100;
const DEFAULT_SAVE_PIECES: bool = false;
#[cfg(test)]
const DEFAULT_RESCRAPE_THRESHOLD: Duration = Duration::from_secs(30 * 24 * 60 * 60);
#[cfg(test)]
const DEFAULT_BLOCK_FILTER_REFRESH_INTERVAL: Duration = Duration::from_secs(60);
#[cfg(test)]
const DEFAULT_METAINFO_REQUEST_TIMEOUT: Duration = Duration::from_secs(6);
const DEFAULT_METAINFO_KEY_MUTEX_SIZE: usize = 1_000;
const DEFAULT_METAINFO_ENCRYPTED_SECOND_TRY: bool = false;

/// Largest application scaling factor whose `100 * S` discovery route fits
/// Tokio's bounded-channel limit.
#[cfg(test)]
const DHT_CRAWLER_MAX_SCALING_FACTOR: usize = bitmagnet_dht::DHT_CHANNEL_MAX_CAPACITY / 100;

/// Complete side-effect-free projection for the observe-only executable.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct DhtCrawlerObserveOnlyAppProjection {
    /// HTTP health and diagnostics listener.
    pub http_listen_addr: SocketAddr,
    /// Closed runtime, maintenance, and counter-only observation graph.
    pub graph: DhtCrawlerObserveOnlyConfig,
}

impl DhtCrawlerObserveOnlyAppProjection {
    /// Consume the projection into its listener and closed graph policies.
    #[must_use]
    pub fn into_parts(self) -> (SocketAddr, DhtCrawlerObserveOnlyConfig) {
        (self.http_listen_addr, self.graph)
    }
}

/// Pure CLI and environment policy for the PostgreSQL-nonmutating DHT soak.
///
/// The absence of database, Goose, blocker, peer-wire, and persistence fields
/// is deliberate. This type can project only the closed runtime-maintenance-
/// observer graph plus its HTTP listener.
#[derive(Clone, Debug, Parser, PartialEq, Eq)]
#[command(
    name = "bitmagnet-dht-observe",
    about = "PostgreSQL-nonmutating Rust DHT network observer",
    disable_help_subcommand = true
)]
pub struct DhtCrawlerObserveOnlyAppConfig {
    /// Address for liveness, readiness, and diagnostic HTTP endpoints.
    #[arg(
        long = "http-server-local-address",
        env = "HTTP_SERVER_LOCAL_ADDRESS",
        default_value = ":3333",
        value_parser = parse_go_http_listen_addr
    )]
    http_server_local_address: SocketAddr,

    /// IPv4 UDP port used by the DHT server.
    #[arg(
        long = "dht-server-port",
        env = "DHT_SERVER_PORT",
        default_value_t = 3334
    )]
    dht_server_port: u16,

    /// DHT query timeout in Go duration syntax (for example `1500ms` or `4s`).
    #[arg(
        long = "dht-server-query-timeout",
        env = "DHT_SERVER_QUERY_TIMEOUT",
        default_value = "4s",
        value_parser = parse_go_duration
    )]
    dht_server_query_timeout: Duration,

    /// Go-compatible crawler scaling factor.
    #[arg(
        long = "dht-crawler-scaling-factor",
        env = "DHT_CRAWLER_SCALING_FACTOR",
        default_value_t = DEFAULT_SCALING_FACTOR
    )]
    scaling_factor: usize,

    /// Ordered, comma-delimited Go bootstrap node list.
    #[arg(
        long = "dht-crawler-bootstrap-nodes",
        env = "DHT_CRAWLER_BOOTSTRAP_NODES",
        value_delimiter = ',',
        default_value = DEFAULT_BOOTSTRAP_NODES_CSV
    )]
    bootstrap_nodes: Vec<String>,

    /// Fresh delay between completed bootstrap resolution rounds.
    #[arg(
        long = "dht-crawler-reseed-bootstrap-nodes-interval",
        env = "DHT_CRAWLER_RESEED_BOOTSTRAP_NODES_INTERVAL",
        default_value = "10m",
        value_parser = parse_go_duration
    )]
    reseed_bootstrap_nodes_interval: Duration,
}

impl DhtCrawlerObserveOnlyAppConfig {
    /// Project and validate the entire closed graph before binding a socket.
    pub fn projection(
        &self,
    ) -> Result<DhtCrawlerObserveOnlyAppProjection, DhtCrawlerAppConfigError> {
        if self.scaling_factor == 0 {
            return Err(DhtCrawlerAppConfigError::new(
                DhtCrawlerAppConfigErrorKind::ScalingFactorZero,
            ));
        }
        let runtime = DhtRuntimeConfig {
            bind_addr: SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, self.dht_server_port),
            query_timeout: self.dht_server_query_timeout,
            discovery_capacity: checked_scaled_capacity(self.scaling_factor, 100)?,
            ..DhtRuntimeConfig::default()
        };
        runtime.validate().map_err(|source| {
            DhtCrawlerAppConfigError::new(DhtCrawlerAppConfigErrorKind::Runtime(source))
        })?;
        let maintenance = DhtCrawlerMaintenanceConfig {
            ping_capacity: checked_scaled_capacity(self.scaling_factor, 1)?,
            find_node_capacity: checked_scaled_capacity(self.scaling_factor, 10)?,
            sample_infohashes_capacity: checked_scaled_capacity(self.scaling_factor, 10)?,
            sample_infohashes_places: go_places(self.scaling_factor, [None; 3])?.sample_infohashes,
            // It looks nothing up.
            rest_failed_hashes: None,
            bootstrap_ping: DhtBootstrapPingProducerConfig {
                bootstrap_nodes: self.bootstrap_nodes.clone(),
                reseed_interval: self.reseed_bootstrap_nodes_interval,
            },
        };
        maintenance.validate().map_err(|source| {
            DhtCrawlerAppConfigError::new(DhtCrawlerAppConfigErrorKind::Maintenance(source))
        })?;
        let graph = DhtCrawlerObserveOnlyConfig {
            runtime,
            maintenance,
            observation_capacity: checked_scaled_capacity(self.scaling_factor, 10)?,
        };
        graph.validate().map_err(|source| match source {
            crate::DhtCrawlerObserveOnlyConfigError::Runtime(source) => {
                DhtCrawlerAppConfigError::new(DhtCrawlerAppConfigErrorKind::Runtime(source))
            }
            crate::DhtCrawlerObserveOnlyConfigError::Maintenance(source) => {
                DhtCrawlerAppConfigError::new(DhtCrawlerAppConfigErrorKind::Maintenance(source))
            }
            crate::DhtCrawlerObserveOnlyConfigError::ObservationCapacityOutOfRange { .. } => {
                DhtCrawlerAppConfigError::new(
                    DhtCrawlerAppConfigErrorKind::ScalingCapacityOverflow {
                        scaling_factor: self.scaling_factor,
                        multiplier: 10,
                    },
                )
            }
        })?;
        Ok(DhtCrawlerObserveOnlyAppProjection {
            http_listen_addr: self.http_server_local_address,
            graph,
        })
    }

    #[must_use]
    pub const fn http_server_local_address(&self) -> SocketAddr {
        self.http_server_local_address
    }
}

/// Complete side-effect-free policy for one owned DHT crawler graph.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct DhtCrawlerAppProjection {
    /// Exact already-applied Goose migration head required before runtime bind.
    pub expected_goose_version: i64,
    /// UDP runtime and discovery-ingress policy.
    pub runtime: DhtRuntimeConfig,
    /// Discovery scheduler, maintenance workers, and bootstrap policy.
    pub maintenance: DhtCrawlerMaintenanceConfig,
    /// Root triage route, downstream lanes, and persistence policy.
    pub downstream: DhtCrawlerDownstreamConfig,
}

impl DhtCrawlerAppProjection {
    /// Revalidate the mutable public projection before any database or network
    /// effect.
    pub fn validate(&self) -> Result<(), DhtCrawlerAppProjectionError> {
        if self.expected_goose_version <= 0 {
            return Err(DhtCrawlerAppProjectionError::ExpectedGooseVersion {
                version: self.expected_goose_version,
            });
        }
        self.runtime
            .validate()
            .map_err(DhtCrawlerAppProjectionError::Runtime)?;
        self.maintenance
            .validate()
            .map_err(DhtCrawlerAppProjectionError::Maintenance)?;
        self.downstream
            .validate()
            .map_err(DhtCrawlerAppProjectionError::Downstream)
    }

    /// Consume the atomic projection into its three construction policies.
    /// The admission pin remains available from the projection before this
    /// compatibility-preserving decomposition.
    #[must_use]
    pub fn into_parts(
        self,
    ) -> (
        DhtRuntimeConfig,
        DhtCrawlerMaintenanceConfig,
        DhtCrawlerDownstreamConfig,
    ) {
        (self.runtime, self.maintenance, self.downstream)
    }
}

/// Invalid mutable writer-graph projection.
#[derive(Clone, Copy, Debug, thiserror::Error, PartialEq, Eq)]
pub enum DhtCrawlerAppProjectionError {
    #[error("expected Goose version must be positive, got {version}")]
    ExpectedGooseVersion { version: i64 },
    #[error(transparent)]
    Runtime(DhtRuntimeConfigError),
    #[error(transparent)]
    Maintenance(DhtCrawlerMaintenanceConfigError),
    #[error(transparent)]
    Downstream(DhtCrawlerDownstreamConfigError),
}

/// The words of `DHT_CRAWLER_FILE_LIST_WRITE_MODE`, separate from read-side feature flags.
#[derive(Clone, Copy, Debug, ValueEnum, PartialEq, Eq)]
#[value(rename_all = "snake_case")]
enum FileListWriteModeArg {
    /// Persist both `torrents.files_data` blobs and legacy `torrent_files` rows.
    DualWrite,
    /// Persist multi-file lists solely in `torrents.files_data` (never writing `torrent_files`).
    BlobOnly,
}

impl FileListWriteModeArg {
    const fn into_mode(self) -> FileListWriteMode {
        match self {
            Self::DualWrite => FileListWriteMode::DualWrite,
            Self::BlobOnly => FileListWriteMode::BlobOnly,
        }
    }
}

/// The words of `DHT_CRAWLER_REST_FAILED_HASHES`.
#[derive(Clone, Copy, Debug, ValueEnum, PartialEq, Eq)]
#[value(rename_all = "snake_case")]
enum RestFailedHashes {
    /// Nothing rests, and nothing is remembered.
    None,
    /// Nothing rests, but failures are remembered and counted.
    Count,
    /// To compare: a quarter rests as with `all`, another as with `all_by_address`, and one
    /// half doesn't.
    Half,
    /// Each hash rests, whoever names it.
    All,
    /// Each hash rests, but only for the address that has named it.
    AllByAddress,
}

impl RestFailedHashes {
    const fn which(self) -> Option<DhtWhichHashesRest> {
        match self {
            Self::None => None,
            Self::Count => Some(DhtWhichHashesRest::Count),
            Self::Half => Some(DhtWhichHashesRest::Half),
            Self::All => Some(DhtWhichHashesRest::All),
            Self::AllByAddress => Some(DhtWhichHashesRest::AllByAddress),
        }
    }
}

/// Pure application configuration for the first owned DHT crawler process.
///
/// This type only parses values; constructing it performs no database, DNS,
/// socket, or task work. Database connection material is intentionally not a
/// field: the executable must obtain its PostgreSQL secret through a separate
/// secret-only boundary and must never expose it as a CLI argument or through
/// this type's `Debug` implementation. The expected Goose version is a
/// non-secret admission pin and is therefore kept here.
///
/// Go-compatible knobs are represented even when the current Rust composition
/// still fixes their effective values. [`Self::validate`] rejects every
/// unsupported nondefault, preventing a deployment from silently accepting
/// configuration it cannot honor.
#[derive(Clone, Debug, Parser, PartialEq, Eq)]
#[command(
    name = "bitmagnet-dht-crawler",
    about = "Owned Rust DHT crawler configuration",
    disable_help_subcommand = true
)]
pub struct DhtCrawlerAppConfig {
    /// IPv4 UDP port used by the DHT server.
    #[arg(
        long = "dht-server-port",
        env = "DHT_SERVER_PORT",
        default_value_t = 3334
    )]
    dht_server_port: u16,

    /// DHT query timeout in Go duration syntax (for example `1500ms` or `4s`).
    #[arg(
        long = "dht-server-query-timeout",
        env = "DHT_SERVER_QUERY_TIMEOUT",
        default_value = "4s",
        value_parser = parse_go_duration
    )]
    dht_server_query_timeout: Duration,

    /// Required Goose migration version the database must already have applied.
    #[arg(
        long = "expected-goose-version",
        env = "BITMAGNET_DHT_CRAWLER_EXPECTED_GOOSE_VERSION",
        value_parser = parse_positive_i64
    )]
    expected_goose_version: i64,

    /// Go-compatible crawler scaling factor.
    #[arg(
        long = "dht-crawler-scaling-factor",
        env = "DHT_CRAWLER_SCALING_FACTOR",
        default_value_t = DEFAULT_SCALING_FACTOR
    )]
    scaling_factor: usize,

    /// How many other nodes are asked at most for the peers of a hash, if the node that
    /// named it has none. More than 7 is 7.
    #[arg(
        long = "dht-crawler-get-peers-more-nodes",
        env = "DHT_CRAWLER_GET_PEERS_MORE_NODES",
        default_value_t = 0
    )]
    get_peers_more_nodes: usize,

    /// How many pieces of work three stages of the crawler have in hand at once, all
    /// together: asking nodes for hashes, looking up peers, and fetching metadata. It is
    /// divided between them. Without it, each stage gets what the scaling factor says, or
    /// the number that is set for it.
    #[arg(long = "dht-crawler-places", env = "DHT_CRAWLER_PLACES")]
    places: Option<u64>,

    /// Places for asking nodes for hashes, instead of what the scaling factor says. Not
    /// together with a budget.
    #[arg(
        long = "dht-crawler-sample-infohashes-places",
        env = "DHT_CRAWLER_SAMPLE_INFOHASHES_PLACES"
    )]
    sample_infohashes_places: Option<NonZeroUsize>,

    /// The same for looking up peers.
    #[arg(
        long = "dht-crawler-get-peers-places",
        env = "DHT_CRAWLER_GET_PEERS_PLACES"
    )]
    get_peers_places: Option<NonZeroUsize>,

    /// The same for fetching metadata.
    #[arg(
        long = "dht-crawler-request-meta-info-places",
        env = "DHT_CRAWLER_REQUEST_META_INFO_PLACES"
    )]
    request_meta_info_places: Option<NonZeroUsize>,

    /// Which hashes rest after a lookup that has failed: one hour, then two, four, and never
    /// longer than six. Everything but `none` takes 128 MiB of memory.
    #[arg(
        long = "dht-crawler-rest-failed-hashes",
        env = "DHT_CRAWLER_REST_FAILED_HASHES",
        value_enum,
        default_value_t = RestFailedHashes::None
    )]
    rest_failed_hashes: RestFailedHashes,

    /// Ordered, comma-delimited Go bootstrap node list.
    #[arg(
        long = "dht-crawler-bootstrap-nodes",
        env = "DHT_CRAWLER_BOOTSTRAP_NODES",
        value_delimiter = ',',
        default_value = DEFAULT_BOOTSTRAP_NODES_CSV
    )]
    bootstrap_nodes: Vec<String>,

    /// Effective bootstrap reseed interval in Go duration syntax.
    ///
    /// Go's config default is one minute, but its production factory currently
    /// ignores that field and uses ten minutes. Rust defaults to that effective
    /// behavior while honoring configured positive intervals.
    #[arg(
        long = "dht-crawler-reseed-bootstrap-nodes-interval",
        env = "DHT_CRAWLER_RESEED_BOOTSTRAP_NODES_INTERVAL",
        default_value = "10m",
        value_parser = parse_go_duration
    )]
    reseed_bootstrap_nodes_interval: Duration,

    /// Largest torrent file count retained by the current composition.
    #[arg(
        long = "dht-crawler-save-files-threshold",
        env = "DHT_CRAWLER_SAVE_FILES_THRESHOLD",
        default_value_t = DEFAULT_SAVE_FILES_THRESHOLD
    )]
    save_files_threshold: u64,

    /// Save torrent piece hashes. Use true or false in any case, or 1 or 0.
    #[arg(
        long = "dht-crawler-save-pieces",
        env = "DHT_CRAWLER_SAVE_PIECES",
        default_value_t = DEFAULT_SAVE_PIECES,
        action = clap::ArgAction::Set,
        value_parser = bitmagnet_common::go::parse_go_bool
    )]
    save_pieces: bool,

    /// How multi-file lists are written (`dual_write` or `blob_only`), separate from read flags.
    #[arg(
        long = "dht-crawler-file-list-write-mode",
        env = "DHT_CRAWLER_FILE_LIST_WRITE_MODE",
        value_enum,
        default_value_t = FileListWriteModeArg::DualWrite
    )]
    file_list_write_mode: FileListWriteModeArg,

    /// Minimum age before rescraping a known torrent, in Go duration syntax.
    /// Zero refreshes counts older than now. This writer rejects negative ages that Go accepts.
    #[arg(
        long = "dht-crawler-rescrape-threshold",
        env = "DHT_CRAWLER_RESCRAPE_THRESHOLD",
        default_value = "720h",
        value_parser = parse_nonnegative_go_duration
    )]
    rescrape_threshold: Duration,

    /// Refresh interval for the in-memory blocked-torrents Bloom filter cache, in Go duration syntax.
    #[arg(
        long = "dht-crawler-block-filter-refresh-interval",
        env = "DHT_CRAWLER_BLOCK_FILTER_REFRESH_INTERVAL",
        default_value = "60s",
        value_parser = parse_go_duration
    )]
    block_filter_refresh_interval: Duration,

    /// Peer-wire metadata request timeout in Go duration syntax.
    #[arg(
        long = "metainfo-requester-request-timeout",
        env = "METAINFO_REQUESTER_REQUEST_TIMEOUT",
        default_value = "6s",
        value_parser = parse_go_duration
    )]
    metainfo_request_timeout: Duration,

    /// Go-compatible metainfo requester keyed-mutex capacity.
    #[arg(
        long = "metainfo-requester-key-mutex-size",
        env = "METAINFO_REQUESTER_KEY_MUTEX_SIZE",
        default_value_t = DEFAULT_METAINFO_KEY_MUTEX_SIZE
    )]
    metainfo_key_mutex_size: usize,

    /// Ask a peer again over an MSE/PE encrypted connection if it closes the first one before
    /// sending anything. Use true or false in any case, or 1 or 0.
    #[arg(
        long = "metainfo-requester-encrypted-second-try",
        env = "METAINFO_REQUESTER_ENCRYPTED_SECOND_TRY",
        default_value_t = DEFAULT_METAINFO_ENCRYPTED_SECOND_TRY,
        action = clap::ArgAction::Set,
        value_parser = bitmagnet_common::go::parse_go_bool
    )]
    metainfo_encrypted_second_try: bool,
}

impl DhtCrawlerAppConfig {
    /// Validate the complete application graph without constructing runtime
    /// state, queues, collaborators, or tasks.
    ///
    /// # Errors
    ///
    /// Returns the same typed, deterministic failure as [`Self::projection`]
    /// when any runtime, maintenance, downstream, or remaining compatibility
    /// policy is invalid.
    pub fn validate(&self) -> Result<(), DhtCrawlerAppConfigError> {
        self.projection().map(drop)
    }

    /// Project every application value into one fully validated crawler graph.
    ///
    /// # Errors
    ///
    /// Returns a typed error before exposing any partial config when scaling
    /// is zero, arithmetic overflows, a bounded route is out of range, an
    /// unsupported compatibility value is configured, or a child policy is
    /// invalid.
    pub fn projection(&self) -> Result<DhtCrawlerAppProjection, DhtCrawlerAppConfigError> {
        if self.scaling_factor == 0 {
            return Err(DhtCrawlerAppConfigError::new(
                DhtCrawlerAppConfigErrorKind::ScalingFactorZero,
            ));
        }
        let discovery_capacity = checked_scaled_capacity(self.scaling_factor, 100)?;
        let runtime = DhtRuntimeConfig {
            bind_addr: SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, self.dht_server_port),
            query_timeout: self.dht_server_query_timeout,
            discovery_capacity,
            ..DhtRuntimeConfig::default()
        };
        runtime.validate().map_err(|source| {
            DhtCrawlerAppConfigError::new(DhtCrawlerAppConfigErrorKind::Runtime(source))
        })?;

        require_supported(
            "METAINFO_REQUESTER_KEY_MUTEX_SIZE",
            &self.metainfo_key_mutex_size,
            &DEFAULT_METAINFO_KEY_MUTEX_SIZE,
        )?;

        let scaling_capacity = checked_scaled_capacity(self.scaling_factor, 1)?;
        let ten_scaling = checked_scaled_capacity(self.scaling_factor, 10)?;
        let twenty_scaling = checked_scaled_capacity(self.scaling_factor, 20)?;
        let places = self.stage_places()?;

        let maintenance = DhtCrawlerMaintenanceConfig {
            ping_capacity: scaling_capacity,
            find_node_capacity: ten_scaling,
            sample_infohashes_capacity: ten_scaling,
            sample_infohashes_places: places.sample_infohashes,
            rest_failed_hashes: self.rest_failed_hashes.which(),
            bootstrap_ping: DhtBootstrapPingProducerConfig {
                bootstrap_nodes: self.bootstrap_nodes.clone(),
                reseed_interval: self.reseed_bootstrap_nodes_interval,
            },
        };
        maintenance.validate().map_err(|source| {
            DhtCrawlerAppConfigError::new(DhtCrawlerAppConfigErrorKind::Maintenance(source))
        })?;

        let downstream = DhtCrawlerDownstreamConfig {
            root_triage_capacity: ten_scaling,
            get_peers_lane: DhtCrawlerDownstreamLaneConfig {
                route_capacity: ten_scaling,
                worker_max_inflight: places.get_peers,
            },
            get_peers_more_nodes: DhtGetPeersMoreNodes::new(self.get_peers_more_nodes),
            scrape_lane: DhtCrawlerDownstreamLaneConfig {
                route_capacity: ten_scaling,
                worker_max_inflight: twenty_scaling,
            },
            request_meta_info_lane: DhtCrawlerDownstreamLaneConfig {
                route_capacity: ten_scaling,
                worker_max_inflight: places.request_meta_info,
            },
            triage: DhtInfoHashTriageConfig {
                save_files_threshold: self.save_files_threshold,
                rescrape_threshold: self.rescrape_threshold,
                ..DhtInfoHashTriageConfig::default()
            },
            block_filter_refresh_interval: self.block_filter_refresh_interval,
            persist_torrent: DhtPersistTorrentWorkerConfig {
                plan_config: DhtTorrentPlanConfig {
                    save_files_threshold: self.save_files_threshold,
                    save_pieces: self.save_pieces,
                    file_list_write_mode: self.file_list_write_mode.into_mode(),
                },
                ..DhtPersistTorrentWorkerConfig::default()
            },
            metainfo_requester: DhtPeerWireMetaInfoRequesterConfig {
                request_timeout: self.metainfo_request_timeout,
                encrypted_second_try: self.metainfo_encrypted_second_try,
                ..DhtPeerWireMetaInfoRequesterConfig::default()
            },
        };
        downstream.validate().map_err(|source| {
            DhtCrawlerAppConfigError::new(DhtCrawlerAppConfigErrorKind::Downstream(source))
        })?;

        Ok(DhtCrawlerAppProjection {
            expected_goose_version: self.expected_goose_version,
            runtime,
            maintenance,
            downstream,
        })
    }

    /// The parts of the budget, or a number for each stage. Never both, or the three could
    /// take more than the budget.
    fn stage_places(&self) -> Result<StagePlaces, DhtCrawlerAppConfigError> {
        let by_hand = [
            (
                "DHT_CRAWLER_SAMPLE_INFOHASHES_PLACES",
                self.sample_infohashes_places,
            ),
            ("DHT_CRAWLER_GET_PEERS_PLACES", self.get_peers_places),
            (
                "DHT_CRAWLER_REQUEST_META_INFO_PLACES",
                self.request_meta_info_places,
            ),
        ];
        let set_too = by_hand.iter().find(|(_, places)| places.is_some());
        match (self.places, set_too) {
            (Some(_), Some(&(stage, _))) => Err(DhtCrawlerAppConfigError::new(
                DhtCrawlerAppConfigErrorKind::PlacesSetTwice { stage },
            )),
            (Some(budget), None) => StagePlaces::divide(budget).ok_or_else(|| {
                DhtCrawlerAppConfigError::new(DhtCrawlerAppConfigErrorKind::PlacesOutOfRange {
                    budget,
                })
            }),
            (None, _) => go_places(self.scaling_factor, by_hand.map(|(_, places)| places)),
        }
    }

    /// Return the runtime portion of the fully validated atomic graph policy.
    ///
    /// # Errors
    ///
    /// Returns any whole-graph projection error, including maintenance or
    /// downstream failures unrelated to the runtime fields themselves.
    pub fn dht_runtime_config(&self) -> Result<DhtRuntimeConfig, DhtCrawlerAppConfigError> {
        Ok(self.projection()?.runtime)
    }

    /// Project validated application policy into the taskless maintenance
    /// composition without resolving bootstrap endpoints or starting work.
    ///
    /// # Errors
    ///
    /// Returns any whole-graph projection error, including runtime or
    /// downstream failures unrelated to the maintenance fields themselves.
    pub fn maintenance_config(
        &self,
    ) -> Result<DhtCrawlerMaintenanceConfig, DhtCrawlerAppConfigError> {
        Ok(self.projection()?.maintenance)
    }

    /// Project validated application policy into the taskless downstream
    /// composition while retaining every unrelated worker default.
    ///
    /// # Errors
    ///
    /// Returns any whole-graph projection error, including runtime or
    /// maintenance failures unrelated to the downstream fields themselves.
    pub fn downstream_config(
        &self,
    ) -> Result<DhtCrawlerDownstreamConfig, DhtCrawlerAppConfigError> {
        Ok(self.projection()?.downstream)
    }

    pub const fn expected_goose_version(&self) -> i64 {
        self.expected_goose_version
    }

    pub const fn dht_server_port(&self) -> u16 {
        self.dht_server_port
    }

    pub const fn dht_server_query_timeout(&self) -> Duration {
        self.dht_server_query_timeout
    }

    pub const fn scaling_factor(&self) -> usize {
        self.scaling_factor
    }

    pub fn bootstrap_nodes(&self) -> &[String] {
        &self.bootstrap_nodes
    }

    pub const fn reseed_bootstrap_nodes_interval(&self) -> Duration {
        self.reseed_bootstrap_nodes_interval
    }

    pub const fn save_files_threshold(&self) -> u64 {
        self.save_files_threshold
    }

    pub const fn save_pieces(&self) -> bool {
        self.save_pieces
    }

    pub const fn rescrape_threshold(&self) -> Duration {
        self.rescrape_threshold
    }

    pub const fn metainfo_request_timeout(&self) -> Duration {
        self.metainfo_request_timeout
    }

    pub const fn metainfo_key_mutex_size(&self) -> usize {
        self.metainfo_key_mutex_size
    }

    #[cfg(test)]
    pub(crate) const fn block_filter_refresh_interval(&self) -> Duration {
        self.block_filter_refresh_interval
    }

    #[cfg(test)]
    pub(crate) const fn metainfo_encrypted_second_try(&self) -> bool {
        self.metainfo_encrypted_second_try
    }

    #[cfg(test)]
    pub(crate) const fn file_list_write_mode(&self) -> FileListWriteMode {
        self.file_list_write_mode.into_mode()
    }
}

impl TryFrom<&DhtCrawlerAppConfig> for DhtRuntimeConfig {
    type Error = DhtCrawlerAppConfigError;

    fn try_from(value: &DhtCrawlerAppConfig) -> Result<Self, Self::Error> {
        value.dht_runtime_config()
    }
}

impl TryFrom<&DhtCrawlerAppConfig> for DhtCrawlerMaintenanceConfig {
    type Error = DhtCrawlerAppConfigError;

    fn try_from(value: &DhtCrawlerAppConfig) -> Result<Self, Self::Error> {
        value.maintenance_config()
    }
}

impl TryFrom<&DhtCrawlerAppConfig> for DhtCrawlerDownstreamConfig {
    type Error = DhtCrawlerAppConfigError;

    fn try_from(value: &DhtCrawlerAppConfig) -> Result<Self, Self::Error> {
        value.downstream_config()
    }
}

/// A complete application policy could not be projected safely.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("{kind}")]
pub struct DhtCrawlerAppConfigError {
    #[source]
    kind: DhtCrawlerAppConfigErrorKind,
}

impl DhtCrawlerAppConfigError {
    const fn new(kind: DhtCrawlerAppConfigErrorKind) -> Self {
        Self { kind }
    }

    /// Borrow the typed application projection failure.
    #[must_use]
    pub const fn kind(&self) -> &DhtCrawlerAppConfigErrorKind {
        &self.kind
    }

    /// Consume the wrapper and recover the typed application projection failure.
    #[must_use]
    pub fn into_kind(self) -> DhtCrawlerAppConfigErrorKind {
        self.kind
    }
}

/// Exact reason an application policy could not be projected.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum DhtCrawlerAppConfigErrorKind {
    /// Zero would create unbuffered or non-running Go lanes and cannot form a
    /// positive Rust bounded-route policy.
    #[error("DHT crawler scaling factor must be positive")]
    ScalingFactorZero,
    /// Native-width scaling arithmetic overflowed before any config was exposed.
    #[error("DHT crawler scaling factor {scaling_factor} overflows multiplier {multiplier}")]
    ScalingCapacityOverflow {
        scaling_factor: usize,
        multiplier: usize,
    },
    /// The budget of places cannot be divided between the three stages.
    #[error("{budget} places are not enough for one in each of the crawler's three stages")]
    PlacesOutOfRange { budget: u64 },
    /// A budget, and a number for a stage beside it.
    #[error("DHT_CRAWLER_PLACES and {stage} exclude each other: set a budget, or numbers for single stages")]
    PlacesSetTwice { stage: &'static str },
    /// A parsed compatibility knob is not yet honored by the Rust graph.
    #[error(
        "unsupported {name} value {configured}; the current Rust composition requires {supported}"
    )]
    UnsupportedValue {
        name: &'static str,
        configured: String,
        supported: String,
    },
    /// The projected runtime policy is outside its typed bounds.
    #[error("invalid DHT runtime configuration: {0}")]
    Runtime(#[source] DhtRuntimeConfigError),
    /// The projected maintenance policy is invalid.
    #[error("invalid DHT crawler maintenance configuration: {0}")]
    Maintenance(#[source] DhtCrawlerMaintenanceConfigError),
    /// The projected downstream policy is invalid.
    #[error("invalid DHT crawler downstream configuration: {0}")]
    Downstream(#[source] DhtCrawlerDownstreamConfigError),
}

/// Without a budget: what Go gives the three stages, or the numbers that are set for them.
fn go_places(
    scaling_factor: usize,
    [sample_infohashes, get_peers, request_meta_info]: [Option<NonZeroUsize>; 3],
) -> Result<StagePlaces, DhtCrawlerAppConfigError> {
    StagePlaces::without_budget(
        scaling_factor,
        sample_infohashes,
        get_peers,
        request_meta_info,
    )
    .ok_or_else(|| {
        DhtCrawlerAppConfigError::new(DhtCrawlerAppConfigErrorKind::ScalingCapacityOverflow {
            scaling_factor,
            multiplier: 70,
        })
    })
}

fn require_supported<T>(
    name: &'static str,
    configured: &T,
    supported: &T,
) -> Result<(), DhtCrawlerAppConfigError>
where
    T: Debug + PartialEq,
{
    if configured == supported {
        return Ok(());
    }
    Err(DhtCrawlerAppConfigError::new(
        DhtCrawlerAppConfigErrorKind::UnsupportedValue {
            name,
            configured: format!("{configured:?}"),
            supported: format!("{supported:?}"),
        },
    ))
}

fn checked_scaled_capacity(
    scaling_factor: usize,
    multiplier: usize,
) -> Result<NonZeroUsize, DhtCrawlerAppConfigError> {
    scaling_factor
        .checked_mul(multiplier)
        .and_then(NonZeroUsize::new)
        .ok_or_else(|| {
            DhtCrawlerAppConfigError::new(DhtCrawlerAppConfigErrorKind::ScalingCapacityOverflow {
                scaling_factor,
                multiplier,
            })
        })
}

fn parse_positive_i64(value: &str) -> Result<i64, String> {
    let value = value
        .parse::<i64>()
        .map_err(|error| format!("invalid positive integer {value:?}: {error}"))?;
    if value <= 0 {
        return Err("expected Goose version must be positive".to_owned());
    }
    Ok(value)
}

/// Parse Go's accepted bare-port listener form as an IPv4 wildcard address.
fn parse_go_http_listen_addr(value: &str) -> Result<SocketAddr, String> {
    let normalized = value
        .strip_prefix(':')
        .map_or_else(|| value.to_owned(), |port| format!("0.0.0.0:{port}"));
    normalized
        .parse::<SocketAddr>()
        .map_err(|error| format!("invalid HTTP listener address {value:?}: {error}"))
}

/// Timeouts and periodic work require a positive duration.
fn parse_go_duration(value: &str) -> Result<Duration, String> {
    let duration = parse_nonnegative_go_duration(value)?;
    if duration.is_zero() {
        return Err(format!("duration {value:?} must be positive"));
    }
    Ok(duration)
}

/// Parse Go duration units, compound values, fractions and a leading plus sign.
/// The minimum age of a scrape also allows an exact zero.
fn parse_nonnegative_go_duration(value: &str) -> Result<Duration, String> {
    let mut remaining = match value.as_bytes().first() {
        Some(b'-') => return Err(format!("negative duration {value:?} is unsupported")),
        Some(b'+') => &value[1..],
        _ => value,
    };
    if remaining == "0" {
        return Ok(Duration::ZERO);
    }

    let mut nanos = 0_u128;
    let mut parsed_parts = 0_u32;
    while !remaining.is_empty() {
        let whole_len = remaining.bytes().take_while(u8::is_ascii_digit).count();
        let whole = &remaining[..whole_len];
        remaining = &remaining[whole_len..];

        let fraction = if let Some(after_dot) = remaining.strip_prefix('.') {
            let fraction_len = after_dot.bytes().take_while(u8::is_ascii_digit).count();
            let fraction = &after_dot[..fraction_len];
            remaining = &after_dot[fraction_len..];
            fraction
        } else {
            ""
        };
        if whole.is_empty() && fraction.is_empty() {
            return Err(format!("invalid duration {value:?}"));
        }
        let whole = if whole.is_empty() {
            0
        } else {
            whole
                .parse::<u128>()
                .map_err(|error| format!("invalid duration {value:?}: {error}"))?
        };

        let (unit, scale) = [
            ("ns", 1_u128),
            ("us", 1_000_u128),
            ("µs", 1_000_u128),
            ("μs", 1_000_u128),
            ("ms", 1_000_000_u128),
            ("s", 1_000_000_000_u128),
            ("m", 60_000_000_000_u128),
            ("h", 3_600_000_000_000_u128),
        ]
        .into_iter()
        .find(|(unit, _)| remaining.starts_with(unit))
        .ok_or_else(|| format!("invalid duration {value:?}"))?;
        remaining = &remaining[unit.len()..];

        let whole_nanos = whole
            .checked_mul(scale)
            .ok_or_else(|| format!("duration {value:?} overflows"))?;
        let fraction_nanos = fraction.bytes().rev().fold(0_u128, |acc, digit| {
            (scale * u128::from(digit - b'0') + acc) / 10
        });
        nanos = nanos
            .checked_add(
                whole_nanos
                    .checked_add(fraction_nanos)
                    .ok_or_else(|| format!("duration {value:?} overflows"))?,
            )
            .ok_or_else(|| format!("duration {value:?} overflows"))?;
        parsed_parts += 1;
    }

    if parsed_parts == 0 || nanos > i64::MAX as u128 {
        return Err(format!("duration {value:?} overflows"));
    }
    // Keep rejecting a nonzero duration whose fractions all round down to zero.
    if nanos == 0 && value.bytes().any(|byte| matches!(byte, b'1'..=b'9')) {
        return Err(format!("duration {value:?} rounds down to zero"));
    }
    Ok(Duration::from_nanos(nanos as u64))
}

#[cfg(test)]
pub(crate) use tests::try_parse_without_environment;

#[cfg(test)]
mod tests;
