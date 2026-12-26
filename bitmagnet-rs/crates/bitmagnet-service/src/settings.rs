//! The settings of the searches: their names, their defaults, and what they mean together.

use std::num::NonZeroU32;
use std::time::Duration;

use bitmagnet_common::go::{parse_go_bool, parse_go_duration};
use bitmagnet_search_query::SearchBuildConfig;
use bitmagnet_search_serve::{ClientConfig, ComposerConfig, HealthConfig};

use crate::error::StartError;
use crate::file_index::FileIndexSettings;
use crate::files::Offers;
use crate::pages::PageSettings;
use crate::times::SearchTimes;
use crate::torrents::Rules;

/// What [`Settings`] mean for each part of a [`Service`].
#[derive(Debug)]
pub(crate) struct Wiring {
    pub(crate) rules: Rules,
    pub(crate) pages: PageSettings,
    /// Without one, PostgreSQL answers every search.
    pub(crate) path_index: Option<PathIndexSettings>,
    pub(crate) offers: Offers,
    /// Without one, only the path index finds files.
    pub(crate) file_index: Option<FileIndexSettings>,
}

/// Where the path index is, when to trust it, and how much one search may read.
#[derive(Debug, Clone)]
pub(crate) struct PathIndexSettings {
    pub(crate) client: ClientConfig,
    pub(crate) health: HealthConfig,
    pub(crate) bounds: ComposerConfig,
}

/// What a server searches with, and for how long. A server flattens this into its own arguments.
///
/// The names and most defaults are Go's. No value means "without a time limit".
#[derive(Debug, Clone, clap::Args)]
pub struct Settings {
    /// Enable the L2 file-search backend.
    #[arg(
        long,
        env = "SEARCH_FILE_SEARCH_ENABLED",
        default_value_t = false,
        value_parser = parse_go_bool
    )]
    file_search_enabled: bool,

    /// L2 file-search gRPC endpoint.
    #[arg(
        long,
        env = "SEARCH_FILE_SEARCH_ADDRESS",
        default_value = "bitmagnet-filesearch.bitmagnet.svc:50052"
    )]
    file_search_address: String,

    /// Hard deadline for each L2 file-search RPC.
    #[arg(
        long,
        env = "SEARCH_FILE_SEARCH_TIMEOUT",
        default_value = "5s",
        value_parser = parse_go_duration
    )]
    file_search_timeout: Duration,

    /// Maximum cursorless L2 result window.
    #[arg(long, env = "SEARCH_FILE_SEARCH_MAX_ROWS", default_value_t = 500)]
    file_search_max_rows: u32,

    /// Route eligible file-search text through L3 exact refine.
    #[arg(
        long,
        env = "SEARCH_FILE_SEARCH_ROUTE_TEXT",
        default_value_t = true,
        value_parser = parse_go_bool
    )]
    file_search_route_text: bool,

    /// Enable the L3 pathsearch plus L1 exact-refine composer.
    #[arg(
        long,
        env = "SEARCH_PATHSEARCH_ENABLED",
        default_value_t = false,
        value_parser = parse_go_bool
    )]
    pathsearch_enabled: bool,

    /// Enable candidate-derived path typeahead.
    #[arg(
        long,
        env = "SEARCH_PATH_TYPEAHEAD_ENABLED",
        default_value_t = false,
        value_parser = parse_go_bool
    )]
    path_typeahead_enabled: bool,

    /// Enable `collapse:path` through the L3 composer.
    #[arg(
        long,
        env = "SEARCH_PATH_COLLAPSE_ENABLED",
        default_value_t = false,
        value_parser = parse_go_bool
    )]
    path_collapse_enabled: bool,

    /// L3 pathsearch gRPC address.
    #[arg(
        long,
        env = "SEARCH_PATHSEARCH_ADDRESS",
        default_value = "bitmagnet-pathsearch.bitmagnet.svc:50053"
    )]
    pathsearch_address: String,

    /// Per-RPC pathsearch deadline.
    #[arg(
        long,
        env = "SEARCH_PATHSEARCH_TIMEOUT",
        default_value = "5s",
        value_parser = parse_go_duration
    )]
    pathsearch_timeout: Duration,

    /// Minimum broad-gram query length.
    #[arg(long, env = "SEARCH_PATHSEARCH_MIN_QUERY_LENGTH", default_value_t = 3)]
    pathsearch_min_query_length: i32,

    /// Candidate-page oversampling factor.
    #[arg(long, env = "SEARCH_PATHSEARCH_OVERSAMPLE", default_value_t = 4)]
    pathsearch_oversample: u32,

    /// Absolute candidate memory bound.
    #[arg(
        long,
        env = "SEARCH_PATHSEARCH_MAX_CANDIDATES",
        default_value_t = 2_000
    )]
    pathsearch_max_candidates: u32,

    /// Per-request candidate decode bound.
    #[arg(
        long,
        env = "SEARCH_PATHSEARCH_MAX_DECODE_CANDIDATES",
        default_value_t = 200
    )]
    pathsearch_max_decode_candidates: u32,

    /// Background L3 health-check cadence.
    #[arg(
        long,
        env = "SEARCH_PATHSEARCH_HEALTH_INTERVAL",
        default_value = "15s",
        value_parser = parse_go_duration
    )]
    pathsearch_health_interval: Duration,

    /// Maximum accepted L3 watermark lag; zero disables the lag gate. Go's default is zero.
    #[arg(
        long,
        env = "SEARCH_PATHSEARCH_MAX_WATERMARK_LAG",
        default_value = "120s",
        value_parser = parse_go_duration
    )]
    pathsearch_max_watermark_lag: Duration,

    /// Per-torrent file-count refine cap.
    #[arg(
        long,
        env = "SEARCH_PATHSEARCH_MAX_REFINE_FILES",
        default_value_t = 300_000
    )]
    pathsearch_max_refine_files: u32,

    /// Cumulative decoded-file budget per refine chunk.
    #[arg(
        long,
        env = "SEARCH_PATHSEARCH_REFINE_FILE_BUDGET",
        default_value_t = 300_000
    )]
    pathsearch_refine_file_budget: u32,

    /// Maximum torrents in one refine chunk.
    #[arg(
        long,
        env = "SEARCH_PATHSEARCH_MAX_CHUNK_TORRENTS",
        default_value_t = 1_024
    )]
    pathsearch_max_chunk_torrents: u32,

    /// Cumulative retained decoded-file budget per request.
    #[arg(
        long,
        env = "SEARCH_PATHSEARCH_RETAINED_FILE_BUDGET",
        default_value_t = 1_000_000
    )]
    pathsearch_retained_file_budget: u32,

    /// Maximum compressed input and decompressed output bytes for one torrent blob.
    #[arg(
        long,
        env = "SEARCH_PATHSEARCH_MAX_REFINE_DECOMPRESSED_BYTES",
        default_value_t = 67_108_864
    )]
    pathsearch_max_refine_decompressed_bytes: u64,

    /// Cumulative MessagePack plus owned path/extension bytes per refine chunk.
    #[arg(
        long,
        env = "SEARCH_PATHSEARCH_REFINE_DECODED_BYTE_BUDGET",
        default_value_t = 134_217_728
    )]
    pathsearch_refine_decoded_byte_budget: u64,

    /// Cumulative retained path/extension bytes per request.
    #[arg(
        long,
        env = "SEARCH_PATHSEARCH_RETAINED_BYTE_BUDGET",
        default_value_t = 67_108_864
    )]
    pathsearch_retained_byte_budget: u64,

    /// How long one search may take, with all that it asks PostgreSQL and the indexes.
    #[arg(
        long,
        env = "SEARCH_TIME_LIMIT",
        default_value = "20s",
        value_parser = parse_go_duration
    )]
    search_time_limit: Duration,

    /// Connections that find the pages of PostgreSQL's own search, beside those of the server's pool.
    /// One of them is for second statements, and each other one for a search. With only one, no search
    /// has a second statement.
    #[arg(
        long,
        env = "SEARCH_PAGE_CONNECTIONS",
        default_value_t = PageSettings::DEFAULT.connections
    )]
    page_connections: NonZeroU32,

    /// If PostgreSQL has not found a page after this time, it looks for it in another way too, and the
    /// first answer counts.
    #[arg(
        long,
        env = "SEARCH_SECOND_AFTER",
        default_value = "250ms",
        value_parser = parse_go_duration
    )]
    search_second_after: Duration,

    /// How much counting torrents may cost before the number is an estimate, in PostgreSQL's cost
    /// units.
    #[arg(long, env = "SEARCH_AGGREGATION_BUDGET", default_value_t = 5_000.0)]
    aggregation_budget: f64,

    /// End-to-end L3 candidate plus exact-refine deadline. It is a part of the time of the search,
    /// so it must be shorter; zero uses the default.
    #[arg(
        long,
        env = "SEARCH_PATHSEARCH_ROUTE_TIMEOUT",
        default_value = "8s",
        value_parser = parse_go_duration
    )]
    pathsearch_route_timeout: Duration,

    /// Maximum concurrent blob-decode refines; zero uses CPU count.
    #[arg(
        long,
        env = "SEARCH_PATHSEARCH_MAX_CONCURRENT_REFINES",
        default_value_t = 0
    )]
    pathsearch_max_concurrent_refines: i32,

    /// Time a blob-decode refine waits for a concurrency slot; zero waits until the route deadline.
    /// Go's default is zero, but whoever gets a slot that late has no time left to read anything.
    #[arg(
        long,
        env = "SEARCH_PATHSEARCH_SLOT_WAIT",
        default_value = "4s",
        value_parser = parse_go_duration
    )]
    pathsearch_slot_wait: Duration,

    /// Enable the drop-compatible read path; this implies JSONB file-extension
    /// predicates exactly as it does in Go.
    #[arg(
        long,
        env = "SEARCH_FEATURES_DROP_COMPATIBLE_READS",
        default_value_t = false,
        value_parser = parse_go_bool
    )]
    features_drop_compatible_reads: bool,

    /// Enable Lane-S's JSONB file-extension predicate.
    #[arg(
        long,
        env = "SEARCH_FEATURES_GATE_FILE_EXTENSIONS_JSONB",
        default_value_t = false,
        value_parser = parse_go_bool
    )]
    features_file_extensions_jsonb: bool,

    /// Rewrite lone relevance ordering to popularity.
    #[arg(
        long,
        env = "SEARCH_FEATURES_POPULARITY_SORT_DEFAULT",
        default_value_t = false,
        value_parser = parse_go_bool
    )]
    features_popularity_sort_default: bool,

    /// Expose file-search GraphQL reads.
    #[arg(
        long,
        env = "SEARCH_FEATURES_FILE_SEARCH_ENABLED",
        default_value_t = false,
        value_parser = parse_go_bool
    )]
    features_file_search_enabled: bool,

    /// Expose file-search facet aggregation.
    #[arg(
        long,
        env = "SEARCH_FEATURES_FILE_SEARCH_FACETS_ENABLED",
        default_value_t = false,
        value_parser = parse_go_bool
    )]
    features_file_search_facets_enabled: bool,

    /// Prefer the L3 Suggest RPC for file-path typeahead.
    #[arg(
        long,
        env = "SEARCH_FEATURES_FILE_SEARCH_TYPEAHEAD_RPC_ENABLED",
        default_value_t = false,
        value_parser = parse_go_bool
    )]
    features_file_search_typeahead_rpc_enabled: bool,
}

impl Settings {
    /// The parts of a [`crate::Service`].
    pub(crate) fn wiring(&self) -> Result<Wiring, StartError> {
        let index_time = if self.pathsearch_route_timeout.is_zero() {
            SearchTimes::DEFAULT.index()
        } else {
            self.pathsearch_route_timeout
        };
        let times = SearchTimes::new(self.search_time_limit, index_time).map_err(|error| {
            StartError(format!(
                "SEARCH_TIME_LIMIT and SEARCH_PATHSEARCH_ROUTE_TIMEOUT: {error}"
            ))
        })?;
        // PostgreSQL's function takes 0 for "count, whatever it costs".
        if !(self.aggregation_budget.is_finite() && self.aggregation_budget > 0.0) {
            let message = "SEARCH_AGGREGATION_BUDGET must be more than nothing";
            return Err(StartError(message.to_owned()));
        }
        Ok(Wiring {
            rules: Rules {
                times,
                build: SearchBuildConfig {
                    file_extensions_jsonb: self.features_drop_compatible_reads
                        || self.features_file_extensions_jsonb,
                    popularity_sort_default: self.features_popularity_sort_default,
                },
                aggregation_budget: self.aggregation_budget,
            },
            pages: PageSettings {
                connections: self.page_connections,
                second_after: self.search_second_after,
            },
            path_index: self.pathsearch_enabled.then(|| self.path_index(times)),
            offers: Offers {
                files: self.features_file_search_enabled,
                extensions: self.features_file_search_facets_enabled,
                suggestions: self.features_file_search_typeahead_rpc_enabled,
            },
            file_index: self.file_search_enabled.then(|| FileIndexSettings {
                address: self.file_search_address.clone(),
                time_limit: self.file_search_timeout,
                window: self.file_search_max_rows,
            }),
        })
    }

    fn path_index(&self, times: SearchTimes) -> PathIndexSettings {
        // Go checks every 30 seconds if its setting is not a time, and every 15 without one.
        let interval = if self.pathsearch_health_interval.is_zero() {
            Duration::from_secs(30)
        } else {
            self.pathsearch_health_interval
        };
        let unless_zero = |time: Duration| (!time.is_zero()).then_some(time);
        PathIndexSettings {
            client: ClientConfig {
                address: self.pathsearch_address.clone(),
                timeout: self.pathsearch_timeout,
            },
            health: HealthConfig {
                interval,
                max_watermark_lag: unless_zero(self.pathsearch_max_watermark_lag),
            },
            bounds: ComposerConfig {
                min_query_length: u32::try_from(self.pathsearch_min_query_length).unwrap_or(0),
                oversample_factor: self.pathsearch_oversample,
                max_candidates: self.pathsearch_max_candidates,
                max_decode_candidates: self.pathsearch_max_decode_candidates,
                typeahead_enabled: self.path_typeahead_enabled,
                file_search_route_text: self.file_search_route_text,
                collapse_enabled: self.path_collapse_enabled,
                max_refine_files: self.pathsearch_max_refine_files,
                refine_file_budget: self.pathsearch_refine_file_budget,
                max_chunk_torrents: self.pathsearch_max_chunk_torrents,
                retained_file_budget: self.pathsearch_retained_file_budget,
                max_refine_decompressed_bytes: self.pathsearch_max_refine_decompressed_bytes,
                refine_decoded_byte_budget: self.pathsearch_refine_decoded_byte_budget,
                retained_byte_budget: self.pathsearch_retained_byte_budget,
                route_timeout: times.index(),
                max_concurrent_refines: usize::try_from(self.pathsearch_max_concurrent_refines)
                    .unwrap_or(0),
                slot_wait: unless_zero(self.pathsearch_slot_wait),
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use clap::{ArgAction, Args as _, Command, FromArgMatches as _};

    use super::*;

    /// Reads settings by the names that they have in the environment, without changing that. As an
    /// argument, a switch takes no value, but from the environment it does. So here all of them do.
    fn read(values: &[(&str, &str)]) -> Settings {
        let command = Settings::augment_args(Command::new("test"))
            .mut_args(|argument| argument.action(ArgAction::Set));
        let flags: Vec<_> = values
            .iter()
            .map(|(name, value)| {
                let argument = command
                    .get_arguments()
                    .find(|argument| argument.get_env() == Some(name.as_ref()))
                    .expect(name);
                format!("--{}={value}", argument.get_long().expect(name))
            })
            .collect();
        let matches = command
            .no_binary_name(true)
            .try_get_matches_from(flags)
            .expect("valid settings");
        Settings::from_arg_matches(&matches).expect("valid settings")
    }

    /// The settings of a part have no equality of their own.
    fn assert_same(left: &impl std::fmt::Debug, right: &impl std::fmt::Debug) {
        assert_eq!(format!("{left:#?}"), format!("{right:#?}"));
    }

    #[test]
    fn by_default_postgresql_searches_alone_within_the_limit() {
        let wiring = read(&[]).wiring().expect("valid");
        assert_same(&wiring.rules, &Rules::default());
        assert_eq!(wiring.pages, PageSettings::DEFAULT);
        assert!(wiring.path_index.is_none());
        assert!(wiring.file_index.is_none());
        assert_eq!(wiring.offers, Offers::default());
    }

    #[test]
    fn an_index_that_is_only_switched_on_has_the_defaults_of_its_client() {
        let on = [
            ("SEARCH_PATHSEARCH_ENABLED", "true"),
            ("SEARCH_FILE_SEARCH_ENABLED", "true"),
        ];
        let wiring = read(&on).wiring().expect("valid");
        let index = wiring.path_index.expect("switched on");
        assert_eq!(
            index.client.address,
            "bitmagnet-pathsearch.bitmagnet.svc:50053"
        );
        assert_eq!(index.client.timeout, Duration::from_secs(5));
        assert_same(&index.health, &HealthConfig::default());
        let bounds = ComposerConfig {
            slot_wait: Some(Duration::from_secs(4)),
            ..ComposerConfig::default()
        };
        assert_same(&index.bounds, &bounds);
        let files = FileIndexSettings {
            address: "bitmagnet-filesearch.bitmagnet.svc:50052".to_owned(),
            time_limit: Duration::from_secs(5),
            window: 500,
        };
        assert_eq!(wiring.file_index, Some(files));
    }

    #[test]
    fn each_setting_reaches_its_part() {
        let wiring = read(&[
            ("SEARCH_FILE_SEARCH_ENABLED", "1"),
            ("SEARCH_FILE_SEARCH_ADDRESS", "files.test:15052"),
            ("SEARCH_FILE_SEARCH_TIMEOUT", "-1s"),
            ("SEARCH_FILE_SEARCH_MAX_ROWS", "321"),
            ("SEARCH_FILE_SEARCH_ROUTE_TEXT", "0"),
            ("SEARCH_PATHSEARCH_ENABLED", "1"),
            ("SEARCH_PATH_TYPEAHEAD_ENABLED", "1"),
            ("SEARCH_PATH_COLLAPSE_ENABLED", "1"),
            ("SEARCH_PATHSEARCH_ADDRESS", "paths.test:15053"),
            ("SEARCH_PATHSEARCH_TIMEOUT", "2.5s"),
            ("SEARCH_PATHSEARCH_MIN_QUERY_LENGTH", "-3"),
            ("SEARCH_PATHSEARCH_OVERSAMPLE", "7"),
            ("SEARCH_PATHSEARCH_MAX_CANDIDATES", "701"),
            ("SEARCH_PATHSEARCH_MAX_DECODE_CANDIDATES", "77"),
            ("SEARCH_PATHSEARCH_HEALTH_INTERVAL", "0"),
            ("SEARCH_PATHSEARCH_MAX_WATERMARK_LAG", "1m"),
            ("SEARCH_PATHSEARCH_MAX_REFINE_FILES", "7001"),
            ("SEARCH_PATHSEARCH_REFINE_FILE_BUDGET", "7002"),
            ("SEARCH_PATHSEARCH_MAX_CHUNK_TORRENTS", "73"),
            ("SEARCH_PATHSEARCH_RETAINED_FILE_BUDGET", "7003"),
            ("SEARCH_PATHSEARCH_MAX_REFINE_DECOMPRESSED_BYTES", "7004"),
            ("SEARCH_PATHSEARCH_REFINE_DECODED_BYTE_BUDGET", "7005"),
            ("SEARCH_PATHSEARCH_RETAINED_BYTE_BUDGET", "7006"),
            ("SEARCH_TIME_LIMIT", "15s"),
            ("SEARCH_PATHSEARCH_ROUTE_TIMEOUT", "7s"),
            ("SEARCH_AGGREGATION_BUDGET", "123.5"),
            ("SEARCH_PATHSEARCH_MAX_CONCURRENT_REFINES", "-4"),
            ("SEARCH_PATHSEARCH_SLOT_WAIT", "2s"),
            ("SEARCH_FEATURES_DROP_COMPATIBLE_READS", "1"),
            ("SEARCH_FEATURES_GATE_FILE_EXTENSIONS_JSONB", "0"),
            ("SEARCH_FEATURES_POPULARITY_SORT_DEFAULT", "1"),
            ("SEARCH_FEATURES_FILE_SEARCH_ENABLED", "1"),
            ("SEARCH_FEATURES_FILE_SEARCH_FACETS_ENABLED", "1"),
            ("SEARCH_FEATURES_FILE_SEARCH_TYPEAHEAD_RPC_ENABLED", "0"),
        ])
        .wiring()
        .expect("valid");
        let seconds = Duration::from_secs;

        assert_eq!(
            wiring.rules.times,
            SearchTimes::new(seconds(15), seconds(7)).expect("valid")
        );
        assert!(wiring.rules.build.file_extensions_jsonb);
        assert!(wiring.rules.build.popularity_sort_default);
        assert_eq!(wiring.rules.aggregation_budget, 123.5);
        let offers = Offers {
            files: true,
            extensions: true,
            suggestions: false,
        };
        assert_eq!(wiring.offers, offers);
        let files = FileIndexSettings {
            address: "files.test:15052".to_owned(),
            time_limit: Duration::ZERO,
            window: 321,
        };
        assert_eq!(wiring.file_index, Some(files));
        assert_same(
            &wiring.path_index.expect("switched on"),
            &PathIndexSettings {
                client: ClientConfig {
                    address: "paths.test:15053".to_owned(),
                    timeout: Duration::from_millis(2_500),
                },
                health: HealthConfig {
                    interval: seconds(30),
                    max_watermark_lag: Some(seconds(60)),
                },
                bounds: ComposerConfig {
                    min_query_length: 0,
                    oversample_factor: 7,
                    max_candidates: 701,
                    max_decode_candidates: 77,
                    typeahead_enabled: true,
                    file_search_route_text: false,
                    collapse_enabled: true,
                    max_refine_files: 7_001,
                    refine_file_budget: 7_002,
                    max_chunk_torrents: 73,
                    retained_file_budget: 7_003,
                    max_refine_decompressed_bytes: 7_004,
                    refine_decoded_byte_budget: 7_005,
                    retained_byte_budget: 7_006,
                    route_timeout: seconds(7),
                    max_concurrent_refines: 0,
                    slot_wait: Some(seconds(2)),
                },
            },
        );
    }

    #[test]
    fn no_setting_means_without_a_limit() {
        for (whole, index) in [("0", "0"), ("-1s", "8s"), ("8s", "8s"), ("2h", "8s")] {
            let settings = read(&[
                ("SEARCH_TIME_LIMIT", whole),
                ("SEARCH_PATHSEARCH_ROUTE_TIMEOUT", index),
            ]);
            let error = settings.wiring().expect_err(whole).to_string();
            assert!(error.contains("SEARCH_TIME_LIMIT"), "{error}");
        }
        let zero = read(&[("SEARCH_PATHSEARCH_ROUTE_TIMEOUT", "0")]);
        let rules = zero.wiring().expect("valid").rules;
        assert_eq!(rules.times, SearchTimes::DEFAULT);
        for budget in ["0", "-1", "inf", "NaN"] {
            let settings = read(&[("SEARCH_AGGREGATION_BUDGET", budget)]);
            let error = settings.wiring().expect_err(budget).to_string();
            assert!(error.contains("SEARCH_AGGREGATION_BUDGET"), "{error}");
        }
    }
}
