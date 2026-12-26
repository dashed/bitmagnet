//! The searches of one server, with their connections.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use bitmagnet_db::{PgPool, Racer};
use bitmagnet_search_query::SearchBuildConfig;
use bitmagnet_search_serve::{
    gate, spawn_health_poller_with_metrics, Client, ClientConfig, Composer, ComposerConfig,
    Disabled, HealthConfig, HealthState, PathsearchMetrics, PgSearch, SearchServe,
};
use tokio::task::JoinHandle;

use crate::backends::Connections;
use crate::file_search_client::{
    DisabledFileSearchBackend, FileSearchClientConfig, L2FileSearchBackend, TonicFileSearchClient,
};
use crate::files::{
    self, FileFacetsRequest, FileFacetsResult, FilePathTypeaheadRequest, FileRowSort,
    FileRowsResult, FileSearchRequest, Filters, PathGroup, SearchFeatures, SearchRuntime,
};
use crate::pages::PageSettings;
use crate::settings::Settings;
use crate::torrents::{self, Result, Rules, TorrentAnswer, TorrentQuery, TorrentSearch};

/// What [`Settings`] mean for each part of a [`Service`].
#[derive(Debug)]
pub(crate) struct Wiring {
    pub(crate) rules: Rules,
    pub(crate) pages: PageSettings,
    /// Without one, PostgreSQL answers every search.
    pub(crate) path_index: Option<PathIndexSettings>,
    /// What the GraphQL server offers for files.
    pub(crate) features: SearchFeatures,
    /// The index of files, which only the GraphQL server uses.
    pub(crate) file_index: Option<FileSearchClientConfig>,
}

/// Where the path index is, when to trust it, and how much one search may read.
#[derive(Debug, Clone)]
pub(crate) struct PathIndexSettings {
    pub(crate) client: ClientConfig,
    pub(crate) health: HealthConfig,
    pub(crate) bounds: ComposerConfig,
}

/// Settings that no search can start with.
#[derive(Debug, thiserror::Error)]
#[error("{0}")]
pub struct StartError(pub(crate) String);

/// The searches of one server. Its health check of the path index ends with it.
pub struct Service {
    connections: Connections,
    rules: Rules,
    files: Arc<dyn L2FileSearchBackend>,
    features: SearchFeatures,
    _health_check: Option<HealthCheck>,
}

/// What the health check of the path index asks, and where it notes the answer.
#[derive(Clone)]
pub(crate) struct Health {
    pub(crate) client: Arc<Client>,
    pub(crate) state: Arc<HealthState>,
    pub(crate) config: HealthConfig,
}

/// Checks the path index at intervals.
struct HealthCheck(JoinHandle<()>);

impl Drop for HealthCheck {
    fn drop(&mut self) {
        self.0.abort();
    }
}

impl Service {
    /// Opens the connections on first use, and starts to check the path index.
    ///
    /// # Errors
    ///
    /// If an address is not one, if the bounds contradict each other, or if a part of a search
    /// would have no time.
    pub fn start(
        pool: PgPool,
        settings: &Settings,
        metrics: Arc<PathsearchMetrics>,
    ) -> std::result::Result<Self, StartError> {
        Self::open(pool, settings.wiring()?, metrics)
    }

    /// How long one search may take.
    #[must_use]
    pub const fn time_limit(&self) -> Duration {
        self.rules.times.whole()
    }

    fn open(
        pool: PgPool,
        wiring: Wiring,
        metrics: Arc<PathsearchMetrics>,
    ) -> std::result::Result<Self, StartError> {
        let files: Arc<dyn L2FileSearchBackend> = match wiring.file_index {
            Some(config) => {
                Arc::new(TonicFileSearchClient::connect(config).map_err(|error| {
                    StartError(format!("construct L2 filesearch client: {error}"))
                })?)
            }
            None => Arc::new(DisabledFileSearchBackend),
        };
        let Wiring {
            rules, path_index, ..
        } = wiring;
        let pages = wiring.pages.racer(&pool);
        let (connections, health) = connect(pool, pages, rules.build, path_index, &metrics)?;
        let health_check = health.map(|health| {
            let Health {
                client,
                state,
                config,
            } = health;
            let metrics = Some(metrics);
            HealthCheck(spawn_health_poller_with_metrics(
                client, state, config, metrics,
            ))
        });

        Ok(Self {
            connections,
            rules,
            files,
            features: wiring.features,
            _health_check: health_check,
        })
    }
}

/// The backends of torrent searches, which trust the path index as [`Health`] says.
pub(crate) fn connect(
    pool: PgPool,
    pages: Racer,
    build: SearchBuildConfig,
    index: Option<PathIndexSettings>,
    metrics: &Arc<PathsearchMetrics>,
) -> std::result::Result<(Connections, Option<Health>), StartError> {
    let mut paths: Arc<dyn SearchServe> = Arc::new(Disabled);
    let mut health = None;
    if let Some(index) = index {
        check(&index.bounds)?;
        let client = Client::connect(index.client)
            .map_err(|error| StartError(format!("construct L3 pathsearch client: {error}")))?;
        let checked = Health {
            client: Arc::new(client),
            state: Arc::default(),
            config: index.health,
        };
        let candidates = PgSearch::new(pool.clone(), build).with_metrics(Arc::clone(metrics));
        let composer = Composer::new(
            checked.client.clone(),
            Arc::new(candidates),
            index.bounds,
            Some(gate(Arc::clone(&checked.state))),
        );
        paths = Arc::new(composer.with_metrics(Arc::clone(metrics)));
        health = Some(checked);
    }
    let connections = Connections {
        pool,
        pages,
        build,
        paths,
    };
    Ok((connections, health))
}

/// A smaller bound must not be above the larger one that contains it.
fn check(bounds: &ComposerConfig) -> std::result::Result<(), StartError> {
    let bounds = bounds.normalized();
    let pairs = [
        (
            ("max_decode_candidates", bounds.max_decode_candidates.into()),
            ("max_candidates", bounds.max_candidates.into()),
        ),
        (
            ("max_refine_files", bounds.max_refine_files.into()),
            ("refine_file_budget", bounds.refine_file_budget.into()),
        ),
        (
            ("refine_file_budget", bounds.refine_file_budget.into()),
            ("retained_file_budget", bounds.retained_file_budget.into()),
        ),
        (
            (
                "max_refine_decompressed_bytes",
                bounds.max_refine_decompressed_bytes,
            ),
            (
                "refine_decoded_byte_budget",
                bounds.refine_decoded_byte_budget,
            ),
        ),
    ];
    for ((small, value), (large, limit)) in pairs {
        if value > limit {
            let message = format!("pathsearch {small} must not exceed {large}");
            return Err(StartError(message));
        }
    }
    Ok(())
}

#[async_trait]
impl TorrentSearch for Service {
    async fn search(&self, query: TorrentQuery) -> Result<TorrentAnswer> {
        torrents::search(&self.connections, self.rules, query).await
    }
}

#[async_trait]
impl SearchRuntime for Service {
    async fn collapse_paths(
        &self,
        filters: Filters,
        limit: u32,
        offset: u32,
    ) -> Result<(Vec<PathGroup>, bool)> {
        let paths = &self.connections.paths;
        Ok(paths
            .collapse_paths(filters, files::any_candidate(), limit, offset, Vec::new())
            .await?)
    }

    async fn search_file_rows(
        &self,
        filters: Filters,
        limit: u32,
        offset: u32,
        sort_by: Vec<FileRowSort>,
    ) -> Result<(FileRowsResult, bool)> {
        let paths = &self.connections.paths;
        Ok(paths
            .search_file_rows(filters, files::any_candidate(), limit, offset, sort_by)
            .await?)
    }

    async fn path_typeahead(&self, prefix: String, limit: u32) -> Result<(Vec<String>, bool)> {
        let paths = &self.connections.paths;
        Ok(paths
            .path_typeahead(prefix, files::any_candidate(), limit)
            .await?)
    }

    async fn suggest(&self, prefix: String, limit: u32) -> Result<(Vec<String>, bool)> {
        Ok(self.connections.paths.suggest(prefix, limit).await?)
    }

    async fn file_search(&self, request: FileSearchRequest) -> Result<FileRowsResult> {
        let until = self.rules.times.deadline();
        files::search(self.files.as_ref(), &self.connections, &request, until).await
    }

    async fn file_search_facets(&self, request: FileFacetsRequest) -> Result<FileFacetsResult> {
        Ok(self.files.facets(&request).await?)
    }

    async fn file_path_typeahead(&self, request: FilePathTypeaheadRequest) -> Result<Vec<String>> {
        Ok(self.files.path_typeahead(&request).await?)
    }

    fn eligible(&self, query: &str) -> bool {
        self.connections.paths.eligible(query)
    }

    fn healthy(&self) -> bool {
        self.connections.paths.healthy()
    }

    fn typeahead_enabled(&self) -> bool {
        self.connections.paths.typeahead_enabled()
    }

    fn file_search_route_text_enabled(&self) -> bool {
        self.connections.paths.file_search_route_text_enabled()
    }

    fn collapse_enabled(&self) -> bool {
        self.connections.paths.collapse_enabled()
    }

    fn features(&self) -> SearchFeatures {
        self.features
    }
}

#[cfg(test)]
mod tests {
    use bitmagnet_search_serve::Reason;

    use super::*;
    use crate::torrents::Error;

    fn start(path_index: Option<PathIndexSettings>) -> std::result::Result<Service, StartError> {
        let pool = PgPool::connect_lazy("postgres://127.0.0.1:1/nothing").expect("a valid address");
        let wiring = Wiring {
            rules: Rules::default(),
            pages: PageSettings::DEFAULT,
            path_index,
            features: SearchFeatures {
                file_search_enabled: true,
                ..SearchFeatures::default()
            },
            file_index: None,
        };
        Service::open(pool, wiring, Arc::new(PathsearchMetrics::new()))
    }

    fn nobody_listens(bounds: ComposerConfig) -> PathIndexSettings {
        PathIndexSettings {
            client: ClientConfig {
                address: "127.0.0.1:1".to_owned(),
                timeout: Duration::from_secs(1),
            },
            health: HealthConfig::default(),
            bounds,
        }
    }

    #[tokio::test]
    async fn without_its_indexes_it_checks_nothing_and_says_what_is_off() {
        let service = start(None).expect("starts without a connection");
        assert!(service._health_check.is_none());
        assert!(service.features().file_search_enabled);
        for on in [
            service.healthy(),
            service.eligible("a long enough query"),
            service.typeahead_enabled(),
            service.file_search_route_text_enabled(),
            service.collapse_enabled(),
        ] {
            assert!(!on);
        }
        let error = service.file_search(FileSearchRequest::default()).await;
        assert!(matches!(error, Err(Error::Refused(why)) if why.contains("is disabled")));
    }

    #[tokio::test]
    async fn bounds_that_contradict_each_other_do_not_start() {
        let normal = ComposerConfig::default;
        let cases = [
            (
                "max_decode_candidates",
                ComposerConfig {
                    max_candidates: 100,
                    max_decode_candidates: 101,
                    ..normal()
                },
            ),
            (
                "max_refine_files",
                ComposerConfig {
                    max_refine_files: 300_001,
                    refine_file_budget: 300_000,
                    ..normal()
                },
            ),
            (
                "refine_file_budget",
                ComposerConfig {
                    refine_file_budget: 1_000_001,
                    retained_file_budget: 1_000_000,
                    ..normal()
                },
            ),
            (
                "max_refine_decompressed_bytes",
                ComposerConfig {
                    max_refine_decompressed_bytes: 129,
                    refine_decoded_byte_budget: 128,
                    ..normal()
                },
            ),
        ];
        for (name, bounds) in cases {
            let error = start(Some(nobody_listens(bounds))).err().expect(name);
            let expected = format!("pathsearch {name} must not exceed ");
            assert!(error.to_string().starts_with(&expected), "{error}");
        }
        assert!(start(Some(nobody_listens(normal()))).is_ok());
    }

    #[tokio::test]
    async fn an_index_that_was_never_checked_is_not_asked() {
        let service = start(Some(nobody_listens(ComposerConfig {
            typeahead_enabled: true,
            ..ComposerConfig::default()
        })))
        .expect("starts without a connection");
        let request = crate::backends::PathRequest {
            filters: Filters {
                query: "a long enough query".to_owned(),
                ..Filters::default()
            },
            candidates: files::any_candidate(),
            limit: 10,
            offset: 0,
        };
        let answer = crate::backends::Backends::path_index(&service.connections, request).await;
        let unavailable = bitmagnet_search_serve::PathAnswer::Declined(Reason::IndexUnavailable);
        assert_eq!(answer.expect("no error"), unavailable);
    }

    #[tokio::test]
    async fn the_health_check_ends_with_the_service() {
        let service = start(Some(nobody_listens(ComposerConfig::default()))).expect("starts");
        let check = service
            ._health_check
            .as_ref()
            .expect("checks")
            .0
            .abort_handle();
        tokio::task::yield_now().await;
        assert!(!check.is_finished());
        drop(service);
        tokio::time::timeout(Duration::from_secs(5), async {
            while !check.is_finished() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("ends");
    }
}
