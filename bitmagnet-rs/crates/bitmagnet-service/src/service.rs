//! The searches of one server, with their connections.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use bitmagnet_db::{
    admit_compatibility_generation, BinaryCompatibility, CompatibilityError, CompatibilityRecord,
    PgPool, Racer,
};
use bitmagnet_search_query::{SearchBuildConfig, SearchResult};
use bitmagnet_search_serve::{
    gate, spawn_health_poller_with_metrics, Client, Composer, ComposerConfig, Disabled,
    HealthConfig, HealthState, PathsearchMetrics, PgSearch, SearchServe,
};
use tokio::task::JoinHandle;

use crate::backends::Connections;
use crate::error::{Error, Result, StartError};
use crate::file_index::FileIndex;
use crate::file_query::NO_SEARCH;
use crate::files::{self, ExtensionCount, FilePage, FileQuery, Filters, Offers, PathGroups};
use crate::query::PageSize;
use crate::route::Answer;
use crate::settings::{PathIndexSettings, Settings, Wiring};
use crate::torrents::{self, Rules, TorrentQuery};

/// Finds torrents, files and paths.
///
/// Each search ends within the time limit that the server was started with. The path index answers if it
/// can. For torrents and files another backend stands in otherwise, and the answer says why. When the
/// index found something and there was no turn or no time to read any of it, the search ends with an
/// error: a second search would only add to the load.
///
/// # Errors
///
/// What the backend that ran reports, and [`Error::TimedOut`] at the limit. No answer is empty because
/// something failed. A server that has no index for a search says [`Error::NotConfigured`], and so does
/// each search here that nobody wrote.
#[async_trait]
pub trait Search: Send + Sync {
    /// Finds torrents by a name, by the paths of their files and by what they contain.
    async fn torrents(&self, _query: TorrentQuery) -> Result<Answer<SearchResult>> {
        Err(Error::NotConfigured("torrent search"))
    }

    /// Finds files.
    async fn files(&self, _query: FileQuery) -> Result<Answer<FilePage>> {
        Err(NO_SEARCH)
    }

    /// Finds paths, with the torrents that have each of them. Only the path index can.
    async fn path_groups(
        &self,
        _text: String,
        _limit: PageSize,
        _offset: u32,
    ) -> Result<Answer<PathGroups>> {
        Err(NO_SEARCH)
    }

    /// Finds how the path goes on that begins like this. Only the path index can.
    async fn suggest_paths(
        &self,
        _prefix: String,
        _limit: PageSize,
    ) -> Result<Answer<Vec<String>>> {
        Err(NO_SEARCH)
    }

    /// Counts files by their extension. Only the GraphQL server asks for it, until it goes (#44).
    async fn extensions(&self, _filters: Filters) -> Result<Vec<ExtensionCount>> {
        Err(NO_SEARCH)
    }
}

/// The searches of one server. Its health check of the path index ends with it.
pub struct Service {
    connections: Connections,
    rules: Rules,
    offers: Offers,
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

    /// Verify that this server's local search flags are compatible with PostgreSQL's
    /// database-visible `torrent_files` compatibility generation.
    ///
    /// Fails closed when the database is at Gen 2 (`blob_only`/`final_validation`) or
    /// Gen 3 (`retired`) and an ignored or stale local flag still leaves
    /// `file_extensions_jsonb` disabled.
    ///
    /// # Errors
    ///
    /// Returns [`CompatibilityError`] if the database generation is newer than this binary
    /// supports, inconsistent with table presence, or forbids legacy `torrent_files` access.
    pub async fn admit_compatibility(
        pool: &PgPool,
        settings: &Settings,
    ) -> std::result::Result<CompatibilityRecord, CompatibilityError> {
        let drop_compatible = settings
            .wiring()
            .map(|w| w.rules.build.file_extensions_jsonb)
            .unwrap_or(false);
        let binary = BinaryCompatibility::retired_ready("bitmagnet-service", drop_compatible, true);
        admit_compatibility_generation(pool, &binary).await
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
        let Wiring {
            rules,
            pages,
            path_index,
            mut offers,
            file_index,
        } = wiring;
        // Without an index there is nobody to ask for suggestions.
        offers.suggestions &= path_index.is_some();
        let pages = pages.racer(&pool);
        let (mut connections, health) = connect(pool, pages, rules.build, path_index, &metrics)?;
        connections.files = file_index.map(FileIndex::connect).transpose()?;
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
            offers,
            _health_check: health_check,
        })
    }
}

/// The backends of all searches but the index of files, which trust the path index as [`Health`] says.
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
        files: None,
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
impl Search for Service {
    async fn torrents(&self, query: TorrentQuery) -> Result<Answer<SearchResult>> {
        torrents::search(&self.connections, self.rules, query).await
    }

    async fn files(&self, query: FileQuery) -> Result<Answer<FilePage>> {
        if !self.offers.files {
            return Err(NO_SEARCH);
        }
        files::search(&self.connections, self.rules.times.deadline(), query).await
    }

    async fn path_groups(
        &self,
        text: String,
        limit: PageSize,
        offset: u32,
    ) -> Result<Answer<PathGroups>> {
        let paths = self.connections.paths.as_ref();
        files::path_groups(paths, self.rules.times.deadline(), text, limit, offset).await
    }

    async fn suggest_paths(&self, prefix: String, limit: PageSize) -> Result<Answer<Vec<String>>> {
        if !self.offers.files {
            return Err(NO_SEARCH);
        }
        let paths = self.connections.paths.as_ref();
        let own = self.offers.suggestions;
        files::suggest_paths(paths, own, self.rules.times.deadline(), prefix, limit).await
    }

    async fn extensions(&self, filters: Filters) -> Result<Vec<ExtensionCount>> {
        match &self.connections.files {
            Some(index) if self.offers.files && self.offers.extensions => {
                index.extensions(&filters).await
            }
            _ => Err(Error::NotConfigured("counting files by their extension")),
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::pages::PageSettings;
    use bitmagnet_search_serve::{ClientConfig, Reason};

    use super::*;

    fn start(path_index: Option<PathIndexSettings>) -> std::result::Result<Service, StartError> {
        let pool = PgPool::connect_lazy("postgres://127.0.0.1:1/nothing").expect("a valid address");
        let wiring = Wiring {
            rules: Rules::default(),
            pages: PageSettings::DEFAULT,
            path_index,
            offers: Offers {
                files: true,
                extensions: true,
                suggestions: true,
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
        fn off<T>(answer: Result<T>) -> bool {
            matches!(answer, Err(Error::NotConfigured(_)))
        }
        let service = start(None).expect("starts without a connection");
        assert!(service._health_check.is_none());
        let (text, limit) = (|| "a long enough text".to_owned(), PageSize::default());
        assert!(off(service.files(FileQuery::default()).await));
        let filters = Filters {
            query: text(),
            ..Filters::default()
        };
        let with_text = FileQuery {
            filters: filters.clone(),
            ..FileQuery::default()
        };
        assert!(off(service.files(with_text).await));
        assert!(off(service.path_groups(text(), limit, 0).await));
        assert!(off(service.suggest_paths(text(), limit).await));
        assert!(off(service.extensions(filters).await));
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
            candidates: crate::file_query::any_candidate(),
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
