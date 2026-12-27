//! The real service as a server puts it together, and the bugs that `bug=` puts in its place.

use std::collections::BTreeMap;
use std::future::Future;
use std::net::SocketAddr;
use std::num::NonZeroU32;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use anyhow::{bail, Context as _, Result};
use async_trait::async_trait;
use bitmagnet_search_query::{SearchBuildConfig, SearchOptions, SearchResult};
use bitmagnet_search_serve::{
    ClientConfig, ComposerConfig, FilePage, HealthConfig, Missing, PathAnswer, PathsearchMetrics,
    Reason,
};
use sqlx::PgPool;
use tokio::time::Instant;

use super::{torrents, Setup, UNIT};
use crate::backends::{Backends, Connections, PathRequest};
use crate::error::Error;
use crate::file_index::{FileIndex, FileIndexSettings, Hits};
use crate::files::{self, FileQuery};
use crate::pages::PageSettings;
use crate::route::{Answer, Source};
use crate::service::{connect, Health};
use crate::settings::PathIndexSettings;
use crate::times::SearchTimes;
use crate::torrents::{search, Rules, TorrentQuery};

/// What the service must not do. The first three are what the Rust code did before.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) enum Bug {
    OverloadIsEmpty,
    LateRowsAreEmpty,
    DatabaseHasNoLimit,
    FailureIsEmpty,
    FileIndexFailureIsEmpty,
    AlwaysFallsBack,
    AlwaysRefuses,
    NeverTrustsAgain,
    HidesTheFallback,
    HidesLostFacets,
}

impl std::str::FromStr for Bug {
    type Err = anyhow::Error;

    fn from_str(name: &str) -> Result<Self> {
        let all = [
            Self::OverloadIsEmpty,
            Self::LateRowsAreEmpty,
            Self::DatabaseHasNoLimit,
            Self::FailureIsEmpty,
            Self::FileIndexFailureIsEmpty,
            Self::AlwaysFallsBack,
            Self::AlwaysRefuses,
            Self::NeverTrustsAgain,
            Self::HidesTheFallback,
            Self::HidesLostFacets,
        ];
        match all.into_iter().find(|bug| format!("{bug:?}") == name) {
            Some(bug) => Ok(bug),
            None => bail!("unknown bug {name}"),
        }
    }
}

/// The backends of a service, with the model's constants as its settings.
pub(super) fn service(
    setup: &Setup,
    pool: &PgPool,
    index: SocketAddr,
    files: SocketAddr,
) -> Result<(Watched, Health)> {
    let whole = if setup.bug == Some(Bug::DatabaseHasNoLimit) {
        Duration::from_secs(3_600)
    } else {
        UNIT * setup.budget
    };
    let times = SearchTimes::new(whole, UNIT * setup.route)?;
    let build = SearchBuildConfig {
        file_extensions_jsonb: true,
        popularity_sort_default: false,
    };
    let index = PathIndexSettings {
        client: ClientConfig {
            address: index.to_string(),
            // The search and the health check have their own limits.
            timeout: Duration::ZERO,
        },
        health: HealthConfig {
            interval: UNIT * setup.check,
            ..HealthConfig::default()
        },
        bounds: ComposerConfig {
            min_query_length: torrents::SHORTEST,
            typeahead_enabled: true,
            file_search_route_text: true,
            // Each of the two torrents is read by itself, so that time can pass between them.
            max_chunk_torrents: 1,
            route_timeout: times.index(),
            max_concurrent_refines: setup.slots,
            slot_wait: Some(UNIT * setup.turn),
            ..ComposerConfig::default()
        },
    };
    let metrics = Arc::new(PathsearchMetrics::new());
    let pages = PageSettings {
        connections: NonZeroU32::try_from(1 + u32::try_from(setup.requests.len())?)?,
        // No search takes so long. The second statement has a model and a driver of its own, see
        // `two_statements.spock`.
        second_after: Duration::from_secs(86_400),
    };
    let racer = pages.racer(pool);
    let (mut backends, health) = connect(pool.clone(), racer, build, Some(index), &metrics)?;
    backends.files = Some(FileIndex::connect(FileIndexSettings {
        address: files.to_string(),
        // The search has its own limit.
        time_limit: Duration::ZERO,
        window: 0,
    })?);
    let watched = Watched {
        backends,
        rules: Rules {
            times,
            build,
            ..Rules::default()
        },
        bug: setup.bug,
        declined: Mutex::default(),
    };
    Ok((watched, health.context("no health check")?))
}

/// The real backends. It notes why the index declined a search, which an answer says only later.
pub(super) struct Watched {
    backends: Connections,
    rules: Rules,
    bug: Option<Bug>,
    declined: Mutex<BTreeMap<String, Reason>>,
}

impl Watched {
    fn notes(&self) -> MutexGuard<'_, BTreeMap<String, Reason>> {
        self.declined.lock().expect("no panic")
    }

    pub(super) fn declined(&self, request: &str) -> Option<Reason> {
        self.notes().get(request).copied()
    }

    pub(super) fn forget(&self, request: &str) {
        self.notes().remove(request);
    }

    pub(super) async fn torrents(
        &self,
        query: TorrentQuery,
    ) -> Result<Answer<SearchResult>, Error> {
        self.shown(search(self, self.rules, query).await)
    }

    pub(super) async fn files(&self, query: FileQuery) -> Result<Answer<FilePage>, Error> {
        self.shown(files::search(self, self.rules.times.deadline(), query).await)
    }

    /// What the service answers, unless a bug hides something in it.
    fn shown<T>(&self, answer: Result<Answer<T>, Error>) -> Result<Answer<T>, Error> {
        if self.bug == Some(Bug::AlwaysRefuses) {
            return Err(Error::Unavailable("no".to_owned()));
        }
        let mut answer = answer?;
        match (self.bug, &mut answer.source) {
            (Some(Bug::HidesTheFallback), Source::Other { fallback }) => *fallback = None,
            (Some(Bug::HidesLostFacets), Source::PathIndex { missing }) => {
                missing.remove(&Missing::Facets);
            }
            _ => {}
        }
        Ok(answer)
    }

    /// The path index's answer to a search for `text`, unless a bug makes another one of it.
    async fn ask_the_path_index<T: Default + Send>(
        &self,
        text: String,
        answer: impl Future<Output = Result<PathAnswer<T>, Error>> + Send,
    ) -> Result<PathAnswer<T>, Error> {
        let answer = if self.bug == Some(Bug::AlwaysFallsBack) {
            Ok(PathAnswer::Declined(Reason::IndexUnavailable))
        } else {
            answer.await
        };
        let empty = Ok(PathAnswer::Served {
            result: T::default(),
            missing: Default::default(),
        });
        let answer = match (self.bug, answer) {
            (Some(Bug::OverloadIsEmpty), Err(Error::Busy))
            | (Some(Bug::LateRowsAreEmpty), Err(Error::TimedOut))
            | (Some(Bug::FailureIsEmpty), Ok(PathAnswer::Declined(Reason::IndexFailed))) => empty,
            (_, answer) => answer,
        };
        let asker = torrents::request_of(text.as_bytes());
        if let (Some(asker), Ok(PathAnswer::Declined(reason))) = (asker, &answer) {
            self.notes().insert(asker, *reason);
        }
        answer
    }
}

#[async_trait]
impl Backends for Watched {
    fn asks_path_index(&self) -> bool {
        self.backends.asks_path_index()
    }

    async fn path_index(&self, request: PathRequest) -> Result<PathAnswer<SearchResult>, Error> {
        let text = request.filters.query.clone();
        self.ask_the_path_index(text, self.backends.path_index(request))
            .await
    }

    async fn paths_of_files(&self, query: &FileQuery) -> Result<PathAnswer<FilePage>, Error> {
        let text = query.filters.query.clone();
        self.ask_the_path_index(text, self.backends.paths_of_files(query))
            .await
    }

    fn has_file_index(&self) -> bool {
        self.backends.has_file_index()
    }

    async fn file_index(&self, query: &FileQuery) -> Result<Hits, Error> {
        match self.backends.file_index(query).await {
            Err(_) if self.bug == Some(Bug::FileIndexFailureIsEmpty) => Ok(Hits::default()),
            answer => answer,
        }
    }

    async fn postgresql(
        &self,
        options: SearchOptions,
        until: Instant,
    ) -> Result<SearchResult, Error> {
        self.backends.postgresql(options, until).await
    }
}
