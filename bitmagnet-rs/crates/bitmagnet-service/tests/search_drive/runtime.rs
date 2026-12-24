//! The real service as a server puts it together, and the bugs that `bug=` puts in its place.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use anyhow::{bail, Result};
use async_trait::async_trait;
use bitmagnet_proto::v1::SortBy;
use bitmagnet_search_serve::{gate, Client, Composer, ComposerConfig, HealthState, PgSearch};
use bitmagnet_service::file_search_client::DisabledFileSearchBackend;
use bitmagnet_service::lane_c::LaneCSearchRuntime;
use bitmagnet_service::lane_s::SqlxLaneSSearchBackend;
use bitmagnet_service::runtime::PgL2SearchRuntime;
use bitmagnet_service::search::{
    self, Error, Filters, Missing, PathAnswer, QueryOptions, Reason, SearchBuildConfig,
    SearchFeatures, SearchRequest, SearchResult, SearchRuntime,
};
use bitmagnet_service::times::SearchTimes;
use bitmagnet_service::torrents::{Source, TorrentAnswer};
use sqlx::PgPool;
use tokio::time::Instant;

use crate::{torrents, Setup, UNIT};

/// What the service must not do. The first three are what the Rust code did before.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Bug {
    OverloadIsEmpty,
    LateRowsAreEmpty,
    DatabaseHasNoLimit,
    FailureIsEmpty,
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

/// The parts of the service, with the model's constants as its settings.
pub(crate) fn service(
    setup: &Setup,
    pool: &PgPool,
    client: &Arc<Client>,
    health: &Arc<HealthState>,
) -> Result<Watched> {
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
    let base = PgL2SearchRuntime::from_backends(
        SqlxLaneSSearchBackend::new(pool.clone()),
        DisabledFileSearchBackend,
        SearchFeatures::default(),
        build,
        times,
    );
    let config = ComposerConfig {
        min_query_length: torrents::SHORTEST,
        typeahead_enabled: true,
        // Each of the two torrents is read by itself, so that time can pass between them.
        max_chunk_torrents: 1,
        route_timeout: times.index(),
        max_concurrent_refines: setup.slots,
        slot_wait: Some(UNIT * setup.turn),
        ..ComposerConfig::default()
    };
    let composer = Composer::new(
        client.clone(),
        Arc::new(PgSearch::new(
            pool.clone(),
            bitmagnet_search_serve::SearchBuildConfig {
                file_extensions_jsonb: build.file_extensions_jsonb,
                popularity_sort_default: build.popularity_sort_default,
            },
        )),
        config,
        Some(gate(Arc::clone(health))),
    );
    Ok(Watched {
        service: LaneCSearchRuntime::from_runtimes(base, composer),
        bug: setup.bug,
        declined: Mutex::default(),
    })
}

/// The real service. It notes why the index declined a search, which an answer says only later.
pub(crate) struct Watched {
    service: LaneCSearchRuntime,
    bug: Option<Bug>,
    declined: Mutex<BTreeMap<String, Reason>>,
}

impl Watched {
    fn notes(&self) -> MutexGuard<'_, BTreeMap<String, Reason>> {
        self.declined.lock().expect("no panic")
    }

    pub(crate) fn declined(&self, request: &str) -> Option<Reason> {
        self.notes().get(request).copied()
    }

    pub(crate) fn forget(&self, request: &str) {
        self.notes().remove(request);
    }

    /// The answer, unless a bug hides something in it.
    pub(crate) fn change(
        &self,
        answer: Result<TorrentAnswer, Error>,
    ) -> Result<TorrentAnswer, Error> {
        if self.bug == Some(Bug::AlwaysRefuses) {
            return Err(Error::Backend("no".to_owned()));
        }
        let mut answer = answer?;
        match (self.bug, &mut answer.source) {
            (Some(Bug::HidesTheFallback), Source::PostgreSql { fallback }) => *fallback = None,
            (Some(Bug::HidesLostFacets), Source::PathIndex { missing }) => {
                missing.remove(&Missing::Facets);
            }
            _ => {}
        }
        Ok(answer)
    }
}

#[async_trait]
impl SearchRuntime for Watched {
    fn times(&self) -> SearchTimes {
        self.service.times()
    }

    async fn pg_torrent_content(
        &self,
        request: SearchRequest,
        until: Instant,
    ) -> search::Result<SearchResult> {
        self.service.pg_torrent_content(request, until).await
    }

    async fn torrent_content(
        &self,
        filters: Filters,
        options: QueryOptions,
        limit: u32,
        offset: u32,
        sorts: Vec<SortBy>,
    ) -> search::Result<PathAnswer<SearchResult>> {
        let request = torrents::request_of(filters.query.as_bytes());
        let answer = if self.bug == Some(Bug::AlwaysFallsBack) {
            Ok(PathAnswer::Declined(Reason::IndexUnavailable))
        } else {
            self.service
                .torrent_content(filters, options, limit, offset, sorts)
                .await
        };
        let empty = Ok(PathAnswer::Served {
            result: SearchResult::default(),
            missing: Default::default(),
        });
        let answer = match (self.bug, answer) {
            (Some(Bug::OverloadIsEmpty), Err(Error::Busy))
            | (Some(Bug::LateRowsAreEmpty), Err(Error::TimedOut))
            | (Some(Bug::FailureIsEmpty), Ok(PathAnswer::Declined(Reason::IndexFailed))) => empty,
            (_, answer) => answer,
        };
        if let (Some(request), Ok(PathAnswer::Declined(reason))) = (request, &answer) {
            self.notes().insert(request, *reason);
        }
        answer
    }

    fn typeahead_enabled(&self) -> bool {
        self.service.typeahead_enabled()
    }

    fn features(&self) -> SearchFeatures {
        self.service.features()
    }

    fn search_build_config(&self) -> SearchBuildConfig {
        self.service.search_build_config()
    }
}
