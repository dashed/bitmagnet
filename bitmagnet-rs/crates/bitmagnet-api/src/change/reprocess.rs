use bitmagnet_service as service;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use super::{count, Makes};
use crate::input::{ContentType, Distinct, Hash, Uuid, ValueOf};

pub(crate) struct ReprocessTorrents;

impl Makes for ReprocessTorrents {
    const PATH: &'static str = "/api/torrents/reprocess";
    const SUMMARY: &'static str = "Has torrents classified again, before all other jobs.";
    type Request = ReprocessTorrentsRequest;
    type Change = service::ReprocessTorrents;
    type Answer = ReprocessTorrentsAnswer;

    fn change(request: ReprocessTorrentsRequest) -> service::ReprocessTorrents {
        service::ReprocessTorrents {
            torrents: Hash::all(request.info_hashes),
            how: classify(request.search, request.rematch),
        }
    }
}

/// If one of the torrents is gone, nothing is queued, and the error `torrents_not_found` names it.
///
/// A request can be sent again if its answer was lost. A job that waits already counts, so there are
/// not two. If it has run meanwhile, the torrent is classified once more, with the same result.
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct ReprocessTorrentsRequest {
    info_hashes: Distinct<1, Hash>,
    search: ContentSearch,
    /// Look for the content as if none were known. Without this, a torrent keeps the content that it
    /// has.
    #[serde(default)]
    rematch: bool,
}

/// Where to look for the film or the series that a torrent could be, by its title.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
enum ContentSearch {
    /// Nowhere.
    None,
    /// Among those that this database has.
    Local,
    /// There first, and then at services such as TMDB, which takes longer.
    Apis,
}

/// The filter of the search has the same names.
fn content_type(value: ValueOf<ContentType>) -> service::ContentType {
    value.0.parse().expect("a type of content")
}

const fn classify(search: ContentSearch, rematch: bool) -> service::Classify {
    let search = match search {
        ContentSearch::None => service::ContentSearch::None,
        ContentSearch::Local => service::ContentSearch::Local,
        ContentSearch::Apis => service::ContentSearch::Apis,
    };
    service::Classify { search, rematch }
}

#[derive(Debug, PartialEq, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ReprocessTorrentsAnswer {
    /// How many torrents have a job that is due now. A worker still has to run it.
    queued: u32,
}

impl From<usize> for ReprocessTorrentsAnswer {
    fn from(queued: usize) -> Self {
        let queued = count(queued);
        Self { queued }
    }
}

pub(crate) struct ReprocessMany;

impl Makes for ReprocessMany {
    const PATH: &'static str = "/api/queue/reprocess";
    const SUMMARY: &'static str = "Has all torrents of some kind classified again.";
    type Request = ReprocessManyRequest;
    type Change = service::ReprocessMany;
    type Answer = ReprocessManyAnswer;

    fn change(request: ReprocessManyRequest) -> service::ReprocessMany {
        let Uuid(id) = request.request_id;
        service::ReprocessMany {
            id,
            torrents: match request.torrents {
                Which::All => service::Which::All,
                Which::Orphans => service::Which::Orphans,
                Which::ContentTypes(Distinct(types)) => {
                    let types = types.into_iter().map(|one| one.map(content_type));
                    service::Which::Types(types.collect())
                }
            },
            how: classify(request.search, request.rematch),
        }
    }
}

/// Torrents that are classified after this request are left out.
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct ReprocessManyRequest {
    /// A new one for each time that the user asks, and the same one if a request is sent again.
    request_id: Uuid,
    torrents: Which,
    search: ContentSearch,
    /// Look for the content as if none were known. Without this, a torrent keeps the content that it
    /// has.
    #[serde(default)]
    rematch: bool,
}

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
enum Which {
    All,
    /// Those that were never classified.
    Orphans,
    /// `null` is "unknown".
    ContentTypes(Distinct<1, Option<ValueOf<ContentType>>>),
}

#[derive(Debug, PartialEq, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ReprocessManyAnswer {
    /// `false` if an earlier request with the same `requestId` has done it.
    queued: bool,
}

impl From<bool> for ReprocessManyAnswer {
    fn from(queued: bool) -> Self {
        Self { queued }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::input::Fixed as _;

    #[test]
    fn every_type_of_content_can_be_asked_for() {
        for name in ContentType::values() {
            let value = ValueOf::new(name).expect("a value of the filter");
            assert_eq!(content_type(value).as_str(), name);
        }
    }
}
