use bitmagnet_service as service;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use super::{count, Makes};
use crate::input::{Distinct, Hash, Tag};

pub(crate) struct ChangeTags;

impl Makes for ChangeTags {
    const PATH: &'static str = "/api/torrents/tags";
    const SUMMARY: &'static str = "Adds tags to torrents, takes some away, or replaces them.";
    type Request = ChangeTagsRequest;
    type Change = service::ChangeTags;
    type Answer = ChangeTagsAnswer;

    fn change(request: ChangeTagsRequest) -> service::ChangeTags {
        let tags = |tags: Vec<Tag>| tags.into_iter().map(|Tag(tag)| tag).collect();
        service::ChangeTags {
            torrents: Hash::all(request.info_hashes),
            change: match request.change {
                TagChange::Add(Distinct(add)) => service::TagChange::Add(tags(add)),
                TagChange::Remove(Distinct(remove)) => service::TagChange::Remove(tags(remove)),
                TagChange::Set(Distinct(set)) => service::TagChange::Set(tags(set)),
            },
        }
    }
}

/// Which torrents, and what happens to the tags of each.
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct ChangeTagsRequest {
    info_hashes: Distinct<1, Hash>,
    change: TagChange,
}

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
enum TagChange {
    /// Each torrent gets these as well. If one of the torrents is gone, nothing changes, and the
    /// error `torrents_not_found` names it.
    Add(Distinct<1, Tag>),
    /// No torrent has these afterwards. It is no error if one did not have them, or if it is gone.
    Remove(Distinct<1, Tag>),
    /// Each torrent has these afterwards, and no others. If one of the torrents is gone, nothing
    /// changes, and the error `torrents_not_found` names it.
    Set(Distinct<0, Tag>),
}

#[derive(Debug, PartialEq, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ChangeTagsAnswer {
    /// How many torrents have other tags than before. It is 0 if the same request was made before.
    changed: u32,
}

impl From<usize> for ChangeTagsAnswer {
    fn from(changed: usize) -> Self {
        let changed = count(changed);
        Self { changed }
    }
}
