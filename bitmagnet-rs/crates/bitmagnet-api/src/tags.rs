//! The tags that people have given to torrents.

use bitmagnet_service::catalog::TagCount;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::endpoint::{Body, Endpoint};
use crate::failure::Failure;
use crate::input::{List, Text};
use crate::Server;

pub(crate) struct SuggestTags;

impl Endpoint for SuggestTags {
    const PATH: &'static str = "/api/torrents/tags/suggest";
    const SUMMARY: &'static str = "The most used tags that begin like this, ten at most.";
    type Request = Body<TagSuggestionsRequest>;
    type Answer = TagSuggestionsAnswer;

    async fn call(
        server: &Server,
        Body(request): Self::Request,
    ) -> Result<TagSuggestionsAnswer, Failure> {
        let prefix = request
            .prefix
            .map_or_else(String::new, |Text(prefix)| prefix);
        let List(exclude) = request.exclude.unwrap_or(List(Vec::new()));
        let exclude: Vec<_> = exclude.into_iter().map(|Text(name)| name).collect();
        let tags = server.catalog.suggest_tags(&prefix, &exclude).await?;
        let suggestions = tags.into_iter();
        Ok(TagSuggestionsAnswer {
            suggestions: suggestions
                .map(|TagCount { name, count }| TagSuggestion { name, count })
                .collect(),
        })
    }
}

#[derive(Debug, Default, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
pub(crate) struct TagSuggestionsRequest {
    /// The first letters of the tag. Without them it is the most used tags of all.
    prefix: Option<Text<100>>,
    /// Tags that are not wanted, for example because the torrent has them already.
    exclude: Option<List<Text<100>>>,
}

#[derive(Debug, PartialEq, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct TagSuggestionsAnswer {
    /// The most used first, and by name where two are used as often.
    suggestions: Vec<TagSuggestion>,
}

#[derive(Debug, PartialEq, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
struct TagSuggestion {
    name: String,
    /// How many torrents have it.
    count: u64,
}
