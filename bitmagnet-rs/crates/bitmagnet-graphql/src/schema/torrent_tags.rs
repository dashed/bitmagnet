//! The `torrent.suggestTags` field, on what the service reads.

use async_graphql::{Error, Result};
use bitmagnet_service::catalog::Catalog;

use super::inputs::SuggestTagsQueryInput;
use super::objects::{SuggestedTag, TorrentSuggestTagsResult};

const MAX_PREFIX_CHARS: usize = 256;
const MAX_EXCLUSIONS: usize = 256;
const MAX_EXCLUSION_CHARS: usize = 256;

pub(super) async fn resolve(
    catalog: &Catalog,
    input: Option<SuggestTagsQueryInput>,
) -> Result<TorrentSuggestTagsResult> {
    let (prefix, exclusions) = normalize_input(input)?;
    let suggestions = catalog.suggest_tags(&prefix, &exclusions).await;
    let suggestions = suggestions.map_err(|error| Error::new(error.to_string()))?;
    Ok(TorrentSuggestTagsResult {
        suggestions: suggestions
            .into_iter()
            .map(|tag| SuggestedTag {
                name: tag.name,
                count: i32::try_from(tag.count).unwrap_or(i32::MAX),
            })
            .collect(),
    })
}

fn normalize_input(input: Option<SuggestTagsQueryInput>) -> Result<(String, Vec<String>)> {
    let Some(input) = input else {
        return Ok(Default::default());
    };
    let prefix = input.prefix.value().cloned().unwrap_or_default();
    if prefix.chars().count() > MAX_PREFIX_CHARS {
        return Err(Error::new(format!(
            "torrent.suggestTags prefix exceeds {MAX_PREFIX_CHARS} characters"
        )));
    }
    let exclusions = input.exclusions.unwrap_or_default();
    if exclusions.len() > MAX_EXCLUSIONS {
        return Err(Error::new(format!(
            "torrent.suggestTags exclusions has more than {MAX_EXCLUSIONS} entries"
        )));
    }
    if exclusions
        .iter()
        .any(|value| value.chars().count() > MAX_EXCLUSION_CHARS)
    {
        return Err(Error::new(format!(
            "torrent.suggestTags exclusion exceeds {MAX_EXCLUSION_CHARS} characters"
        )));
    }
    Ok((prefix, exclusions))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn input_bounds_fail_closed() {
        let too_long = "x".repeat(MAX_PREFIX_CHARS + 1);
        let error = normalize_input(Some(SuggestTagsQueryInput {
            exclusions: None,
            prefix: async_graphql::MaybeUndefined::Value(too_long),
        }))
        .expect_err("oversized prefix is rejected");
        assert!(error.message.contains("prefix exceeds"));
    }
}
