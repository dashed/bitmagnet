//! Torznab query-string parsing and profile-path resolution.

use std::borrow::Cow;

/// Torznab function selector.
pub(crate) const PARAM_TYPE: &str = "t";
/// Free-text search query.
pub(crate) const PARAM_QUERY: &str = "q";
/// Repeatable and comma-separated category IDs.
pub(crate) const PARAM_CAT: &str = "cat";
/// IMDb identifier.
pub(crate) const PARAM_IMDB_ID: &str = "imdbid";
/// TMDB identifier.
pub(crate) const PARAM_TMDB_ID: &str = "tmdbid";
/// TV season number.
pub(crate) const PARAM_SEASON: &str = "season";
/// TV episode number.
pub(crate) const PARAM_EPISODE: &str = "ep";
/// Page-size override.
pub(crate) const PARAM_LIMIT: &str = "limit";
/// Result offset.
pub(crate) const PARAM_OFFSET: &str = "offset";

/// Capabilities function.
pub(crate) const FUNCTION_CAPS: &str = "caps";
/// General search function.
pub(crate) const FUNCTION_SEARCH: &str = "search";
/// Movie search function.
pub(crate) const FUNCTION_MOVIE: &str = "movie";
/// TV search function.
pub(crate) const FUNCTION_TV_SEARCH: &str = "tvsearch";
/// Music search function.
pub(crate) const FUNCTION_MUSIC: &str = "music";
/// Book search function.
pub(crate) const FUNCTION_BOOK: &str = "book";

/// No category has this number, and none lies above it.
const UNKNOWN_CATEGORY: i32 = -1;

/// Parsed HTTP request before Torznab-domain criteria mapping.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(crate) struct TorznabRequest {
    pub(crate) type_: String,
    pub(crate) query: String,
    pub(crate) cats: Vec<i32>,
    pub(crate) imdb_id: Option<String>,
    pub(crate) tmdb_id: Option<String>,
    pub(crate) season: Option<i32>,
    pub(crate) episode: Option<i32>,
    pub(crate) limit: Option<u32>,
    pub(crate) offset: Option<u64>,
}

/// Parses decoded query-string pairs using the same first-value and validity
/// rules as Gin's `Query`/`QueryArray` accessors in the Go handler.
#[must_use]
pub(crate) fn parse<I, K, V>(query_pairs: I) -> TorznabRequest
where
    I: IntoIterator<Item = (K, V)>,
    K: AsRef<str>,
    V: AsRef<str>,
{
    let mut type_value = None;
    let mut query = None;
    let mut cats = Vec::new();
    let mut imdb_id = None;
    let mut tmdb_id = None;
    let mut season = None;
    let mut episode = None;
    let mut limit = None;
    let mut offset = None;

    for (key, value) in query_pairs {
        let key = key.as_ref();
        let value = value.as_ref();

        match key {
            PARAM_TYPE if type_value.is_none() => type_value = Some(value.to_owned()),
            PARAM_QUERY if query.is_none() => query = Some(value.to_owned()),
            PARAM_CAT => {
                // Go keeps a number that is too large for a category. It is one that nobody offers.
                cats.extend(
                    value
                        .split(',')
                        .filter_map(|token| token.parse::<i64>().ok())
                        .map(|id| i32::try_from(id).unwrap_or(UNKNOWN_CATEGORY)),
                );
            }
            PARAM_IMDB_ID if imdb_id.is_none() => imdb_id = Some(value.to_owned()),
            PARAM_TMDB_ID if tmdb_id.is_none() => tmdb_id = Some(value.to_owned()),
            PARAM_SEASON if season.is_none() => season = Some(value.to_owned()),
            PARAM_EPISODE if episode.is_none() => episode = Some(value.to_owned()),
            PARAM_LIMIT if limit.is_none() => limit = Some(value.to_owned()),
            PARAM_OFFSET if offset.is_none() => offset = Some(value.to_owned()),
            _ => {}
        }
    }

    let season = season.and_then(|value| number(&value));
    let episode = season.and_then(|_| number(&episode?));
    let limit = limit
        .and_then(|value| value.parse::<i64>().ok())
        .filter(|value| *value > 0)
        // Any positive Go `int` above Rust's u32 search-limit domain will be
        // clamped by the profile, so saturating here preserves that outcome.
        .map(|value| u32::try_from(value).unwrap_or(u32::MAX));
    // Go casts it, and a negative one becomes a very large one, which the feed repeats.
    let offset = offset
        .and_then(|value| value.parse::<i64>().ok())
        .map(|value| value as u64);

    TorznabRequest {
        type_: type_value.unwrap_or_default(),
        query: query.unwrap_or_default(),
        cats,
        imdb_id: imdb_id.filter(|value| !value.is_empty()),
        tmdb_id: tmdb_id.filter(|value| !value.is_empty()),
        season,
        episode,
        limit,
        offset,
    }
}

/// A season or an episode. No torrent has one that is too large for `i32`, and leaving the condition out
/// would find every torrent.
fn number(value: &str) -> Option<i32> {
    let number = value.parse::<i64>().ok()?;
    Some(number.clamp(i32::MIN.into(), i32::MAX.into()) as i32)
}

/// The decoded pairs of a query string. As in Go's `url.ParseQuery`, a pair with a `;`, or with a `%`
/// that begins no byte, is left out.
pub(crate) fn query_pairs(query: &str) -> impl Iterator<Item = (Cow<'_, str>, Cow<'_, str>)> {
    let begins_a_byte = |rest: &str| {
        let digits = rest.as_bytes().get(..2);
        digits.is_some_and(|digits| digits.iter().all(u8::is_ascii_hexdigit))
    };
    query
        .split('&')
        .filter(move |pair| !pair.contains(';') && pair.split('%').skip(1).all(begins_a_byte))
        .flat_map(|pair| form_urlencoded::parse(pair.as_bytes()))
}

/// Resolves the first segment of a Torznab path, as it is in the request, to its lowercase profile name.
#[must_use]
pub(crate) fn profile_name(path: &str) -> String {
    percent_encoding::percent_decode_str(path)
        .decode_utf8_lossy()
        .trim_matches('/')
        .split('/')
        .next()
        .unwrap_or_default()
        .to_lowercase()
}

#[cfg(test)]
mod tests {
    use super::{parse, profile_name, query_pairs, TorznabRequest, UNKNOWN_CATEGORY};

    fn pairs(values: &[(&str, &str)]) -> Vec<(String, String)> {
        values
            .iter()
            .map(|(key, value)| ((*key).to_owned(), (*value).to_owned()))
            .collect()
    }

    #[test]
    fn parses_repeated_and_csv_categories_and_drops_invalid_tokens() {
        let request = parse(pairs(&[
            ("t", "movie"),
            ("cat", "2000,not-a-number,2030,4294969296"),
            ("cat", "2040"),
            ("unknown", "ignored"),
        ]));

        assert_eq!(request.type_, "movie");
        assert_eq!(request.cats, [2000, 2030, UNKNOWN_CATEGORY, 2040]);
    }

    #[test]
    fn episode_requires_a_valid_season() {
        for values in [
            pairs(&[("ep", "3")]),
            pairs(&[("season", "invalid"), ("ep", "3")]),
        ] {
            let request = parse(values);
            assert_eq!(request.season, None);
            assert_eq!(request.episode, None);
        }

        let request = parse(pairs(&[("season", "2"), ("ep", "3")]));
        assert_eq!(request.season, Some(2));
        assert_eq!(request.episode, Some(3));
    }

    #[test]
    fn scalar_params_use_the_first_value_and_go_validity_rules() {
        let request = parse(pairs(&[
            ("q", "first"),
            ("q", "second"),
            ("imdbid", ""),
            ("imdbid", "123"),
            ("limit", "0"),
            ("limit", "10"),
            ("offset", "-1"),
        ]));

        assert_eq!(
            request,
            TorznabRequest {
                query: "first".to_owned(),
                offset: Some(u64::MAX),
                ..TorznabRequest::default()
            }
        );
    }

    #[test]
    fn an_offset_keeps_its_64_bits() {
        let offset = |value| parse([("offset", value)]).offset;
        assert_eq!(offset("4294967297"), Some(4_294_967_297));
        assert_eq!(offset("-1"), Some(u64::MAX));
        // Beyond 64 bits it is no number in Go either.
        assert_eq!(offset("9223372036854775808"), None);
    }

    #[test]
    fn a_season_that_is_too_large_is_still_a_condition() {
        let request = parse([("season", "2147483648"), ("ep", "-9223372036854775808")]);
        assert_eq!(request.season, Some(i32::MAX));
        assert_eq!(request.episode, Some(i32::MIN));
        assert_eq!(parse([("season", "9223372036854775808")]).season, None);
    }

    #[test]
    fn a_pair_that_go_cannot_read_is_left_out() {
        for (query, expected) in [
            ("q=a+b%21&t=x", vec![("q", "a b!"), ("t", "x")]),
            ("q=%zz&t=x", vec![("t", "x")]),
            ("%zz=1&t=x", vec![("t", "x")]),
            ("q=100%&t=%4", vec![]),
            ("q=a;b&t=x;", vec![]),
            ("&&t&=", vec![("t", ""), ("", "")]),
        ] {
            let found: Vec<_> = query_pairs(query).collect();
            let found: Vec<_> = found
                .iter()
                .map(|(key, value)| (&**key, &**value))
                .collect();
            assert_eq!(found, expected, "{query}");
        }
    }

    #[test]
    fn profile_path_uses_the_first_trimmed_lowercase_segment() {
        assert_eq!(profile_name("/"), "");
        assert_eq!(profile_name("/Test/API/"), "test");
        assert_eq!(profile_name("DEFAULT"), "default");
    }

    #[test]
    fn a_profile_name_can_need_escaping() {
        assert_eq!(profile_name("/My%20Films/api"), "my films");
        assert_eq!(profile_name("/%C3%9Cbung+1"), "übung+1");
        // Go splits the path after it has decoded it.
        assert_eq!(profile_name("/films%2Fapi"), "films");
        assert_eq!(profile_name("/%ff"), "\u{fffd}");
    }
}
