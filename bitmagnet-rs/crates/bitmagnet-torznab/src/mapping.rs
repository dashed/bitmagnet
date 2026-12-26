//! Torznab request-to-search-domain mapping.

use bitmagnet_search_query::{
    ContentRef, ContentType, Criteria, Episodes, TorrentContentAttribute, TorrentContentOrder,
    TorznabSearchParams, Video3D, VideoResolution,
};

use crate::categories::{
    category_by_id, choose_categories, CategoryChoice, CATEGORY_AUDIO, CATEGORY_AUDIO_AUDIOBOOK,
    CATEGORY_BOOKS, CATEGORY_BOOKS_COMICS, CATEGORY_MOVIES, CATEGORY_MOVIES_3D, CATEGORY_MOVIES_HD,
    CATEGORY_MOVIES_SD, CATEGORY_MOVIES_UHD, CATEGORY_OTHER, CATEGORY_PC, CATEGORY_TV,
    CATEGORY_TV_HD, CATEGORY_TV_SD, CATEGORY_TV_UHD, CATEGORY_XXX,
};
use crate::config::Profile;
use crate::request::{
    TorznabRequest, FUNCTION_BOOK, FUNCTION_MOVIE, FUNCTION_MUSIC, FUNCTION_SEARCH,
    FUNCTION_TV_SEARCH,
};
use crate::response::TorznabError;

/// Resolves a parsed Torznab request into Lane Q's search-domain input.
pub(crate) fn to_search_params(
    request: &TorznabRequest,
    profile: &Profile,
) -> Result<TorznabSearchParams, TorznabError> {
    let mut criteria = Vec::new();

    match request.type_.as_str() {
        FUNCTION_SEARCH => {}
        FUNCTION_MOVIE => {
            criteria.push(content_type_or_null([ContentType::Movie]));
        }
        FUNCTION_TV_SEARCH => {
            criteria.push(content_type_or_null([ContentType::TvShow]));
            if let Some(season) = request.season {
                let episodes = match request.episode {
                    Some(episode) => Episodes::new().add_episode(season, episode),
                    None => Episodes::new().add_season(season),
                };
                criteria.push(Criteria::episodes(episodes));
            }
        }
        FUNCTION_MUSIC => {
            criteria.push(content_type_or_null([ContentType::Music]));
        }
        FUNCTION_BOOK => {
            criteria.push(book_content_types());
        }
        other => {
            return Err(TorznabError {
                code: 202,
                description: format!("no such function ({other})"),
            });
        }
    }

    match choose_categories(&request.cats) {
        CategoryChoice::Everything => {}
        CategoryChoice::These(ids) => criteria.push(Criteria::or(
            ids.iter().map(|id| category_criteria(&request.type_, *id)),
        )),
        // An empty `or` is true for no torrent.
        CategoryChoice::Nothing => criteria.push(Criteria::or([])),
    }

    if let Some(imdb_id) = &request.imdb_id {
        let imdb_id = if imdb_id.starts_with("tt") {
            imdb_id.clone()
        } else {
            format!("tt{imdb_id}")
        };
        criteria.push(Criteria::alternative_identifier([ContentRef {
            content_type: identifier_content_type(&request.type_),
            source: "imdb".to_owned(),
            id: imdb_id,
        }]));
    }

    if let Some(tmdb_id) = &request.tmdb_id {
        criteria.push(Criteria::canonical_identifier([ContentRef {
            content_type: identifier_content_type(&request.type_),
            source: "tmdb".to_owned(),
            id: tmdb_id.clone(),
        }]));
    }

    if !profile.tags.is_empty() {
        criteria.push(Criteria::torrent_tag(profile.tags.iter().cloned()));
    }

    let mut limit = profile.default_limit;
    if let Some(requested_limit) = request.limit {
        limit = requested_limit;
        if limit > profile.max_limit {
            limit = profile.max_limit;
        }
    }

    let mut params = TorznabSearchParams::new(limit);
    if !request.query.is_empty() {
        params.query = Some(request.query.clone());
        params.order = Some(if profile.disable_order_by_relevance {
            TorrentContentOrder::published_at_desc()
        } else {
            TorrentContentOrder::relevance_desc()
        });
    }
    if !criteria.is_empty() {
        params.filter = Some(Criteria::and(criteria));
    }
    // A negative one is none, as in Go: the client gets the first page.
    params.offset = request
        .offset
        .filter(|offset| i64::try_from(*offset).is_ok());

    Ok(params)
}

/// What makes a torrent one of an offered category. Each has a condition of its own, as an empty `and`
/// is true for every torrent.
fn category_criteria(function: &str, category_id: i32) -> Criteria {
    let mut criteria = Vec::new();

    if category_has(CATEGORY_MOVIES, category_id) {
        if function != FUNCTION_MOVIE || category_id == CATEGORY_MOVIES {
            criteria.push(content_type_or_null([ContentType::Movie]));
        }
        match category_id {
            CATEGORY_MOVIES_SD => {
                criteria.push(Criteria::video_resolution_in([VideoResolution::V480p]))
            }
            CATEGORY_MOVIES_HD => criteria.push(Criteria::video_resolution_in([
                VideoResolution::V720p,
                VideoResolution::V1080p,
                VideoResolution::V1440p,
                VideoResolution::V2160p,
            ])),
            CATEGORY_MOVIES_UHD => {
                criteria.push(Criteria::video_resolution_in([VideoResolution::V2160p]))
            }
            CATEGORY_MOVIES_3D => criteria.push(Criteria::video_3d_in([
                Video3D::V3D,
                Video3D::V3DSBS,
                Video3D::V3DOU,
            ])),
            _ => {}
        }
    } else if category_has(CATEGORY_TV, category_id) {
        if function != FUNCTION_TV_SEARCH || category_id == CATEGORY_TV {
            criteria.push(content_type_or_null([ContentType::TvShow]));
        }
        match category_id {
            CATEGORY_TV_SD => {
                criteria.push(Criteria::video_resolution_in([VideoResolution::V480p]))
            }
            CATEGORY_TV_HD => criteria.push(Criteria::video_resolution_in([
                VideoResolution::V720p,
                VideoResolution::V1080p,
                VideoResolution::V1440p,
                VideoResolution::V2160p,
            ])),
            CATEGORY_TV_UHD => {
                criteria.push(Criteria::video_resolution_in([VideoResolution::V2160p]))
            }
            _ => {}
        }
    } else if category_has(CATEGORY_XXX, category_id) {
        criteria.push(content_type_or_null([ContentType::Xxx]));
    } else if category_has(CATEGORY_PC, category_id) {
        criteria.push(content_type_or_null([
            ContentType::Software,
            ContentType::Game,
        ]));
    } else if category_id == CATEGORY_AUDIO_AUDIOBOOK {
        criteria.push(content_type_or_null([ContentType::Audiobook]));
    } else if category_has(CATEGORY_AUDIO, category_id) {
        criteria.push(content_type_or_null([ContentType::Music]));
    } else if category_id == CATEGORY_BOOKS_COMICS {
        criteria.push(content_type_or_null([ContentType::Comic]));
    } else if category_has(CATEGORY_BOOKS, category_id) {
        criteria.push(book_content_types());
    } else if category_id == CATEGORY_OTHER {
        // The category of a torrent whose type is not known.
        criteria.push(Criteria::is_null(TorrentContentAttribute::ContentType));
    }

    Criteria::and(criteria)
}

fn category_has(category_id: i32, requested_id: i32) -> bool {
    category_by_id(category_id).is_some_and(|category| category.has(requested_id))
}

fn book_content_types() -> Criteria {
    content_type_or_null([
        ContentType::Ebook,
        ContentType::Comic,
        ContentType::Audiobook,
    ])
}

/// `content_type IN (types) OR content_type IS NULL` — the widened content-type
/// criterion Torznab typed/category searches use so the ~64% of the corpus with a
/// NULL content_type is not hidden on an exact title match (F3). The general
/// search / GraphQL API keeps the strict `Criteria::content_type_in`.
fn content_type_or_null(types: impl IntoIterator<Item = ContentType>) -> Criteria {
    Criteria::or([
        Criteria::content_type_in(types),
        Criteria::is_null(TorrentContentAttribute::ContentType),
    ])
}

/// Constrains an imdb/tmdb identifier lookup by content type only for the two
/// functions where the type is unambiguous: `t=movie` ⇒ Movie, `t=tvsearch` ⇒
/// TvShow. `t=search`, `t=music` and `t=book` return `None` so the identifier is
/// matched regardless of content type. The previous
/// `if type != TV { Movie } else if type != Movie { TV }` branches could never
/// leave the type unset, forcing `content.type = 'movie'` for `t=search` — so a
/// TV imdbid requested via `t=search` matched nothing (F6).
fn identifier_content_type(function: &str) -> Option<ContentType> {
    match function {
        FUNCTION_MOVIE => Some(ContentType::Movie),
        FUNCTION_TV_SEARCH => Some(ContentType::TvShow),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use bitmagnet_search_query::{
        ContentRef, ContentType, Criteria, Episodes, TorrentContentAttribute, TorrentContentOrder,
        TorznabSearchParams, Video3D, VideoResolution,
    };

    use super::{
        category_criteria, content_type_or_null, identifier_content_type, to_search_params,
    };
    use crate::categories::{
        top_level_categories, CATEGORY_AUDIO, CATEGORY_AUDIO_AUDIOBOOK, CATEGORY_BOOKS,
        CATEGORY_BOOKS_COMICS, CATEGORY_BOOKS_EBOOK, CATEGORY_MOVIES, CATEGORY_MOVIES_3D,
        CATEGORY_MOVIES_HD, CATEGORY_MOVIES_SD, CATEGORY_MOVIES_UHD, CATEGORY_OTHER, CATEGORY_PC,
        CATEGORY_PC_GAMES, CATEGORY_TV, CATEGORY_TV_HD, CATEGORY_TV_SD, CATEGORY_TV_UHD,
        CATEGORY_XXX, CATEGORY_XXX_OTHER,
    };
    use crate::config::Profile;
    use crate::request::TorznabRequest;

    #[test]
    fn movie_categories_limit_and_offset_match_the_go_option_shape() {
        let request = TorznabRequest {
            type_: "movie".to_owned(),
            cats: vec![CATEGORY_MOVIES, CATEGORY_MOVIES_SD],
            limit: Some(10),
            offset: Some(100),
            ..TorznabRequest::default()
        };

        let actual =
            to_search_params(&request, &Profile::default_profile()).expect("movie request maps");
        let expected = TorznabSearchParams {
            query: None,
            filter: Some(Criteria::and([
                content_type_or_null([ContentType::Movie]),
                Criteria::or([
                    Criteria::and([content_type_or_null([ContentType::Movie])]),
                    Criteria::and([Criteria::video_resolution_in([VideoResolution::V480p])]),
                ]),
            ])),
            order: None,
            limit: 10,
            offset: Some(100),
        };

        assert_eq!(actual, expected);
    }

    #[test]
    fn a_negative_offset_is_none() {
        for (offset, expected) in [
            (0, Some(0)),
            // The largest that PostgreSQL knows.
            (i64::MAX as u64, Some(i64::MAX as u64)),
            (-1_i64 as u64, None),
            (i64::MIN as u64, None),
        ] {
            let request = TorznabRequest {
                type_: "search".to_owned(),
                offset: Some(offset),
                ..TorznabRequest::default()
            };
            let params = to_search_params(&request, &Profile::default_profile());
            assert_eq!(params.expect("a search").offset, expected, "{offset}");
        }
    }

    #[test]
    fn tv_imdb_and_season_match_the_go_option_shape() {
        let request = TorznabRequest {
            type_: "tvsearch".to_owned(),
            imdb_id: Some("123".to_owned()),
            season: Some(1),
            ..TorznabRequest::default()
        };

        let actual =
            to_search_params(&request, &Profile::default_profile()).expect("TV IMDb request maps");
        assert_eq!(actual.limit, 100);
        assert_eq!(actual.offset, None);
        assert_eq!(
            actual.filter,
            Some(Criteria::and([
                content_type_or_null([ContentType::TvShow]),
                Criteria::episodes(Episodes::new().add_season(1)),
                Criteria::alternative_identifier([ContentRef {
                    content_type: Some(ContentType::TvShow),
                    source: "imdb".to_owned(),
                    id: "tt123".to_owned(),
                }]),
            ]))
        );
    }

    #[test]
    fn tv_tmdb_and_episode_match_the_go_option_shape() {
        let request = TorznabRequest {
            type_: "tvsearch".to_owned(),
            tmdb_id: Some("123".to_owned()),
            season: Some(2),
            episode: Some(3),
            ..TorznabRequest::default()
        };

        let actual =
            to_search_params(&request, &Profile::default_profile()).expect("TV TMDB request maps");
        assert_eq!(
            actual.filter,
            Some(Criteria::and([
                content_type_or_null([ContentType::TvShow]),
                Criteria::episodes(Episodes::new().add_episode(2, 3)),
                Criteria::canonical_identifier([ContentRef {
                    content_type: Some(ContentType::TvShow),
                    source: "tmdb".to_owned(),
                    id: "123".to_owned(),
                }]),
            ]))
        );
    }

    #[test]
    fn query_order_tags_and_clamped_limit_preserve_accumulation_order() {
        let profile = Profile {
            disable_order_by_relevance: true,
            default_limit: 25,
            max_limit: 50,
            tags: vec!["one".to_owned(), "two".to_owned()],
            ..Profile::default_profile()
        };
        let request = TorznabRequest {
            type_: "search".to_owned(),
            query: "needle".to_owned(),
            imdb_id: Some("tt42".to_owned()),
            tmdb_id: Some("7".to_owned()),
            limit: Some(500),
            ..TorznabRequest::default()
        };

        let actual = to_search_params(&request, &profile).expect("search request maps");
        assert_eq!(actual.query.as_deref(), Some("needle"));
        assert_eq!(actual.order, Some(TorrentContentOrder::published_at_desc()));
        assert_eq!(actual.limit, 50);
        // F6: t=search no longer forces content.type='movie' on the identifier.
        assert_eq!(
            actual.filter,
            Some(Criteria::and([
                Criteria::alternative_identifier([ContentRef {
                    content_type: None,
                    source: "imdb".to_owned(),
                    id: "tt42".to_owned(),
                }]),
                Criteria::canonical_identifier([ContentRef {
                    content_type: None,
                    source: "tmdb".to_owned(),
                    id: "7".to_owned(),
                }]),
                Criteria::torrent_tag(["one".to_owned(), "two".to_owned()]),
            ]))
        );
    }

    #[test]
    fn a_torrent_has_to_be_in_one_of_the_categories() {
        let request = TorznabRequest {
            type_: "search".to_owned(),
            cats: vec![CATEGORY_BOOKS, CATEGORY_MOVIES_SD, CATEGORY_TV],
            ..TorznabRequest::default()
        };

        let actual = to_search_params(&request, &Profile::default_profile())
            .expect("book, movie and TV categories map");
        assert_eq!(
            actual.filter,
            Some(Criteria::and([Criteria::or([
                Criteria::and([content_type_or_null([
                    ContentType::Ebook,
                    ContentType::Comic,
                    ContentType::Audiobook,
                ])]),
                Criteria::and([
                    content_type_or_null([ContentType::Movie]),
                    Criteria::video_resolution_in([VideoResolution::V480p]),
                ]),
                Criteria::and([content_type_or_null([ContentType::TvShow])]),
            ])])),
            "all three requested categories reach the filter"
        );
    }

    #[test]
    fn every_category_maps_to_its_criteria() {
        let hd = || {
            Criteria::video_resolution_in([
                VideoResolution::V720p,
                VideoResolution::V1080p,
                VideoResolution::V1440p,
                VideoResolution::V2160p,
            ])
        };
        let books = || {
            vec![content_type_or_null([
                ContentType::Ebook,
                ContentType::Comic,
                ContentType::Audiobook,
            ])]
        };
        let cases = [
            (
                CATEGORY_MOVIES,
                vec![content_type_or_null([ContentType::Movie])],
            ),
            (
                CATEGORY_MOVIES_SD,
                vec![
                    content_type_or_null([ContentType::Movie]),
                    Criteria::video_resolution_in([VideoResolution::V480p]),
                ],
            ),
            (
                CATEGORY_MOVIES_HD,
                vec![content_type_or_null([ContentType::Movie]), hd()],
            ),
            (
                CATEGORY_MOVIES_UHD,
                vec![
                    content_type_or_null([ContentType::Movie]),
                    Criteria::video_resolution_in([VideoResolution::V2160p]),
                ],
            ),
            (
                CATEGORY_MOVIES_3D,
                vec![
                    content_type_or_null([ContentType::Movie]),
                    Criteria::video_3d_in([Video3D::V3D, Video3D::V3DSBS, Video3D::V3DOU]),
                ],
            ),
            (
                CATEGORY_TV,
                vec![content_type_or_null([ContentType::TvShow])],
            ),
            (
                CATEGORY_TV_SD,
                vec![
                    content_type_or_null([ContentType::TvShow]),
                    Criteria::video_resolution_in([VideoResolution::V480p]),
                ],
            ),
            (
                CATEGORY_TV_HD,
                vec![content_type_or_null([ContentType::TvShow]), hd()],
            ),
            (
                CATEGORY_TV_UHD,
                vec![
                    content_type_or_null([ContentType::TvShow]),
                    Criteria::video_resolution_in([VideoResolution::V2160p]),
                ],
            ),
            (CATEGORY_XXX, vec![content_type_or_null([ContentType::Xxx])]),
            (
                CATEGORY_XXX_OTHER,
                vec![content_type_or_null([ContentType::Xxx])],
            ),
            (
                CATEGORY_PC,
                vec![content_type_or_null([
                    ContentType::Software,
                    ContentType::Game,
                ])],
            ),
            (
                CATEGORY_PC_GAMES,
                vec![content_type_or_null([
                    ContentType::Software,
                    ContentType::Game,
                ])],
            ),
            (
                CATEGORY_AUDIO_AUDIOBOOK,
                vec![content_type_or_null([ContentType::Audiobook])],
            ),
            (
                CATEGORY_AUDIO,
                vec![content_type_or_null([ContentType::Music])],
            ),
            (
                CATEGORY_BOOKS_COMICS,
                vec![content_type_or_null([ContentType::Comic])],
            ),
            (CATEGORY_BOOKS, books()),
            (CATEGORY_BOOKS_EBOOK, books()),
            (
                CATEGORY_OTHER,
                vec![Criteria::is_null(TorrentContentAttribute::ContentType)],
            ),
        ];

        for (category_id, leaves) in cases {
            let request = TorznabRequest {
                type_: "search".to_owned(),
                cats: vec![category_id],
                ..TorznabRequest::default()
            };
            let actual = to_search_params(&request, &Profile::default_profile())
                .expect("category request maps");
            let expected = Criteria::and([Criteria::or([Criteria::and(leaves)])]);

            assert_eq!(actual.filter, Some(expected), "category {category_id}");
        }
    }

    #[test]
    fn every_category_has_a_condition() {
        for function in ["search", "movie", "tvsearch", "music", "book"] {
            for category in top_level_categories() {
                let below = category.subcat.iter().map(|subcategory| subcategory.id);
                for id in std::iter::once(category.id).chain(below) {
                    let criteria = category_criteria(function, id);
                    assert_ne!(criteria, Criteria::and([]), "t={function}&cat={id}");
                }
            }
        }
    }

    #[test]
    fn a_category_without_a_main_one_finds_nothing() {
        let request = TorznabRequest {
            type_: "search".to_owned(),
            cats: vec![1000],
            ..TorznabRequest::default()
        };
        let actual =
            to_search_params(&request, &Profile::default_profile()).expect("the request maps");
        assert_eq!(actual.filter, Some(Criteria::and([Criteria::or([])])));
    }

    #[test]
    fn unknown_function_is_torznab_error_202() {
        let request = TorznabRequest {
            type_: "foo".to_owned(),
            ..TorznabRequest::default()
        };

        let error = to_search_params(&request, &Profile::default_profile())
            .expect_err("unknown function is rejected");
        assert_eq!(error.code, 202);
        assert_eq!(error.description, "no such function (foo)");
    }

    #[test]
    fn query_uses_relevance_order_by_default() {
        let request = TorznabRequest {
            type_: "search".to_owned(),
            query: "needle".to_owned(),
            ..TorznabRequest::default()
        };

        let actual =
            to_search_params(&request, &Profile::default_profile()).expect("query request maps");
        assert_eq!(actual.order, Some(TorrentContentOrder::relevance_desc()));
    }

    // ---- F3: typed/category content-type widens to `IN (...) OR IS NULL` ------

    #[test]
    fn content_type_or_null_is_a_disjunction_with_the_is_null_branch() {
        // The widened criterion admits the requested types OR an unclassified
        // (NULL content_type) row, while still excluding a row classified as a
        // *different* type (it satisfies neither the IN nor the IS NULL branch).
        assert_eq!(
            content_type_or_null([ContentType::Movie]),
            Criteria::or([
                Criteria::content_type_in([ContentType::Movie]),
                Criteria::is_null(TorrentContentAttribute::ContentType),
            ])
        );
    }

    #[test]
    fn typed_movie_search_admits_null_content_type() {
        let request = TorznabRequest {
            type_: "movie".to_owned(),
            ..TorznabRequest::default()
        };

        let actual =
            to_search_params(&request, &Profile::default_profile()).expect("movie request maps");
        assert_eq!(
            actual.filter,
            Some(Criteria::and([content_type_or_null([ContentType::Movie])]))
        );
    }

    #[test]
    fn category_movies_admits_null_content_type() {
        let request = TorznabRequest {
            type_: "search".to_owned(),
            cats: vec![CATEGORY_MOVIES],
            ..TorznabRequest::default()
        };

        let actual = to_search_params(&request, &Profile::default_profile())
            .expect("movie category request maps");
        assert_eq!(
            actual.filter,
            Some(Criteria::and([Criteria::or([Criteria::and([
                content_type_or_null([ContentType::Movie])
            ])])]))
        );
    }

    // ---- F6: imdb/tmdb content-type only forced for t=movie / t=tvsearch ------

    #[test]
    fn identifier_content_type_is_unset_for_untyped_functions() {
        assert_eq!(identifier_content_type("movie"), Some(ContentType::Movie));
        assert_eq!(
            identifier_content_type("tvsearch"),
            Some(ContentType::TvShow)
        );
        assert_eq!(identifier_content_type("search"), None);
        assert_eq!(identifier_content_type("music"), None);
        assert_eq!(identifier_content_type("book"), None);
    }

    #[test]
    fn search_imdbid_no_longer_forces_movie() {
        let request = TorznabRequest {
            type_: "search".to_owned(),
            imdb_id: Some("tt123".to_owned()),
            ..TorznabRequest::default()
        };

        let actual = to_search_params(&request, &Profile::default_profile())
            .expect("search imdbid request maps");
        assert_eq!(
            actual.filter,
            Some(Criteria::and([Criteria::alternative_identifier([
                ContentRef {
                    content_type: None,
                    source: "imdb".to_owned(),
                    id: "tt123".to_owned(),
                }
            ])]))
        );
    }
}
