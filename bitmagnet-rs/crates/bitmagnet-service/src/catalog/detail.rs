//! One torrent, and what the classifier took it for.

use std::collections::BTreeMap;

use bitmagnet_db::Reader;
use bitmagnet_model::{Content, ContentType, FileType, FilesStatus, InfoHash, UnixMicros};
use bitmagnet_search_query::{
    derive_title, natural_cmp, number_of_files, numbers_of_files, Episodes, TorrentSourceInfo,
};
use serde::de::IgnoredAny;
use sqlx::types::Json;
use sqlx::FromRow;

use super::damaged;
use crate::present::{episodes_label, language_name, magnet};
use crate::torrents::Result;

/// All that is known about one torrent, but for its files.
#[derive(Debug, Clone, PartialEq)]
pub struct TorrentDetail {
    pub info_hash: InfoHash,
    pub name: String,
    pub size: u64,
    /// When this database got it.
    pub created_at: UnixMicros,
    pub published_at: UnixMicros,
    pub seeders: Option<u32>,
    pub leechers: Option<u32>,
    pub files_status: FilesStatus,
    pub files_count: Option<u32>,
    /// Of a torrent that is a file.
    pub file_type: Option<FileType>,
    pub magnet_uri: String,
    /// By key.
    pub sources: Vec<TorrentSourceInfo>,
    /// Nothing if the classifier has not looked at it yet.
    pub classified: Option<Classified>,
}

/// What the classifier took a torrent for.
#[derive(Debug, Clone, PartialEq)]
pub struct Classified {
    pub title: String,
    pub content_type: Option<ContentType>,
    /// Codes and names, by name.
    pub languages: Vec<(String, String)>,
    pub episodes: Option<String>,
    /// With its attributes and collections.
    pub content: Option<Content>,
    /// The pages about the content, the one at its own source first.
    pub links: Vec<ExternalLink>,
}

/// A page about a content.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExternalLink {
    /// The source.
    pub key: String,
    /// The name of the source.
    pub name: String,
    pub url: String,
}

/// One statement, so it sees one moment. Only a number of files that is not saved needs another one. If a
/// torrent has two contents, it takes the one that was saved last.
const DETAIL: &str = r#"
SELECT t.name, t.size, t.files_status::text AS files_status, t.files_count::bigint AS files_count, t.extension,
       t.info_hash_v1, t.info_hash_v2,
       (EXTRACT(EPOCH FROM t.created_at) * 1000000)::bigint AS created_at,
       (SELECT coalesce(jsonb_agg(jsonb_build_object(
                 'key', s.source,
                 'name', coalesce(named.name, ''),
                 'importId', s.import_id,
                 'seeders', s.seeders,
                 'leechers', s.leechers,
                 'publishedAt', (EXTRACT(EPOCH FROM s.published_at) * 1000000)::bigint,
                 'seenCount', s.seen_count,
                 'firstSeenAt', (EXTRACT(EPOCH FROM s.created_at) * 1000000)::bigint,
                 'lastSeenAt', (EXTRACT(EPOCH FROM s.updated_at) * 1000000)::bigint
               ) ORDER BY s.source), '[]')
        FROM torrents_torrent_sources s
        LEFT JOIN torrent_sources named ON named.key = s.source
        WHERE s.info_hash = t.info_hash) AS sources,
       tc.id IS NOT NULL AS is_classified,
       tc.content_type, tc.languages, tc.episodes,
       tc.seeders::bigint AS seeders, tc.leechers::bigint AS leechers,
       (EXTRACT(EPOCH FROM tc.published_at) * 1000000)::bigint AS published_at,
       CASE WHEN c.id <> '' THEN jsonb_build_object(
         'type', c.type,
         'source', c.source,
         'id', c.id,
         'title', c.title,
         'releaseDate', CASE WHEN c.release_date IS NOT NULL THEN jsonb_build_object(
           'year', EXTRACT(YEAR FROM c.release_date)::int,
           'month', EXTRACT(MONTH FROM c.release_date)::int,
           'day', EXTRACT(DAY FROM c.release_date)::int) END,
         'releaseYear', nullif(c.release_year, 0),
         'adult', c.adult,
         'originalLanguage', c.original_language,
         'originalTitle', c.original_title,
         'overview', c.overview,
         'runtime', c.runtime,
         'popularity', c.popularity,
         'voteAverage', c.vote_average,
         'voteCount', c.vote_count,
         'attributes', (
           SELECT coalesce(jsonb_agg(jsonb_build_object(
                    'contentType', a.content_type,
                    'contentSource', a.content_source,
                    'contentId', a.content_id,
                    'source', a.source,
                    'key', a.key,
                    'value', a.value) ORDER BY a.source, a.key), '[]')
           FROM content_attributes a
           WHERE a.content_type = c.type AND a.content_source = c.source AND a.content_id = c.id),
         'collections', (
           SELECT coalesce(jsonb_agg(jsonb_build_object(
                    'type', cc.type,
                    'source', cc.source,
                    'id', cc.id,
                    'name', cc.name) ORDER BY cc.type, cc.name, cc.source, cc.id), '[]')
           FROM content_collections_content link
           JOIN content_collections cc ON cc.type = link.content_collection_type
             AND cc.source = link.content_collection_source
             AND cc.id = link.content_collection_id
           WHERE link.content_type = c.type AND link.content_source = c.source
             AND link.content_id = c.id)
       ) END AS content,
       (SELECT coalesce(jsonb_object_agg(key, name), '{}') FROM metadata_sources) AS source_names
FROM torrents t
LEFT JOIN LATERAL (
  SELECT * FROM torrent_contents
  WHERE torrent_contents.info_hash = t.info_hash
  ORDER BY torrent_contents.updated_at DESC, torrent_contents.id
  LIMIT 1
) tc ON TRUE
LEFT JOIN content c ON c.type = tc.content_type AND c.source = tc.content_source
  AND c.id = tc.content_id
WHERE t.info_hash = $1"#;

#[derive(FromRow)]
struct Row {
    name: String,
    #[sqlx(try_from = "i64")]
    size: u64,
    files_status: String,
    files_count: Option<i64>,
    extension: Option<String>,
    info_hash_v1: Option<Vec<u8>>,
    info_hash_v2: Option<Vec<u8>>,
    created_at: i64,
    sources: Json<Vec<TorrentSourceInfo>>,
    is_classified: bool,
    content_type: Option<String>,
    languages: Option<Json<Vec<String>>>,
    /// The seasons, each with its episodes, or with none if it is there as a whole.
    episodes: Option<Json<BTreeMap<i32, BTreeMap<i32, IgnoredAny>>>>,
    seeders: Option<i64>,
    leechers: Option<i64>,
    published_at: Option<i64>,
    content: Option<Json<Content>>,
    source_names: Json<BTreeMap<String, String>>,
}

pub(super) async fn read(reader: Reader<'_>, info_hash: InfoHash) -> Result<Option<TorrentDetail>> {
    let query = sqlx::query(DETAIL).bind(info_hash.as_slice().to_vec());
    let rows = reader.fetch_all(query).await?;
    let Some(row) = rows.first() else {
        return Ok(None);
    };
    let mut detail = detail(Row::from_row(row)?, info_hash)?;
    if detail.files_count.is_none() {
        // The number is not saved with every torrent. Then it takes a look at the list.
        let mut numbers = numbers_of_files(reader, &[info_hash]).await?;
        detail.files_count = numbers.remove(&info_hash);
    }
    Ok(Some(detail))
}

fn detail(row: Row, info_hash: InfoHash) -> Result<TorrentDetail> {
    let number = |value: Option<i64>| {
        let value = value.map(u32::try_from).transpose();
        value.map_err(|_| damaged(info_hash, "a number is out of range"))
    };
    let v1 = row.info_hash_v1.map(TryInto::try_into).transpose();
    let v2 = row.info_hash_v2.map(TryInto::try_into).transpose();
    let (Ok(v1), Ok(v2)) = (v1, v2) else {
        return Err(damaged(info_hash, "an info hash has another length"));
    };
    let created_at = UnixMicros(row.created_at);
    let Json(sources) = row.sources;

    // The classifier saves these three. As long as it has not, they are what it would save.
    let (seeders, leechers, published_at) = if row.is_classified {
        let published_at = row.published_at.map_or(created_at, UnixMicros);
        (number(row.seeders)?, number(row.leechers)?, published_at)
    } else {
        (
            sources.iter().filter_map(|source| source.seeders).max(),
            sources.iter().filter_map(|source| source.leechers).max(),
            first_published(created_at, &sources),
        )
    };

    let classified = if row.is_classified {
        let content_type = row.content_type.map(|text| text.parse()).transpose();
        let content = row.content.map(|Json(content)| content);
        let seasons = row.episodes.map(|Json(seasons)| seasons);
        let seasons = seasons.unwrap_or_default().into_iter();
        let episodes = seasons.map(|(season, episodes)| (season, episodes.into_keys().collect()));
        let episodes = Episodes(episodes.collect());
        let links = content
            .as_ref()
            .map(|content| links(content, &row.source_names));
        Some(Classified {
            title: derive_title(&row.name, content.as_ref(), &episodes),
            content_type: content_type
                .map_err(|_| damaged(info_hash, "a content type is unknown"))?,
            languages: languages(row.languages.map(|Json(codes)| codes).unwrap_or_default()),
            episodes: (!episodes.is_empty()).then(|| episodes_label(&episodes)),
            links: links.unwrap_or_default(),
            content,
        })
    } else {
        None
    };

    let files_status = row.files_status.parse();
    Ok(TorrentDetail {
        info_hash,
        magnet_uri: magnet(info_hash, v1, v2, &row.name, row.size),
        name: row.name,
        size: row.size,
        created_at,
        published_at,
        seeders,
        leechers,
        files_status: files_status.map_err(|_| damaged(info_hash, "a files status is unknown"))?,
        files_count: number_of_files(number(row.files_count)?, None, None),
        file_type: row.extension.as_deref().and_then(FileType::from_extension),
        sources,
        classified,
    })
}

fn languages(codes: Vec<String>) -> Vec<(String, String)> {
    let named = |code: String| {
        let name = language_name(&code).unwrap_or(&code).to_owned();
        (code, name)
    };
    let mut languages: Vec<_> = codes.into_iter().map(named).collect();
    languages.sort_by(|(_, left), (_, right)| natural_cmp(left, right));
    languages
}

/// When the first source had the torrent. One that gives a time before the year 2000 does not know
/// it, and then it is when the torrent was seen there.
fn first_published(created_at: UnixMicros, sources: &[TorrentSourceInfo]) -> UnixMicros {
    const YEAR_2000: UnixMicros = UnixMicros::from_seconds(946_684_800);
    let at_source = |source: &TorrentSourceInfo| {
        let given = source.published_at.filter(|given| *given > YEAR_2000);
        given.unwrap_or(source.first_seen_at)
    };
    sources.iter().map(at_source).fold(created_at, Ord::min)
}

/// The page of a content at its own source, and then those at the others.
fn links(content: &Content, names: &BTreeMap<String, String>) -> Vec<ExternalLink> {
    let ids = content
        .attributes
        .iter()
        .filter(|attribute| attribute.key == "id");
    let elsewhere = ids.map(|attribute| (&attribute.source, &attribute.value));
    let page = |(source, id): (&String, &String)| {
        let site = match (source.as_str(), content.content_type) {
            ("imdb", _) => "https://www.imdb.com/title/",
            ("tmdb", ContentType::TvShow) => "https://www.themoviedb.org/tv/",
            ("tmdb", _) => "https://www.themoviedb.org/movie/",
            ("tvdb", _) => "https://www.thetvdb.com/dereferrer/series/",
            _ => return None,
        };
        Some(ExternalLink {
            key: source.clone(),
            name: names.get(source).unwrap_or(source).clone(),
            url: format!("{site}{id}"),
        })
    };
    let at_home = std::iter::once((&content.source, &content.id));
    at_home.chain(elsewhere).filter_map(page).collect()
}

#[cfg(test)]
mod tests {
    use bitmagnet_model::ContentAttribute;

    use super::*;

    #[test]
    fn it_was_published_when_the_first_source_had_it() {
        let source = |published_at: Option<i64>, first_seen_at| TorrentSourceInfo {
            key: "a".to_owned(),
            name: String::new(),
            import_id: None,
            seeders: None,
            leechers: None,
            published_at: published_at.map(UnixMicros::from_seconds),
            seen_count: 1,
            first_seen_at: UnixMicros::from_seconds(first_seen_at),
            last_seen_at: UnixMicros::from_seconds(first_seen_at),
        };
        let year_2000 = 946_684_800;
        let now = 2_000_000_000;
        for (sources, expected) in [
            (vec![], now),
            (vec![source(None, now + 1)], now),
            (vec![source(None, now - 1)], now - 1),
            (vec![source(Some(now - 5), now - 1)], now - 5),
            // It says 1970 or so if it does not know.
            (vec![source(Some(0), now - 1)], now - 1),
            (vec![source(Some(year_2000), now - 1)], now - 1),
            (vec![source(Some(year_2000 + 1), now - 1)], year_2000 + 1),
            (
                vec![source(None, now - 1), source(Some(now - 9), now)],
                now - 9,
            ),
        ] {
            let found = first_published(UnixMicros::from_seconds(now), &sources);
            assert_eq!(found, UnixMicros::from_seconds(expected), "{sources:?}");
        }
    }

    #[test]
    fn a_content_has_a_page_at_each_source_that_is_known() {
        let mut content: Content = serde_json::from_value(serde_json::json!({
            "type": "tv_show", "source": "tmdb", "id": "42", "title": "A",
        }))
        .unwrap();
        for (source, key, value) in [
            ("imdb", "id", "tt1"),
            ("nobody", "id", "9"),
            ("tmdb", "poster_path", "/a.jpg"),
            ("tvdb", "id", "7"),
        ] {
            content.attributes.push(ContentAttribute {
                content_type: ContentType::TvShow,
                content_source: "tmdb".to_owned(),
                content_id: "42".to_owned(),
                source: source.to_owned(),
                key: key.to_owned(),
                value: value.to_owned(),
            });
        }
        let names = BTreeMap::from([("tmdb".to_owned(), "TMDB".to_owned())]);
        let pages = links(&content, &names);
        let pages: Vec<_> = pages.iter().map(|page| (&*page.name, &*page.url)).collect();
        assert_eq!(
            pages,
            [
                ("TMDB", "https://www.themoviedb.org/tv/42"),
                ("imdb", "https://www.imdb.com/title/tt1"),
                ("tvdb", "https://www.thetvdb.com/dereferrer/series/7"),
            ]
        );
        content.content_type = ContentType::Xxx;
        let film = &links(&content, &names)[0];
        assert_eq!(film.url, "https://www.themoviedb.org/movie/42");
    }
}
