//! The searches for files, and for the paths that they have.

use std::collections::{BTreeSet, HashMap};
use std::future::ready;

use bitmagnet_model::InfoHash;
use bitmagnet_search_query::{one_row_for_each_torrent, Criteria, HydrateOptions, SearchOptions};
pub use bitmagnet_search_serve::{
    FileOrder, FileOrderBy, FilePage, FileRow, Filters, PathGroup, PathGroups,
};
use bitmagnet_search_serve::{PathAnswer, QueryOptions, Reason, SearchRequest, SearchServe};
use tokio::time::Instant;

use crate::backends::Backends;
use crate::file_index::{FileIndex, Hits};
use crate::route::{first_the_path_index, Answer};
use crate::torrents::{Error, PageSize, Result};

/// One search for files.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct FileQuery {
    /// Which files. Without a text, those of any name.
    pub filters: Filters,
    /// What comes first: the largest, if this is empty. All but the size, the path and the info hash
    /// needs a text, as only the path index reads the torrents.
    pub order: Vec<FileOrder>,
    /// Files of a page. It can have fewer than that before the last one, as an index may still name a
    /// file whose torrent is gone.
    pub limit: PageSize,
    /// Files before the page.
    pub offset: u32,
    /// Count all files.
    pub total_count: bool,
}

/// How many files have an extension.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExtensionCount {
    /// Without a dot, and empty for the files that have none.
    pub extension: String,
    /// How many.
    pub files: u64,
    /// Their size together.
    pub bytes: u64,
}

/// What the settings offer for files.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct Offers {
    /// Any search for files or for the beginning of a path.
    pub(crate) files: bool,
    /// Counting files by their extension.
    pub(crate) extensions: bool,
    /// Asking the path index for its own suggestions first.
    pub(crate) suggestions: bool,
}

/// For a server that has no search for files.
pub(crate) const NO_SEARCH: Error = Error::NotConfigured("file search");

/// See [`crate::Search::files`].
pub(crate) async fn search(
    backends: &dyn Backends,
    until: Instant,
    query: FileQuery,
) -> Result<Answer<FilePage>> {
    let has_text = !query.filters.query.trim().is_empty();
    let path_index = has_text.then(|| backends.paths_of_files(&query));
    first_the_path_index(until, path_index, |fallback| {
        by_file_index(backends, until, &query, fallback)
    })
    .await
}

async fn by_file_index(
    backends: &dyn Backends,
    until: Instant,
    query: &FileQuery,
    fallback: Option<Reason>,
) -> Result<FilePage> {
    if !query.order.iter().all(|order| FileIndex::knows(order.by)) {
        let why = "files have this order only in a search for a text that the path index knows";
        let instead = "Files can still be searched in the order of their size or path.";
        let instead = backends.has_file_index().then_some(instead);
        return Err(nobody_else(fallback, why, instead));
    }
    hydrate(backends, backends.file_index(query).await?, until).await
}

/// Why there is no answer when only the path index could have given one, and did not.
fn nobody_else(fallback: Option<Reason>, unsuited: &str, instead: Option<&'static str>) -> Error {
    match fallback {
        Some(reason) => Error::NoPathIndex { reason, instead },
        None => Error::Refused(unsuited.to_owned()),
    }
}

const TOO_SHORT: &str = "the path index can't look for such a short text";

/// See [`crate::Search::path_groups`].
pub(crate) async fn path_groups(
    paths: &dyn SearchServe,
    until: Instant,
    text: String,
    limit: PageSize,
    offset: u32,
) -> Result<Answer<PathGroups>> {
    if !paths.collapse_enabled() {
        return Err(Error::NotConfigured("a search for paths"));
    }
    let filters = Filters {
        query: text,
        ..Filters::default()
    };
    let groups = async {
        let groups = paths.path_groups(filters, any_candidate(), limit.rows(), offset);
        Ok(groups.await?)
    };
    let nobody = |fallback| ready(Err(nobody_else(fallback, TOO_SHORT, None)));
    first_the_path_index(until, Some(groups), nobody).await
}

/// See [`crate::Search::suggest_paths`]. With `own`, the index is first asked for its own suggestions,
/// which need no torrent.
pub(crate) async fn suggest_paths(
    paths: &dyn SearchServe,
    own: bool,
    until: Instant,
    prefix: String,
    limit: PageSize,
) -> Result<Answer<Vec<String>>> {
    let from_torrents = paths.typeahead_enabled();
    if !own && !from_torrents {
        return Err(Error::NotConfigured("suggesting paths"));
    }
    let suggestions = async {
        if own {
            let answer = paths.suggest(prefix.clone(), limit.rows()).await?;
            if !from_torrents || matches!(answer, PathAnswer::Served { .. }) {
                return Ok(answer);
            }
        }
        let suggestions = paths.path_typeahead(prefix, any_candidate(), limit.rows());
        Ok(suggestions.await?)
    };
    let nobody = |fallback| ready(Err(nobody_else(fallback, TOO_SHORT, None)));
    first_the_path_index(until, Some(suggestions), nobody).await
}

/// Reads candidates for a request that has no other filter.
pub(crate) fn any_candidate() -> QueryOptions {
    let files = SearchRequest {
        options: SearchOptions {
            limit: None,
            ..SearchOptions::default()
        },
        hydrate: HydrateOptions {
            files_data: true,
            ..HydrateOptions::default()
        },
    };
    let mut agg = files.clone();
    agg.hydrate = HydrateOptions::default();
    QueryOptions {
        combined: files.clone(),
        refine: Some(files),
        agg,
        retain_refine_files: false,
    }
}

/// Reads the torrents of a page in one query, and keeps the page's order. The index can still name a
/// file whose torrent is gone, and that is left out. Go fails then. What the page says about others
/// stays, also if it is empty now.
async fn hydrate(backends: &dyn Backends, page: Hits, until: Instant) -> Result<FilePage> {
    let info_hashes: BTreeSet<_> = page.files.iter().map(|hit| hit.info_hash).collect();
    let mut torrents = HashMap::new();
    if !info_hashes.is_empty() {
        let info_hashes = info_hashes.into_iter().collect();
        let options = SearchOptions {
            filter: Some(Criteria::TorrentContentInfoHashIn(info_hashes)),
            limit: None,
            ..SearchOptions::default()
        };
        let found = backends.postgresql(options, until).await?;
        let rows = one_row_for_each_torrent(found.items).into_iter();
        torrents.extend(rows.map(|row| (row.info_hash, row)));
    }
    let rows = page.files.into_iter().filter_map(|hit| {
        Some(FileRow {
            torrent_content: torrents.get(&hit.info_hash)?.clone(),
            info_hash: hit.info_hash,
            index: hit.index,
            path: hit.path,
            extension: hit.extension,
            size: hit.size,
        })
    });
    Ok(FilePage {
        rows: rows.collect(),
        total_count: page.total_count,
        total_count_is_estimate: page.total_count_is_estimate,
        has_next_page: page.has_next_page,
        more_match: page.more_match,
    })
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use async_trait::async_trait;
    use bitmagnet_model::{BlobFile, UnixMicros};
    use bitmagnet_search_query::{SearchResult, SearchResultItem};
    use bitmagnet_search_serve::Missing;

    use super::*;
    use crate::backends::PathRequest;
    use crate::file_index::Hit;
    use crate::route::Source;
    use crate::times::SearchTimes;

    /// What the path index answers for files.
    type Paths = fn() -> Result<PathAnswer<FilePage>>;

    /// The two indexes, and PostgreSQL with these torrents. It notes what it is asked.
    struct Three {
        path_index: Paths,
        file_index: Hits,
        torrents: Vec<SearchResultItem>,
        asked: Mutex<Vec<SearchOptions>>,
    }

    impl Three {
        fn new(torrents: Vec<SearchResultItem>, file_index: Hits) -> Self {
            Self {
                path_index: || Ok(PathAnswer::Unsuited),
                file_index,
                torrents,
                asked: Mutex::default(),
            }
        }

        async fn search(&self, query: FileQuery) -> Result<Answer<FilePage>> {
            search(self, SearchTimes::DEFAULT.deadline(), query).await
        }
    }

    fn text(text: &str) -> FileQuery {
        FileQuery {
            filters: Filters {
                query: text.to_owned(),
                ..Filters::default()
            },
            ..FileQuery::default()
        }
    }

    #[async_trait]
    impl Backends for Three {
        fn asks_path_index(&self) -> bool {
            false
        }

        async fn path_index(&self, _request: PathRequest) -> Result<PathAnswer<SearchResult>> {
            Ok(PathAnswer::Unsuited)
        }

        async fn postgresql(
            &self,
            options: SearchOptions,
            _until: Instant,
        ) -> Result<SearchResult> {
            self.asked.lock().unwrap().push(options);
            Ok(SearchResult {
                items: self.torrents.clone(),
                ..SearchResult::default()
            })
        }

        async fn paths_of_files(&self, _query: &FileQuery) -> Result<PathAnswer<FilePage>> {
            (self.path_index)()
        }

        fn has_file_index(&self) -> bool {
            true
        }

        async fn file_index(&self, _query: &FileQuery) -> Result<Hits> {
            Ok(self.file_index.clone())
        }
    }

    fn info_hash(digit: char) -> InfoHash {
        digit.to_string().repeat(40).parse().expect("valid hash")
    }

    fn hit(info_hash: InfoHash, index: u32, path: &str) -> Hit {
        Hit {
            info_hash,
            index,
            path: path.to_owned(),
            extension: "mkv".to_owned(),
            size: u64::from(index) * 100,
        }
    }

    #[tokio::test]
    async fn each_torrent_of_a_page_is_read_once_and_the_page_keeps_its_order() {
        let (first, second) = (info_hash('1'), info_hash('2'));
        let mut first_row = SearchResultItem::for_test(first, "first", 100);
        first_row.refine_files = vec![BlobFile {
            index: 9,
            path: "full/first.mkv".to_owned(),
            extension: "mkv".to_owned(),
            size: 999,
        }];
        let mut newer_second = SearchResultItem::for_test(second, "new second", 200);
        newer_second.torrent_content_updated_at = UnixMicros(1);
        let torrents = vec![
            newer_second,
            first_row.clone(),
            SearchResultItem::for_test(second, "old second", 201),
        ];
        let gone = info_hash('3');
        let three = Three::new(
            torrents,
            Hits {
                files: vec![
                    hit(second, 2, "second-a.mkv"),
                    hit(gone, 5, "gone.mkv"),
                    hit(first, 1, "first.mkv"),
                    hit(second, 3, "second-b.mkv"),
                ],
                total_count: 77,
                total_count_is_estimate: true,
                has_next_page: true,
                more_match: true,
            },
        );

        let Answer { result, source } = three.search(text("")).await.expect("a page");

        assert_eq!(source, Source::Other { fallback: None });
        let expected = SearchOptions {
            filter: Some(Criteria::TorrentContentInfoHashIn(vec![
                first, second, gone,
            ])),
            limit: None,
            ..SearchOptions::default()
        };
        assert_eq!(*three.asked.lock().unwrap(), [expected]);
        assert_eq!(result.total_count, 77);
        assert!(result.total_count_is_estimate);
        assert!(result.has_next_page);
        assert!(result.more_match);
        let rows: Vec<_> = result
            .rows
            .iter()
            .map(|row| (row.path.as_str(), row.torrent_content.name.as_str()))
            .collect();
        assert_eq!(
            rows,
            [
                ("second-a.mkv", "new second"),
                ("first.mkv", "first"),
                ("second-b.mkv", "new second"),
            ]
        );
        assert_eq!(result.rows[1].torrent_content, first_row);
    }

    /// Whoever takes a short page for the last one would miss the rest.
    #[tokio::test]
    async fn a_page_whose_torrents_are_all_gone_still_has_a_next_one() {
        for (has_next_page, more_match) in [(true, false), (false, true), (false, false)] {
            let gone = Hits {
                files: vec![
                    hit(info_hash('1'), 0, "a.mkv"),
                    hit(info_hash('2'), 0, "b.mkv"),
                ],
                total_count: 9,
                total_count_is_estimate: false,
                has_next_page,
                more_match,
            };
            let three = Three::new(Vec::new(), gone);
            let page = three.search(text("")).await.expect("a page").result;
            assert!(page.rows.is_empty());
            assert_eq!(page.total_count, 9);
            let said = (page.has_next_page, page.more_match);
            assert_eq!(said, (has_next_page, more_match));
        }
    }

    #[tokio::test]
    async fn an_empty_page_reads_no_torrent() {
        let empty = Hits {
            total_count: 4,
            ..Hits::default()
        };
        let three = Three::new(Vec::new(), empty);
        let page = three.search(text("")).await.expect("a page").result;
        assert!(page.rows.is_empty());
        assert_eq!(page.total_count, 4);
        assert!(three.asked.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn the_file_index_answers_what_the_path_index_does_not() {
        let mut three = Three::new(Vec::new(), Hits::default());
        three.path_index = || {
            Ok(PathAnswer::Served {
                result: FilePage::default(),
                missing: [Missing::Time].into(),
            })
        };
        let source = |answer: Result<Answer<FilePage>>| answer.expect("an answer").source;
        let missing = [Missing::Time].into();
        let answer = three.search(text("matrix")).await;
        assert_eq!(source(answer), Source::PathIndex { missing });
        // Without a text there is nothing that it could look for.
        let answer = three.search(text(" ")).await;
        assert_eq!(source(answer), Source::Other { fallback: None });

        three.path_index = || Ok(PathAnswer::Declined(Reason::IndexBehind));
        let fallback = Some(Reason::IndexBehind);
        let answer = three.search(text("matrix")).await;
        assert_eq!(source(answer), Source::Other { fallback });

        three.path_index = || Err(Error::Busy);
        let answer = three.search(text("matrix")).await;
        assert!(matches!(answer, Err(Error::Busy)));
    }

    /// The file index would put them in order of their size, and say nothing.
    #[tokio::test]
    async fn an_order_that_only_the_path_index_knows_is_never_another_one() {
        let by_seeders = |words| FileQuery {
            order: vec![FileOrder {
                by: FileOrderBy::Seeders,
                descending: true,
            }],
            ..text(words)
        };
        let mut three = Three::new(Vec::new(), Hits::default());
        for words in ["", "ab"] {
            let error = three.search(by_seeders(words)).await.expect_err("no order");
            assert!(matches!(error, Error::Refused(_)), "{error}");
        }
        three.path_index = || Ok(PathAnswer::Declined(Reason::IndexUnavailable));
        let error = three.search(by_seeders("matrix")).await;
        let error = error.expect_err("no order");
        assert!(error.is_temporary());
        let Error::NoPathIndex { reason, instead } = error else {
            panic!("{error}");
        };
        assert_eq!(reason, Reason::IndexUnavailable);
        assert!(instead.expect("the other order").contains("size or path"));
        three.path_index = || {
            Ok(PathAnswer::Served {
                result: FilePage::default(),
                missing: [].into(),
            })
        };
        assert!(three.search(by_seeders("matrix")).await.is_ok());
    }

    /// A path index of which each part gives its answer. Without one, that part is switched off.
    #[derive(Default)]
    struct PathIndex {
        groups: Option<Reply<PathGroups>>,
        own: Option<Reply<Vec<String>>>,
        from_torrents: Option<Reply<Vec<String>>>,
    }

    type Reply<T> = fn() -> bitmagnet_search_serve::Result<PathAnswer<T>>;

    #[async_trait]
    impl SearchServe for PathIndex {
        async fn torrent_content(
            &self,
            _filters: Filters,
            _options: QueryOptions,
            _limit: u32,
            _offset: u32,
            _order: Vec<bitmagnet_search_serve::SortBy>,
        ) -> bitmagnet_search_serve::Result<PathAnswer<SearchResult>> {
            Ok(PathAnswer::Unsuited)
        }

        async fn path_groups(
            &self,
            filters: Filters,
            _options: QueryOptions,
            limit: u32,
            offset: u32,
        ) -> bitmagnet_search_serve::Result<PathAnswer<PathGroups>> {
            assert_eq!((filters.query.as_str(), limit, offset), ("words", 10, 30));
            self.groups.expect("asked only if it is on")()
        }

        async fn files(
            &self,
            _filters: Filters,
            _options: QueryOptions,
            _limit: u32,
            _offset: u32,
            _order: Vec<FileOrder>,
        ) -> bitmagnet_search_serve::Result<PathAnswer<FilePage>> {
            Ok(PathAnswer::Unsuited)
        }

        async fn path_typeahead(
            &self,
            prefix: String,
            _options: QueryOptions,
            limit: u32,
        ) -> bitmagnet_search_serve::Result<PathAnswer<Vec<String>>> {
            assert_eq!((prefix.as_str(), limit), ("words", 10));
            self.from_torrents.expect("asked only if it is on")()
        }

        async fn suggest(
            &self,
            prefix: String,
            limit: u32,
        ) -> bitmagnet_search_serve::Result<PathAnswer<Vec<String>>> {
            assert_eq!((prefix.as_str(), limit), ("words", 10));
            self.own.expect("asked only if it is on")()
        }

        fn typeahead_enabled(&self) -> bool {
            self.from_torrents.is_some()
        }

        fn file_search_route_text_enabled(&self) -> bool {
            false
        }

        fn collapse_enabled(&self) -> bool {
            self.groups.is_some()
        }
    }

    fn served<T: Default>() -> bitmagnet_search_serve::Result<PathAnswer<T>> {
        Ok(PathAnswer::Served {
            result: T::default(),
            missing: [Missing::Memory].into(),
        })
    }

    fn declined<T>() -> bitmagnet_search_serve::Result<PathAnswer<T>> {
        Ok(PathAnswer::Declined(Reason::IndexFailed))
    }

    fn unsuited<T>() -> bitmagnet_search_serve::Result<PathAnswer<T>> {
        Ok(PathAnswer::Unsuited)
    }

    /// What became of a question that only the path index can answer.
    fn outcome<T>(answer: Result<Answer<T>>) -> &'static str {
        match answer {
            Ok(Answer { source, .. }) => {
                let missing = [Missing::Memory].into();
                assert_eq!(source, Source::PathIndex { missing });
                "answered"
            }
            // Nothing else has paths.
            Err(Error::NoPathIndex { instead: None, .. }) => "unavailable",
            Err(Error::Refused(_)) => "refused",
            Err(Error::NotConfigured(_)) => "off",
            Err(Error::Busy) => "busy",
            Err(error) => panic!("{error}"),
        }
    }

    #[tokio::test]
    async fn no_path_is_never_the_same_as_no_answer() {
        let cases: [(Option<Reply<PathGroups>>, _); 5] = [
            (Some(served), "answered"),
            (Some(declined), "unavailable"),
            (Some(unsuited), "refused"),
            (Some(|| Err(bitmagnet_search_serve::Error::Busy)), "busy"),
            (None, "off"),
        ];
        for (groups, expected) in cases {
            let paths = PathIndex {
                groups,
                ..PathIndex::default()
            };
            let (until, limit) = (SearchTimes::DEFAULT.deadline(), PageSize::default());
            let answer = path_groups(&paths, until, "words".to_owned(), limit, 30).await;
            assert_eq!(outcome(answer), expected);
        }
    }

    /// The index's own suggestions come first, and the torrents only if it has none to give.
    #[tokio::test]
    async fn suggestions_come_from_the_first_that_has_an_answer() {
        type Suggestions = Option<Reply<Vec<String>>>;
        let cases: [(Suggestions, Suggestions, _); 9] = [
            (None, None, "off"),
            (Some(served), None, "answered"),
            (Some(declined), None, "unavailable"),
            (Some(unsuited), None, "refused"),
            // The torrents are not asked for what is there.
            (Some(served), Some(declined), "answered"),
            (Some(declined), Some(served), "answered"),
            (Some(declined), Some(unsuited), "refused"),
            (None, Some(served), "answered"),
            (None, Some(declined), "unavailable"),
        ];
        for (own, from_torrents, expected) in cases {
            let paths = PathIndex {
                own,
                from_torrents,
                ..PathIndex::default()
            };
            let (until, limit) = (SearchTimes::DEFAULT.deadline(), PageSize::default());
            let prefix = "words".to_owned();
            let answer = suggest_paths(&paths, own.is_some(), until, prefix, limit).await;
            assert_eq!(outcome(answer), expected);
        }
    }
}
