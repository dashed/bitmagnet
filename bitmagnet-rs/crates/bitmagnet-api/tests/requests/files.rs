//! The searches for files and paths, over HTTP.

use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use bitmagnet_service::files::{
    FileOrder, FileOrderBy, FilePage, FileQuery, FileRow, Filters, PathGroup, PathGroups,
};
use bitmagnet_service::query::SearchResultItem;
use bitmagnet_service::{Answer, Error, Missing, PageSize, Reason, Result, Search, Source};
use serde_json::{json, Value};

use crate::{post, refused, serve};

const HASH: &str = "0123456789abcdef0123456789abcdef01234567";

/// Notes what it is asked. Every answer says that it comes from the path index, and lacks something.
#[derive(Default)]
struct Notes {
    files: Mutex<Vec<FileQuery>>,
    /// The text, the size of the page and the rows before it.
    paths: Mutex<Vec<(String, u32, u32)>>,
}

fn found<T>(result: T) -> Result<Answer<T>> {
    let missing = [Missing::Time].into();
    let source = Source::PathIndex { missing };
    Ok(Answer { result, source })
}

#[async_trait]
impl Search for Notes {
    async fn files(&self, query: FileQuery) -> Result<Answer<FilePage>> {
        self.files.lock().unwrap().push(query);
        let mut torrent = SearchResultItem::for_test(HASH.parse().unwrap(), "a film", 1);
        torrent.torrent_content.seeders = Some(0);
        torrent.torrent_content.leechers = Some(3);
        torrent.max_source_seeders = Some(11);
        torrent.dht_seen_count = 4;
        found(FilePage {
            rows: vec![FileRow {
                info_hash: torrent.info_hash,
                index: 7,
                path: "a film/A.mkv".to_owned(),
                extension: "mkv".to_owned(),
                size: 5,
                torrent_content: torrent,
            }],
            total_count: 9,
            total_count_is_estimate: true,
            has_next_page: true,
            more_match: true,
        })
    }

    async fn path_groups(
        &self,
        text: String,
        limit: PageSize,
        offset: u32,
    ) -> Result<Answer<PathGroups>> {
        let asked = (text, limit.rows(), offset);
        self.paths.lock().unwrap().push(asked);
        found(PathGroups {
            groups: vec![PathGroup {
                path: "a film/A.mkv".to_owned(),
                info_hashes: vec![HASH.parse().unwrap()],
            }],
            has_next_page: true,
            more_match: true,
        })
    }

    async fn suggest_paths(&self, prefix: String, limit: PageSize) -> Result<Answer<Vec<String>>> {
        let asked = (prefix, limit.rows(), 0);
        self.paths.lock().unwrap().push(asked);
        found(vec!["a film".to_owned()])
    }
}

/// The query that `request` becomes, and the answer.
async fn files(request: Value) -> (FileQuery, Value) {
    let notes = Arc::new(Notes::default());
    let router = serve(notes.clone());
    let (status, _, answer) = post(router, "/api/files/search", request.to_string()).await;
    assert_eq!(status, 200, "{request}: {answer}");
    let query = notes.files.lock().unwrap().pop();
    (query.expect("one search"), answer)
}

#[tokio::test]
async fn an_empty_request_is_for_the_largest_files() {
    let (query, answer) = files(json!({})).await;
    let largest = FileQuery {
        order: vec![FileOrder {
            by: FileOrderBy::Size,
            descending: true,
        }],
        limit: PageSize::new(20).unwrap(),
        total_count: true,
        ..FileQuery::default()
    };
    assert_eq!(query, largest);

    let torrent = &answer["items"][0]["torrent"];
    // Those of the content, by which files are ordered, and not those of a source.
    assert_eq!([&torrent["seeders"], &torrent["leechers"]], [0, 3]);
    assert_eq!(torrent["dhtSeenCount"], 4);
    assert_eq!(torrent["title"], "a film");
    let magnet = torrent["magnetUri"].as_str().expect("a text");
    assert!(magnet.contains(HASH), "{magnet}");
    let mut answer = answer;
    let item = answer["items"][0].as_object_mut().expect("an item");
    item.remove("torrent");
    assert_eq!(
        answer,
        json!({
            "items": [{
                "infoHash": HASH,
                "index": 7,
                "path": "a film/A.mkv",
                "extension": "mkv",
                "size": 5,
            }],
            "total": { "count": 9, "isEstimate": true },
            "hasNextPage": true,
            "moreMatch": true,
            "incomplete": ["time"],
            "backend": "path_index",
        })
    );
}

#[tokio::test]
async fn every_part_of_a_request_reaches_the_search() {
    let (query, _) = files(json!({
        "query": " A Film ",
        "extension": ["MKV", " .mp4"],
        "size": { "min": 1, "max": 0x20 },
        "page": 3,
        "limit": 100,
        "order": { "by": "path" },
    }))
    .await;
    let expected = FileQuery {
        filters: Filters {
            query: "A Film".to_owned(),
            extensions: vec!["mkv".to_owned(), "mp4".to_owned()],
            min_size: 1,
            max_size: Some(32),
        },
        order: vec![FileOrder {
            by: FileOrderBy::Path,
            descending: false,
        }],
        limit: PageSize::new(100).unwrap(),
        offset: 200,
        total_count: true,
    };
    assert_eq!(query, expected);

    // 0 is a limit too: only files without a byte.
    let (query, _) = files(json!({ "size": { "max": 0 } })).await;
    assert_eq!(query.filters.max_size, Some(0));

    for (name, by) in [
        ("size", FileOrderBy::Size),
        ("seeders", FileOrderBy::Seeders),
        ("publishedAt", FileOrderBy::PublishedAt),
        ("updatedAt", FileOrderBy::UpdatedAt),
        ("dhtLastSeenAt", FileOrderBy::LastSeen),
    ] {
        let order = json!({ "by": name, "descending": true });
        let (query, _) = files(json!({ "query": "a film", "order": order })).await;
        let descending = true;
        assert_eq!(query.order, [FileOrder { by, descending }]);
    }
}

#[tokio::test]
async fn paths_and_suggestions_say_what_they_lack() {
    let notes = Arc::new(Notes::default());
    let ask = |path: &'static str, request: Value| {
        let router = serve(notes.clone());
        async move { post(router, path, request.to_string()).await.2 }
    };
    let request = json!({ "query": " a film", "page": 2, "limit": 5 });
    let paths = ask("/api/files/paths/search", request).await;
    assert_eq!(
        paths,
        json!({
            "items": [{ "path": "a film/A.mkv", "infoHashes": [HASH] }],
            "hasNextPage": true,
            "moreMatch": true,
            "incomplete": ["time"],
        })
    );
    let suggestions = ask("/api/files/paths/suggest", json!({ "prefix": "a f" })).await;
    let expected = json!({ "suggestions": ["a film"], "incomplete": ["time"] });
    assert_eq!(suggestions, expected);
    let asked = notes.paths.lock().unwrap();
    let expected = [("a film".to_owned(), 5, 5), ("a f".to_owned(), 10, 0)];
    assert_eq!(*asked, expected);
}

/// What the types of a request refuse is in the test of the description.
#[tokio::test]
async fn an_order_of_the_torrents_needs_a_text() {
    for (request, field) in [
        (json!({ "order": { "by": "seeders" } }), "order.by"),
        (json!({ "extension": ["mkv", "."] }), "extension"),
        (json!({ "size": {} }), "size"),
        (json!({ "size": { "min": 2, "max": 1 } }), "size"),
    ] {
        refused("/api/files/search", &request.to_string(), Some(field)).await;
    }
}

/// A page of files that are all gone, and there are more.
struct Gone;

#[async_trait]
impl Search for Gone {
    async fn files(&self, _query: FileQuery) -> Result<Answer<FilePage>> {
        Ok(Answer {
            result: FilePage {
                total_count: 9,
                has_next_page: true,
                ..FilePage::default()
            },
            source: Source::Other { fallback: None },
        })
    }
}

#[tokio::test]
async fn an_empty_page_need_not_be_the_last_one() {
    let (status, _, answer) = post(serve(Arc::new(Gone)), "/api/files/search", "{}").await;
    assert_eq!(status, 200, "{answer}");
    assert_eq!(answer["items"], json!([]));
    assert_eq!(answer["hasNextPage"], true);
    assert_eq!(answer["backend"], "file_index");
}

/// The error says what still works, and only if something does.
#[tokio::test]
async fn a_client_learns_what_works_without_the_path_index() {
    let with: fn() -> Error = || Error::NoPathIndex {
        reason: Reason::IndexBehind,
        instead: Some("Do this."),
    };
    let without: fn() -> Error = || Error::NoPathIndex {
        reason: Reason::IndexBehind,
        instead: None,
    };
    let first = "The index of file paths does not answer at the moment.";
    for (error, message) in [
        (with, format!("{first} Do this.")),
        (without, first.to_owned()),
    ] {
        let router = serve(Arc::new(Without(error)));
        let (status, retry_after, answer) = post(router, "/api/files/search", "{}").await;
        assert_eq!(status, 503, "{answer}");
        assert!(retry_after);
        assert_eq!(answer["error"]["message"], message);
    }
}

/// Says that it has no index, or that the index did not answer.
struct Without(fn() -> Error);

#[async_trait]
impl Search for Without {
    async fn files(&self, _query: FileQuery) -> Result<Answer<FilePage>> {
        Err(self.0())
    }

    async fn suggest_paths(
        &self,
        _prefix: String,
        _limit: PageSize,
    ) -> Result<Answer<Vec<String>>> {
        Err(self.0())
    }
}

#[tokio::test]
async fn a_server_without_an_index_says_so() {
    let off = || Error::NotConfigured("file search");
    let down = || Error::Unavailable(format!("{:?} at 10.0.0.1", Reason::IndexFailed));
    for (path, request) in [
        ("/api/files/search", json!({})),
        ("/api/files/paths/suggest", json!({ "prefix": "a film" })),
    ] {
        for (why, temporary) in [(off as fn() -> Error, false), (down, true)] {
            let router = serve(Arc::new(Without(why)));
            let (status, retry_after, answer) = post(router, path, request.to_string()).await;
            assert_eq!(status, 503, "{answer}");
            let error = &answer["error"];
            assert_eq!(error["code"], "unavailable");
            assert_eq!(error["temporary"], temporary);
            assert_eq!(retry_after, temporary);
            let message = error["message"].as_str().expect("a text");
            assert_eq!(message.contains("not set up for file search"), !temporary);
            assert!(!message.contains("10.0.0.1"), "{message}");
        }
    }
}
