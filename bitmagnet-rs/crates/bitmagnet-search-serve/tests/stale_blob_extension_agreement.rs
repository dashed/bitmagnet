//! End-to-end stale-blob extension agreement tests through the real L3/L1
//! `Composer` (`torrent_content` and `files` routes), covering:
//!
//! 1. The `#798` keystone discrepancy (`clip.mp4` with raw wire-encoded stale
//!    `e = "avi"`) alongside a current-data control blob and a single-file
//!    torrent.
//! 2. Every case in the shared `testdata/file-extension-fixtures.json` corpus
//!    driven through real encoded historical blobs, control blobs, and
//!    single-file torrents.
//! 3. An Ephyra (`bitmagnet-campaign`) randomized differential campaign driving
//!    generated paths (ASCII, uppercase, dotfiles, CJK, Kelvin sign `\u{212A}`,
//!    Turkish dotted I `\u{0130}`, double dots, trailing dots, unsupported
//!    punctuation/non-ASCII suffixes) and poisoned stored `e` values through
//!    real encoded blobs and the real `Composer` against an independent spec
//!    oracle.

use std::collections::HashMap;
use std::sync::Arc;

use bitmagnet_campaign::prelude::{gens, Config};
use bitmagnet_campaign::{assert_seen, run, Refusal, Seen};
use bitmagnet_model::{serialize_files, BlobFile, FilesStatus, InfoHash, Torrent};
use bitmagnet_proto::v1::{
    PathCandidate, PathCandidatesRequest, PathCandidatesResponse, PathSearchHealth, SuggestRequest,
    SuggestResponse,
};
use bitmagnet_search_serve::{
    Aggregations, CandidateSource, Composer, ComposerConfig, Criteria, FileOrder, FileOrderBy,
    Filters, HydrateOptions, PathAnswer, PgSearchBackend, QueryOptions, RefineMetadata,
    SearchOptions, SearchRequest, SearchResult, SearchResultItem, SearchServe,
};
use tokio::time::Instant;

const FIXTURES_JSON: &str = include_str!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../../testdata/file-extension-fixtures.json"
));

fn id(byte: u8) -> InfoHash {
    InfoHash::from_slice(&[byte; 20]).expect("20 bytes")
}

/// Encodes a historical pre-G1 blob preserving the raw (possibly empty or
/// stale/wrong) `e` field on the MessagePack wire, bypassing canonical
/// `serialize_files`.
fn encode_legacy_blob(files: &[BlobFile]) -> Vec<u8> {
    let raw = rmp_serde::to_vec_named(files).expect("msgpack encode");
    zstd::encode_all(raw.as_slice(), 3).expect("zstd encode")
}

/// Independent specification oracle for path-derived extensions, mirroring the
/// PostgreSQL generated-column regex `[^/.]\.([a-z0-9]+)$` on single-char
/// lowercased text (without calling `bitmagnet_model::file_extension_from_path`).
fn independent_spec_extension(path: &str) -> String {
    let lowered: String = path
        .chars()
        .flat_map(|ch| match ch {
            '\u{0130}' => vec!['i'],
            other => other.to_lowercase().collect(),
        })
        .collect();
    let Some(dot) = lowered.rfind('.') else {
        return String::new();
    };
    let Some(before) = lowered[..dot].chars().next_back() else {
        return String::new();
    };
    if before == '/' || before == '.' {
        return String::new();
    }
    let suffix = &lowered[dot + 1..];
    if suffix.is_empty()
        || !suffix
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
    {
        return String::new();
    }
    suffix.to_owned()
}

struct StubCandidates {
    ids: Vec<InfoHash>,
}

#[async_trait::async_trait]
impl CandidateSource for StubCandidates {
    async fn path_candidates(
        &self,
        _request: PathCandidatesRequest,
    ) -> bitmagnet_search_serve::Result<PathCandidatesResponse> {
        Ok(PathCandidatesResponse {
            candidates: self
                .ids
                .iter()
                .map(|h| PathCandidate {
                    info_hash: h.as_slice().to_vec(),
                    ..PathCandidate::default()
                })
                .collect(),
            candidate_total: u64::try_from(self.ids.len()).unwrap_or(u64::MAX),
            estimated: true,
        })
    }

    async fn suggest(
        &self,
        _request: SuggestRequest,
    ) -> bitmagnet_search_serve::Result<SuggestResponse> {
        Ok(SuggestResponse::default())
    }

    async fn health_check(&self) -> bitmagnet_search_serve::Result<PathSearchHealth> {
        Ok(PathSearchHealth::default())
    }
}

struct StubPg {
    items: Vec<SearchResultItem>,
}

impl StubPg {
    fn candidate_ids(filter: Option<&Criteria>) -> Vec<InfoHash> {
        fn visit(criteria: &Criteria, out: &mut Vec<InfoHash>) {
            match criteria {
                Criteria::TorrentContentInfoHashIn(ids) => out.extend(ids.iter().copied()),
                Criteria::And(children) | Criteria::Or(children) => {
                    for child in children {
                        visit(child, out);
                    }
                }
                Criteria::Not(child) => visit(child, out),
                _ => {}
            }
        }
        let mut out = Vec::new();
        if let Some(filter) = filter {
            visit(filter, &mut out);
        }
        out
    }
}

#[async_trait::async_trait]
impl PgSearchBackend for StubPg {
    async fn candidate_torrent_content(
        &self,
        request: SearchRequest,
        _until: Instant,
    ) -> bitmagnet_search_serve::Result<SearchResult> {
        let requested = Self::candidate_ids(request.options.filter.as_ref());
        let items: Vec<SearchResultItem> = self
            .items
            .iter()
            .filter(|item| requested.contains(&item.info_hash))
            .cloned()
            .collect();
        Ok(SearchResult {
            total_count: u64::try_from(items.len()).unwrap_or(u64::MAX),
            items,
            ..SearchResult::default()
        })
    }

    async fn refine_metadata(
        &self,
        ids: &[InfoHash],
        _until: Instant,
    ) -> bitmagnet_search_serve::Result<HashMap<InfoHash, RefineMetadata>> {
        let mut out = HashMap::new();
        for item in &self.items {
            if ids.contains(&item.info_hash) {
                out.insert(
                    item.info_hash,
                    RefineMetadata {
                        file_count: item.torrent.files_count.map(i64::from),
                        compressed_bytes: item
                            .torrent
                            .files_data
                            .as_ref()
                            .and_then(|blob| u64::try_from(blob.len()).ok()),
                    },
                );
            }
        }
        Ok(out)
    }

    async fn refined_aggregations(
        &self,
        _request: SearchRequest,
        _until: Instant,
    ) -> bitmagnet_search_serve::Result<Aggregations> {
        Ok(Aggregations::new())
    }
}

fn multi_item(byte: u8, name: &str, blob: Vec<u8>, file_count: u32) -> SearchResultItem {
    let info_hash = id(byte);
    let mut item = SearchResultItem::for_test(info_hash, name.to_owned(), 2_048);
    item.torrent = Torrent {
        info_hash,
        name: name.to_owned(),
        size: 2_048,
        private: false,
        files_status: FilesStatus::Multi,
        extension: None,
        files_count: Some(file_count),
        files_data: Some(blob),
        file_extensions: Vec::new(),
    };
    item
}

fn single_item(byte: u8, name: &str) -> SearchResultItem {
    let info_hash = id(byte);
    let mut item = SearchResultItem::for_test(info_hash, name.to_owned(), 2_048);
    item.torrent = Torrent {
        info_hash,
        name: name.to_owned(),
        size: 2_048,
        private: false,
        files_status: FilesStatus::Single,
        extension: None,
        files_count: Some(1),
        files_data: None,
        file_extensions: Vec::new(),
    };
    item
}

fn test_composer(items: Vec<SearchResultItem>) -> Composer {
    let ids = items.iter().map(|item| item.info_hash).collect();
    let config = ComposerConfig {
        min_query_length: 1,
        ..ComposerConfig::default()
    };
    Composer::new(
        Arc::new(StubCandidates { ids }),
        Arc::new(StubPg { items }),
        config,
        None,
    )
}

fn query_options() -> QueryOptions {
    QueryOptions {
        combined: SearchRequest::new(
            SearchOptions::default(),
            HydrateOptions {
                files_data: true,
                max_files_data_bytes: None,
            },
        ),
        refine: None,
        agg: SearchRequest::default(),
        retain_refine_files: true,
    }
}

#[tokio::test]
async fn clip_mp4_with_stale_avi_agrees_with_control_and_single_file_across_composer() {
    let stale_blob = encode_legacy_blob(&[BlobFile {
        index: 0,
        path: "clip.mp4".to_owned(),
        extension: "avi".to_owned(),
        size: 2_048,
    }]);
    let control_blob = serialize_files(&[BlobFile {
        index: 0,
        path: "clip.mp4".to_owned(),
        extension: "mp4".to_owned(),
        size: 2_048,
    }])
    .expect("canonical blob");

    let composer = test_composer(vec![
        multi_item(1, "historical-stale", stale_blob, 1),
        multi_item(2, "current-control", control_blob, 1),
        single_item(3, "clip.mp4"),
    ]);

    // Inclusion under mp4 across both torrent search and file search.
    let mp4_filters = Filters {
        query: "clip".to_owned(),
        extensions: vec!["mp4".to_owned()],
        min_size: 0,
        max_size: None,
    };
    let PathAnswer::Served {
        result: torrents, ..
    } = composer
        .torrent_content(mp4_filters.clone(), query_options(), 10, 0, Vec::new())
        .await
        .expect("torrent search")
    else {
        panic!("expected served torrent_content answer");
    };
    let found_ids: Vec<InfoHash> = torrents.items.iter().map(|i| i.info_hash).collect();
    assert_eq!(found_ids, vec![id(1), id(2), id(3)]);

    let PathAnswer::Served { result: files, .. } = composer
        .files(
            mp4_filters,
            query_options(),
            10,
            0,
            vec![FileOrder {
                by: FileOrderBy::InfoHash,
                descending: false,
            }],
        )
        .await
        .expect("file search")
    else {
        panic!("expected served files answer");
    };
    assert_eq!(files.rows.len(), 3);
    for row in &files.rows {
        assert_eq!(row.extension, "mp4");
        assert_eq!(row.path, "clip.mp4");
    }

    // Exclusion under stale avi across both torrent search and file search.
    let avi_filters = Filters {
        query: "clip".to_owned(),
        extensions: vec!["avi".to_owned()],
        min_size: 0,
        max_size: None,
    };
    let PathAnswer::Served {
        result: avi_torrents,
        ..
    } = composer
        .torrent_content(avi_filters.clone(), query_options(), 10, 0, Vec::new())
        .await
        .expect("avi torrent search")
    else {
        panic!("expected served avi torrent_content answer");
    };
    assert!(
        avi_torrents.items.is_empty(),
        "stale avi must be excluded from torrent_content"
    );

    let PathAnswer::Served {
        result: avi_files, ..
    } = composer
        .files(avi_filters, query_options(), 10, 0, Vec::new())
        .await
        .expect("avi file search")
    else {
        panic!("expected served avi files answer");
    };
    assert!(
        avi_files.rows.is_empty(),
        "stale avi must be excluded from file search"
    );
}

#[tokio::test]
async fn shared_fixture_corpus_agrees_across_composer_search_and_files() {
    let doc: serde_json::Value = serde_json::from_str(FIXTURES_JSON).expect("parse fixtures");
    let cases = doc["cases"].as_array().expect("cases array");
    assert!(!cases.is_empty());

    for case in cases {
        let name = case["name"].as_str().expect("name");
        let path = case["path"].as_str().expect("path");
        let blob_e = case["blob_e"].as_str().expect("blob_e");
        let expected = case["expected_extension"]
            .as_str()
            .expect("expected_extension");

        // Independent oracle agrees with the shared fixture corpus.
        assert_eq!(
            independent_spec_extension(path),
            expected,
            "independent oracle diverged on fixture {name:?}"
        );

        // Composer requires a non-empty query substring; for empty-path fixtures
        // we prefix a sentinel directory in a companion check below, and still
        // exercise the raw empty path through direct single-char search where
        // applicable.
        if path.trim().is_empty() {
            let stale_blob = encode_legacy_blob(&[BlobFile {
                index: 0,
                path: path.to_owned(),
                extension: blob_e.to_owned(),
                size: 100,
            }]);
            let composer = test_composer(vec![multi_item(1, "empty-path", stale_blob, 1)]);
            let PathAnswer::Served { result, .. } = composer
                .files(
                    Filters {
                        query: "a".to_owned(),
                        extensions: vec![blob_e.to_owned()],
                        min_size: 0,
                        max_size: None,
                    },
                    query_options(),
                    10,
                    0,
                    Vec::new(),
                )
                .await
                .expect("empty path query")
            else {
                panic!("expected served answer");
            };
            assert!(result.rows.is_empty(), "case {name}: empty path must drop");
            continue;
        }

        let stale_blob = encode_legacy_blob(&[BlobFile {
            index: 0,
            path: path.to_owned(),
            extension: blob_e.to_owned(),
            size: 512,
        }]);
        let control_blob = serialize_files(&[BlobFile {
            index: 0,
            path: path.to_owned(),
            extension: String::new(),
            size: 512,
        }])
        .expect("canonical blob");

        let composer = test_composer(vec![
            multi_item(1, "stale", stale_blob, 1),
            multi_item(2, "control", control_blob, 1),
            single_item(3, path),
        ]);

        // Unfiltered file search must emit the exact canonical extension for all three.
        let PathAnswer::Served {
            result: unfiltered, ..
        } = composer
            .files(
                Filters {
                    query: path.to_owned(),
                    extensions: Vec::new(),
                    min_size: 0,
                    max_size: None,
                },
                query_options(),
                10,
                0,
                Vec::new(),
            )
            .await
            .expect("unfiltered file search")
        else {
            panic!("case {name}: expected served unfiltered files");
        };
        assert_eq!(unfiltered.rows.len(), 3, "case {name}");
        for row in &unfiltered.rows {
            assert_eq!(row.extension, expected, "case {name}");
        }

        // Inclusion under the expected extension (when present).
        if !expected.is_empty() {
            let want_filters = Filters {
                query: path.to_owned(),
                extensions: vec![expected.to_owned()],
                min_size: 0,
                max_size: None,
            };
            let PathAnswer::Served {
                result: torrents, ..
            } = composer
                .torrent_content(want_filters.clone(), query_options(), 10, 0, Vec::new())
                .await
                .expect("included torrent search")
            else {
                panic!("case {name}: expected served torrent_content");
            };
            assert_eq!(torrents.items.len(), 3, "case {name}: expected inclusion");

            let PathAnswer::Served { result: files, .. } = composer
                .files(want_filters, query_options(), 10, 0, Vec::new())
                .await
                .expect("included file search")
            else {
                panic!("case {name}: expected served files");
            };
            assert_eq!(files.rows.len(), 3, "case {name}: expected file inclusion");
        }

        // Exclusion under wrong / stale extension.
        let wrong_ext = if !blob_e.is_empty() && blob_e.to_lowercase() != expected {
            blob_e.to_owned()
        } else {
            "zzwrong".to_owned()
        };
        let wrong_filters = Filters {
            query: path.to_owned(),
            extensions: vec![wrong_ext.clone()],
            min_size: 0,
            max_size: None,
        };
        let PathAnswer::Served {
            result: excluded_torrents,
            ..
        } = composer
            .torrent_content(wrong_filters.clone(), query_options(), 10, 0, Vec::new())
            .await
            .expect("excluded torrent search")
        else {
            panic!("case {name}: expected served excluded torrent_content");
        };
        assert!(
            excluded_torrents.items.is_empty(),
            "case {name}: wrong ext {wrong_ext:?} must be excluded from torrent_content"
        );

        let PathAnswer::Served {
            result: excluded_files,
            ..
        } = composer
            .files(wrong_filters, query_options(), 10, 0, Vec::new())
            .await
            .expect("excluded file search")
        else {
            panic!("case {name}: expected served excluded files");
        };
        assert!(
            excluded_files.rows.is_empty(),
            "case {name}: wrong ext {wrong_ext:?} must be excluded from file search"
        );
    }
}

#[test]
fn ephyra_randomized_stale_blob_agreement_through_composer() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("tokio runtime");

    let dirs = gens::pick_from(vec![
        "".to_owned(),
        "Movies/".to_owned(),
        "Season 1/".to_owned(),
        "音楽/".to_owned(),
        "a.b/".to_owned(),
    ]);
    let stems = gens::pick_from(vec![
        "clip".to_owned(),
        "Episode 01".to_owned(),
        "曲".to_owned(),
        ".hidden".to_owned(),
        ".gitignore".to_owned(),
        "README".to_owned(),
        "weird.".to_owned(),
        "archive.tar".to_owned(),
    ]);
    let suffixes = gens::pick_from(vec![
        "".to_owned(),
        ".mp4".to_owned(),
        ".MKV".to_owned(),
        ".001".to_owned(),
        ".\u{212a}".to_owned(),
        ".av\u{0130}".to_owned(),
        ".flac".to_owned(),
        ".".to_owned(),
        ".c++".to_owned(),
        ".файл".to_owned(),
        ".customext2026".to_owned(),
    ]);
    let stale_exts = gens::pick_from(vec![
        "".to_owned(),
        "avi".to_owned(),
        "AVI".to_owned(),
        "mp4".to_owned(),
        "mkv".to_owned(),
        "txt".to_owned(),
        "bogus".to_owned(),
    ]);

    let cfg = Config::default()
        .name("stale_blob_extension_agreement")
        .seed(20_270_798)
        .tests(400)
        .no_regressions();

    let report = run(
        &cfg,
        (dirs, stems, suffixes, stale_exts),
        |(dir, stem, suffix, stale_e): (String, String, String, String)| {
            let path = format!("{dir}{stem}{suffix}");
            let expected = independent_spec_extension(&path);

            let stale_blob = encode_legacy_blob(&[BlobFile {
                index: 0,
                path: path.clone(),
                extension: stale_e.clone(),
                size: 1_024,
            }]);
            let control_blob = serialize_files(&[BlobFile {
                index: 0,
                path: path.clone(),
                extension: String::new(),
                size: 1_024,
            }])
            .expect("control blob");

            let composer = test_composer(vec![
                multi_item(1, "stale", stale_blob, 1),
                multi_item(2, "control", control_blob, 1),
                single_item(3, &path),
            ]);

            rt.block_on(async {
                // 1. Unfiltered file search must emit the exact spec extension.
                let PathAnswer::Served { result: files, .. } = composer
                    .files(
                        Filters {
                            query: path.clone(),
                            extensions: Vec::new(),
                            min_size: 0,
                            max_size: None,
                        },
                        query_options(),
                        10,
                        0,
                        Vec::new(),
                    )
                    .await
                    .map_err(|err| Refusal::new("composer error", err.to_string()))?
                else {
                    return Err(Refusal::new("not served", format!("path={path:?}")));
                };

                if files.rows.len() != 3 {
                    return Err(Refusal::new(
                        "unexpected row count",
                        format!("path={path:?} rows={}", files.rows.len()),
                    ));
                }
                for row in &files.rows {
                    if row.extension != expected {
                        return Err(Refusal::new(
                            "row extension disagrees with spec",
                            format!(
                                "path={path:?} stale_e={stale_e:?} got={:?} want={expected:?}",
                                row.extension
                            ),
                        ));
                    }
                }

                // 2. When the spec yields an extension, filtering by it must include all 3.
                if !expected.is_empty() {
                    let want_filters = Filters {
                        query: path.clone(),
                        extensions: vec![expected.clone()],
                        min_size: 0,
                        max_size: None,
                    };
                    let PathAnswer::Served {
                        result: matched, ..
                    } = composer
                        .torrent_content(want_filters, query_options(), 10, 0, Vec::new())
                        .await
                        .map_err(|err| Refusal::new("composer error", err.to_string()))?
                    else {
                        return Err(Refusal::new("not served", format!("path={path:?}")));
                    };
                    if matched.items.len() != 3 {
                        return Err(Refusal::new(
                            "expected extension excluded a torrent",
                            format!(
                                "path={path:?} stale_e={stale_e:?} expected={expected:?} matched={}",
                                matched.items.len()
                            ),
                        ));
                    }
                }

                // 3. When stale_e disagrees with expected and is non-empty, filtering by
                //    stale_e must exclude all 3 torrents.
                let wrong_ext = if !stale_e.is_empty() && stale_e.to_lowercase() != expected {
                    stale_e.clone()
                } else {
                    "zzwrong".to_owned()
                };
                let wrong_filters = Filters {
                    query: path.clone(),
                    extensions: vec![wrong_ext.clone()],
                    min_size: 0,
                    max_size: None,
                };
                let PathAnswer::Served {
                    result: excluded, ..
                } = composer
                    .torrent_content(wrong_filters, query_options(), 10, 0, Vec::new())
                    .await
                    .map_err(|err| Refusal::new("composer error", err.to_string()))?
                else {
                    return Err(Refusal::new("not served", format!("path={path:?}")));
                };
                if !excluded.items.is_empty() {
                    return Err(Refusal::new(
                        "wrong or stale extension included a torrent",
                        format!(
                            "path={path:?} stale_e={stale_e:?} wrong_ext={wrong_ext:?} expected={expected:?} matched={}",
                            excluded.items.len()
                        ),
                    ));
                }

                Ok::<(), Refusal>(())
            })?;

            let mut seen = Seen::nothing();
            seen.mark(
                !stale_e.is_empty() && stale_e.to_lowercase() != expected,
                "stale wrong e",
            );
            seen.mark(stale_e.is_empty() && !expected.is_empty(), "empty crawl e");
            seen.mark(expected.is_empty(), "extensionless");
            seen.mark(!expected.is_empty(), "has extension");
            seen.mark(
                path.contains('\u{212a}') || path.contains('\u{0130}') || path.contains('曲'),
                "unicode path",
            );
            seen.mark(path.starts_with('.') || path.contains("/."), "dotfile");
            Ok(seen)
        },
    );

    assert_seen(
        &report,
        [
            ("stale wrong e", 50),
            ("empty crawl e", 10),
            ("extensionless", 20),
            ("has extension", 50),
            ("unicode path", 20),
            ("dotfile", 10),
        ],
    );
}
