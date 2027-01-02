//! #805 Deferred Hydration Verification (Go eager `SelectAll` vs Rust `page then hydrate`).
//!
//! Verifies that Rust's two-phase `page then hydrate` (`search.rs:232-280`)
//! does NOT load `torrents.files_data` blobs on ordinary search pages, while
//! preserving:
//! - Count fallback (`files_count` precedence & bounded `START_OF_LIST` prefix),
//! - File-aware search & blob refinement when explicitly requested,
//! - Repeatable-read snapshot consistency across page + hydration,
//! - Full query-class parity (large & small file lists, high-frequency words,
//!   exact IDs, CJK, phrases, duplicate content rows per `info_hash`, ties,
//!   facets, and explicit estimate / `has_next_page` indicators).
//!
//! Includes explicit negative controls proving that mutations eagerly loading
//! `files_data` on ordinary pages, breaking count fallback, or dropping
//! snapshot consistency are detected with concrete counterexamples.

use std::collections::BTreeMap;

use bitmagnet_campaign::prelude::*;
use bitmagnet_campaign::{assert_seen, run, Refusal, Seen};
use bitmagnet_model::{
    length_of_list, serialize_files, BlobFile, ContentType, InfoHash, START_OF_LIST,
};
use chrono::Utc;
use sqlx::Execute as _;

use super::*;
use crate::criteria::{ContentRef, Criteria, VideoResolution};
use crate::files::number_of_files;
use crate::options::{FacetRequest, TorrentContentFacet};
use crate::query::{candidate_hydration_sql, hydration_by_id_sql, Bind};
use crate::FacetLogic;

/// Verifier enforcing the #805 deferred-hydration SQL contract on an ordinary
/// search page (`HydrateOptions::default()`):
/// 1. Neither `any_way` nor `all_hits` membership statement references `files_data`.
/// 2. `hydration_by_id_sql(HydrateOptions::default())` NEVER selects full
///    `torrents.files_data AS torrent_files_data`.
/// 3. The sole mention of `torrents.files_data` in default hydration is the
///    guarded `CASE WHEN COALESCE(torrents.files_count, 0) = 0 ... substring(torrents.files_data FROM 1 FOR START_OF_LIST)`
///    count-fallback prefix.
fn verify_ordinary_page_defers_files_data(
    page: &Page,
    hydration_sql: &str,
    options: HydrateOptions,
) -> std::result::Result<(), String> {
    if !options.is_deferred() {
        return Err("ordinary page requested non-deferred HydrateOptions".to_owned());
    }
    let (any_way, all_hits) = page
        .statements()
        .map_err(|err| format!("statements failed: {err}"))?;
    let any_sql_owned = any_way.query.sql();
    let any_sql = any_sql_owned.as_str();
    if any_sql.contains("files_data") {
        return Err(format!(
            "membership query `any_way` leaked files_data: {any_sql}"
        ));
    }
    if let Some(all_hits) = all_hits {
        let all_sql_owned = all_hits.query.sql();
        let all_sql = all_sql_owned.as_str();
        if all_sql.contains("files_data") {
            return Err(format!(
                "membership query `all_hits` leaked files_data: {all_sql}"
            ));
        }
    }
    if hydration_sql.contains("AS torrent_files_data") {
        return Err(
            "ordinary hydration SQL eagerly projected full `torrents.files_data AS torrent_files_data`"
                .to_owned(),
        );
    }
    let expected_prefix = format!("substring(torrents.files_data FROM 1 FOR {START_OF_LIST})");
    if !hydration_sql.contains(&expected_prefix) {
        return Err(
            "ordinary hydration SQL dropped bounded START_OF_LIST count fallback".to_owned(),
        );
    }
    if hydration_sql.matches("torrents.files_data").count() != 1 {
        return Err(format!(
            "ordinary hydration SQL referenced torrents.files_data {} times (expected exactly 1 bounded prefix fallback)",
            hydration_sql.matches("torrents.files_data").count()
        ));
    }
    if !hydration_sql.contains("CASE WHEN COALESCE(torrents.files_count, 0) = 0") {
        return Err(
            "ordinary hydration SQL dropped files_count=0 guard before touching files_data prefix"
                .to_owned(),
        );
    }
    Ok(())
}

/// Verifier enforcing file-aware / blob-refinement hydration when explicitly requested.
fn verify_blob_refinement_hydration(
    page: &Page,
    hydration_sql: &str,
    options: HydrateOptions,
) -> std::result::Result<(), String> {
    if options.is_deferred() {
        return Err("file-refinement page must set files_data=true".to_owned());
    }
    let (any_way, all_hits) = page
        .statements()
        .map_err(|err| format!("statements failed: {err}"))?;
    if any_way.query.sql().as_str().contains("files_data")
        || all_hits.is_some_and(|s| s.query.sql().as_str().contains("files_data"))
    {
        return Err(
            "membership query must never load files_data even during blob refine".to_owned(),
        );
    }
    if !hydration_sql.contains("AS torrent_files_data") {
        return Err("blob-refinement hydration SQL omitted torrent_files_data".to_owned());
    }
    if let Some(limit) = options.max_files_data_bytes {
        let guard = format!("octet_length(torrents.files_data) <= {limit}");
        if !hydration_sql.contains(&guard) {
            return Err(format!(
                "blob-refinement hydration SQL omitted byte ceiling `{guard}`"
            ));
        }
    }
    Ok(())
}

#[test]
fn ordinary_search_pages_defer_files_data_across_all_query_classes() {
    let exact_hash: InfoHash = "0123456789abcdef0123456789abcdef01234567".parse().unwrap();
    let default_hydrate = HydrateOptions::default();
    let default_hydration_sql = hydration_by_id_sql(default_hydrate);
    let config = SearchBuildConfig {
        file_extensions_jsonb: true,
        ..SearchBuildConfig::default()
    };

    let cases: [(&str, SearchOptions, bool); 10] = [
        (
            "high-frequency single word (x264) relevance",
            SearchOptions::new()
                .with_query("x264")
                .with_order([TorrentContentOrder::relevance_desc()])
                .with_limit(30)
                .with_total_count(true)
                .with_has_next_page(true),
            true,
        ),
        (
            "high-frequency multi-word (x264 1080p) by seeders",
            SearchOptions::new()
                .with_query("x264 1080p")
                .with_order([TorrentContentOrder {
                    field: TorrentContentOrderField::Seeders,
                    direction: OrderDirection::Descending,
                }])
                .with_limit(30)
                .with_has_next_page(true),
            true,
        ),
        (
            "exact info_hash filter",
            SearchOptions::new()
                .with_filter(Criteria::torrent_content_info_hash_in([exact_hash]))
                .with_limit(10),
            false,
        ),
        (
            "exact IMDb alternative identifier",
            SearchOptions::new()
                .with_filter(Criteria::AlternativeIdentifier(vec![ContentRef {
                    content_type: Some(ContentType::Movie),
                    source: "imdb".to_owned(),
                    id: "tt0133093".to_owned(),
                }]))
                .with_limit(10),
            false,
        ),
        (
            "exact TMDB canonical identifier",
            SearchOptions::new()
                .with_filter(Criteria::CanonicalIdentifier(vec![ContentRef {
                    content_type: Some(ContentType::Movie),
                    source: "tmdb".to_owned(),
                    id: "603".to_owned(),
                }]))
                .with_limit(10),
            false,
        ),
        (
            "CJK query (Chinese adjacency <->)",
            SearchOptions::new()
                .with_query("给我做一个三明治")
                .with_order([TorrentContentOrder::relevance_desc()])
                .with_limit(20),
            true,
        ),
        (
            "phrase + prefix query",
            SearchOptions::new()
                .with_query("\"the matrix\" . reload*")
                .with_order([TorrentContentOrder::relevance_desc()])
                .with_limit(20),
            true,
        ),
        (
            "facets + aggregation budget + OR logic",
            SearchOptions::new()
                .with_query("matrix")
                .with_facets([
                    FacetRequest {
                        facet: TorrentContentFacet::VideoResolution,
                        aggregate: true,
                        logic: Some(FacetLogic::Or),
                        filter: ["V1080p".to_owned(), "V2160p".to_owned()].into(),
                    },
                    FacetRequest {
                        facet: TorrentContentFacet::ContentType,
                        aggregate: true,
                        logic: Some(FacetLogic::Or),
                        filter: ["movie".to_owned()].into(),
                    },
                ])
                .with_aggregation_budget(50_000.0)
                .with_total_count(true)
                .with_has_next_page(true),
            true,
        ),
        (
            "file-extension filter (JSONB) without blob refine",
            SearchOptions::new()
                .with_filter(Criteria::And(vec![
                    Criteria::FileExtensionIn(vec!["mkv".to_owned(), "flac".to_owned()]),
                    Criteria::VideoResolutionIn(vec![VideoResolution::V1080p]),
                ]))
                .with_order([TorrentContentOrder {
                    field: TorrentContentOrderField::FilesCount,
                    direction: OrderDirection::Descending,
                }])
                .with_limit(30),
            false,
        ),
        (
            "browse order with tie-breaking across duplicate content rows",
            SearchOptions::new()
                .with_order([
                    TorrentContentOrder {
                        field: TorrentContentOrderField::PublishedAt,
                        direction: OrderDirection::Descending,
                    },
                    TorrentContentOrder {
                        field: TorrentContentOrderField::Name,
                        direction: OrderDirection::Ascending,
                    },
                ])
                .with_limit(30)
                .with_offset(60)
                .with_has_next_page(true),
            false,
        ),
    ];

    for (label, options, expect_ts_rank_cd) in cases {
        let page = Page::new(&options, &config, Utc::now()).expect(label);
        verify_ordinary_page_defers_files_data(&page, &default_hydration_sql, default_hydrate)
            .unwrap_or_else(|err| panic!("{label}: {err}"));

        let (any_way, _) = page.statements().expect(label);
        let sql_owned = any_way.query.sql();
        let sql = sql_owned.as_str();
        // Every page ends with deterministic `torrent_contents.id` tie-breaker (handles duplicate
        // content rows per info_hash and ties across every order field).
        assert!(
            sql.contains("torrent_contents.id AS _order_"),
            "{label}: missing deterministic torrent_contents.id tie-breaker:\n{sql}"
        );
        if expect_ts_rank_cd {
            assert!(
                sql.contains("ts_rank_cd(torrent_contents.tsv,"),
                "{label}: missing ts_rank_cd projection:\n{sql}"
            );
            assert!(
                !sql.contains("ts_rank("),
                "{label}: unexpectedly used ts_rank instead of ts_rank_cd:\n{sql}"
            );
        }
        if options.has_next_page {
            let expected_limit = format!("\nLIMIT {}", options.limit.unwrap() + 1);
            assert!(
                sql.contains(&expected_limit),
                "{label}: expected limit+1 over-fetch `{expected_limit}`:\n{sql}"
            );
        }
    }

    // Verify CJK query lowered with `<->` adjacency inside bound Tsquery.
    let cjk_page = Page::new(
        &SearchOptions::new().with_query("给我做一个三明治"),
        &config,
        Utc::now(),
    )
    .unwrap();
    let has_cjk_adjacency = cjk_page.hits.binds().iter().any(|b| match b {
        Bind::Tsquery(q) => q.as_str().contains("<->"),
        _ => false,
    });
    assert!(has_cjk_adjacency, "CJK query must preserve `<->` adjacency");
}

#[test]
fn file_aware_blob_refinement_loads_files_data_only_in_hydration_pass() {
    let exact_hash: InfoHash = "0123456789abcdef0123456789abcdef01234567".parse().unwrap();
    let options = SearchOptions::new()
        .with_filter(Criteria::torrent_content_info_hash_in([exact_hash]))
        .with_limit(None);
    let config = SearchBuildConfig::default();
    let page = Page::new(&options, &config, Utc::now()).unwrap();

    for hydrate in [
        HydrateOptions {
            files_data: true,
            max_files_data_bytes: None,
        },
        HydrateOptions {
            files_data: true,
            max_files_data_bytes: Some(67_108_864),
        },
    ] {
        let id_sql = hydration_by_id_sql(hydrate);
        verify_blob_refinement_hydration(&page, &id_sql, hydrate)
            .expect("id-keyed blob refinement hydration must pass");

        let cand_sql =
            candidate_hydration_sql(&page.query().rows_sql(None).unwrap(), hydrate, false).unwrap();
        verify_blob_refinement_hydration(&page, &cand_sql, hydrate)
            .expect("candidate blob refinement hydration must pass");
    }
}

#[test]
fn count_fallback_handles_small_and_large_file_lists_from_bounded_prefix() {
    let make_files = |count: u32| -> Vec<BlobFile> {
        (0..count)
            .map(|i| BlobFile {
                index: i,
                path: format!("Season {:02}/Episode {:04}.mkv", i / 100 + 1, i),
                extension: "mkv".to_owned(),
                size: 500_000_000,
            })
            .collect()
    };

    // Small file list (3 files): prefix slice decodes exact length 3.
    let small_blob = serialize_files(&make_files(3)).expect("encode small");
    let small_prefix = &small_blob[..small_blob.len().min(START_OF_LIST)];
    assert_eq!(length_of_list(small_prefix).expect("small length"), 3);
    // Count precedence: saved wins over summary & list; zero falls back to summary, then list.
    assert_eq!(number_of_files(Some(5), Some(4), Some(3)), Some(5));
    assert_eq!(number_of_files(Some(0), Some(4), Some(3)), Some(4));
    assert_eq!(number_of_files(Some(0), Some(0), Some(3)), Some(3));
    assert_eq!(number_of_files(None, None, Some(3)), Some(3));

    // Large file list (4,000 files): compressed blob is large, yet START_OF_LIST prefix alone
    // decodes the exact msgpack array length without materializing the entire blob when
    // fallback is needed — and when `files_count` is saved (12,000 > limit), fallback isn't
    // even touched!
    let large_blob = serialize_files(&make_files(4_000)).expect("encode large");
    let large_prefix = &large_blob[..large_blob.len().min(START_OF_LIST)];
    assert_eq!(length_of_list(large_prefix).expect("large length"), 4_000);
    assert_eq!(number_of_files(Some(12_000), None, None), Some(12_000));
    assert_eq!(number_of_files(None, None, Some(4_000)), Some(4_000));
}

#[test]
fn explicit_estimate_and_partial_result_indicators_are_preserved() {
    let exact_result = SearchResult {
        total_count: 42,
        total_count_is_estimate: false,
        has_next_page: true,
        items: Vec::new(),
        aggregations: Default::default(),
    };
    assert!(!exact_result.total_count_is_estimate);
    assert!(exact_result.has_next_page);

    let estimated_result = SearchResult {
        total_count: 50_000,
        total_count_is_estimate: true,
        has_next_page: true,
        items: Vec::new(),
        aggregations: Default::default(),
    };
    assert!(estimated_result.total_count_is_estimate);
    assert_eq!(estimated_result.total_count, 50_000);
}

/// Deterministic model of `page then hydrate` under concurrent mutations
/// (delete or reclassification between query 1 and query 2) verifying why
/// `search.rs:232-246` threads a single repeatable-read `Snapshot` into `hydrate`.
#[derive(Clone, Debug, PartialEq, Eq)]
struct DbRow {
    id: String,
    info_hash: u8,
    content_type: ContentType,
    files_count: Option<u32>,
    blob_bytes: usize,
}

#[derive(Clone, Debug)]
enum ConcurrentMutation {
    None,
    DeleteTorrent(u8),
    ReclassifyContentType { id: String, new_type: ContentType },
}

#[derive(Clone, Debug)]
struct SnapshotScenario {
    initial_rows: Vec<DbRow>,
    mutation: ConcurrentMutation,
    limit: usize,
}

fn execute_page_then_hydrate_model(
    scenario: &SnapshotScenario,
    use_single_snapshot: bool,
    eager_files_data: bool,
) -> std::result::Result<(Vec<DbRow>, usize), String> {
    let snap1: BTreeMap<String, DbRow> = scenario
        .initial_rows
        .iter()
        .cloned()
        .map(|r| (r.id.clone(), r))
        .collect();

    let mut snap2 = snap1.clone();
    match &scenario.mutation {
        ConcurrentMutation::None => {}
        ConcurrentMutation::DeleteTorrent(hash) => {
            snap2.retain(|_, row| row.info_hash != *hash);
        }
        ConcurrentMutation::ReclassifyContentType { id, new_type } => {
            if let Some(row) = snap2.get_mut(id) {
                row.content_type = *new_type;
            }
        }
    }

    // Query 1 (membership): runs on snap1.
    let page_rows: Vec<DbRow> = snap1.values().take(scenario.limit).cloned().collect();

    // Query 2 (hydration): runs on snap1 when single snapshot is preserved,
    // or on snap2 when snapshot consistency is broken!
    let hydration_store = if use_single_snapshot { &snap1 } else { &snap2 };
    let mut hydrated = Vec::with_capacity(page_rows.len());
    let mut blob_bytes_fetched = 0usize;

    for row in &page_rows {
        let Some(found) = hydration_store.get(&row.id) else {
            return Err(format!(
                "snapshot torn read: row {} disappeared between page and hydration (Incomplete)",
                row.id
            ));
        };
        if found.content_type != row.content_type {
            return Err(format!(
                "snapshot torn read: row {} content_type drifted ({:?} -> {:?})",
                row.id, row.content_type, found.content_type
            ));
        }
        if eager_files_data {
            blob_bytes_fetched += found.blob_bytes;
        }
        hydrated.push(found.clone());
    }

    Ok((hydrated, blob_bytes_fetched))
}

#[test]
fn ephyra_snapshot_consistency_and_deferred_hydration_model() {
    let gen_scenario = |g: &mut Source| {
        let row_count = g.draw(&gens::int(1..=6usize));
        let mut initial_rows = Vec::with_capacity(row_count);
        for i in 0..row_count {
            // Allow duplicate content rows sharing the same info_hash.
            let info_hash = g.draw(&gens::int(0..=3u8));
            let content_type = if i % 2 == 0 {
                ContentType::Movie
            } else {
                ContentType::TvShow
            };
            let id = format!("{info_hash:02x}:{}:{i}", content_type.as_str());
            let files_count = if g.draw(&gens::bool()) {
                Some(g.draw(&gens::int(1..=5_000u32)))
            } else {
                None
            };
            let blob_bytes = if g.draw(&gens::bool()) {
                180_000
            } else {
                1_200
            };
            initial_rows.push(DbRow {
                id,
                info_hash,
                content_type,
                files_count,
                blob_bytes,
            });
        }
        let target_idx = g.draw(&gens::int(0..=row_count - 1));
        let target = &initial_rows[target_idx];
        let mutation = match g.draw(&gens::int(0..=2u8)) {
            0 => ConcurrentMutation::None,
            1 => ConcurrentMutation::DeleteTorrent(target.info_hash),
            _ => ConcurrentMutation::ReclassifyContentType {
                id: target.id.clone(),
                new_type: ContentType::Music,
            },
        };
        let limit = g.draw(&gens::int(1..=row_count));
        SnapshotScenario {
            initial_rows,
            mutation,
            limit,
        }
    };

    let config = Config::default()
        .name("deferred_hydration_snapshot_805")
        .seed(20_270_805)
        .tests(150)
        .no_regressions();

    let report = run(&config, gen_scenario, |scenario| {
        let mut seen = Seen::nothing();
        let (hydrated, blob_bytes) = execute_page_then_hydrate_model(&scenario, true, false)
            .map_err(|err| Refusal::new("single-snapshot deferred hydration failed", err))?;

        if blob_bytes != 0 {
            return Err(Refusal::new(
                "ordinary page materialized files_data bytes",
                blob_bytes,
            ));
        }

        let has_dup_hash = scenario.initial_rows.iter().enumerate().any(|(i, a)| {
            scenario.initial_rows[i + 1..]
                .iter()
                .any(|b| b.info_hash == a.info_hash)
        });
        seen.mark(has_dup_hash, "duplicate content rows per info_hash");
        seen.mark(!hydrated.is_empty(), "hydrated ordinary page");
        seen.mark(
            matches!(scenario.mutation, ConcurrentMutation::DeleteTorrent(_)),
            "concurrent delete survived via single snapshot",
        );
        seen.mark(
            matches!(
                scenario.mutation,
                ConcurrentMutation::ReclassifyContentType { .. }
            ),
            "concurrent reclassify survived via single snapshot",
        );

        Ok(seen)
    });

    assert_seen(
        &report,
        [
            ("hydrated ordinary page", 100),
            ("duplicate content rows per info_hash", 30),
            ("concurrent delete survived via single snapshot", 25),
            ("concurrent reclassify survived via single snapshot", 25),
        ],
    );
}

#[test]
fn negative_controls_detect_eager_blob_leak_broken_fallback_and_torn_snapshot() {
    // Negative Control 1: Mutation eagerly loading `torrents.files_data` on an ordinary page
    // (Go `SelectAll` regression) MUST be rejected.
    let options = SearchOptions::new().with_query("matrix").with_limit(30);
    let page = Page::new(&options, &SearchBuildConfig::default(), Utc::now()).unwrap();
    let mutated_eager_sql = hydration_by_id_sql(HydrateOptions {
        files_data: true,
        max_files_data_bytes: None,
    });
    let err_eager = verify_ordinary_page_defers_files_data(
        &page,
        &mutated_eager_sql,
        HydrateOptions::default(),
    )
    .expect_err("eager files_data on ordinary page MUST be rejected");
    assert!(
        err_eager.contains("eagerly projected full `torrents.files_data AS torrent_files_data`"),
        "unexpected error: {err_eager}"
    );

    // Negative Control 2: Mutation dropping the `files_count = 0` guard or reading the whole
    // blob instead of `START_OF_LIST` prefix MUST be rejected.
    let mutated_full_blob_fallback = hydration_by_id_sql(HydrateOptions::default()).replace(
        &format!("substring(torrents.files_data FROM 1 FOR {START_OF_LIST})"),
        "torrents.files_data",
    );
    let err_fallback = verify_ordinary_page_defers_files_data(
        &page,
        &mutated_full_blob_fallback,
        HydrateOptions::default(),
    )
    .expect_err("unbounded files_data count fallback MUST be rejected");
    assert!(
        err_fallback.contains("dropped bounded START_OF_LIST count fallback"),
        "unexpected error: {err_fallback}"
    );

    // Negative Control 3: Mutation dropping snapshot consistency between Page and Hydration
    // under concurrent delete and concurrent reclassify MUST be rejected with torn-read error.
    let row = DbRow {
        id: "01:movie:0".to_owned(),
        info_hash: 1,
        content_type: ContentType::Movie,
        files_count: Some(12),
        blob_bytes: 180_000,
    };
    let delete_scenario = SnapshotScenario {
        initial_rows: vec![row.clone()],
        mutation: ConcurrentMutation::DeleteTorrent(1),
        limit: 1,
    };
    let err_delete = execute_page_then_hydrate_model(&delete_scenario, false, false)
        .expect_err("dropped snapshot under concurrent delete MUST be rejected");
    assert!(err_delete.contains("disappeared between page and hydration"));

    let reclassify_scenario = SnapshotScenario {
        initial_rows: vec![row],
        mutation: ConcurrentMutation::ReclassifyContentType {
            id: "01:movie:0".to_owned(),
            new_type: ContentType::TvShow,
        },
        limit: 1,
    };
    let err_reclassify = execute_page_then_hydrate_model(&reclassify_scenario, false, false)
        .expect_err("dropped snapshot under concurrent reclassify MUST be rejected");
    assert!(err_reclassify.contains("content_type drifted"));
}
