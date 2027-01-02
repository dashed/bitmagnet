//! Offline index-portfolio catalog validator and negative-control suite for dashed/bitmagnet#804.
//!
//! Validates `docs/dev/storage-index-portfolio-804.json` against:
//! 1. Real SQL migrations on disk (`migrations/*.sql`),
//! 2. Hard workload obligations (PK, UNIQUE, ON CONFLICT targets, FK cascades, follower cursors,
//!    ordered B-tree lookups, active search predicates, and BRIN physical-correlation rules),
//! 3. All candidate portfolios (`P0`..`P3`), verifying zero broken hard obligations and accurate
//!    PostgreSQL HOT-update eligibility on `torrents_torrent_sources` scrapes,
//! 4. All 8 negative-control invalid portfolios, proving every unsafe drop or index substitution
//!    is deterministically rejected for the exact broken obligation(s).

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::PathBuf;

use serde::Deserialize;

#[derive(Debug, Deserialize)]
struct Catalog {
    schema_version: u32,
    issue: String,
    tables: Vec<String>,
    live_indexes: Vec<IndexDef>,
    obligations: Vec<Obligation>,
    candidate_portfolios: Vec<CandidatePortfolio>,
    negative_control_portfolios: Vec<NegativeControlPortfolio>,
}

#[derive(Debug, Clone, Deserialize)]
struct IndexDef {
    name: String,
    table: String,
    method: String,
    columns: Vec<String>,
    unique: bool,
    constraint_kind: String,
    predicate: Option<String>,
    #[serde(default)]
    migration: String,
    #[serde(default)]
    migration_line: usize,
    #[serde(default)]
    blocks_hot_on_scrape: bool,
}

#[derive(Debug, Deserialize)]
struct Obligation {
    id: String,
    kind: String,
    table: String,
    columns: Vec<String>,
    required_method: String,
    description: String,
}

#[derive(Debug, Deserialize)]
struct CandidatePortfolio {
    id: String,
    drop_indexes: Vec<String>,
    add_indexes: Vec<IndexDef>,
    expected_hot_updates_on_scrape: bool,
}

#[derive(Debug, Deserialize)]
struct NegativeControlPortfolio {
    id: String,
    drop_indexes: Vec<String>,
    add_indexes: Vec<IndexDef>,
    expected_rejected_obligations: Vec<String>,
}

fn repo_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../..")
        .canonicalize()
        .expect("resolve repository root")
}

fn load_catalog() -> Catalog {
    let path = repo_root().join("docs/dev/storage-index-portfolio-804.json");
    let raw = fs::read_to_string(&path)
        .unwrap_or_else(|err| panic!("failed to read {}: {err}", path.display()));
    serde_json::from_str(&raw).expect("valid portfolio catalog JSON")
}

fn materialize_portfolio(
    baseline: &[IndexDef],
    drops: &[String],
    adds: &[IndexDef],
) -> Vec<IndexDef> {
    let drop_set: BTreeSet<&str> = drops.iter().map(String::as_str).collect();
    let baseline_names: BTreeSet<&str> = baseline.iter().map(|i| i.name.as_str()).collect();
    for drop_name in &drop_set {
        assert!(
            baseline_names.contains(drop_name),
            "portfolio drops unknown index `{drop_name}`"
        );
    }
    let mut active: Vec<IndexDef> = baseline
        .iter()
        .filter(|idx| !drop_set.contains(idx.name.as_str()))
        .cloned()
        .collect();
    active.extend(adds.iter().cloned());
    active
}

/// Evaluates a candidate index portfolio against every hard obligation.
/// Returns the sorted list of violated obligation IDs (empty = sound portfolio).
fn evaluate_portfolio(indexes: &[IndexDef], obligations: &[Obligation]) -> Vec<String> {
    let mut violated = Vec::new();
    for ob in obligations {
        assert!(
            !ob.description.is_empty(),
            "obligation `{}` must have a non-empty description",
            ob.id
        );
        let on_table = |idx: &&IndexDef| idx.table == ob.table;
        let satisfied = match ob.kind.as_str() {
            "primary_key" => {
                let target: BTreeSet<&str> = ob.columns.iter().map(String::as_str).collect();
                indexes.iter().filter(on_table).any(|idx| {
                    idx.constraint_kind == "primary_key"
                        && idx.unique
                        && idx.predicate.is_none()
                        && idx.method == ob.required_method
                        && idx
                            .columns
                            .iter()
                            .map(String::as_str)
                            .collect::<BTreeSet<_>>()
                            == target
                })
            }
            "unique_constraint" => {
                let target: BTreeSet<&str> = ob.columns.iter().map(String::as_str).collect();
                indexes.iter().filter(on_table).any(|idx| {
                    (idx.constraint_kind == "unique" || idx.constraint_kind == "primary_key")
                        && idx.unique
                        && idx.predicate.is_none()
                        && idx
                            .columns
                            .iter()
                            .map(String::as_str)
                            .collect::<BTreeSet<_>>()
                            == target
                })
            }
            // PostgreSQL ON CONFLICT matches any non-partial unique/PK index over the same
            // column set in any key order.
            "on_conflict_target" => {
                let target: BTreeSet<&str> = ob.columns.iter().map(String::as_str).collect();
                indexes.iter().filter(on_table).any(|idx| {
                    idx.unique
                        && idx.predicate.is_none()
                        && idx
                            .columns
                            .iter()
                            .map(String::as_str)
                            .collect::<BTreeSet<_>>()
                            == target
                })
            }
            // FK cascades require an index whose leading prefix covers the FK columns.
            "fk_cascade" => indexes.iter().filter(on_table).any(|idx| {
                idx.method == "btree"
                    && idx.predicate.is_none()
                    && idx.columns.len() >= ob.columns.len()
                    && idx.columns[..ob.columns.len()] == ob.columns[..]
            }),
            // Follower cursors require a non-partial B-tree leading with `(updated_at, ...)`.
            "follower_cursor" => indexes.iter().filter(on_table).any(|idx| {
                idx.method == "btree"
                    && idx.predicate.is_none()
                    && idx.columns.len() >= ob.columns.len()
                    && idx.columns[..ob.columns.len()] == ob.columns[..]
            }),
            // Ordered lookups strictly require a B-tree whose leading column(s) match the exact
            // raw or expression sort key (a HASH index or mismatched raw/coalesce key is rejected).
            "ordered_lookup" => indexes.iter().filter(on_table).any(|idx| {
                idx.method == "btree"
                    && idx.columns.len() >= ob.columns.len()
                    && idx.columns[..ob.columns.len()] == ob.columns[..]
                    // Allow non-null partial index ONLY when the ordered lookup filters non-null
                    // keys (such as `info_hash_v2 >= asked.hash`).
                    && (idx.predicate.is_none()
                        || ob.columns == ["info_hash_v2"]
                            && idx.predicate.as_deref() == Some("info_hash_v2 IS NOT NULL"))
            }),
            "batch_lookup" => indexes.iter().filter(on_table).any(|idx| {
                (idx.method == "btree" || idx.method == "hash")
                    && idx.columns.len() >= ob.columns.len()
                    && idx.columns[..ob.columns.len()] == ob.columns[..]
            }),
            "active_search_predicate" => indexes.iter().filter(on_table).any(|idx| {
                idx.method == ob.required_method
                    && idx.columns.len() >= ob.columns.len()
                    && idx.columns[..ob.columns.len()] == ob.columns[..]
            }),
            // Rejects BRIN on mutable columns whose physical correlation is destroyed by updates.
            "brin_physical_correlation" => !indexes.iter().filter(on_table).any(|idx| {
                idx.method == "brin" && idx.columns.iter().any(|c| ob.columns.contains(c))
            }),
            other => panic!("unknown obligation kind `{other}` in {}", ob.id),
        };
        if !satisfied {
            violated.push(ob.id.clone());
        }
    }
    violated.sort();
    violated
}

/// Checks whether a DHT scrape (`UPDATE torrents_torrent_sources SET seeders, leechers,
/// published_at, updated_at, seen_count`) can execute as a PostgreSQL HOT update.
/// PostgreSQL permits HOT updates iff NO index on `torrents_torrent_sources` references
/// any mutated column (`seeders`, `leechers`, `published_at`, `updated_at`, `seen_count`).
fn scrape_is_hot_eligible(indexes: &[IndexDef]) -> bool {
    const MUTATED_ON_SCRAPE: [&str; 5] = [
        "seeders",
        "leechers",
        "published_at",
        "updated_at",
        "seen_count",
    ];
    !indexes
        .iter()
        .filter(|idx| idx.table == "torrents_torrent_sources")
        .any(|idx| {
            idx.columns.iter().any(|col| {
                MUTATED_ON_SCRAPE
                    .iter()
                    .any(|mutated| col.contains(mutated))
            })
        })
}

#[test]
fn catalog_matches_real_migrations_and_table_counts() {
    let root = repo_root();
    let catalog = load_catalog();
    assert_eq!(catalog.schema_version, 1);
    assert_eq!(catalog.issue, "dashed/bitmagnet#804");
    assert_eq!(
        catalog.tables,
        vec![
            "torrents",
            "torrents_torrent_sources",
            "torrent_contents",
            "torrent_file_summary",
        ]
    );

    let mut counts: BTreeMap<&str, usize> = BTreeMap::new();
    let mut names = BTreeSet::new();
    for idx in &catalog.live_indexes {
        assert!(
            names.insert(idx.name.as_str()),
            "duplicate index name `{}` in catalog",
            idx.name
        );
        *counts.entry(idx.table.as_str()).or_default() += 1;

        let mig_path = root.join(&idx.migration);
        let mig_text = fs::read_to_string(&mig_path)
            .unwrap_or_else(|err| panic!("missing migration {}: {err}", mig_path.display()));
        let lines: Vec<&str> = mig_text.lines().collect();
        assert!(
            idx.migration_line >= 1 && idx.migration_line <= lines.len(),
            "out-of-range line {} in {} for {}",
            idx.migration_line,
            idx.migration,
            idx.name
        );
        let line_lc = lines[idx.migration_line - 1].to_ascii_lowercase();
        assert!(
            line_lc.contains("index")
                || line_lc.contains("primary key")
                || line_lc.contains("unique"),
            "migration {}:{} for `{}` does not look like an index/constraint DDL line: {}",
            idx.migration,
            idx.migration_line,
            idx.name,
            lines[idx.migration_line - 1]
        );
    }

    assert_eq!(counts.get("torrents"), Some(&10));
    assert_eq!(counts.get("torrents_torrent_sources"), Some(&7));
    assert_eq!(counts.get("torrent_contents"), Some(&23));
    assert_eq!(counts.get("torrent_file_summary"), Some(&2));
    assert_eq!(catalog.live_indexes.len(), 42);

    // Exactly 3 indexes currently block HOT updates on torrents_torrent_sources scrapes.
    let hot_blockers: Vec<&str> = catalog
        .live_indexes
        .iter()
        .filter(|idx| idx.blocks_hot_on_scrape)
        .map(|idx| idx.name.as_str())
        .collect();
    assert_eq!(
        hot_blockers,
        vec![
            "torrents_torrent_sources_seeders_idx",
            "torrents_torrent_sources_leechers_idx",
            "torrents_torrent_sources_updated_at_idx",
        ]
    );
}

#[test]
fn all_candidate_portfolios_satisfy_every_hard_obligation_and_hot_eligibility() {
    let catalog = load_catalog();
    assert!(
        catalog.candidate_portfolios.len() >= 4,
        "expected P0..P3 candidate portfolios"
    );

    for portfolio in &catalog.candidate_portfolios {
        let active = materialize_portfolio(
            &catalog.live_indexes,
            &portfolio.drop_indexes,
            &portfolio.add_indexes,
        );
        let violations = evaluate_portfolio(&active, &catalog.obligations);
        assert!(
            violations.is_empty(),
            "candidate portfolio `{}` broke hard obligations: {violations:?}",
            portfolio.id
        );
        assert_eq!(
            scrape_is_hot_eligible(&active),
            portfolio.expected_hot_updates_on_scrape,
            "HOT-update eligibility mismatch for portfolio `{}`",
            portfolio.id
        );
    }
}

#[test]
fn negative_control_portfolios_are_rejected_for_exact_broken_obligations() {
    let catalog = load_catalog();
    assert_eq!(
        catalog.negative_control_portfolios.len(),
        8,
        "expected 8 negative-control invalid portfolios"
    );

    for bad in &catalog.negative_control_portfolios {
        let active =
            materialize_portfolio(&catalog.live_indexes, &bad.drop_indexes, &bad.add_indexes);
        let actual = evaluate_portfolio(&active, &catalog.obligations);
        let mut expected = bad.expected_rejected_obligations.clone();
        expected.sort();
        assert_eq!(
            actual, expected,
            "negative control `{}` rejected wrong obligations (actual={actual:?}, expected={expected:?})",
            bad.id
        );
    }
}

#[test]
fn prefix_or_zero_scan_heuristic_would_wrongly_drop_required_indexes() {
    // Demonstrates #804's core rule: dropping an index solely because of zero scan count
    // or prefix similarity without checking constraints / FK / expressions is unsound.
    let catalog = load_catalog();
    for must_reject in [
        "torrents_pkey",
        "torrents_torrent_sources_pkey",
        "torrents_torrent_sources_info_hash_idx",
        "torrents_updated_at_info_hash_idx",
        "torrents_info_hash_v2_idx",
        "torrent_contents_pkey",
        "torrent_contents_seeders_coalesce_idx",
        "torrent_file_summary_pkey",
    ] {
        let active = materialize_portfolio(&catalog.live_indexes, &[must_reject.to_owned()], &[]);
        let violations = evaluate_portfolio(&active, &catalog.obligations);
        assert!(
            !violations.is_empty(),
            "dropping required index `{must_reject}` must be rejected by the obligation validator"
        );
    }
}
