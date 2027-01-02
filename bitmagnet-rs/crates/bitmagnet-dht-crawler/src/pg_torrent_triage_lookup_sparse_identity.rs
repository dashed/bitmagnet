//! Exhaustive 196,520-case verification, negative controls, and Lean 4 conformance
//! oracle tests for sparse torrent identity indexes (#803).
//!
//! Compares:
//! - Full secondary indexes (`OTHER_HASH_SQL`: full `info_hash_v1` + full `info_hash_v2`)
//! - Sparse secondary indexes:
//!   - partial v1 alias index (`WHERE info_hash_v1 IS NOT NULL AND info_hash_v1 <> info_hash`)
//!   - partial non-unique v2 index (`WHERE info_hash_v2 IS NOT NULL`)
//!   - three-branch secondary statement:
//!     (a) primary-key probe restricted to `info_hash_v1 = info_hash`
//!     (b) genuine alias probe via partial v1 index
//!     (c) v2 20-byte prefix range probe via partial non-unique v2 index
//! - Broken variant 1 (alias-only): omits branch (a), unsound under a concurrent v1 insert
//!   after a primary miss.
//! - Broken variant 2 (primary-implies-v1): drops `info_hash_v1 = info_hash` from branch (a),
//!   unsound when `info_hash_v1 IS NULL`.

use std::collections::BTreeSet;
use std::io::{BufRead as _, BufReader, Write as _};
use std::ops::ControlFlow;
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};
use std::sync::{Mutex, PoisonError};

use bitmagnet_campaign::prelude::*;
use bitmagnet_campaign::{assert_seen, Refusal, Seen};
use serde_json::{json, Value};

/// Candidate sparse-index DDL and query shape verified by #803 (offline/disposable; not yet
/// deployed to production migrations or runtime SQL).
const SPARSE_V1_ALIAS_INDEX_SQL: &str = "\
CREATE INDEX CONCURRENTLY IF NOT EXISTS torrents_info_hash_v1_alias_idx \
ON torrents (info_hash_v1) \
WHERE info_hash_v1 IS NOT NULL AND info_hash_v1 <> info_hash";

const SPARSE_V2_PARTIAL_INDEX_SQL: &str = "\
CREATE INDEX CONCURRENTLY IF NOT EXISTS torrents_info_hash_v2_partial_idx \
ON torrents (info_hash_v2) \
WHERE info_hash_v2 IS NOT NULL";

const SPARSE_OTHER_HASH_SQL: &str = "\
SELECT info_hash AS hash FROM torrents \
WHERE info_hash = ANY($1::bytea[]) AND info_hash_v1 = info_hash \
UNION \
SELECT info_hash_v1 AS hash FROM torrents \
WHERE info_hash_v1 = ANY($1::bytea[]) \
AND info_hash_v1 IS NOT NULL AND info_hash_v1 <> info_hash \
UNION \
SELECT asked.hash FROM unnest($1::bytea[]) AS asked(hash) \
WHERE substring((SELECT info_hash_v2 FROM torrents \
WHERE info_hash_v2 IS NOT NULL AND info_hash_v2 >= asked.hash \
ORDER BY info_hash_v2 LIMIT 1) FROM 1 FOR 20) = asked.hash";

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct V2Hash {
    prefix20: u8,
    suffix12: u8,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Row {
    pk: u8,
    v1: Option<u8>,
    v2: Option<V2Hash>,
}

impl Row {
    const fn pure_v1(pk: u8) -> Self {
        Self {
            pk,
            v1: Some(pk),
            v2: None,
        }
    }

    const fn pure_v2(v2: V2Hash) -> Self {
        Self {
            pk: v2.prefix20,
            v1: None,
            v2: Some(v2),
        }
    }

    const fn null_identities(pk: u8) -> Self {
        Self {
            pk,
            v1: None,
            v2: None,
        }
    }

    const fn in_partial_v1_alias_index(self) -> bool {
        match self.v1 {
            Some(v1) => v1 != self.pk,
            None => false,
        }
    }

    const fn in_partial_v2_index(self) -> bool {
        self.v2.is_some()
    }

    const fn v2_prefix(self) -> Option<u8> {
        match self.v2 {
            Some(v2) => Some(v2.prefix20),
            None => None,
        }
    }
}

/// Exact model of PostgreSQL's `SELECT info_hash_v2 ... WHERE info_hash_v2 >= asked.hash ORDER BY info_hash_v2 LIMIT 1`.
fn v2_range_probe_matches(rows: &[Row], h: u8) -> bool {
    let min_v2 = rows
        .iter()
        .filter_map(|r| r.v2)
        .filter(|v2| v2.prefix20 >= h)
        .min();
    matches!(min_v2, Some(v2) if v2.prefix20 == h)
}

fn primary_lookup_misses(rows: &[Row], batch: &[u8]) -> Vec<u8> {
    batch
        .iter()
        .copied()
        .filter(|&h| !rows.iter().any(|r| r.pk == h))
        .collect()
}

/// Full secondary index lookup (`OTHER_HASH_SQL`).
fn full_index_lookup(rows: &[Row], batch: &[u8]) -> BTreeSet<u8> {
    let mut out = BTreeSet::new();
    for &h in batch {
        let v1_hit = rows.iter().any(|r| r.v1 == Some(h));
        let v2_hit = rows.iter().any(|r| r.v2_prefix() == Some(h));
        if v1_hit || v2_hit {
            out.insert(h);
        }
    }
    out
}

/// Sparse secondary index lookup: branches (a) primary with self-v1, (b) partial v1 alias index,
/// (c) partial non-unique v2 index via range probe.
fn sparse_index_lookup(rows: &[Row], batch: &[u8]) -> BTreeSet<u8> {
    let mut out = BTreeSet::new();
    for &h in batch {
        let branch_a = rows.iter().any(|r| r.pk == h && r.v1 == Some(r.pk));
        let branch_b = rows
            .iter()
            .any(|r| r.in_partial_v1_alias_index() && r.v1 == Some(h));
        let branch_c = v2_range_probe_matches(rows, h);
        if branch_a || branch_b || branch_c {
            out.insert(h);
        }
    }
    out
}

/// Matching row sets under full vs sparse indexes at a fixed snapshot.
fn full_matched_rows(rows: &[Row], batch: &[u8]) -> Vec<Row> {
    rows.iter()
        .copied()
        .filter(|r| {
            batch
                .iter()
                .any(|&h| r.v1 == Some(h) || r.v2_prefix() == Some(h))
        })
        .collect()
}

fn sparse_matched_rows(rows: &[Row], batch: &[u8]) -> Vec<Row> {
    rows.iter()
        .copied()
        .filter(|r| {
            batch.iter().any(|&h| {
                (r.pk == h && r.v1 == Some(r.pk))
                    || (r.in_partial_v1_alias_index() && r.v1 == Some(h))
                    || (r.in_partial_v2_index() && r.v2_prefix() == Some(h))
            })
        })
        .collect()
}

/// Broken variant 1: alias-only secondary statement WITHOUT branch (a).
fn broken_alias_only_lookup(rows: &[Row], batch: &[u8]) -> BTreeSet<u8> {
    let mut out = BTreeSet::new();
    for &h in batch {
        let branch_b = rows
            .iter()
            .any(|r| r.in_partial_v1_alias_index() && r.v1 == Some(h));
        let branch_c = v2_range_probe_matches(rows, h);
        if branch_b || branch_c {
            out.insert(h);
        }
    }
    out
}

/// Broken variant 2: assumes `info_hash = h` implies `info_hash_v1 = h` (even when `v1 IS NULL`).
fn broken_assume_primary_is_v1_lookup(rows: &[Row], batch: &[u8]) -> BTreeSet<u8> {
    let mut out = BTreeSet::new();
    for &h in batch {
        let broken_a = rows.iter().any(|r| r.pk == h);
        let branch_b = rows
            .iter()
            .any(|r| r.in_partial_v1_alias_index() && r.v1 == Some(h));
        let branch_c = v2_range_probe_matches(rows, h);
        if broken_a || branch_b || branch_c {
            out.insert(h);
        }
    }
    out
}

/// Full 32-byte v2 lookup (`PgDhtTorrentV2Lookup`) under partial non-unique index.
fn sparse_full_v2_lookup(rows: &[Row], wanted: &[V2Hash]) -> Vec<Row> {
    rows.iter()
        .copied()
        .filter(|r| r.in_partial_v2_index() && r.v2.is_some_and(|v2| wanted.contains(&v2)))
        .collect()
}

fn enumerate_batches_3() -> Vec<Vec<u8>> {
    let mut batches = Vec::with_capacity(40);
    batches.push(Vec::new()); // length 0: 1
    for a in 0..3_u8 {
        batches.push(vec![a]); // length 1: 3
    }
    for a in 0..3_u8 {
        for b in 0..3_u8 {
            batches.push(vec![a, b]); // length 2: 9
        }
    }
    for a in 0..3_u8 {
        for b in 0..3_u8 {
            for c in 0..3_u8 {
                batches.push(vec![a, b, c]); // length 3: 27
            }
        }
    }
    batches
}

fn decode_row_slot(pk: u8, slot: u8) -> Option<Row> {
    if slot == 0 {
        return None;
    }
    let idx = slot - 1; // 0..16 = 4 v1 choices x 4 v2-prefix choices
    let v1_code = idx / 4;
    let v2_code = idx % 4;
    let v1 = if v1_code == 0 {
        None
    } else {
        Some(v1_code - 1)
    };
    let v2 = if v2_code == 0 {
        None
    } else {
        // Distinct non-zero 12-byte suffixes per pk ensure range-probe exercises multi-suffix tie-breaking.
        Some(V2Hash {
            prefix20: v2_code - 1,
            suffix12: pk + 1,
        })
    };
    Some(Row { pk, v1, v2 })
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Counterexample {
    rows: Vec<Row>,
    batch: Vec<u8>,
    expected: BTreeSet<u8>,
    actual: BTreeSet<u8>,
}

fn better_counterexample(candidate: &Counterexample, current: &Option<Counterexample>) -> bool {
    match current {
        None => true,
        Some(best) => {
            (
                candidate.rows.len(),
                candidate.batch.len(),
                &candidate.rows,
                &candidate.batch,
            ) < (best.rows.len(), best.batch.len(), &best.rows, &best.batch)
        }
    }
}

#[test]
fn sparse_sql_shapes_cover_all_three_branches_and_partial_predicates() {
    assert!(SPARSE_V1_ALIAS_INDEX_SQL
        .contains("WHERE info_hash_v1 IS NOT NULL AND info_hash_v1 <> info_hash"));
    assert!(SPARSE_V2_PARTIAL_INDEX_SQL.contains("WHERE info_hash_v2 IS NOT NULL"));
    assert!(!SPARSE_V2_PARTIAL_INDEX_SQL.contains("UNIQUE"));
    let branches: Vec<_> = SPARSE_OTHER_HASH_SQL.split(" UNION ").collect();
    assert_eq!(branches.len(), 3);
    assert!(branches[0].contains("WHERE info_hash = ANY($1::bytea[]) AND info_hash_v1 = info_hash"));
    assert!(branches[1].contains("WHERE info_hash_v1 = ANY($1::bytea[]) AND info_hash_v1 IS NOT NULL AND info_hash_v1 <> info_hash"));
    assert!(branches[2].contains("WHERE info_hash_v2 IS NOT NULL AND info_hash_v2 >= asked.hash ORDER BY info_hash_v2 LIMIT 1"));
}

/// Independent exhaustive verification of all 196,520 cases from #803:
/// - 3 possible primary keys (`0, 1, 2`), each absent or with 4 `v1` x 4 `v2`-prefix choices
///   (`(1 + 16)^3 = 4,913` database states)
/// - 40 ordered request batches of length `0..=3` (`1 + 3 + 9 + 27 = 40`)
/// - `4,913 * 40 = 196,520` total cases
///
/// Verifies:
/// 1. 100% agreement (`196,520 / 196,520`, 0 mismatches) between full-index and sparse-index
///    lookup (both hash-set membership AND matching row sets).
/// 2. Broken alias-only variant is caught with exact failure count and minimized counterexample.
/// 3. Broken NULL-v1 primary-assumption variant is caught with exact failure count and minimized
///    counterexample.
#[test]
fn exhaustive_196520_cases_verify_sparse_equivalence_and_broken_variants() {
    let batches = enumerate_batches_3();
    assert_eq!(batches.len(), 40);

    let mut db_states = 0_u64;
    let mut total_cases = 0_u64;
    let mut sparse_hash_mismatches = 0_u64;
    let mut sparse_row_mismatches = 0_u64;
    let mut broken_alias_only_failures = 0_u64;
    let mut broken_null_v1_failures = 0_u64;
    let mut min_alias_only: Option<Counterexample> = None;
    let mut min_null_v1: Option<Counterexample> = None;

    let mut rows = Vec::with_capacity(3);
    for s0 in 0..17_u8 {
        for s1 in 0..17_u8 {
            for s2 in 0..17_u8 {
                db_states += 1;
                rows.clear();
                if let Some(r) = decode_row_slot(0, s0) {
                    rows.push(r);
                }
                if let Some(r) = decode_row_slot(1, s1) {
                    rows.push(r);
                }
                if let Some(r) = decode_row_slot(2, s2) {
                    rows.push(r);
                }

                for batch in &batches {
                    total_cases += 1;
                    let full = full_index_lookup(&rows, batch);
                    let sparse = sparse_index_lookup(&rows, batch);
                    if full != sparse {
                        sparse_hash_mismatches += 1;
                    }
                    if full_matched_rows(&rows, batch) != sparse_matched_rows(&rows, batch) {
                        sparse_row_mismatches += 1;
                    }

                    let alias_only = broken_alias_only_lookup(&rows, batch);
                    if alias_only != full {
                        broken_alias_only_failures += 1;
                        let ce = Counterexample {
                            rows: rows.clone(),
                            batch: batch.clone(),
                            expected: full.clone(),
                            actual: alias_only,
                        };
                        if better_counterexample(&ce, &min_alias_only) {
                            min_alias_only = Some(ce);
                        }
                    }

                    let null_v1 = broken_assume_primary_is_v1_lookup(&rows, batch);
                    if null_v1 != full {
                        broken_null_v1_failures += 1;
                        let ce = Counterexample {
                            rows: rows.clone(),
                            batch: batch.clone(),
                            expected: full,
                            actual: null_v1,
                        };
                        if better_counterexample(&ce, &min_null_v1) {
                            min_null_v1 = Some(ce);
                        }
                    }
                }
            }
        }
    }

    assert_eq!(db_states, 4_913);
    assert_eq!(total_cases, 196_520);
    assert_eq!(
        sparse_hash_mismatches, 0,
        "sparse-index lookup must match full-index lookup on all 196,520 cases"
    );
    assert_eq!(
        sparse_row_mismatches, 0,
        "sparse-index matched rows must match full-index matched rows on all 196,520 cases"
    );

    assert!(
        broken_alias_only_failures > 0,
        "broken alias-only variant must fail on self-v1 rows"
    );
    let min_alias_only = min_alias_only.expect("minimized alias-only counterexample");
    assert_eq!(min_alias_only.rows, vec![Row::pure_v1(0)]);
    assert_eq!(min_alias_only.batch, vec![0]);
    assert_eq!(min_alias_only.expected, BTreeSet::from([0]));
    assert_eq!(min_alias_only.actual, BTreeSet::new());

    assert!(
        broken_null_v1_failures > 0,
        "broken primary-implies-v1 variant must fail on NULL-v1 rows"
    );
    let min_null_v1 = min_null_v1.expect("minimized NULL-v1 counterexample");
    assert_eq!(min_null_v1.rows, vec![Row::null_identities(0)]);
    assert_eq!(min_null_v1.batch, vec![0]);
    assert_eq!(min_null_v1.expected, BTreeSet::new());
    assert_eq!(min_null_v1.actual, BTreeSet::from([0]));

    println!(
        "exhaustive_196520: db_states={db_states} batches={} total_cases={total_cases} \
         sparse_mismatches=0 broken_alias_only_failures={broken_alias_only_failures} \
         broken_null_v1_failures={broken_null_v1_failures}",
        batches.len()
    );
}

/// Explicitly verifies two-statement interleavings and full-v2 vs 20-byte-prefix distinction.
#[test]
fn two_statement_concurrent_v1_insert_defeats_alias_only_and_is_caught_by_sparse() {
    // 1. Statement 1 primary lookup misses hash 0 on empty snapshot.
    let db1: Vec<Row> = Vec::new();
    let missing = primary_lookup_misses(&db1, &[0]);
    assert_eq!(missing, vec![0]);

    // Concurrent crawler inserts a pure-v1 row for hash 0 before Statement 2 runs.
    let db2 = vec![Row::pure_v1(0)];
    assert_eq!(full_index_lookup(&db2, &missing), BTreeSet::from([0]));
    assert_eq!(sparse_index_lookup(&db2, &missing), BTreeSet::from([0]));
    assert_eq!(
        broken_alias_only_lookup(&db2, &missing),
        BTreeSet::new(),
        "alias-only secondary query misses concurrent pure-v1 insert after primary miss"
    );

    // 2. Concurrent insert of a legacy NULL-v1 row before Statement 2.
    let db_null = vec![Row::null_identities(0)];
    assert_eq!(full_index_lookup(&db_null, &missing), BTreeSet::new());
    assert_eq!(sparse_index_lookup(&db_null, &missing), BTreeSet::new());
    assert_eq!(
        broken_assume_primary_is_v1_lookup(&db_null, &missing),
        BTreeSet::from([0]),
        "assuming primary implies v1 falsely matches a NULL-v1 row"
    );

    // 3. Full 32-byte v2 lookup vs 20-byte v2 prefix lookup + non-unique multi-row preservation.
    let v2a = V2Hash {
        prefix20: 5,
        suffix12: 1,
    };
    let v2b = V2Hash {
        prefix20: 5,
        suffix12: 2,
    };
    let dup_row_1 = Row {
        pk: 1,
        v1: Some(1),
        v2: Some(v2a),
    };
    let dup_row_2 = Row::pure_v2(v2a);
    let db_v2 = vec![dup_row_1, dup_row_2];
    assert_eq!(sparse_index_lookup(&db_v2, &[5]), BTreeSet::from([5]));
    assert_eq!(
        sparse_full_v2_lookup(&db_v2, &[v2a]),
        vec![dup_row_1, dup_row_2],
        "non-unique partial v2 index must preserve multiple rows sharing a 32-byte info_hash_v2"
    );
    assert!(
        sparse_full_v2_lookup(&db_v2, &[v2b]).is_empty(),
        "full 32-byte v2 lookup must not match a different 32-byte hash with the same 20-byte prefix"
    );
}

#[derive(Clone, Debug)]
struct SparseBatchCase {
    rows: Vec<Row>,
    batch: Vec<u8>,
}

fn gen_case(g: &mut Source) -> SparseBatchCase {
    let n_rows = g.draw(&gens::int(0..=10_usize));
    let mut used_pks = BTreeSet::new();
    let mut rows = Vec::with_capacity(n_rows);
    for _ in 0..n_rows {
        let pk = g.draw(&gens::int(0..8_u8));
        if !used_pks.insert(pk) {
            continue;
        }
        let kind = g.draw(&gens::int(0..6_u8));
        let row = match kind {
            // pure v1
            0 => Row::pure_v1(pk),
            // pure v2 (v1 IS NULL)
            1 => Row {
                pk,
                v1: None,
                v2: Some(V2Hash {
                    prefix20: pk,
                    suffix12: g.draw(&gens::int(0..4_u8)),
                }),
            },
            // hybrid saved under v1
            2 => Row {
                pk,
                v1: Some(pk),
                v2: Some(V2Hash {
                    prefix20: g.draw(&gens::int(0..8_u8)),
                    suffix12: g.draw(&gens::int(0..4_u8)),
                }),
            },
            // hybrid saved under v2 (genuine alias v1 != pk)
            3 => {
                let mut v1 = g.draw(&gens::int(0..8_u8));
                if v1 == pk {
                    v1 = (pk + 1) % 8;
                }
                Row {
                    pk,
                    v1: Some(v1),
                    v2: Some(V2Hash {
                        prefix20: pk,
                        suffix12: g.draw(&gens::int(0..4_u8)),
                    }),
                }
            }
            // legacy NULL v1 / NULL v2
            4 => Row::null_identities(pk),
            // arbitrary row (allows multiple rows matching same v1 or v2 prefix)
            _ => {
                let v1 = if g.bool_with(0.65) {
                    Some(g.draw(&gens::int(0..8_u8)))
                } else {
                    None
                };
                let v2 = if g.bool_with(0.55) {
                    Some(V2Hash {
                        prefix20: g.draw(&gens::int(0..8_u8)),
                        suffix12: g.draw(&gens::int(0..4_u8)),
                    })
                } else {
                    None
                };
                Row { pk, v1, v2 }
            }
        };
        rows.push(row);
    }

    let n_batch = g.draw(&gens::int(0..=10_usize));
    let mut batch = Vec::with_capacity(n_batch);
    for _ in 0..n_batch {
        batch.push(g.draw(&gens::int(0..8_u8)));
    }
    SparseBatchCase { rows, batch }
}

fn shrink_case(
    case: &SparseBatchCase,
    visit: &mut dyn FnMut(SparseBatchCase) -> ControlFlow<()>,
) -> ControlFlow<()> {
    for i in 0..case.rows.len() {
        let mut rows = case.rows.clone();
        rows.remove(i);
        visit(SparseBatchCase {
            rows,
            batch: case.batch.clone(),
        })?;
    }
    for i in 0..case.batch.len() {
        let mut batch = case.batch.clone();
        batch.remove(i);
        visit(SparseBatchCase {
            rows: case.rows.clone(),
            batch,
        })?;
    }
    ControlFlow::Continue(())
}

fn observe_case(case: &SparseBatchCase) -> Result<Seen, Refusal> {
    let full = full_index_lookup(&case.rows, &case.batch);
    let sparse = sparse_index_lookup(&case.rows, &case.batch);
    if full != sparse {
        return Err(Refusal::new(
            "sparse lookup diverged from full lookup",
            format!("case={case:?} full={full:?} sparse={sparse:?}"),
        ));
    }
    let full_rows = full_matched_rows(&case.rows, &case.batch);
    let sparse_rows = sparse_matched_rows(&case.rows, &case.batch);
    if full_rows != sparse_rows {
        return Err(Refusal::new(
            "sparse matched rows diverged from full matched rows",
            format!("case={case:?} full={full_rows:?} sparse={sparse_rows:?}"),
        ));
    }
    let broken_alias = broken_alias_only_lookup(&case.rows, &case.batch);
    let broken_null = broken_assume_primary_is_v1_lookup(&case.rows, &case.batch);

    let mut seen = Seen::nothing();
    let has_dups = {
        let uniq: BTreeSet<_> = case.batch.iter().copied().collect();
        uniq.len() < case.batch.len()
    };
    seen.mark(case.batch.is_empty(), "empty batch");
    seen.mark(has_dups, "duplicate hashes in batch");
    seen.mark(
        case.rows
            .iter()
            .any(|r| r.v1 == Some(r.pk) && r.v2.is_none() && full.contains(&r.pk)),
        "pure v1 matched via primary branch",
    );
    seen.mark(
        case.rows
            .iter()
            .any(|r| r.v1.is_none() && r.v2.is_some() && full.contains(&r.pk)),
        "pure v2 matched via partial v2 index",
    );
    seen.mark(
        case.rows.iter().any(|r| {
            r.v1 == Some(r.pk)
                && r.v2_prefix()
                    .is_some_and(|p| p != r.pk && full.contains(&p))
        }),
        "hybrid under v1 matched by v2 prefix",
    );
    seen.mark(
        case.rows.iter().any(|r| {
            r.in_partial_v1_alias_index()
                && r.v2.is_some()
                && r.v1.is_some_and(|v1| full.contains(&v1))
        }),
        "hybrid under v2 matched by v1 alias index",
    );
    seen.mark(
        case.rows
            .iter()
            .any(|r| r.v1.is_none() && r.v2.is_none() && case.batch.contains(&r.pk)),
        "null v1 row asked by primary hash",
    );
    seen.mark(
        broken_alias != full,
        "broken alias-only diverged on self-v1",
    );
    seen.mark(
        broken_null != full,
        "broken null-v1 assumption diverged on null-v1",
    );
    seen.mark(
        {
            let mut by_v2 = BTreeSet::new();
            case.rows
                .iter()
                .filter_map(|r| r.v2_prefix())
                .any(|p| !by_v2.insert(p))
        },
        "multiple rows share a v2 prefix",
    );
    Ok(seen)
}

/// Fast deterministic Ephyra campaign run on every `cargo test -p bitmagnet-dht-crawler`.
#[test]
fn randomized_sparse_identity_batches_preserve_equivalence() {
    let config = Config::default()
        .name("sparse_identity_unit")
        .seed(20_261_224)
        .tests(256)
        .no_regressions();
    let generator = gen_case.with_shrink(shrink_case);
    let report = bitmagnet_campaign::run(&config, generator, |case| observe_case(&case));
    assert_seen(
        &report,
        [
            ("empty batch", 1),
            ("duplicate hashes in batch", 1),
            ("pure v1 matched via primary branch", 1),
            ("pure v2 matched via partial v2 index", 1),
            ("hybrid under v1 matched by v2 prefix", 1),
            ("hybrid under v2 matched by v1 alias index", 1),
            ("null v1 row asked by primary hash", 1),
            ("broken alias-only diverged on self-v1", 1),
            ("broken null-v1 assumption diverged on null-v1", 1),
            ("multiple rows share a v2 prefix", 1),
        ],
    );
    assert_eq!((report.tests, report.iterations), (256, 256));
    assert!(!report.stopped_by_budget && report.discarded == 0);
}

struct LeanSparseOracle {
    _process: Child,
    input: ChildStdin,
    output: BufReader<ChildStdout>,
}

impl LeanSparseOracle {
    fn start() -> Self {
        let program = std::env::var("BITMAGNET_LEAN_SPARSE_IDENTITY").expect(
            "BITMAGNET_LEAN_SPARSE_IDENTITY names the `sparse-identity` binary built by `lake build`",
        );
        let mut process = Command::new(&program)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap_or_else(|error| panic!("start {program}: {error}"));
        Self {
            input: process.stdin.take().expect("piped stdin"),
            output: BufReader::new(process.stdout.take().expect("piped stdout")),
            _process: process,
        }
    }

    fn evaluate(&mut self, case: &SparseBatchCase) -> Value {
        let rows: Vec<Value> = case
            .rows
            .iter()
            .map(|r| {
                json!({
                    "pk": r.pk,
                    "v1": r.v1,
                    "v2_prefix": r.v2.map(|v| v.prefix20),
                    "v2_suffix": r.v2.map_or(0, |v| v.suffix12),
                })
            })
            .collect();
        let query = json!({
            "rows": rows,
            "batch": case.batch,
        });
        writeln!(self.input, "{query}").expect("write to Lean oracle");
        self.input.flush().expect("flush Lean oracle");
        let mut line = String::new();
        self.output
            .read_line(&mut line)
            .expect("read Lean oracle response");
        serde_json::from_str(&line)
            .unwrap_or_else(|error| panic!("Lean oracle returned {line:?}: {error}"))
    }
}

fn json_u8_set(value: &Value) -> BTreeSet<u8> {
    value
        .as_array()
        .expect("JSON array of u8")
        .iter()
        .map(|v| u8::try_from(v.as_u64().expect("u64")).expect("u8"))
        .collect()
}

/// Ephyra + Lean 4 conformance campaign: cross-checks randomized multi-torrent batches between
/// Rust and the compiled Lean 4 `Conformance.SparseIdentity` oracle (including both negative
/// controls).
#[test]
#[ignore = "the release job runs generated sparse_identity histories with Lean"]
fn sparse_identity_histories_conform_to_lean() {
    let lean = Mutex::new(LeanSparseOracle::start());
    let config = Config::default()
        .name("sparse_identity_histories")
        .seed(20_261_224)
        .tests(256)
        .no_regressions();
    let generator = gen_case.with_shrink(shrink_case);
    let report = bitmagnet_campaign::run(&config, generator, |case| {
        let seen = observe_case(&case)?;
        let reply = lean
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .evaluate(&case);

        let lean_full = json_u8_set(&reply["full"]);
        let lean_sparse = json_u8_set(&reply["sparse"]);
        let lean_broken_alias = json_u8_set(&reply["broken_alias_only"]);
        let lean_broken_null = json_u8_set(&reply["broken_null_v1"]);

        let rust_full = full_index_lookup(&case.rows, &case.batch);
        let rust_sparse = sparse_index_lookup(&case.rows, &case.batch);
        let rust_broken_alias = broken_alias_only_lookup(&case.rows, &case.batch);
        let rust_broken_null = broken_assume_primary_is_v1_lookup(&case.rows, &case.batch);

        if lean_full != rust_full || lean_sparse != rust_sparse || lean_full != lean_sparse {
            return Err(Refusal::new(
                "Rust and Lean full/sparse lookup disagreed",
                format!(
                    "case={case:?} rust_full={rust_full:?} lean_full={lean_full:?} \
                     rust_sparse={rust_sparse:?} lean_sparse={lean_sparse:?}"
                ),
            ));
        }
        if lean_broken_alias != rust_broken_alias {
            return Err(Refusal::new(
                "Rust and Lean broken_alias_only disagreed",
                format!("case={case:?} rust={rust_broken_alias:?} lean={lean_broken_alias:?}"),
            ));
        }
        if lean_broken_null != rust_broken_null {
            return Err(Refusal::new(
                "Rust and Lean broken_null_v1 disagreed",
                format!("case={case:?} rust={rust_broken_null:?} lean={lean_broken_null:?}"),
            ));
        }
        Ok(seen)
    });
    assert_seen(
        &report,
        [
            ("empty batch", 1),
            ("duplicate hashes in batch", 1),
            ("pure v1 matched via primary branch", 1),
            ("pure v2 matched via partial v2 index", 1),
            ("hybrid under v1 matched by v2 prefix", 1),
            ("hybrid under v2 matched by v1 alias index", 1),
            ("null v1 row asked by primary hash", 1),
            ("broken alias-only diverged on self-v1", 1),
            ("broken null-v1 assumption diverged on null-v1", 1),
            ("multiple rows share a v2 prefix", 1),
        ],
    );
    assert_eq!((report.tests, report.iterations), (256, 256));
    assert!(!report.stopped_by_budget && report.discarded == 0);
}
