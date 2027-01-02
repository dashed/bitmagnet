//! Disposable PostgreSQL verification, prepared-plan benchmarking, and concurrent index
//! build/failure/rollback rehearsal for sparse torrent identity indexes (#803).
//!
//! Every test works on a disposable copy of `BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL` and
//! drops the copy when done. Crawler queries run under the real `dht_crawler` role
//! (`database.crawler_pool`); DDL and catalog inspection run under the disposable DB owner
//! (`database.pool`).

use std::collections::HashSet;
use std::time::Instant;

use bitmagnet_dht::InfoHash;
use bitmagnet_dht_crawler::{DhtTorrentTriageLookup, PgDhtTorrentTriageLookup};
use serde_json::{json, Value};
use sha2::{Digest as _, Sha256};
use sqlx::postgres::PgPoolOptions;
use sqlx::{Connection as _, PgConnection, Row as _};

use super::database::{hex, Database};

/// Current production secondary lookup (`OTHER_HASH_SQL` in `pg_torrent_triage_lookup.rs`).
const FULL_OTHER_HASH_SQL: &str = "\
SELECT info_hash_v1 AS hash FROM torrents WHERE info_hash_v1 = ANY($1::bytea[]) \
UNION \
SELECT asked.hash FROM unnest($1::bytea[]) AS asked(hash) \
WHERE substring((SELECT info_hash_v2 FROM torrents WHERE info_hash_v2 >= asked.hash \
ORDER BY info_hash_v2 LIMIT 1) FROM 1 FOR 20) = asked.hash";

/// Proposed three-branch sparse secondary lookup (#803):
/// (a) primary-key probe restricted to `info_hash_v1 = info_hash`
/// (b) genuine alias probe via partial v1 index (`info_hash_v1 IS NOT NULL AND info_hash_v1 <> info_hash`)
/// (c) v2 20-byte prefix range probe via partial non-unique v2 index (`info_hash_v2 IS NOT NULL`)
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

/// Broken variant 1: omits branch (a), defeating concurrent pure-v1 inserts after primary miss.
const BROKEN_ALIAS_ONLY_SQL: &str = "\
SELECT info_hash_v1 AS hash FROM torrents \
WHERE info_hash_v1 = ANY($1::bytea[]) \
AND info_hash_v1 IS NOT NULL AND info_hash_v1 <> info_hash \
UNION \
SELECT asked.hash FROM unnest($1::bytea[]) AS asked(hash) \
WHERE substring((SELECT info_hash_v2 FROM torrents \
WHERE info_hash_v2 IS NOT NULL AND info_hash_v2 >= asked.hash \
ORDER BY info_hash_v2 LIMIT 1) FROM 1 FOR 20) = asked.hash";

/// Broken variant 2: drops `info_hash_v1 = info_hash` from branch (a), falsely matching NULL v1.
const BROKEN_ASSUME_PRIMARY_IS_V1_SQL: &str = "\
SELECT info_hash AS hash FROM torrents \
WHERE info_hash = ANY($1::bytea[]) \
UNION \
SELECT info_hash_v1 AS hash FROM torrents \
WHERE info_hash_v1 = ANY($1::bytea[]) \
AND info_hash_v1 IS NOT NULL AND info_hash_v1 <> info_hash \
UNION \
SELECT asked.hash FROM unnest($1::bytea[]) AS asked(hash) \
WHERE substring((SELECT info_hash_v2 FROM torrents \
WHERE info_hash_v2 IS NOT NULL AND info_hash_v2 >= asked.hash \
ORDER BY info_hash_v2 LIMIT 1) FROM 1 FOR 20) = asked.hash";

const CREATE_SPARSE_V1_INDEX: &str = "\
CREATE INDEX CONCURRENTLY torrents_info_hash_v1_alias_idx \
ON torrents (info_hash_v1) \
WHERE info_hash_v1 IS NOT NULL AND info_hash_v1 <> info_hash";

const CREATE_SPARSE_V2_INDEX: &str = "\
CREATE INDEX CONCURRENTLY torrents_info_hash_v2_partial_idx \
ON torrents (info_hash_v2) \
WHERE info_hash_v2 IS NOT NULL";

fn hash20(tag: &str) -> InfoHash {
    InfoHash::from_slice(&Sha256::digest(tag)[..20]).expect("20 bytes")
}

fn hash32(tag: &str) -> [u8; 32] {
    Sha256::digest(tag).into()
}

fn bindings(hashes: &[InfoHash]) -> Vec<Vec<u8>> {
    hashes.iter().map(|h| h.as_bytes().to_vec()).collect()
}

async fn run_hash_query(
    pool: &sqlx::PgPool,
    sql: &'static str,
    hashes: &[InfoHash],
) -> HashSet<InfoHash> {
    let rows = sqlx::query(sql)
        .bind(bindings(hashes))
        .fetch_all(pool)
        .await
        .expect("run secondary hash query");
    rows.iter()
        .map(|row| {
            let bytes: Vec<u8> = row.try_get(0).expect("bytea hash");
            InfoHash::from_slice(&bytes).expect("20-byte hash")
        })
        .collect()
}

#[derive(Default)]
struct PlanMetrics {
    seq_scans_on_torrents: usize,
    indexes_used: Vec<String>,
    heap_fetches: u64,
    shared_hit_blocks: u64,
    shared_read_blocks: u64,
    wal_bytes: u64,
}

fn collect_plan_metrics(node: &Value, metrics: &mut PlanMetrics) {
    let node_type = node["Node Type"].as_str().unwrap_or_default();
    let rel = node["Relation Name"].as_str().unwrap_or_default();
    if node_type == "Seq Scan" && rel == "torrents" {
        metrics.seq_scans_on_torrents += 1;
    }
    if let Some(idx) = node["Index Name"].as_str() {
        if !metrics.indexes_used.iter().any(|existing| existing == idx) {
            metrics.indexes_used.push(idx.to_owned());
        }
    }
    metrics.heap_fetches += node["Heap Fetches"].as_u64().unwrap_or(0);
    metrics.shared_hit_blocks += node["Shared Hit Blocks"].as_u64().unwrap_or(0);
    metrics.shared_read_blocks += node["Shared Read Blocks"].as_u64().unwrap_or(0);
    metrics.wal_bytes += node["WAL Bytes"].as_u64().unwrap_or(0);
    if let Some(plans) = node["Plans"].as_array() {
        for child in plans {
            collect_plan_metrics(child, metrics);
        }
    }
}

fn bytea_array_literal(hashes: &[InfoHash]) -> String {
    if hashes.is_empty() {
        return "ARRAY[]::bytea[]".to_owned();
    }
    let elements: Vec<String> = hashes
        .iter()
        .map(|h| format!("decode('{}', 'hex')", hex(*h)))
        .collect();
    format!("ARRAY[{}]::bytea[]", elements.join(", "))
}

async fn explain_prepared_generic(
    conn: &mut PgConnection,
    stmt_name: &str,
    sql: &str,
    batch: &[InfoHash],
) -> (Value, PlanMetrics, f64) {
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "DEALLOCATE ALL; SET plan_cache_mode = force_generic_plan; \
         PREPARE {stmt_name} (bytea[]) AS {sql}"
    )))
    .execute(&mut *conn)
    .await
    .expect("prepare generic statement");

    // PostgreSQL's `EXPLAIN ... EXECUTE` utility statement does not accept extended-protocol
    // `$1` parameter references, so pass the batch as a typed `bytea[]` literal while keeping
    // the prepared generic plan under `plan_cache_mode = force_generic_plan`.
    let arg_literal = bytea_array_literal(batch);
    let explain_sql =
        format!("EXPLAIN (ANALYZE, BUFFERS, WAL, FORMAT JSON) EXECUTE {stmt_name}({arg_literal})");
    let started = Instant::now();
    let raw: Value = sqlx::query_scalar(sqlx::AssertSqlSafe(explain_sql))
        .fetch_one(&mut *conn)
        .await
        .expect("explain analyze");
    let wall_ms = started.elapsed().as_secs_f64() * 1_000.0;

    let plan_root = &raw[0]["Plan"];
    let mut metrics = PlanMetrics::default();
    collect_plan_metrics(plan_root, &mut metrics);
    let exec_ms = raw[0]["Execution Time"].as_f64().unwrap_or(wall_ms);

    sqlx::raw_sql("DEALLOCATE ALL; RESET plan_cache_mode")
        .execute(&mut *conn)
        .await
        .expect("deallocate prepared statement");

    (raw, metrics, exec_ms)
}

async fn index_validity(pool: &sqlx::PgPool, name: &str) -> Option<(bool, bool, bool)> {
    sqlx::query_as::<_, (bool, bool, bool)>(
        "SELECT i.indisvalid, i.indisready, i.indislive \
         FROM pg_index i \
         JOIN pg_class c ON c.oid = i.indexrelid \
         WHERE c.relname = $1",
    )
    .bind(name)
    .fetch_optional(pool)
    .await
    .expect("query pg_index validity")
}

async fn relation_size(pool: &sqlx::PgPool, name: &str) -> i64 {
    sqlx::query_scalar("SELECT pg_relation_size($1::regclass)")
        .bind(name)
        .fetch_one(pool)
        .await
        .expect("query pg_relation_size")
}

/// Live PostgreSQL verification of snapshot equivalence, two-statement concurrent v1 insert
/// interleaving, NULL-v1 negative control, duplicate inputs, pure v2, hybrids under either name,
/// and non-unique full 32-byte v2 lookup vs 20-byte prefix lookup under the real `dht_crawler` role.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL"]
async fn sparse_indexes_match_full_indexes_across_all_identity_shapes_and_interleavings() {
    let database = Database::copy("sparse_equiv").await;

    let v1_only = hash20("sparse-v1-only");
    let v2_only_full = hash32("sparse-v2-only");
    let v2_only = InfoHash::from_slice(&v2_only_full[..20]).expect("20 bytes");
    // Same 20-byte prefix as v2_only, different 12-byte suffix!
    let mut v2_same_prefix_other_suffix = v2_only_full;
    v2_same_prefix_other_suffix[31] ^= 0xff;

    let hybrid_a_v1 = hash20("sparse-hybrid-a-v1");
    let hybrid_a_v2_full = hash32("sparse-hybrid-a-v2");
    let hybrid_a_v2 = InfoHash::from_slice(&hybrid_a_v2_full[..20]).expect("20 bytes");

    let hybrid_b_v1 = hash20("sparse-hybrid-b-v1");
    let hybrid_b_v2_full = hash32("sparse-hybrid-b-v2");
    let hybrid_b_v2 = InfoHash::from_slice(&hybrid_b_v2_full[..20]).expect("20 bytes");

    // Second row sharing hybrid_a_v2_full (two crawlers racing on a hybrid torrent).
    let hybrid_a_dup_pk = hash20("sparse-hybrid-a-dup-pk");
    let null_v1_legacy = hash20("sparse-null-v1-legacy");
    let unknown = hash20("sparse-unknown");

    for (pk, v1, v2, version, name) in [
        (v1_only, Some(v1_only), None, 1_i16, "pure v1"),
        (
            v2_only,
            None,
            Some(v2_only_full.as_slice()),
            2_i16,
            "pure v2",
        ),
        (
            hybrid_a_v1,
            Some(hybrid_a_v1),
            Some(hybrid_a_v2_full.as_slice()),
            2_i16,
            "hybrid under v1",
        ),
        (
            hybrid_a_dup_pk,
            None,
            Some(hybrid_a_v2_full.as_slice()),
            2_i16,
            "duplicate v2 row",
        ),
        (
            hybrid_b_v2,
            Some(hybrid_b_v1),
            Some(hybrid_b_v2_full.as_slice()),
            2_i16,
            "hybrid under v2",
        ),
        (null_v1_legacy, None, None, 1_i16, "legacy null v1"),
    ] {
        sqlx::query(
            "INSERT INTO torrents (info_hash, info_hash_v1, info_hash_v2, meta_version, \
               name, size, private, files_status, created_at, updated_at) \
             VALUES ($1, $2, $3, $4, $5, 1, false, 'single', now(), now())",
        )
        .bind(pk.as_bytes().as_slice())
        .bind(v1.map(|h| h.as_bytes().to_vec()))
        .bind(v2)
        .bind(version)
        .bind(name)
        .execute(&database.pool)
        .await
        .expect("insert fixture row");
    }

    // Build sparse partial indexes CONCURRENTLY alongside existing indexes.
    for ddl in [CREATE_SPARSE_V1_INDEX, CREATE_SPARSE_V2_INDEX] {
        sqlx::raw_sql(ddl)
            .execute(&database.pool)
            .await
            .expect("create sparse index");
    }

    let asked = vec![
        v1_only,
        v1_only,
        v2_only,
        hybrid_a_v2,
        hybrid_a_v2,
        hybrid_b_v1,
        hybrid_b_v1,
        null_v1_legacy,
        unknown,
        unknown,
    ];
    let full_res = run_hash_query(&database.crawler_pool, FULL_OTHER_HASH_SQL, &asked).await;
    let sparse_res = run_hash_query(&database.crawler_pool, SPARSE_OTHER_HASH_SQL, &asked).await;
    let expected: HashSet<_> = [v1_only, v2_only, hybrid_a_v2, hybrid_b_v1].into();
    assert_eq!(full_res, expected);
    assert_eq!(
        sparse_res, full_res,
        "sparse three-branch query must equal full query across all identity shapes"
    );

    // Negative control 2 on live PostgreSQL: assuming primary implies v1 falsely returns null_v1_legacy.
    let broken_null_res = run_hash_query(
        &database.crawler_pool,
        BROKEN_ASSUME_PRIMARY_IS_V1_SQL,
        &[null_v1_legacy],
    )
    .await;
    assert_eq!(
        broken_null_res,
        HashSet::from([null_v1_legacy]),
        "broken primary-implies-v1 must falsely hit NULL-v1 row"
    );
    assert!(
        run_hash_query(
            &database.crawler_pool,
            SPARSE_OTHER_HASH_SQL,
            &[null_v1_legacy]
        )
        .await
        .is_empty(),
        "sparse three-branch must NOT match NULL-v1 row"
    );

    // Two-statement concurrent pure-v1 insert interleaving (READ COMMITTED):
    // 1. Statement 1 (`lookup`) misses `concurrent_v1`.
    let concurrent_v1 = hash20("sparse-concurrent-v1");
    let triage_lookup = PgDhtTorrentTriageLookup::new(database.crawler_pool.clone());
    let stmt1 = triage_lookup
        .lookup(&[concurrent_v1])
        .await
        .expect("statement 1 lookup");
    assert!(stmt1.is_empty(), "statement 1 must miss before insert");

    // 2. Concurrent writer commits pure-v1 row before Statement 2 runs.
    sqlx::query(
        "INSERT INTO torrents (info_hash, info_hash_v1, info_hash_v2, meta_version, \
           name, size, private, files_status, created_at, updated_at) \
         VALUES ($1, $1, NULL, 1, 'concurrent v1', 1, false, 'single', now(), now())",
    )
    .bind(concurrent_v1.as_bytes().as_slice())
    .execute(&database.pool)
    .await
    .expect("concurrent pure-v1 insert");

    // 3. Statement 2 runs on the missed hash:
    let stmt2_full = run_hash_query(
        &database.crawler_pool,
        FULL_OTHER_HASH_SQL,
        &[concurrent_v1],
    )
    .await;
    let stmt2_sparse = run_hash_query(
        &database.crawler_pool,
        SPARSE_OTHER_HASH_SQL,
        &[concurrent_v1],
    )
    .await;
    let stmt2_broken_alias = run_hash_query(
        &database.crawler_pool,
        BROKEN_ALIAS_ONLY_SQL,
        &[concurrent_v1],
    )
    .await;
    assert_eq!(stmt2_full, HashSet::from([concurrent_v1]));
    assert_eq!(
        stmt2_sparse, stmt2_full,
        "sparse three-branch catches concurrent pure-v1 insert via primary self-v1 branch"
    );
    assert!(
        stmt2_broken_alias.is_empty(),
        "broken alias-only query misses concurrent pure-v1 insert after primary miss"
    );

    // Drop old full indexes and verify non-unique full 32-byte v2 lookup + prefix distinction
    // continue to work cleanly on the partial v2 index.
    for ddl in [
        "DROP INDEX CONCURRENTLY torrents_info_hash_v1_idx",
        "DROP INDEX CONCURRENTLY torrents_info_hash_v2_idx",
    ] {
        sqlx::raw_sql(ddl)
            .execute(&database.pool)
            .await
            .expect("drop full index on disposable copy");
    }

    // Exact SQL used by `PgDhtTorrentV2Lookup`:
    let full_v2_rows = sqlx::query(
        "SELECT torrents.info_hash, torrents.info_hash_v2 FROM torrents \
         WHERE torrents.info_hash_v2 = ANY($1::bytea[])",
    )
    .bind(vec![
        hybrid_a_v2_full.to_vec(),
        v2_same_prefix_other_suffix.to_vec(),
    ])
    .fetch_all(&database.crawler_pool)
    .await
    .expect("full 32-byte v2 lookup");
    let matched_pks: HashSet<_> = full_v2_rows
        .iter()
        .map(|row| {
            let pk: Vec<u8> = row.try_get("info_hash").expect("info_hash");
            let v2: Vec<u8> = row.try_get("info_hash_v2").expect("info_hash_v2");
            assert_eq!(v2.as_slice(), hybrid_a_v2_full.as_slice());
            InfoHash::from_slice(&pk).expect("20-byte pk")
        })
        .collect();
    assert_eq!(
        matched_pks,
        HashSet::from([hybrid_a_v1, hybrid_a_dup_pk]),
        "non-unique partial v2 index must return both rows for hybrid_a_v2_full and none for different 12-byte suffix"
    );
    assert_eq!(
        run_hash_query(&database.crawler_pool, SPARSE_OTHER_HASH_SQL, &asked).await,
        expected
    );

    database.drop().await;
}

/// Disposable PostgreSQL benchmark comparing full vs sparse secondary indexes across multiple
/// batch sizes: prepared generic plans (`EXPLAIN (ANALYZE, BUFFERS, WAL, FORMAT JSON)`), index
/// sizes (`pg_relation_size`), heap fetches, shared buffer hits/reads, WAL bytes, and batch
/// latency.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL"]
async fn sparse_index_benchmark_compares_prepared_plans_sizes_heap_fetches_and_wal() {
    let database = Database::copy("sparse_bench").await;

    // Skewed realistic distribution (50,000 rows):
    // - 99.0% pure v1 (info_hash_v1 = info_hash, info_hash_v2 IS NULL)
    // - 0.50% hybrid saved under v1 (i % 200 == 0)
    // - 0.25% hybrid saved under v2 with genuine v1 alias (i % 400 == 1)
    // - 0.25% pure v2 with NULL info_hash_v1 (i % 400 == 2)
    let total_rows = 50_000_i32;
    sqlx::query(
        "INSERT INTO torrents (info_hash, info_hash_v1, info_hash_v2, meta_version, \
           name, size, private, files_status, created_at, updated_at) \
         SELECT \
           CASE \
             WHEN i % 400 IN (1, 2) THEN substring(v2_full FROM 1 FOR 20) \
             ELSE v1_hash \
           END AS info_hash, \
           CASE \
             WHEN i % 400 = 2 THEN NULL \
             ELSE v1_hash \
           END AS info_hash_v1, \
           CASE \
             WHEN i % 200 = 0 OR i % 400 IN (1, 2) THEN v2_full \
             ELSE NULL \
           END AS info_hash_v2, \
           CASE \
             WHEN i % 200 = 0 OR i % 400 IN (1, 2) THEN 2 \
             ELSE 1 \
           END AS meta_version, \
           'torrent ' || i, i, false, 'single', now(), now() \
         FROM generate_series(1, $1) AS i, \
           LATERAL (SELECT substring(sha256(('v1:' || i)::bytea) FROM 1 FOR 20) AS v1_hash, \
                           sha256(('v2:' || i)::bytea) AS v2_full) AS h",
    )
    .bind(total_rows)
    .execute(&database.pool)
    .await
    .expect("seed benchmark rows");

    sqlx::raw_sql("VACUUM ANALYZE torrents")
        .execute(&database.pool)
        .await
        .expect("vacuum analyze full");

    let full_v1_bytes = relation_size(&database.pool, "torrents_info_hash_v1_idx").await;
    let full_v2_bytes = relation_size(&database.pool, "torrents_info_hash_v2_idx").await;
    let full_total_bytes = full_v1_bytes + full_v2_bytes;

    let v1_of = |i: i32| hash20(&format!("v1:{i}"));
    let v2_prefix_of = |i: i32| hash20(&format!("v2:{i}"));

    let batch_sizes = [10_i32, 100_i32, 500_i32];
    let make_batch = |size: i32| -> Vec<InfoHash> {
        // Mix of unknown hashes + 1 pure v1 + 1 hybrid-under-v1 (asked by v2) + 1 hybrid-under-v2 (asked by v1 alias) + 1 pure v2
        let mut hashes: Vec<_> = (total_rows + 1..=total_rows + (size - 4))
            .map(v1_of)
            .collect();
        hashes.extend([v1_of(7), v2_prefix_of(200), v1_of(401), v2_prefix_of(402)]);
        hashes
    };
    let expected_hits: HashSet<_> =
        [v1_of(7), v2_prefix_of(200), v1_of(401), v2_prefix_of(402)].into();

    let mut crawler_conn = PgConnection::connect_with(&database.crawler_options)
        .await
        .expect("connect crawler for full benchmark");
    let mut full_results = Vec::new();
    for size in batch_sizes {
        let batch = make_batch(size);
        let found = run_hash_query(&database.crawler_pool, FULL_OTHER_HASH_SQL, &batch).await;
        assert_eq!(found, expected_hits);
        let (_, metrics, exec_ms) = explain_prepared_generic(
            &mut crawler_conn,
            "full_other_hash",
            FULL_OTHER_HASH_SQL,
            &batch,
        )
        .await;
        assert_eq!(
            metrics.seq_scans_on_torrents, 0,
            "full prepared generic plan must not seq-scan torrents (batch={size})"
        );
        full_results.push(json!({
            "batch_size": size,
            "exec_ms": exec_ms,
            "heap_fetches": metrics.heap_fetches,
            "shared_hit_blocks": metrics.shared_hit_blocks,
            "shared_read_blocks": metrics.shared_read_blocks,
            "wal_bytes": metrics.wal_bytes,
            "indexes_used": metrics.indexes_used,
        }));
    }
    drop(crawler_conn);

    // Swap to sparse partial indexes on this disposable copy.
    for ddl in [
        CREATE_SPARSE_V1_INDEX,
        CREATE_SPARSE_V2_INDEX,
        "DROP INDEX CONCURRENTLY torrents_info_hash_v1_idx",
        "DROP INDEX CONCURRENTLY torrents_info_hash_v2_idx",
    ] {
        sqlx::raw_sql(ddl)
            .execute(&database.pool)
            .await
            .expect("swap to sparse indexes");
    }
    sqlx::raw_sql("VACUUM ANALYZE torrents")
        .execute(&database.pool)
        .await
        .expect("vacuum analyze sparse");

    let sparse_v1_bytes = relation_size(&database.pool, "torrents_info_hash_v1_alias_idx").await;
    let sparse_v2_bytes = relation_size(&database.pool, "torrents_info_hash_v2_partial_idx").await;
    let sparse_total_bytes = sparse_v1_bytes + sparse_v2_bytes;

    assert!(
        sparse_v1_bytes < full_v1_bytes,
        "partial v1 alias index ({sparse_v1_bytes} B) must be smaller than full v1 index ({full_v1_bytes} B)"
    );
    assert!(
        sparse_v2_bytes < full_v2_bytes,
        "partial v2 index ({sparse_v2_bytes} B) must be smaller than full v2 index ({full_v2_bytes} B)"
    );
    assert!(
        sparse_total_bytes * 10 < full_total_bytes,
        "combined sparse indexes ({sparse_total_bytes} B) should save >90% vs full ({full_total_bytes} B)"
    );

    let mut crawler_conn = PgConnection::connect_with(&database.crawler_options)
        .await
        .expect("connect crawler for sparse benchmark");
    let mut sparse_results = Vec::new();
    for size in batch_sizes {
        let batch = make_batch(size);
        let found = run_hash_query(&database.crawler_pool, SPARSE_OTHER_HASH_SQL, &batch).await;
        assert_eq!(found, expected_hits);
        let (_, metrics, exec_ms) = explain_prepared_generic(
            &mut crawler_conn,
            "sparse_other_hash",
            SPARSE_OTHER_HASH_SQL,
            &batch,
        )
        .await;
        assert_eq!(
            metrics.seq_scans_on_torrents, 0,
            "sparse prepared generic plan must not seq-scan torrents (batch={size})"
        );
        sparse_results.push(json!({
            "batch_size": size,
            "exec_ms": exec_ms,
            "heap_fetches": metrics.heap_fetches,
            "shared_hit_blocks": metrics.shared_hit_blocks,
            "shared_read_blocks": metrics.shared_read_blocks,
            "wal_bytes": metrics.wal_bytes,
            "indexes_used": metrics.indexes_used,
        }));
    }
    drop(crawler_conn);

    let summary = json!({
        "rows": total_rows,
        "full_index_bytes": {
            "v1": full_v1_bytes,
            "v2": full_v2_bytes,
            "total": full_total_bytes,
        },
        "sparse_index_bytes": {
            "v1_alias": sparse_v1_bytes,
            "v2_partial": sparse_v2_bytes,
            "total": sparse_total_bytes,
        },
        "savings_pct": 100.0 * (1.0 - (sparse_total_bytes as f64 / full_total_bytes as f64)),
        "full_plans": full_results,
        "sparse_plans": sparse_results,
    });
    println!("SPARSE_IDENTITY_BENCHMARK={summary}");

    database.drop().await;
}

/// Rehearses the full operational lifecycle on a disposable PostgreSQL copy:
/// 1. Failed `CREATE INDEX CONCURRENTLY` leaving an `INVALID` index (`indisvalid = false`).
/// 2. Demonstrating `CREATE INDEX CONCURRENTLY IF NOT EXISTS` does NOT heal an invalid index.
/// 3. Self-healing `DROP INDEX CONCURRENTLY IF EXISTS` + valid rebuild + catalog check.
/// 4. Verification under `dht_crawler` role + full rollback to baseline full indexes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL"]
async fn sparse_index_rehearses_concurrent_build_failure_invalid_index_and_rollback() {
    let database = Database::copy("sparse_rehearsal").await;

    // Seed two rows sharing the same info_hash_v2 (which happens when two crawlers race on a hybrid)
    // plus a genuine alias hybrid row.
    let shared_v2 = hash32("rehearsal-shared-v2");
    let pk1 = hash20("rehearsal-pk1");
    let pk2 = hash20("rehearsal-pk2");
    let alias_v1 = hash20("rehearsal-alias-v1");
    let alias_v2_full = hash32("rehearsal-alias-v2");
    let alias_v2_pk = InfoHash::from_slice(&alias_v2_full[..20]).expect("20 bytes");

    for (pk, v1, v2) in [
        (pk1, Some(pk1), Some(shared_v2.as_slice())),
        (pk2, None, Some(shared_v2.as_slice())),
        (alias_v2_pk, Some(alias_v1), Some(alias_v2_full.as_slice())),
    ] {
        sqlx::query(
            "INSERT INTO torrents (info_hash, info_hash_v1, info_hash_v2, meta_version, \
               name, size, private, files_status, created_at, updated_at) \
             VALUES ($1, $2, $3, 2, 'rehearsal', 1, false, 'single', now(), now())",
        )
        .bind(pk.as_bytes().as_slice())
        .bind(v1.map(|h| h.as_bytes().to_vec()))
        .bind(v2)
        .execute(&database.pool)
        .await
        .expect("seed rehearsal row");
    }

    // Step 1: Trigger a real concurrent index build failure (attempting a UNIQUE concurrent
    // build over duplicate info_hash_v2 values leaves an INVALID index in pg_index!).
    let failed = sqlx::raw_sql(
        "CREATE UNIQUE INDEX CONCURRENTLY torrents_info_hash_v2_partial_idx \
         ON torrents (info_hash_v2) WHERE info_hash_v2 IS NOT NULL",
    )
    .execute(&database.pool)
    .await;
    assert!(
        failed.is_err(),
        "concurrent unique build over duplicate info_hash_v2 must fail"
    );
    let state = index_validity(&database.pool, "torrents_info_hash_v2_partial_idx")
        .await
        .expect("failed concurrent build must leave a catalog entry behind");
    assert!(
        !state.0,
        "failed concurrent build must leave indisvalid = false, got {state:?}"
    );

    // Step 2: Prove `CREATE INDEX CONCURRENTLY IF NOT EXISTS` does NOT heal the INVALID index!
    sqlx::raw_sql(
        "CREATE INDEX CONCURRENTLY IF NOT EXISTS torrents_info_hash_v2_partial_idx \
         ON torrents (info_hash_v2) WHERE info_hash_v2 IS NOT NULL",
    )
    .execute(&database.pool)
    .await
    .expect("IF NOT EXISTS succeeds as a no-op");
    let still_invalid = index_validity(&database.pool, "torrents_info_hash_v2_partial_idx")
        .await
        .expect("index still present");
    assert!(
        !still_invalid.0,
        "IF NOT EXISTS must leave the INVALID index broken until explicitly dropped"
    );

    // Step 3: Self-healing cleanup (`DROP INDEX CONCURRENTLY IF EXISTS`) + valid rebuild of both sparse indexes.
    for ddl in [
        "DROP INDEX CONCURRENTLY IF EXISTS torrents_info_hash_v2_partial_idx",
        "DROP INDEX CONCURRENTLY IF EXISTS torrents_info_hash_v1_alias_idx",
        CREATE_SPARSE_V1_INDEX,
        CREATE_SPARSE_V2_INDEX,
    ] {
        sqlx::raw_sql(ddl)
            .execute(&database.pool)
            .await
            .expect("rebuild valid sparse indexes");
    }
    for idx in [
        "torrents_info_hash_v1_alias_idx",
        "torrents_info_hash_v2_partial_idx",
    ] {
        assert_eq!(
            index_validity(&database.pool, idx).await,
            Some((true, true, true)),
            "{idx} must be valid, ready, and live after rebuild"
        );
    }

    // Step 4: Drop full indexes, verify queries under crawler role, then rehearse full rollback.
    for ddl in [
        "DROP INDEX CONCURRENTLY torrents_info_hash_v1_idx",
        "DROP INDEX CONCURRENTLY torrents_info_hash_v2_idx",
    ] {
        sqlx::raw_sql(ddl)
            .execute(&database.pool)
            .await
            .expect("drop full indexes after verifying sparse indexes");
    }
    let shared_v2_prefix = InfoHash::from_slice(&shared_v2[..20]).expect("20 bytes");
    assert_eq!(
        run_hash_query(
            &database.crawler_pool,
            SPARSE_OTHER_HASH_SQL,
            &[pk1, alias_v1, shared_v2_prefix]
        )
        .await,
        HashSet::from([pk1, alias_v1, shared_v2_prefix])
    );

    // Rollback: recreate original full indexes CONCURRENTLY, verify valid, drop sparse indexes CONCURRENTLY.
    for ddl in [
        "DROP INDEX CONCURRENTLY IF EXISTS torrents_info_hash_v1_idx",
        "CREATE INDEX CONCURRENTLY torrents_info_hash_v1_idx ON torrents (info_hash_v1)",
        "DROP INDEX CONCURRENTLY IF EXISTS torrents_info_hash_v2_idx",
        "CREATE INDEX CONCURRENTLY torrents_info_hash_v2_idx ON torrents (info_hash_v2)",
    ] {
        sqlx::raw_sql(ddl)
            .execute(&database.pool)
            .await
            .expect("rollback rebuild full indexes");
    }
    for idx in ["torrents_info_hash_v1_idx", "torrents_info_hash_v2_idx"] {
        assert_eq!(
            index_validity(&database.pool, idx).await,
            Some((true, true, true)),
            "rolled-back {idx} must be valid, ready, and live"
        );
    }
    for ddl in [
        "DROP INDEX CONCURRENTLY torrents_info_hash_v1_alias_idx",
        "DROP INDEX CONCURRENTLY torrents_info_hash_v2_partial_idx",
    ] {
        sqlx::raw_sql(ddl)
            .execute(&database.pool)
            .await
            .expect("drop sparse indexes during rollback");
    }

    // Verify original production adapter works cleanly after rollback.
    let pool = PgPoolOptions::new()
        .max_connections(2)
        .connect_with(database.crawler_options.clone())
        .await
        .expect("connect crawler post-rollback");
    let lookup = PgDhtTorrentTriageLookup::new(pool.clone());
    assert_eq!(
        lookup
            .saved_under_other_hash(&[pk1, alias_v1, shared_v2_prefix])
            .await
            .expect("post-rollback saved_under_other_hash"),
        HashSet::from([pk1, alias_v1, shared_v2_prefix])
    );

    pool.close().await;
    database.drop().await;
}
