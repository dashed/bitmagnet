-- Reproducible disposable-restore benchmark for dashed/bitmagnet#804.
--
-- DO NOT RUN AGAINST PRODUCTION. Run ONLY on a disposable database clone restored
-- from production or seeded with representative rows.
--
-- Captures:
--   1. Per-table heap + index bytes (`pg_relation_size`, `pg_indexes_size`)
--   2. Per-index bytes and `idx_scan` / `idx_tup_read` / `idx_tup_fetch`
--   3. Write amplification under steady scrape + import + delete churn:
--      - `n_tup_upd`, `n_tup_hot_upd` (HOT-update ratio!), `n_dead_tup`
--      - `pg_wal_lsn_diff(lsn_after, lsn_before)` in bytes
--      - `VACUUM (VERBOSE, ANALYZE) torrents_torrent_sources` wall-clock and reclaimed tuples
--   4. Query plans (`EXPLAIN (ANALYZE, BUFFERS)`) for critical readers before/after portfolio changes.

\timing on

-- ============================================================================
-- Section 1: Inventory & sizing snapshot (baseline P0)
-- ============================================================================
SELECT
    c.relname AS table_name,
    pg_size_pretty(pg_relation_size(c.oid)) AS heap_size,
    pg_size_pretty(pg_toast_relation_size(c.oid)) AS toast_size,
    pg_size_pretty(pg_indexes_size(c.oid)) AS indexes_size,
    pg_size_pretty(pg_total_relation_size(c.oid)) AS total_size,
    s.n_live_tup,
    s.n_dead_tup,
    s.n_tup_upd,
    s.n_tup_hot_upd
FROM pg_class c
JOIN pg_stat_user_tables s ON s.relid = c.oid
WHERE c.relname IN (
    'torrents',
    'torrents_torrent_sources',
    'torrent_contents',
    'torrent_file_summary'
)
ORDER BY pg_total_relation_size(c.oid) DESC;

SELECT
    t.relname AS table_name,
    i.relname AS index_name,
    am.amname AS method,
    ix.indisprimary AS is_pk,
    ix.indisunique AS is_unique,
    pg_relation_size(i.oid) AS index_bytes,
    pg_size_pretty(pg_relation_size(i.oid)) AS index_size,
    s.idx_scan,
    pg_get_indexdef(i.oid) AS definition
FROM pg_index ix
JOIN pg_class t ON t.oid = ix.indrelid
JOIN pg_class i ON i.oid = ix.indexrelid
JOIN pg_am am ON am.oid = i.relam
LEFT JOIN pg_stat_user_indexes s ON s.indexrelid = i.oid
WHERE t.relname IN (
    'torrents',
    'torrents_torrent_sources',
    'torrent_contents',
    'torrent_file_summary'
)
ORDER BY t.relname, pg_relation_size(i.oid) DESC;

-- ============================================================================
-- Section 2: Steady-churn scrape write-amplification probe (10,000 scrapes)
-- Run BEFORE and AFTER applying a candidate portfolio (P1 / P2 / P3) on a disposable restore.
-- ============================================================================
CREATE TEMP TABLE _bm804_metrics (
    phase text PRIMARY KEY,
    wal_lsn pg_lsn NOT NULL,
    n_tup_upd bigint NOT NULL,
    n_tup_hot_upd bigint NOT NULL,
    n_dead_tup bigint NOT NULL,
    table_bytes bigint NOT NULL,
    indexes_bytes bigint NOT NULL,
    captured_at timestamptz NOT NULL DEFAULT clock_timestamp()
);

-- Pick 10,000 existing DHT torrents deterministically for replay.
CREATE TEMP TABLE _bm804_sample AS
SELECT info_hash
FROM torrents_torrent_sources
WHERE source = 'dht'
ORDER BY info_hash
LIMIT 10000;

INSERT INTO _bm804_metrics (phase, wal_lsn, n_tup_upd, n_tup_hot_upd, n_dead_tup, table_bytes, indexes_bytes)
SELECT
    'before',
    pg_current_wal_lsn(),
    s.n_tup_upd,
    s.n_tup_hot_upd,
    s.n_dead_tup,
    pg_relation_size('torrents_torrent_sources'),
    pg_indexes_size('torrents_torrent_sources')
FROM pg_stat_user_tables s
WHERE s.relname = 'torrents_torrent_sources';

-- Replay the exact Rust pg_source_batch_writer.rs upsert SQL over 5 rounds of scrapes
-- (mix of changed counts and timestamp-only rescrapes).
DO $$
DECLARE
    round_no int;
BEGIN
    FOR round_no IN 1..5 LOOP
        INSERT INTO torrents_torrent_sources
            (source, info_hash, seeders, leechers, published_at, seen_count, created_at, updated_at)
        SELECT
            'dht',
            incoming.info_hash,
            CASE WHEN round_no % 2 = 0 THEN 10 ELSE 10 + round_no END,
            CASE WHEN round_no % 2 = 0 THEN 3 ELSE 3 + round_no END,
            NULL,
            1,
            CURRENT_TIMESTAMP,
            CURRENT_TIMESTAMP
        FROM _bm804_sample AS incoming
        WHERE EXISTS (
            SELECT FROM torrents WHERE torrents.info_hash = incoming.info_hash FOR KEY SHARE
        )
        ORDER BY incoming.info_hash
        ON CONFLICT (info_hash, source) DO UPDATE SET
            seeders = EXCLUDED.seeders,
            leechers = EXCLUDED.leechers,
            published_at = NULLIF(torrents_torrent_sources.published_at, TIMESTAMPTZ '0001-01-01 00:00:00+00'),
            updated_at = EXCLUDED.updated_at,
            seen_count = torrents_torrent_sources.seen_count + 1;
    END LOOP;
END
$$;

SELECT pg_stat_force_next_flush();

INSERT INTO _bm804_metrics (phase, wal_lsn, n_tup_upd, n_tup_hot_upd, n_dead_tup, table_bytes, indexes_bytes)
SELECT
    'after',
    pg_current_wal_lsn(),
    s.n_tup_upd,
    s.n_tup_hot_upd,
    s.n_dead_tup,
    pg_relation_size('torrents_torrent_sources'),
    pg_indexes_size('torrents_torrent_sources')
FROM pg_stat_user_tables s
WHERE s.relname = 'torrents_torrent_sources';

SELECT
    (a.n_tup_upd - b.n_tup_upd) AS heap_updates,
    (a.n_tup_hot_upd - b.n_tup_hot_upd) AS hot_updates,
    CASE
        WHEN (a.n_tup_upd - b.n_tup_upd) > 0
        THEN round(100.0 * (a.n_tup_hot_upd - b.n_tup_hot_upd) / (a.n_tup_upd - b.n_tup_upd), 2)
        ELSE 0
    END AS hot_update_pct,
    (a.n_dead_tup - b.n_dead_tup) AS dead_tuple_delta,
    pg_size_pretty(pg_wal_lsn_diff(a.wal_lsn, b.wal_lsn)) AS wal_generated,
    pg_size_pretty(a.indexes_bytes - b.indexes_bytes) AS index_growth,
    extract(epoch FROM (a.captured_at - b.captured_at)) AS elapsed_secs
FROM _bm804_metrics b
JOIN _bm804_metrics a ON b.phase = 'before' AND a.phase = 'after';

VACUUM (VERBOSE, ANALYZE) torrents_torrent_sources;

-- ============================================================================
-- Section 3: Critical read-plan checks (must remain index-backed under P1/P2/P3)
-- ============================================================================
EXPLAIN (ANALYZE, BUFFERS)
SELECT torrents.info_hash, torrents.files_status::text, torrents.files_count,
       s.seeders, s.leechers, s.updated_at
FROM torrents
LEFT JOIN torrents_torrent_sources s
  ON torrents.info_hash = s.info_hash AND s.source = 'dht'
WHERE torrents.info_hash = ANY(ARRAY(SELECT info_hash FROM _bm804_sample LIMIT 100));

EXPLAIN (ANALYZE, BUFFERS)
SELECT info_hash, updated_at::text
FROM torrents
WHERE updated_at > now() - interval '1 hour'
  AND updated_at <= now()
  AND (updated_at, info_hash) > ('-infinity'::timestamptz, ''::bytea)
  AND octet_length(info_hash) = 20
ORDER BY updated_at ASC, info_hash ASC
LIMIT 1000;

EXPLAIN (ANALYZE, BUFFERS)
SELECT id, info_hash
FROM torrent_contents
ORDER BY coalesce(seeders, -1) DESC, info_hash DESC, id DESC
LIMIT 50;

EXPLAIN (ANALYZE, BUFFERS)
SELECT id, info_hash
FROM torrent_contents
ORDER BY published_at DESC, info_hash DESC, id DESC
LIMIT 50;
