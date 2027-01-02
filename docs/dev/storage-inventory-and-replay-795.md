# Storage Footprint Inventory & Disposable-Restore Replay Harness (#795)

Part of `#793` (storage layout optimization). Provides two offline commands in
`bitmagnet-rs/crates/bitmagnet-storage-bench` (`bitmagnet-storage-bench`):

1. **`inventory` (Command 1 — Read-only snapshot):** strictly read-only storage
   footprint and corpus distribution inventory with exact reconciliation (no
   double-counting of TOAST or `files_data` blobs).
2. **`benchmark` / `smoke` (Command 2 — Disposable restore):** fail-closed
   repeatable benchmark & deterministic synthetic smoke workload covering all 12
   required query classes, warm/cold phases, optional concurrent writes/deletes/
   catchup, blob-fallback decode metrics, and preserved
   `EXPLAIN (ANALYZE, BUFFERS, WAL, FORMAT JSON)` plans.

> **Safety policy:** Keep all experiments disposable or strictly read-only. Never
> mutate or drop production tables or indexes. Keep raw private queries and
> database dumps out of Git.

---

## 1. Command 1 — Read-Only Snapshot Storage Inventory

Connects using `bitmagnet_db::Reader::snapshot` (`BEGIN ISOLATION LEVEL REPEATABLE READ, READ ONLY`) and verifies `SHOW transaction_read_only = 'on'` before reading metadata.

```bash
cargo run -p bitmagnet-storage-bench -- inventory \
  --dsn "postgres://readonly@127.0.0.1:5432/bitmagnet_snapshot" \
  --sidecar-dir parquet=/path/to/parquet \
  --sidecar-dir pathsearch=/path/to/pathsearch \
  --search-backend postgres \
  --search-backend parquet \
  --out /tmp/storage-inventory.json
```

### Exact Non-Overlapping PostgreSQL Reconciliation

PostgreSQL's size functions overlap if summed carelessly (`pg_table_size` includes TOAST heap + TOAST index; `pg_relation_size(oid)` omits FSM/VM forks; `torrents.files_data` already lives inside `torrents`'s heap + TOAST). `bitmagnet-storage-bench` enforces four exact invariants per table and across the full deployment:

1. `heap_bytes == heap_main_bytes + heap_aux_forks_bytes`
   where `heap_bytes = pg_table_size(oid) - pg_total_relation_size(reltoastrelid)`.
2. `toast_bytes == toast_heap_bytes + toast_index_bytes`
   where `toast_bytes = pg_total_relation_size(reltoastrelid)`.
3. `indexes_bytes == sum(pg_total_relation_size(indexrelid))` (equals `pg_indexes_size(oid)` down to the byte, including index FSM/VM forks).
4. `table_total_bytes == heap_bytes + toast_bytes + indexes_bytes` (zero TOAST double-count).
5. `grand_total_bytes == postgres_inventoried_bytes + sidecar_total_bytes` — `corpus.blob_compressed_bytes.total_bytes` is reported as an informational subset of `torrents` storage and **never** added on top of `torrents.table_total_bytes`.

Every index record includes `pg_stat_user_indexes` counters (`idx_scan`, `idx_tup_read`, `idx_tup_fetch`), `stats_reset_at` + `observation_period_seconds`, mapped codebase callers, and the standing caution that **zero scans alone never justifies index deletion**.

---

## 2. Command 2 — Disposable-Restore Benchmark & Deterministic Smoke Workload

Refuses to run unless `--allow-disposable-dsn` is passed **and** the connected database is explicitly marked disposable (name marker such as `bench`/`smoke`/`disposable`/`restore`/`scratch`/`test`, `COMMENT ON DATABASE` containing `bitmagnet:disposable`, a `bitmagnet_disposable_marker` table, or explicit `--confirm-disposable-db <exact_db_name>`) **and** passes Goose migration/schema checks.

```bash
# Deterministic synthetic smoke workload (explicitly labeled "synthetic": true)
cargo run -p bitmagnet-storage-bench -- benchmark \
  --dsn "postgres://postgres:postgres@127.0.0.1:5432/bitmagnet_smoke" \
  --mode smoke \
  --allow-disposable-dsn \
  --seed 795 \
  --smoke-torrents 200 \
  --cold-runs 1 \
  --warm-runs 3 \
  --concurrent-writes \
  --explain-dir /tmp/explain-plans \
  --out /tmp/smoke-benchmark.json

# Replay against an existing disposable restore without overwriting corpus rows
cargo run -p bitmagnet-storage-bench -- benchmark \
  --dsn "postgres://postgres:postgres@127.0.0.1:5432/bitmagnet_restore" \
  --mode replay \
  --allow-disposable-dsn \
  --targets-file /tmp/sanitized-targets.json \
  --cold-runs 1 \
  --warm-runs 3 \
  --explain-dir /tmp/replay-explain \
  --out /tmp/replay-benchmark.json
```

### The 12 Required Query Classes (Fail-Closed)

Both `benchmark` and `validate` fail closed (non-zero exit) if any of the 12 classes is missing, has `0` samples, or has skipped runs:

1. `exact_id_lookup` — `info_hash`, alias `info_hash_v1` (`ANY($2::bytea[])`), and `info_hash_v2` (`ANY($3::bytea[])`)
2. `broad_term` — high-frequency keyword (`1080p`) on `torrent_contents.tsv`
3. `rare_term` — unique/low-frequency keyword (`zephyrus9941`) on `torrent_contents.tsv`
4. `cjk_search` — CJK characters (`東京物語`) across `torrent_contents` / `torrents.name`
5. `extension_only` — common (`.mkv`) and rare (`.vob`) extension filter via `torrents.extension` + `torrents.file_extensions @>`
6. `same_file_size_range` — extension + inclusive size range evaluated on the **same file** (with seeded cross-file false-positive trap verified as rejected)
7. `path_refinement` — path substring + extension refinement over decoded file lists
8. `common_term_zero_passing_category` — common term combined with a category returning 0 passing rows
9. `deep_ties` — deep pagination over tied `published_at` / `seeders` sort keys with deterministic `id` tie-breaker
10. `exact_and_estimated_counts` — `budgeted_count(...)` exact vs cost-gated planner estimate semantics
11. `fallback_query` — forced full `files_data` blob fetch + bounded decode recording `full_blob_fetches`, `bytes_decoded`, and `rejected_candidates`
12. `torznab_newest` — bounded newest-window Torznab ranking contract

---

## 3. Fail-Closed Validation & Historical Baseline Reconciliation

```bash
# Validate any emitted JSON report fail-closed
cargo run -p bitmagnet-storage-bench -- validate --kind inventory --input /tmp/storage-inventory.json
cargo run -p bitmagnet-storage-bench -- validate --kind benchmark --input /tmp/smoke-benchmark.json

# Compare a fresh snapshot against historical June 2026 deployment numbers
cargo run -p bitmagnet-storage-bench -- reconcile --input /tmp/storage-inventory.json --out /tmp/reconciled.json
```

### Historical vs Fresh Baseline Reference

Historical deployment figures below come from the June 2026 HEL1/FSN1 measurements (~16.97M multi-file torrents / ~857–879M file rows) and represent **different components of an earlier deployment**. Never subtract historical figures directly from a fresh snapshot without matching corpus size, migration head, and enabled components:

| Component                                     | Historical deployment figure (2026-06) | Source doc                                                                 | Fresh measurement provenance                                                                       |
| --------------------------------------------- | -------------------------------------: | -------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------- |
| `torrent_files` total                         | ~276 GB (119 GB heap + 157 GB indexes) | [`space-savings-vs-torrent-files.md`](./space-savings-vs-torrent-files.md) | `tables["torrent_files"].table_total_bytes` (`None` when retired)                                  |
| `torrents.files_data` compressed bytes        |          ~16 GB (14.5 GB RUN-2 corpus) | [`space-savings-vs-torrent-files.md`](./space-savings-vs-torrent-files.md) | `corpus.blob_compressed_bytes.total_bytes` (subset of `torrents` heap+TOAST; never double-counted) |
| `torrent_file_summary` total                  |                  ~3.3 GB (16.98M rows) | [`space-savings-vs-torrent-files.md`](./space-savings-vs-torrent-files.md) | `tables["torrent_file_summary"].table_total_bytes`                                                 |
| `torrents_file_extensions_idx` (JSONB GIN)    |                +119 MB (+0.8 MB TOAST) | [`fba1-jsonb-dropgate-results.md`](./fba1-jsonb-dropgate-results.md)       | `tables["torrents"].indexes["torrents_file_extensions_idx"].size_bytes`                            |
| DuckDB-on-Parquet sidecar                     |      3.86 GB slim / ~12.3 GB optimized | [`space-savings-vs-torrent-files.md`](./space-savings-vs-torrent-files.md) | `sidecars[kind="parquet"].total_bytes`                                                             |
| L3 per-torrent pathsearch index (`WithFreqs`) |    ~14.0 GiB keyed (13.32 GiB keyless) | [`space-savings-vs-torrent-files.md`](./space-savings-vs-torrent-files.md) | `sidecars[kind="pathsearch"].total_bytes`                                                          |

Synthetic smoke runs are always tagged `"synthetic": true` so they can never be mistaken for production snapshot measurements.
