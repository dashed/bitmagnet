# `torrent_files` Retirement Rehearsal & Consumer Inventory (`#801`)

Part of umbrella `#793`. Coordinates with `#794`, `#795`, `#798`, `#799`, `#800`,
`#41`, `#42`, `#59`, `#757`, and `#761`.

> **Safety Boundary:** This document and its accompanying specs/tests perform
> **NO live cleanup, NO production DDL, and NO production `DROP TABLE torrent_files`**.
> All physical table-removal rehearsals execute exclusively against dedicated
> sentinel-named disposable PostgreSQL databases (`bitmagnet_retirement_rehearsal`
> and `bitmagnet_retirement_restore`). Production `blob-migration cleanup`
> remains hard-disabled (`allowFinalRetirement = false`).

## 1. Audited Go & Rust Consumer Inventory

Every live Go and Rust consumer, writer, fallback query, parity/repair tool,
index follower, sidecar, deployable image generation, and PostgreSQL role
referencing `torrent_files` is enumerated below from the live codebase.

### 1.1 Production Readers & Fallback Queries

| Component                   | Language | Code Location                                                                                                                      | Access Pattern                                                                                                                                                          | Behavior at Gen 2 (`blob_only`) & Gen 3 (`retired`)                                                                                                                                                                                    |
| --------------------------- | -------- | ---------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Rust file browser           | Rust     | `bitmagnet-rs/crates/bitmagnet-service/src/catalog/stored_files.rs` (`TORRENT`, `ROWS`, `Packed::fetch`)                           | Checks `to_regclass('torrent_files') IS NOT NULL` and falls back to `SELECT ... FROM torrent_files` only when `allow_legacy_fallback` is true and `files_data IS NULL`. | `Catalog::with_drop_compatible_reads(true)` disables legacy fallback even while `torrent_files` exists (Gen 2); post-DROP (Gen 3), `has_rows` is `false` and reads serve purely from `files_data` / `single` metadata with zero panic. |
| Rust search extension SQL   | Rust     | `bitmagnet-rs/crates/bitmagnet-search-query/src/query.rs` (`file_extension_sql`, L1196–L1234) & `options.rs` (`SearchBuildConfig`) | Emits `torrents.file_extensions @> $n::jsonb` when `file_extensions_jsonb = true`; otherwise `EXISTS (SELECT 1 FROM torrent_files ...)`.                                | `Service::admit_compatibility` refuses startup on Gen 2/3 DBs if local flags leave `file_extensions_jsonb = false`.                                                                                                                    |
| Go file browser             | Go       | `internal/gql/gqlmodel/torrent_files.go` (`TorrentQuery.Files`, `filesFromBlob`)                                                   | Reads `torrents.files_data` in memory when `UseFileBrowserFromBlob()` is true; otherwise queries `torrent_files`.                                                       | `SEARCH_FEATURES_DROP_COMPATIBLE_READS=true` forces `filesFromBlob` and disables legacy fallback. Static allowlist guarded by `internal/database/search/no_legacy_read_static_test.go`.                                                |
| Go search extension SQL     | Go       | `internal/database/search/criteria_torrent_file_extension.go` (`TorrentFileExtensionCriteria`)                                     | Uses `torrents.file_extensions @> ?::jsonb` when `UseFileExtensionsJSONB()` is true; otherwise `EXISTS (torrent_files ...)`.                                            | Forced to JSONB mode when `DropCompatibleReads` is true; refused at Gen 2/3 if false.                                                                                                                                                  |
| Go torrent-content hydrator | Go       | `internal/database/search/hydrator_torrent_content_torrent.go` (`HydrateTorrentContentTorrentWithFiles`)                           | Optional GORM preload of `Torrent.Files` (`torrent_files`).                                                                                                             | Fails closed via `FeatureFlags.CheckLegacyTorrentFilesReadAllowed` when `DropCompatibleReads` is enabled.                                                                                                                              |
| Go file-count reader (L3)   | Go       | `internal/database/search/search_file_counts.go` (`FileCounts`)                                                                    | Reads `torrent_file_summary.file_count`, falling back to `torrents.files_count`.                                                                                        | Already 100% `torrent_files`-free.                                                                                                                                                                                                     |
| Rust Torznab & search-serve | Rust     | `bitmagnet-rs/crates/bitmagnet-torznab/src/lib.rs`, `bitmagnet-rs/crates/bitmagnet-search-serve/src/pg.rs`                         | Reads blobs and summaries only; `bitmagnet-search-serve/src/pg.rs` asserts `!sql.contains("torrent_files")`.                                                            | Already 100% `torrent_files`-free.                                                                                                                                                                                                     |

### 1.2 Production Writers

| Component                     | Language | Code Location                                                                                               | Access Pattern                                                                                                                              | Retirement Prerequisite                                                                                                                             |
| ----------------------------- | -------- | ----------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------- |
| Rust DHT crawler batch writer | Rust     | `bitmagnet-rs/crates/bitmagnet-dht-crawler/src/pg_torrent_batch_writer.rs` (`build_files_query`, L518–L535) | Dual-writes `INSERT INTO torrent_files ... ON CONFLICT DO NOTHING` alongside `torrents.files_data` and `torrent_file_summary`.              | Must drain and upgrade to Gen 2/3 blob-only writer before entering `blob_only`; Gen 1 dual-writers are refused by `admit_compatibility_generation`. |
| Go DHT crawler batch writer   | Go       | `internal/dhtcrawler/persist.go` (`persistTorrentBatch`, L159–L165)                                         | Dual-writes `torrent_files` via `TorrentFile.CreateInBatches(..., 100)` alongside `torrents.files_data` and `torrent_file_summary`.         | Must drain and upgrade/stop before entering `blob_only`; Gen 1 binaries are refused at Gen 2/3.                                                     |
| Schema init migration         | SQL      | `migrations/00001_init.sql`                                                                                 | Defines `torrent_files` with PK `(info_hash, path)`, unique `(info_hash, index)`, FK `ON DELETE CASCADE`, and generated column `extension`. | Untouched in production migrations; physical drop is rehearsed exclusively in disposable databases.                                                 |

### 1.3 Backfill, Repair, Verification & Storage Tooling

| Component                              | Language | Code Location                                                                                                                                            | Access Pattern                                                                                                                                                    | Lifecycle Role                                                                                                                                                       |
| -------------------------------------- | -------- | -------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Go blob migration worker               | Go       | `internal/blobmigration/queue/handler.go` (`readChunkFiles`, L265–L310)                                                                                  | Reads `torrent_files` for torrents with `files_data IS NULL`, writes `files_data`, `file_extensions`, and `torrent_file_summary` + `ensure_process_torrent_jobs`. | Pre-DROP Stage 2 (`backfill`) and pre-DROP repair only.                                                                                                              |
| Go live consistency checker            | Go       | `internal/blobmigration/consistency/live_checker.go` (`check`, `healTorrent`)                                                                            | Samples `torrent_files` vs `files_data` when `AllowTorrentFilesRepair()` is true; clears `files_data` + `compressed_bytes` for re-migration.                      | Switches automatically to `CheckRandomBlobsOnly` and disables blob-clearing repair when `DropCompatibleReads` is true (Gen 2+).                                      |
| Go full-corpus parity & cleanup gate   | Go       | `internal/blobmigration/consistency/checker.go`, `verification_record.go`, `compatibility_generation.go`, `internal/app/cmd/blobmigrationcmd/command.go` | Verifies eligibility, bidirectional parity, projections, corpus watermark, writer fence, and DB-visible compatibility generation.                                 | Authoritative Stage 3 (`full_comparison`), Stage 6 (`final_validation`), and fenced retirement gate. Production `cleanupCmd()` keeps `allowFinalRetirement = false`. |
| Go extension backfill                  | Go       | `internal/blobmigration/extfix/extfix.go`                                                                                                                | Rewrites stored blob `e` from path-derived extensions (`files_data` + `torrent_file_summary` only).                                                               | `torrent_files`-independent; safe post-DROP.                                                                                                                         |
| Rust L2 aggregate parity checker       | Rust     | `bitmagnet-rs/crates/bitmagnet-db/src/agg.rs` (`batch_torrent_files_ext_agg`), `bitmagnet-rs/crates/bitmagnet-parquet/src/verify.rs`                     | Compares blob-derived `(info_hash, extension, max_size)` against `torrent_files` aggregate.                                                                       | Pre-DROP Stage 3/4 parity tool (`bitmagnet-parquet verify`).                                                                                                         |
| Rust L2 dual-read shadow harness       | Rust     | `bitmagnet-rs/crates/bitmagnet-shadow/src/pg.rs` (`build`, `run`)                                                                                        | Mirrors `FileSearchService` gRPC queries as raw `torrent_files` SQL for shadow comparison.                                                                        | Pre-DROP Stage 4 (`shadow_reads`) tool only.                                                                                                                         |
| Rust storage footprint & bench harness | Rust     | `bitmagnet-rs/crates/bitmagnet-storage-bench/src/inventory.rs`, `reconcile.rs`, `schema.rs`                                                              | Dynamically detects `torrent_files` presence; measures overlap bytes if present or post-DROP footprint cleanly when absent.                                       | Supports both pre-DROP peak-overlap measurement and post-DROP verification.                                                                                          |

### 1.4 Index Followers & Sidecars

| Component                           | Language | Code Location                                                                                                    | Dependency on `torrent_files`                                                                             | Post-DROP & Drift Contract                                                                                                                                                                                                                                                                    |
| ----------------------------------- | -------- | ---------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Tantivy main & pathsearch followers | Rust     | `bitmagnet-rs/crates/bitmagnet-search/src/follow.rs`, `src/bin/backfill.rs`                                      | Reads `torrents.files_data`, `torrent_contents`, and `deleted_torrents` (zero `torrent_files` reads).     | Enforces `Follower::admit_compatibility`; watermark alone is insufficient across late MVCC commits, content-only updates, pruned tombstones, interrupted compaction, and stale generations — requires periodic reconciliation or fence-and-rebuild (`index_follow.spock`, `IndexFollow.tla`). |
| Parquet publisher / folder / layers | Rust     | `bitmagnet-rs/crates/bitmagnet-parquet/` (`parquet_publish.spock`, `parquet_fold.spock`, `parquet_layers.spock`) | Export/seal/delta/compact/fold/merge-base read `torrents.files_data` only (`verify.rs` is pre-DROP only). | Preserves atomic publish order, tombstones across folds, and bounded fold memory; interrupted compaction fences until rebuilt or completed.                                                                                                                                                   |
| FileSearch DuckDB sidecar           | Rust     | `bitmagnet-rs/crates/bitmagnet-filesearch/`                                                                      | Queries Parquet segments exported from `files_data` (zero PostgreSQL `torrent_files` reads).              | Serves file search & facets post-DROP.                                                                                                                                                                                                                                                        |

### 1.5 Deployable Binary Generations & PostgreSQL Role Permissions

#### Deployable Image Generations

| Binary Generation             | Capabilities                                                                                                                                                                                              | Permitted DB Generations                           | Behavior on Newer DB Generation                                                                                                                           |
| ----------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **Gen 1 (`LegacyDualWrite`)** | Reads/writes `torrent_files` directly; legacy extension `EXISTS` SQL and pre-DROP file browser fallback.                                                                                                  | Gen 1 (`dual_write` .. `shadow_reads`) only.       | **Refused (fail closed)** by `CheckBinaryCompatibility` / `admit_compatibility_generation` as soon as DB enters Gen 2 (`blob_only`) or Gen 3 (`retired`). |
| **Gen 2 (`BlobOnlyFence`)**   | Drop-compatible reads and blob-only writes (`files_data` + `file_extensions` + `torrent_file_summary`), still retains pre-DROP assumptions.                                                               | Gen 1 and Gen 2 (`blob_only`, `final_validation`). | **Refused (fail closed)** once DB crosses the rollback boundary into Gen 3 (`retired`).                                                                   |
| **Gen 3 (`Retired`)**         | Full blob-only read/write stack (`allow_legacy_fallback = false`, `file_extensions_jsonb = true`), handles both legacy upgrades (Gen 1) and deployments already lacking `torrent_files` (implicit Gen 3). | Gen 1, Gen 2, and Gen 3 (`retired`).               | Refused if a misconfigured/ignored local flag sets `drop_compatible_reads = false` on a Gen 2/3 database.                                                 |

#### PostgreSQL Role Permissions Audit

| Role File / CI Role                                              | Current `torrent_files` Grant                                                     | Required Change for Gen 2/3 Cutover                                                                                                                                    |
| ---------------------------------------------------------------- | --------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `bitmagnet-rs/crates/bitmagnet-api/rights.sql` (`bitmagnet_api`) | `GRANT SELECT ON torrent_files TO bitmagnet_api;` (L22)                           | Revoke `SELECT ON torrent_files` at Gen 2 (`blob_only`); grant `SELECT ON public.key_values` for startup compatibility admission; remove line at Gen 3.                |
| `testdata/roles/dht_crawler.sql` (`{runtime}`)                   | `GRANT INSERT ON public.torrent_files, public.torrent_pieces TO {runtime};` (L21) | Remove `public.torrent_files` grant when switching crawler to Gen 2/3 blob-only writer; grant `SELECT ON public.key_values` for startup/mutation compatibility checks. |
| `testdata/roles/process_torrent.sql`                             | None (zero `torrent_files` grants)                                                | Already clean for post-DROP; optionally grant `SELECT ON public.key_values` for startup admission.                                                                     |
| `testdata/roles/process_torrent_batch.sql`                       | None (zero `torrent_files` grants)                                                | Already clean for post-DROP.                                                                                                                                           |
| `testdata/roles/api_changes.sql`                                 | None (zero `torrent_files` grants)                                                | Already clean for post-DROP.                                                                                                                                           |
| `testdata/roles/api_import.sql`                                  | None (zero `torrent_files` grants)                                                | Already clean for post-DROP.                                                                                                                                           |
| `.github/workflows/rust.yml` (`bitmagnet_graphql_reader_ci`)     | `GRANT SELECT ON ... torrent_files ...` (L2223)                                   | Keep during Gen 1 parity tests; remove `torrent_files` grant once Gen 3 production cutover occurs.                                                                     |

## 2. Database-Visible Compatibility Generation Contract

Implemented identically in:

- **Go:** `internal/blobmigration/consistency/compatibility_generation.go` (wired
  into `internal/app/cmd/blobmigrationcmd/command.go` Gate 5)
- **Rust:** `bitmagnet-rs/crates/bitmagnet-db/src/compatibility.rs` (wired into
  `bitmagnet-service` `Service::admit_compatibility` + `Catalog::with_drop_compatible_reads`
  and `bitmagnet-search` `Follower::admit_compatibility`)

Contract rules:

1. **Single authoritative DB record:** Stored in `public.key_values` under key
   `schema_compatibility:torrent_files_generation` with `record_version = 1`,
   `generation` (`1 | 2 | 3`), `stage` (one of the 7 stages), `writers_drained`,
   `peak_overlap_checked`, and `backup_verified`.
2. **Paired with physical table presence (`to_regclass('public.torrent_files')`):**
   - No KV row + `torrent_files` exists → **implicit Gen 1 (`dual_write`)**
     (clean legacy upgrade path).
   - No KV row + `torrent_files` absent → **implicit Gen 3 (`retired`)**
     (clean path for deployments that already lack `torrent_files`).
   - KV row says Gen 1/2 while table is absent, OR KV row says Gen 3 while table
     exists → **`InconsistentState` (fail closed)**.
3. **Local flags alone cannot authorize or bypass:**
   - Setting local `SEARCH_FEATURES_DROP_COMPATIBLE_READS=true` + `--confirm`
     without advancing the DB-visible generation to Gen 2 (`final_validation`)
     fails cleanup Gate 5.
   - Setting local `SEARCH_FEATURES_DROP_COMPATIBLE_READS=false` against a
     Gen 2 or Gen 3 database fails startup and mutation admission (`LegacyAccessForbidden`).
4. **Revalidation at startup and mutation boundaries:** Older Gen 1 / Gen 2
   binaries fail closed at both startup (`admit_compatibility_generation`) and
   mutation boundaries (`check_mutation_compatibility`).

## 3. 7-Stage Lifecycle, Rollback Boundary & Peak-Overlap Capacity

```text
Stage 1: dual_write        (Gen 1, table present)
   |
   v
Stage 2: backfill          (Gen 1, table present)
   |
   v
Stage 3: full_comparison   (Gen 1, table present; CheckFullParity + L2 agg verify)
   |
   v
Stage 4: shadow_reads      (Gen 1, table present; bitmagnet-shadow + file browser parity)
   |  [drain all legacy torrent_files writers]
   v
Stage 5: blob_only         (Gen 2, table present; ZERO legacy reads/writes; Gen 1 refused)
   |  <-- pre-boundary rollback to shadow_reads / dual_write is PERMITTED here -->
   v
Stage 6: final_validation  (Gen 2, table present; writer-fenced full parity + peak-overlap + verified backup)
   |
===|=================== EXPLICIT ROLLBACK BOUNDARY ===================|===
   |  [writer-fenced DROP TABLE torrent_files + commit Gen 3 in same tx]
   v
Stage 7: retired           (Gen 3, table absent; Gen 1 & Gen 2 refused;
                            direct rollback FORBIDDEN -> restore from verified backup)
```

### Peak-Overlap Capacity Formula

Before entering `final_validation -> retired`, operators must verify storage
headroom for peak overlap:

```text
peak_overlap_bytes =
    pg_total_relation_size('public.torrent_files')
  + pg_total_relation_size('public.torrents')              -- includes TOAST for files_data
  + pg_total_relation_size('public.torrent_file_summary')
  + sidecar_bytes (Tantivy main + pathsearch + Parquet L2)
  + wal_and_vacuum_headroom
```

Net reclaimed bytes after physical drop and vacuum equal:

```text
net_bytes_reclaimed =
    peak_overlap_bytes
  - (post_drop_torrents_bytes + post_drop_summary_bytes + sidecar_bytes)
```

## 4. Formal & Empirical Verification Matrix

### 4.1 Retirement Lifecycle (`torrent_files_retirement`)

- **Spock:** `docs/dev/rust-rewrite/spec/torrent_files_retirement.spock` (9 models:
  `retirement_lifecycle`, `retirement_progress`, and 7 planted bug models:
  `bug_local_flag_bypass`, `bug_ignores_db_generation`, `bug_skips_writer_drain`,
  `bug_skips_final_validation`, `bug_skips_peak_overlap_check`,
  `bug_rollback_past_boundary`, `bug_never_retires`).
- **Native Everystate:** `docs/dev/rust-rewrite/spec/torrent_files_retirement/TorrentFilesRetirement.tla`
  - `view.py` + 9 `.cfg` files (exact state-count parity with Spock: 344 states
    for safety, 29 states for bounded progress).
- **Ephyra:** `bitmagnet-rs/crates/bitmagnet-search/tests/retirement_campaign.rs`
  (300 randomized 4–40 step histories + 5 planted negative-control mutations
  asserting exact refusal reasons).

### 4.2 Index Follower Reconciliation & Fence-and-Rebuild (`index_follow`)

- **Spock:** `docs/dev/rust-rewrite/spec/index_follow.spock` extended with 7 new
  models (`retirement_reconcile_and_fence` + 6 bug models) preserving all 33
  existing models and drivers unchanged.
- **Native Everystate:** `docs/dev/rust-rewrite/spec/index_follow/IndexFollow.tla`
  extended with 7 new `.cfg` files (`retirement_reconcile.cfg`,
  `bug_late_commit_watermark_only.cfg`, `bug_content_change_watermark_only.cfg`,
  `bug_pruned_tombstone_watermark_only.cfg`,
  `bug_interrupted_compaction_watermark_only.cfg`,
  `bug_stale_generation_watermark_only.cfg`, `bug_never_reconciles.cfg`),
  preserving all 7 existing `.cfg` files and `IndexFollowTrace.tla` unchanged.
- **Proved result:** A recent watermark alone is insufficient under late MVCC
  commits, delete/recreate, pruned tombstones, `content`-only metadata updates,
  interrupted compaction, and stale compatibility generations; soft drift
  requires periodic committed-state reconciliation and hard drift requires
  fence-and-rebuild.

### 4.3 Disposable PostgreSQL Rehearsal Suite

- **Rust:** `bitmagnet-rs/crates/bitmagnet-service/tests/torrent_files_retirement_pg.rs`
  (wired into CI `.github/workflows/rust.yml` `test-search-pg` on isolated
  sentinel databases `bitmagnet_retirement_rehearsal` and
  `bitmagnet_retirement_restore`). Exercises all 7 stages, pre-boundary rollback,
  physical `DROP TABLE torrent_files` in the disposable copy only, restart,
  old Gen 1 / Gen 2 refusal, post-drop ingest, classify, file browse
  (`stored_files.rs`), JSONB extension search (`bitmagnet-search-query`), delete,
  post-boundary restore verification, implicit already-retired DB handling, and
  deterministic `RETIREMENT_REHEARSAL_REPORT` JSON emission.
- **Go:** `internal/app/cmd/blobmigrationcmd/command_pg_test.go` (wired into CI
  `test-pg` via `TestBlobMigration`) verifies local-flag-only refusal, Gen 2
  DB-visible prerequisite, writer-fenced drop in disposable DB, and Gen 3
  old-binary refusal.

## 5. Remaining Assumptions & Uncovered Paths

1. **Production database size & lock-wait duration:** Disposable CI rehearsals
   validate functional correctness, zero legacy SQL, and exact byte accounting
   on synthetic corpora; production `VACUUM` / disk reclamation timing and
   actual WAL burst volume must still be measured on a full-size disposable
   restore snapshot using `bitmagnet-storage-bench` (`#795`).
2. **Role grant rollout order:** Runtime PostgreSQL roles (`bitmagnet_api`,
   `dht_crawler`) must receive `GRANT SELECT ON public.key_values` before
   enforcing startup `admit_compatibility_generation` in production pods, and
   `REVOKE ... ON public.torrent_files` during Stage 5 (`blob_only`) provides
   defense-in-depth at the database privilege layer.
3. **External out-of-repo scripts/dashboards:** Any ad-hoc operator SQL scripts,
   Grafana queries, or external cron jobs outside this repository that directly
   query `torrent_files` must be audited against PostgreSQL `pg_stat_statements`
   during Stage 5 (`blob_only`) before crossing the rollback boundary.
