# Who changes a torrent, and who asks for its job

A torrent gets its content from a `process_torrent` job. So whoever changes something that this job reads has to ask for one, in the same transaction. Otherwise a torrent can stay as it was classified before the change, and nobody looks for it. This is the guarantee [`every-change-asks`](assurance.md#every-change-asks), and part of [#252](https://github.com/dashed/bitmagnet/issues/252).

**What the job reads:** all columns of `torrents` (the list of files is in `files_data`), `torrent_hints`, and `torrents_torrent_sources`. It doesn't read `torrent_tags`, `torrent_files`, `torrent_file_summary` or `torrent_pieces`.

**How a program asks:** with the function `ensure_process_torrent_jobs` in PostgreSQL. In Go that is `queue.EnsureJobsAfterCommit`, in Rust `bitmagnet-queue`. An insert into `queue_jobs` isn't enough: an equal job may have read the torrent already, and still be running.

**How each writer is checked** on PostgreSQL

- Go's crawler: `TestATorrentWithoutItsJobIsNotSaved` lets each insert of a job fail. `TestPersistBlobDurabilityDualWriteAndBlobOnly` checks dual-write fallback consistency (legacy `torrent_files` rows, summary, consistent `torrents.file_extensions` JSONB projection, and same-tx `process_torrent` job) and blob-only atomic refusal when blob encoding fails.
- Go's importer: the drivers of [`import_stream.spock`](spec/import_stream.spock) have storage that writes everything but the job.
- Rust's crawler: the generated runs `crawler_saves` let the statement for any table fail, also the one for the jobs. `save_pg::blob_durability` checks dual-write fallback consistency, blob-only atomic refusal (preserving prior committed replacements and unaffected batch siblings), and a full save/classify/search/open lifecycle on a schema where `torrent_files` is absent (using `testdata/roles/dht_crawler_blob_only.sql`). Both crawlers separate write capability (`FileListWriteMode`: `dual_write` vs `blob_only`) from read flags.
- The Rust importer driver for [`import_saves.spock`](spec/import_saves.spock) reads back the torrents and their jobs after each step. The tests in `import_pg` check that changing a hint or source date also asks for a job. One test refuses every job insert, checks all five tables, then retries the same file and checks both job fingerprints.

### Extension backfill

Go's `blob-migration backfill-ext` repairs historical extension drift across stored file lists (`torrents.files_data`), the denormalized `torrents.file_extensions` JSONB column, and `torrent_file_summary` (`extensions`, `has_video`, `has_subtitle`, `has_audio`, and `compressed_bytes` for the compressed-byte cache). Each chunk updates rows guarded against concurrent `files_data` / `file_extensions` replacement and asks for `process_torrent` jobs in the same transaction in groups of up to 100 for every torrent whose `files_data` or `file_extensions` changed. It bumps `torrents.updated_at` only when `torrents.file_extensions` changes so L2 Tantivy and Parquet index followers re-index corrected facets/filters without churning unchanged rows. A dry run and an unchanged repeat write nothing and ask for nothing.

`TestBackfillExtensionsAsksForEveryChangedBlob` refuses the second job and checks that the first job and the repairs roll back. After a successful retry it checks both groups and their transaction. `TestBackfillExtensionsRejectsAStaleRead` replaces a file list after the scan. The transaction leaves the replacement intact and aborts the whole chunk. `TestBackfillExtensionsRepairsStaleProjectionsAndBumpsUpdatedAt` verifies stale blob `e`, stale JSONB `file_extensions`, stale summary extensions/flags/compressed bytes, `updated_at` refresh, and idempotency.

If a chunk fails, earlier commits stand. Rerunning the command checks the current blobs. Torrents repaired by an older version may still need `reprocess`. The command uses the queue function introduced by migration 38.

### Blob migration and live repair

Go's `blob-migration` queue handler (`internal/blobmigration/queue/handler.go`) migrates `torrent_files` rows into `torrents.files_data`, `torrents.file_extensions` and `torrent_file_summary`. Both chunk discovery and `readChunkFiles` select torrents with `torrents.files_data IS NULL`, so a torrent cleared by live repair is still picked up even though its summary row remains. Each chunk updates only rows whose `files_data IS NULL` (`RETURNING info_hash`), upserts summaries for that exact subset, and calls `queue.EnsureJobsAfterCommit` in the same transaction in groups of up to 100. An unchanged replay or stale chunk asks for nothing.

Go's optional live check (`internal/blobmigration/consistency/live_checker.go`, active only while `AllowTorrentFilesRepair()` is true, before drop-compatible reads) clears a mismatched `files_data` and `torrent_file_summary.compressed_bytes` to `NULL` in one transaction without scheduling a job: classifying right then would see a torrent without its files. Once Go's blob migration runs (or restarts after an interruption) and commits the repaired `files_data`, that final transaction schedules `process_torrent` for the exact affected torrents.

`TestBlobMigrationAsksForEveryChangedBlob` refuses the second `process_torrent` job and checks that the first job and all 101 blob and summary writes roll back, then retries and checks both jobs, their payloads and same-transaction `xmin`, followed by an unchanged replay. `TestBlobMigrationLiveRepairLifecycle` drives `LiveChecker.CheckOnce` through mismatch clearing (asserting zero premature jobs), interruption before final copy, restart with a forced enqueue failure, successful retry and unchanged replay. `TestBlobMigrationNegativeControls` demonstrates that an omitted enqueue, a second-transaction enqueue and a missing changed identity each fail the readback check for the intended reason.

## Changes without a job

These are all that there are. Each has a reason, or an end.

| Who | What it changes | What follows | Until when |
| --- | --- | --- | --- |
| The scrape, in both crawlers | Seeders and leechers | Content shows the counts from its last processing. The built-in workflow ignores them. A custom workflow can use stale counts until the next processing | On purpose. Each scrape would otherwise add a job |
| The scrape, in both crawlers | Clears only the old Go zero time from `torrents_torrent_sources.published_at` | Both zero and a missing date use the source's creation time. Other dates survive the scrape | As long as sources from before 0.8 remain |
| Go's live check of the blob migration | takes `files_data` (and `compressed_bytes`) away if it doesn't fit `torrent_files`, for the migration to write it again. Only with pre-DROP repair switched on | A job right then would see a torrent without files, so it intentionally asks for none. A crash or pause before the migration runs leaves `files_data` cleared until Go's blob migration commits the repaired blob together with its `process_torrent` job | Go's app is gone or `DropCompatibleReads` is on |

## Go

`TestEachPlaceThatWritesIsInTheInventory` counts what in each Go file may write to the database, which are calls by the names of their methods, and texts in SQL. It compares the numbers with this table. So a new one has to be written down here first.

| File | Places | What they change | Transaction | Job |
| --- | --- | --- | --- | --- |
| `internal/dhtcrawler/persist.go` | 7 | `torrents`, `torrent_files`, `torrent_file_summary`, sources, pieces. One place is the scrape | one for each batch. The scrape has its own | in the same transaction. If a job can't be made, nothing is saved. None for the scrape |
| `internal/importer/importer.go` | 4 | sources, `torrents` (new ones only), `torrent_hints`, `torrents_torrent_sources` | one for each group | in the same transaction |
| `internal/blobmigration/queue/handler.go` | 6 | `torrents.files_data`, `file_extensions`, the summary, its own progress and its next job | one for each chunk | in the same transaction, for each migrated or repaired torrent |
| `internal/blobmigration/extfix/extfix.go` | 4 | `torrents.files_data`, `torrents.file_extensions` (and `updated_at` when `file_extensions` changes), the summary (`extensions`, flags, `compressed_bytes`) | one for each chunk | in the same transaction, for each torrent whose `files_data` or `file_extensions` changed |
| `internal/blobmigration/consistency/live_checker.go` | 2 | `torrents.files_data` to nothing, the summary's `compressed_bytes` to nothing | one for each torrent | none on purpose (avoids classifying a cleared blob; the subsequent blob migration asks in its commit transaction) |
| `internal/blobmigration/consistency/verification_record.go` | 2 | advisory lock and `SHARE` table writer fence during cleanup revalidation (changes no rows) | cleanup's transaction | none, changes no torrent |
| `internal/blobmigration/consistency/compatibility_generation.go` | 1 | `key_values` entry for `schema_compatibility:torrent_files_generation` | caller's transaction | none, changes no torrent |
| `internal/blobmigration/bytesfill/bytesfill.go` | 2 | a number in the summary | one for each chunk | none, nobody reads it for the content |
| `internal/app/cmd/blobmigrationcmd/command.go` | 9 | the migration's jobs, progress and durable verification record. Drops `torrent_files` only when all gates pass | cleanup revalidates under its writer fence; verification record saved or invalidated in its own transaction | none |
| `internal/processor/persist.go` | 5 | saves content, associations and tags and queues any failed subset | one classified batch including any held deletion | one job for the failed subset in the same transaction, unless an equal job already exists |
| `internal/processor/batch/queue/handler.go` | 1 | the next chunk of a batch | together with the jobs of its pages | the pages, in the same transaction |
| `internal/blocking/manager.go` | 10 | deletes torrents, writes the filter of blocked ones, and limits its own session | its own | none, there is nothing left to read |
| `internal/blocking/classified.go` | 8 | transaction limits, deletion of held torrents, the filter lock, object and marks | the caller's classified batch | none for a deleted torrent |
| `internal/database/dao/torrent_tags.go` | 4 | tags, for the web UI | one for each request | none, the classifier doesn't read them |
| `internal/queue/ensure_jobs.go` | 1 | the function that asks for the job | the caller's | is one |
| `internal/queue/manager/enqueue_reprocess_torrents_batch.go` | 1 | a batch job. If somebody asks for it, `purge_jobs.go` empties the queue first | its own, together with the purge | is one. It changes no torrent |
| `internal/queue/manager/purge_jobs.go` | 4 | deletes jobs, if somebody asks for it, and limits how long that takes | its own, or that of the batch job | takes them away. A torrent whose job was deleted needs `reprocess` |
| `internal/queue/server/server.go` | 6 | job state, including `run_after` for a deferred claim, and removal of old jobs | the claim's transaction for a deferral | keeps the same job |
| `internal/gql/resolvers/mutation.resolvers.go` | 1 | tags, through `torrent_tags.go` | one for each request | none |
| `internal/app/cmd/reprocesscmd/command.go` | 1 | a batch job | none | is one. It changes no torrent |
| `internal/database/postgres/silence.go` | 1 | a setting of each new connection | none | none |
| `internal/database/query/query.go` | 1 | a setting for one read | the reader's | none |
| `internal/database/databasetest/databasetest.go` | 3 | databases for tests | none | none |
| `internal/protocol/dht/server/health_collector.go` | 2 | numbers in memory, not the database | none | none |

## Migrations

No function and no trigger in the database changes what a job reads. But a migration can do it while it runs, and then it has to ask for the jobs itself, or somebody has to run `reprocess` after it. The same test compares this table with the migrations.

| File | Places | What they change |
| --- | --- | --- |
| `migrations/00002_files_status.sql` | 2 | fills the new `files_status` from `single_file`, and back |
| `migrations/00014_content_types.sql` | 2 | names the type `book` in the hints `ebook`, and back |
| `migrations/00023_v2_infohash.sql` | 1 | fills the new `info_hash_v1` and `meta_version` |

## Rust

Here the patterns under `every-change-asks` in [`assurance.toml`](spec/assurance.toml) name the files, and CI refuses another one.

| File in `bitmagnet-rs/crates` | What it changes | Job |
| --- | --- | --- |
| `bitmagnet-dht-crawler/src/pg_torrent_batch_writer.rs` | `torrents`, `torrent_files`, `torrent_file_summary`, sources, pieces | in the same transaction |
| `bitmagnet-dht-crawler/src/pg_source_batch_writer.rs` | the scrape | none, on purpose |
| `bitmagnet-importer/src/rows.rs` | new torrents, sources, source dates and hints | in the same transaction |
| `bitmagnet-processor/src/persist.rs` | `content` and what belongs to it, `torrent_contents`, tags | none, this is the result of one. If a job is split, its parts are asked for in the same transaction |
| `bitmagnet-blocking/src/filter.rs`, `versions.rs` | deletes torrents, and writes the filter of blocked ones | none, there is nothing left to read |
| `bitmagnet-queue/src/producer_pg.rs`, `claim.rs`, `cleanup.rs`, `purge.rs` | jobs. The last two delete some | the function that asks for them is called in `producer_pg.rs` alone. A torrent whose job somebody purged needs `reprocess` |
| `bitmagnet-service/src/changes`, for the JSON API | tags. Deletes, purges and batch jobs go through the two crates above | none for tags, the classifier doesn't read them. A reprocess asks for jobs and changes no torrent |
| `bitmagnet-graphql/src/schema` | tags and jobs, as in Go | none. It goes with [#44](https://github.com/dashed/bitmagnet/issues/44) |
