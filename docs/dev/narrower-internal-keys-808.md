# Evaluation of Narrower Internal Keys Without Changing Public Identity (`#808`)

**Issue:** `dashed/bitmagnet#808` (part of `#793`, P2; depends on evidence from `#795`, `#801`, `#802`, `#803`, `#804`, `#805`)
**Decision:** **`defer`** — keep current natural keys (`BYTEA` 20-byte `info_hash` + composite `torrent_contents` identity) now; **reject** 32-bit (`i32`) surrogates; **do not adopt** cross-table 64-bit (`i64`) surrogates; optionally revisit single-table compact lossless `torrent_contents` key compaction (`K3`) **only** if disposable-restore measurements after `#801`/`#802`/`#804`/`#805` still exceed storage budgets.
**Scope:** Offline analytical modeling, formal verification (Lean 4 `slean`, Spock, native Everystate), and Ephyra differential & planted-mutation testing only. **No production DDL, schema migration, or destructive changes are authorized or executed here.**

---

## 1. Executive Summary & Decision Rationale

Issue `#808` poses a strict materiality gate: _advance narrower internal keys only if repeated key bytes remain material after simpler storage wins (`#801`, `#802`, `#804`, `#805`)_.

Evaluating five key representations across three corpus profiles (`pre801-legacy`, `post804-primary48m`, and `post804-compact20m`) produces four clear findings:

1. **Simpler wins (`#801`, `#802`, `#804`) already remove 78.2% of repeated key bytes without changing any key type.** Before `#801` retired `torrent_files` (~400M rows) and `#802`/`#804` retired `torrent_file_summary` and `torrents_torrent_sources_info_hash_idx`, key-related heap and B-tree footprint was **95.80 GiB**. After `#801`/`#802`/`#804`, it drops to **20.87 GiB** on the 48.04M-row `torrent_contents` corpus (and **11.71 GiB** on the 20M-row compact corpus).
2. **`K1_surrogate_i32` (`INT4` / `SERIAL`) is DISQUALIFIED.** In PostgreSQL, `INSERT ... ON CONFLICT DO NOTHING` still burns sequence values on conflicting DHT announcements. At 15M burns/day plus delete/recreate churn, signed `INT4` (`2,147,483,647`) exhausts in **~143.2 days**. Worse, PostgreSQL's 8-byte `MAXALIGN` pads single-column B-tree entries (`8 B header + 4 B int4 -> 16 B`) to the **exact same 16 bytes** as `INT8` (`8 B header + 8 B int8 -> 16 B`), yielding negligible physical benefit for catastrophic exhaustion risk.
3. **`K2_surrogate_i64` (`INT8` / `BIGSERIAL`) is strictly dominated by `K3_compact_lossless_content_key` after `#801`/`#802`/`#804`.** Charging `torrent_key_map` (`2.36 GiB` fixed overhead for heap + PK + `UNIQUE(info_hash)` on 17M rows), `K2` saves **8.21 GiB (9.33% of 88 GiB DB)** across **6 migrated tables**, requires **12.02 GiB** peak migration disk, adds **+0.85 ms** per 30-row search hydration page and **+1.45 ms** per 500-row crawler/scrape batch, and still cannot replace public `info_hash`/`id` in keyset tie-breaks or L2/L3 sidecars. On the 20M compact corpus, `K2` saves only **3.27 GiB (6.29%)**.
4. **`K3_compact_lossless_content_key` (zero mapping table, single-table scope) achieves higher savings at a fraction of the risk — and is still best deferred until post-`#804`/`#805` live restore benchmarks.** In `migrations/00001_init.sql:L190-214`, `torrent_contents` currently stores **both** a hex-expanded generated text `id` (`~58 B`, `torrent_contents_pkey`) **and** a second `UNIQUE (info_hash, content_type, content_source, content_id)` B-tree over the exact same four columns. Replacing that redundant pair with a single compact lossless binary key (`20 B raw info_hash + 1 B type tag + 1 B source tag + varint content_id`, averaging `27 B` vs `58 B`) saves **8.30 GiB (9.43%)** on 48.04M rows (**3.46 GiB / 6.65%** on 20M rows) in **1 table** with **0 mapping tables**, **0 sequence exhaustion**, and **+0.05 ms** pure CPU decode. Adding an `i64` cross-table surrogate on top of `K3` (`K4`) yields only **+2.29 GiB (+2.60%)** on 48M rows (**+0.58 GiB / +1.11%** on 20M rows), which does not justify 5 additional migrated tables, `+2.36 GiB` mapping overhead, extra join latency, and mixed-binary fencing risk.

---

## 2. Evidence Taxonomy (Strict Separation)

Following `docs/dev/rust-rewrite/assurance.md` and `#793`, every claim separates its evidence layer explicitly:

| Evidence Layer                             | Artifact / Owner                                                                                                           | What It Establishes                                                                                                                                                                                                                                                                                                                                                                 | What It Does **Not** Establish                                                                       |
| ------------------------------------------ | -------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------- |
| **Formal Proofs (Lean 4 `slean`)**         | `bitmagnet-lean/Bitmagnet/StorageOpt/InternalKeys.lean` (pinned `slean v4.36.0-slean.1.31.0`, 16 theorems, zero `sorry`)   | Unbounded injectivity of `encode(info_hash, 'hex')` and `torrent_contents.id`, unconditional round-trip & conflict preservation of `CompactContentKey`, monotonic delete/recreate stability, keyset order preservation, and 3 formal negative-control refutations.                                                                                                                  | Physical PostgreSQL disk size, page fillfactor, or live query latency.                               |
| **Bounded Migration Models (Spock)**       | `docs/dev/rust-rewrite/spec/internal_key_migration.spock` (7 models, 0 `spock lint` warnings)                              | Exhaustive exploration of interrupted backfill, stale cached mappings, mixed old/new binaries, concurrent delete/recreate, sequence exhaustion, dual reads, and rollback; all 5 planted-bug models refuted at shortest depth (4–7).                                                                                                                                                 | Unbounded scale beyond small finite domains (`H1`/`H2`, `C1`/`C2`) or physical disk I/O.             |
| **Bounded Migration Charts (Everystate)**  | `docs/dev/rust-rewrite/spec/internal_key_migration/InternalKeyMigration.tla` + 7 `.cfg` files + `view.py`                  | Independent TLA+ verification of the identical lifecycle, liveness property, and all 5 planted-bug invariants under native `everystate 0.4.6`.                                                                                                                                                                                                                                      | Live PostgreSQL locking/WAL behavior or network partitions.                                          |
| **Differential & Mutation Suite (Ephyra)** | `bitmagnet-rs/crates/bitmagnet-storage-bench/tests/internal_keys_eval_808.rs` (250 randomized histories + 7 control tests) | 100% observable equivalence (torrents, sources, tags, pieces, multi-classification contents, public IDs, keyset cursors, tie-break order) between natural, lossless `i64` surrogate, and compact stores; explicit rejection of lossy hash-only keys (even when row counts agree), surrogate tie-break ordering (even when counts & sets agree), surrogate reuse, and sequence wrap. | Live PostgreSQL planner plans or production `pg_relation_size` measurements.                         |
| **Analytical Cost & Alignment Model**      | `bitmagnet-rs/crates/bitmagnet-storage-bench/src/internal_keys.rs` (`bitmagnet-storage-bench internal-keys-eval`)          | Deterministic PostgreSQL tuple/B-tree alignment, mapping-table, peak-migration-disk, exhaustion-horizon, and latency-delta comparison parameterized from `#801`/`#802`/`#804`/`#805` corpus anchors.                                                                                                                                                                                | Direct physical measurements on a live disposable PostgreSQL restore (still pending before any DDL). |

---

## 3. Audited Schema Footprint of Natural Keys (Migrations `00001`–`00048`)

Every table and index storing `info_hash` (`BYTEA`, 21 B short varlena -> 24 B aligned next to 8-byte columns) or `torrent_contents.id` (`TEXT`, `~58 B` generated hex composite):

| Table                      | Natural Key / FK Columns                                                                                                                    | Key-Carrying Indexes                                                                                                             | Post-`#801`/`#802`/`#804` Status                                                                                  |
| -------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------- |
| `torrents`                 | `info_hash BYTEA PRIMARY KEY`                                                                                                               | `torrents_pkey (info_hash)`, `torrents_updated_at_info_hash_idx (updated_at, info_hash)`                                         | Active (~17.0M rows); public `info_hash` MUST remain addressable                                                  |
| `torrents_torrent_sources` | `info_hash BYTEA NOT NULL REFERENCES torrents ON DELETE CASCADE`                                                                            | Pre-`#804`: PK `(source, info_hash)` + `(info_hash)`. Post-`#804` P3: single PK `(info_hash, source)`                            | Active (~20.4M rows); `#804` P3 already eliminates duplicate secondary                                            |
| `torrent_contents`         | `id TEXT GENERATED ALWAYS AS (hex(info_hash):ct:cs:cid) STORED` + `info_hash BYTEA` + nullable `(content_type, content_source, content_id)` | `torrent_contents_pkey (id)`, `UNIQUE (info_hash, content_type, content_source, content_id)`, optional `(updated_at, info_hash)` | Active (~20M–48.04M rows); **largest remaining key repeater due to hex-expanded `id` + duplicate PK/UNIQUE pair** |
| `torrent_tags`             | `info_hash BYTEA NOT NULL REFERENCES torrents ON DELETE CASCADE`                                                                            | `torrent_tags_pkey (info_hash, name)`                                                                                            | Active (~3.4M rows)                                                                                               |
| `torrent_pieces`           | `info_hash BYTEA PRIMARY KEY REFERENCES torrents ON DELETE CASCADE`                                                                         | `torrent_pieces_pkey (info_hash)`                                                                                                | Active subset (~0.85M rows)                                                                                       |
| `torrent_hints`            | `info_hash BYTEA PRIMARY KEY REFERENCES torrents ON DELETE CASCADE`                                                                         | `torrent_hints_pkey (info_hash)`                                                                                                 | Active (~0.5M rows)                                                                                               |
| `torrent_file_summary`     | `info_hash BYTEA PRIMARY KEY REFERENCES torrents ON DELETE CASCADE`                                                                         | `torrent_file_summary_pkey (info_hash)`                                                                                          | ~16.96M rows pre-`#802`; **0 rows post-`#802`**                                                                   |
| `torrent_files`            | `info_hash BYTEA NOT NULL REFERENCES torrents ON DELETE CASCADE`                                                                            | `PK (info_hash, path)`, `UNIQUE (info_hash, index)`                                                                              | ~400M rows pre-`#801`; **0 rows post-`#801`**                                                                     |
| `deleted_torrents`         | `info_hash BYTEA PRIMARY KEY`                                                                                                               | `deleted_torrents_pkey (info_hash)`                                                                                              | Active L1/L2/L3 follow tombstone (~1.0M rows); must emit public hash                                              |
| External Sidecars (L2/L3)  | 20-byte `info_hash` in Parquet fact + Pathsearch index                                                                                      | Sidecar keyed lookups                                                                                                            | Active (~0.63 GiB across L2 + L3); public `info_hash` boundary                                                    |

_(Secondary identity columns `torrents.info_hash_v1` and `torrents.info_hash_v2` are distinct BitTorrent v1/v2 lookup keys owned by `#803` and are never replaceable by an internal surrogate PK.)_

---

## 4. Analytical Cost & Tradeoff Comparison

Reproduce all tables below deterministically via:

```bash
cd bitmagnet-rs
cargo run --locked -p bitmagnet-storage-bench --bin bitmagnet-storage-bench -- internal-keys-eval --profile pre801-legacy
cargo run --locked -p bitmagnet-storage-bench --bin bitmagnet-storage-bench -- internal-keys-eval --profile post804-primary48m
cargo run --locked -p bitmagnet-storage-bench --bin bitmagnet-storage-bench -- internal-keys-eval --profile post804-compact20m
```

### 4.1 Primary Scenario: Post-`#801`/`#802`/`#804` (`17M` Torrents, `48.04M` `torrent_contents`, `88 GiB` Ref DB)

| Candidate                          | Qualified? | Domain Keys (GiB) | Mapping Table (GiB) | Sidecar Keys (GiB) | **Total Key Footprint (GiB)** | **Net Savings (GiB / % DB)** | Peak Migration Disk (GiB) | Hydrate / Ingest Latency Delta | Reclassify Key Write (B) | Tables Migrated | Seq Exhaustion (`15M/day`) |
| ---------------------------------- | :--------: | ----------------: | ------------------: | -----------------: | ----------------------------: | ---------------------------: | ------------------------: | -----------------------------: | -----------------------: | --------------: | -------------------------: |
| `K0_natural_keys_baseline`         |    Yes     |             20.23 |                0.00 |               0.63 |                     **20.87** |             `0.00` (`0.00%`) |                      0.00 |             `+0.00 / +0.00 ms` |                      420 |               0 |                       None |
| `K1_surrogate_i32` (`INT4`)        |   **NO**   |              8.69 |                2.36 |               0.63 |                     **11.69** |           `+9.18` (`10.43%`) |                     11.06 |             `+0.85 / +1.45 ms` |                      260 |               6 |           **`143.2 days`** |
| `K2_surrogate_i64` (`INT8`)        |    Yes     |              9.66 |                2.36 |               0.63 |                     **12.66** |            `+8.21` (`9.33%`) |                     12.02 |             `+0.85 / +1.45 ms` |                      284 |               6 |             `6.15e11 days` |
| `K3_compact_lossless_content_key`  |    Yes     |             11.94 |            **0.00** |               0.63 |                     **12.57** |        **`+8.30` (`9.43%`)** |                  **7.39** |         **`+0.05 / +0.02 ms`** |                  **210** |           **1** |                   **None** |
| `K4_surrogate_i64_compact_content` |    Yes     |              7.28 |                2.36 |               0.63 |                     **10.28** |          `+10.59` (`12.03%`) |                      9.65 |             `+0.90 / +1.47 ms` |                      176 |               6 |             `6.15e11 days` |

### 4.2 Compact Deployment Scenario: Post-`#801`/`#802`/`#804` (`17M` Torrents, `20M` `torrent_contents`, `52 GiB` Ref DB)

| Candidate                          | Qualified? | Domain Keys (GiB) | Mapping Table (GiB) | Sidecar Keys (GiB) | **Total Key Footprint (GiB)** | **Net Savings (GiB / % DB)** | Peak Migration Disk (GiB) | Tables Migrated |
| ---------------------------------- | :--------: | ----------------: | ------------------: | -----------------: | ----------------------------: | ---------------------------: | ------------------------: | --------------: |
| `K0_natural_keys_baseline`         |    Yes     |             11.08 |                0.00 |               0.63 |                     **11.71** |             `0.00` (`0.00%`) |                      0.00 |               0 |
| `K1_surrogate_i32` (`INT4`)        |   **NO**   |              5.24 |                2.36 |               0.63 |                      **8.24** |            `+3.47` (`6.68%`) |                      7.61 |               6 |
| `K2_surrogate_i64` (`INT8`)        |    Yes     |              5.45 |                2.36 |               0.63 |                      **8.44** |            `+3.27` (`6.29%`) |                      7.81 |               6 |
| `K3_compact_lossless_content_key`  |    Yes     |              7.62 |            **0.00** |               0.63 |                      **8.26** |        **`+3.46` (`6.65%`)** |                  **3.08** |           **1** |
| `K4_surrogate_i64_compact_content` |    Yes     |              4.68 |                2.36 |               0.63 |                      **7.68** |            `+4.04` (`7.76%`) |                      7.04 |               6 |

### 4.3 Historical Reference: Pre-`#801`/`#802`/`#804` (`17M` Torrents, `400M` `torrent_files`, `148 GiB` Ref DB)

| Candidate                          | Qualified? | Domain Keys (GiB) | Mapping Table (GiB) | **Total Key Footprint (GiB)** | **Net Savings (GiB / % DB)** | Peak Migration Disk (GiB) | Tables Migrated |
| ---------------------------------- | :--------: | ----------------: | ------------------: | ----------------------------: | ---------------------------: | ------------------------: | --------------: |
| `K0_natural_keys_baseline`         |    Yes     |             95.17 |                0.00 |                     **95.80** |             `0.00` (`0.00%`) |                      0.00 |               0 |
| `K1_surrogate_i32` (`INT4`)        |   **NO**   |             50.81 |                2.36 |                     **53.81** |          `+41.99` (`28.37%`) |                     53.17 |               8 |
| `K2_surrogate_i64` (`INT8`)        |    Yes     |             60.32 |                2.36 |                     **63.32** |          `+32.48` (`21.95%`) |                     62.69 |               8 |
| `K3_compact_lossless_content_key`  |    Yes     |             86.87 |                0.00 |                     **87.50** |            `+8.30` (`5.61%`) |                      4.49 |               1 |
| `K4_surrogate_i64_compact_content` |    Yes     |             57.95 |                2.36 |                     **60.94** |          `+34.86` (`23.55%`) |                     60.31 |               8 |

### 4.4 Why `i32` Fails and Why `K3` Dominates `K2`

1. **PostgreSQL `MAXALIGN` erases most `i32` vs `i64` gains:** Every PostgreSQL B-tree `IndexTuple` starts with an 8-byte header and aligns to 8 bytes. Thus a single-column `INT4` B-tree entry (`8 + 4 = 12 B -> 16 B`) occupies the **exact same 16 bytes** as an `INT8` entry (`8 + 8 = 16 B`), and heap columns placed next to `BIGINT`/`TIMESTAMPTZ` incur 4 bytes of alignment padding unless two 4-byte columns are packed adjacent.
2. **PostgreSQL `ON CONFLICT` sequence burn exhausts `INT4` in months:** `INSERT INTO torrent_key_map (info_hash) VALUES (...) ON CONFLICT (info_hash) DO NOTHING` evaluates `nextval()` **before** conflict detection, burning sequence IDs on every duplicate DHT announcement (~15M/day -> **143.2 days** to `2^31 - 1`). Even avoiding `ON CONFLICT` via pre-select races under concurrent crawler workers.
3. **Why `K3` beats `K2` without touching `info_hash`:** On post-`#801`/`#802`/`#804` deployments, `torrent_contents` holds **~75% of all remaining key bytes** because `00001_init.sql:L190-214` duplicates the key in both hex-expanded `id` (`~58 B` + `torrent_contents_pkey`) and `UNIQUE (info_hash, content_type, content_source, content_id)`. Consolidating those two structures into a single compact lossless binary key (`20 B raw info_hash` prefix + 1 B `content_type` tag + 1 B `content_source` tag + varint `content_id`) eliminates the hex expansion and the duplicate B-tree in **one table** while keeping `info_hash` natural everywhere else.

---

## 5. Formal Verification & Negative-Control Results

### 5.1 Lean 4 (`slean v4.36.0-slean.1.31.0`) — 16 Unbounded Theorems

`bitmagnet-lean/Bitmagnet/StorageOpt/InternalKeys.lean` (compiled with `--wfail`, zero `sorry`, standard axioms only, registered in `docs/dev/rust-rewrite/spec/campaigns.txt`):

- **Identity & Round-Trip Preservation (13 theorems):**
  - `encodeHex_injective`: lowercase hex encoding of 20-byte `info_hash` is injective.
  - `publicContentId_injective`: generated `torrent_contents.id` (`hex:ct:cs:cid`) is strictly injective over all accepted identities satisfying `00001_init.sql:L216-217` `CHECK` constraints and delimiter-free components.
  - `compactKey_round_trip`, `compactKey_injective`, `compactKey_preserves_public_id`, `compactKey_preserves_conflict`, `compactKey_preserves_multi_classification`: unconditional lossless round-trip, uniqueness, public-ID recovery, `ON CONFLICT` equivalence, and multi-classification distinctness for ALL `TorrentContentKey` values (including nullable triplets and arbitrary strings).
  - `storeValid_empty`, `storeValid_round_trip`, `insertOrGet_preserves_valid`, `deleteHash_preserves_valid`, `delete_recreate_fresh_surrogate_id`: monotonic surrogate bijection invariant across insert, delete, and recreate — proving a recreated torrent strictly receives `newSid > oldSid` and never collides with any retired ID.
  - `compact_preserves_public_keyset_order`: `(score DESC, public_id ASC)` keyset cursor ordering is preserved identically through compact lossless encoding.
- **Negative-Control Theorems (3 theorems):**
  1. `hash_only_collapses_distinct_content_rows`: concrete witness of two accepted `torrent_contents` rows for the same `info_hash` (`movie/tmdb/603` vs `tv_show/tmdb/1399`) that remain distinct under `publicContentId` and `encodeCompactKey` yet collapse to the same hash-only key.
  2. `surrogate_order_breaks_public_tie_break`: concrete equal-score witness where `publicPrecedes r1 r2 = true` yet `surrogatePrecedes r1 r2 = false` once `r2` receives a lower surrogate ID than `r1`.
  3. `i32_sequence_exhausts_under_churn`: proves `nextSeqAfterBurns 1 i32Max > i32Max` while remaining `< i64Max`.

### 5.2 Bounded Migration Statechart (Spock + Native Everystate)

Both `docs/dev/rust-rewrite/spec/internal_key_migration.spock` (`spock 0.18.0`, **0 `spock lint` warnings**) and `docs/dev/rust-rewrite/spec/internal_key_migration/InternalKeyMigration.tla` (`everystate 0.4.6`, with reader view `view.py`) model interrupted/resumed backfill, stale cached mappings, mixed binaries under `#801` Gen-2 DB fencing, concurrent delete/recreate, multi-classification preservation, sequence exhaustion, dual reads, and clean rollback:

| Model / Config                       | Spock Outcome & States                             | Everystate Outcome & States             | Verified Property / Shortest Counterexample                                          |
| ------------------------------------ | -------------------------------------------------- | --------------------------------------- | ------------------------------------------------------------------------------------ |
| `migration_lifecycle`                | `ok` (`1,088` distinct states, depth `11`)         | `ok` (`1,674` distinct, depth `12`)     | All 6 safety invariants hold across full lifecycle                                   |
| `migration_progress`                 | `ok` (`84` distinct states, depth `8`)             | `ok` (`120` distinct, depth `9`)        | Liveness: reaches `InternalActive`, `RolledBack`, or fails closed on `seq_exhausted` |
| `bug_reuses_surrogate_after_delete`  | `invariant(State::no_surrogate_reuse)` (d=5)       | `invariant NoSurrogateReuse` (d=5)      | Backfill -> delete -> recreate reuses retired ID `1`                                 |
| `bug_hash_only_key_collapse`         | `invariant(State::no_hash_only_collapse)` (d=4)    | `invariant NoHashOnlyCollapse` (d=4)    | Second classification `(H1, C2)` collapses onto `(1, C1)`                            |
| `bug_stale_mapping_served_to_reader` | `invariant(State::no_stale_mapping_served)` (d=7)  | `invariant NoStaleMappingServed` (d=7)  | Reader caches `(1, H1)`, `H1` deleted, stale mapping served                          |
| `bug_sequence_wrap_collision`        | `invariant(State::no_sequence_wrap)` (d=4)         | `invariant NoSequenceWrap` (d=4)        | Exhausted sequence wraps to `1` and collides with `H1`                               |
| `bug_mixed_binary_bypass`            | `invariant(State::no_mixed_binary_mismatch)` (d=5) | `invariant NoMixedBinaryMismatch` (d=5) | Unfenced old binary writes `H2` in Gen 2 without mapping                             |

### 5.3 Ephyra Differential & Planted Mutation Suite (`internal_keys_eval_808.rs`)

- **Randomized Dual-Read Equivalence (`ephyra_dual_read_equivalence_across_lossless_surrogate_and_compact_keys`, seed `20270808`, 250 cases):** Drives insert, source/tag/piece writes, multi-classification `torrent_contents`, reclassification document replacement, delete, recreate, retired-surrogate stale-lookup checks, and keyset pagination with score ties simultaneously through natural, lossless `i64` surrogate, and compact lossless stores — asserting 100% observable equivalence and all 8 coverage labels.
- **Planted Negative Controls (all verified rejected):**
  1. `planted_lossy_hash_only_key_rejected_even_when_row_counts_agree` + Ephyra shrunk `planted_lossy_hash_only_ephyra` — constructs an exact `2 == 2` total-row-count tie while collapsing multi-classifications on `h1`; rejected with `torrent_contents mismatch`.
  2. `planted_surrogate_tie_break_order_rejected_even_when_counts_and_sets_agree` + Ephyra shrunk `planted_surrogate_tie_break_ephyra` — constructs an equal-score tie where row counts AND set membership agree 100%; rejected with `tie-break/cursor mismatch`.
  3. `planted_surrogate_id_reuse_across_delete_recreate_rejected` + Ephyra shrunk `planted_surrogate_reuse_ephyra` — rejects retired surrogate ID reuse on recreate.
  4. `planted_sequence_exhaustion_fails_closed_and_wrap_collides` — verifies honest allocator fails closed at ceiling while wrapping allocator corrupts live reverse lookup.

---

## 6. Remaining Assumptions & Future Online Transition Blueprint (`#801` / `#42`)

### Remaining Assumptions

1. **Analytical vs. physical disk sizing:** Tuple/index byte estimates use PostgreSQL's 8 KiB page, 70% B-tree leaf fillfactor, 90% heap fillfactor (80% for `torrents_torrent_sources`), and 8-byte `MAXALIGN` model. Real savings depend on actual `pg_relation_size`, `content_id` length distributions, and index bloat measured on a disposable production restore.
2. **Public contract immutability:** GraphQL, Torznab, REST APIs, L2 Parquet, and L3 Pathsearch continue to expose canonical 20-byte `info_hash` and `encode(info_hash, 'hex') || ':' || ct || ':' || cs || ':' || cid`.
3. **Crawler sequence burn rate:** `i32` exhaustion days scale inversely with `daily_sequence_burns`; even at 2M burns/day (`scaling_factor` minimal), `i32` still exhausts in `< 3` years.

### Future Online Transition Blueprint (If `K3` Is Ever Reopened)

Should disposable-restore measurements **after** `#801`, `#802`, `#804`, and `#805` still demonstrate storage pressure exceeding target disk budgets, **only single-table `K3` (`torrent_contents` compact lossless key)** warrants prototyping, following `#801` and `#42`:

1. **Gen 1 (`NaturalOnly -> DualWriteBackfill`):** Add nullable `content_key BYTEA` column to `torrent_contents` (zero table rewrite), deploy dual-writing binaries (populating `content_key` alongside existing columns), and run resumable batched backfill.
2. **Online index build (`#42`):** Create `CREATE UNIQUE INDEX CONCURRENTLY` on `torrent_contents (content_key)` without blocking writers; verify peak disk headroom before starting.
3. **Gen 2 (`DualReadVerify`, `#801` compatibility fence):** Advance DB compatibility generation so pre-Gen-2 binaries refuse startup/writes; enable dual reads comparing decoded `content_key` + derived public `id` against stored `id` across all search, keyset-cursor, and hydration paths.
4. **Reversible cutover & explicit rollback boundary:** Switch `torrent_contents` reads and `ON CONFLICT` arbitration to `content_key`, keeping rollback to Gen 1 open until full validation and verified backup pass prior to dropping legacy `torrent_contents_pkey (id)` and `UNIQUE (info_hash, content_type, content_source, content_id)`.
