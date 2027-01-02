# `torrent_contents` Text & Metadata Storage, `ts_rank_cd` Preservation, and Deferred Hydration (`#805`)

**Issue:** `dashed/bitmagnet#805` (part of `#793`, P1; coordinated with `#804` and `#806`)
**Scope:** Offline formal verification, implementation conformance/mutation testing, deferred-hydration audit, and analytical storage cost modeling for `torrent_contents`. **No production DDL, index removal, table retirement, or experimental layout deployment is authorized or performed here.**

---

## 1. Evidence Taxonomy (Strict Separation)

Following `#793` and `docs/dev/rust-rewrite/assurance.md`, this work separates four distinct classes of evidence and never substitutes one for another:

| Evidence class                          | Artifact / Owner                                                                                                          | What it establishes                                                                                                                                                                            | What it does **not** establish                                                          |
| --------------------------------------- | ------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------- |
| **Formal equivalence proofs (Lean 4)**  | `bitmagnet-lean/Bitmagnet/StorageOpt/TextProjection.lean` (pinned `slean v4.36.0-slean.1.31.0`)                           | Unbounded preservation of lexeme weights (`A`/`B`/`C`/`D`), cross-field gaps, within-field adjacency, and exact `MAX_TSVECTOR_BYTES` prefix-cutoff; formal rejection of 3 unsound mutations.   | Physical disk size, PostgreSQL planner latency, or Go/Rust SQL wire parity.             |
| **Implementation conformance & checks** | `bitmagnet-processor` (`verification_805.rs`), `bitmagnet-search-query` (`deferred_hydration_805.rs`, `query.rs` metrics) | Real `writer_projection.rs` + `bitmagnet-fts` Ephyra property tests, 3 explicit text/ranking mutation controls, deferred `files_data` SQL/snapshot/fallback checks, and 3 hydration controls.  | Live PostgreSQL physical I/O or production row-width distributions.                     |
| **Cited physical measurements**         | `docs/dev/psx-campaign-RESULTS.md` (§D4), `docs/dev/space-savings-vs-torrent-files.md`                                    | Historical measurements on the ~48.04M-row `torrent_contents` / ~17M-torrent corpus (`ts_rank_cd` walls, `published_at`/`seeders` early-term latency, 14.5 GB `files_data`, 14.0 GiB sidecar). | Direct physical measurements of untested candidate DDL layouts (`C1`, `C2`, `C3a`/`b`). |
| **Analytical / synthetic cost model**   | `bitmagnet-processor` (`storage_model_805.rs`) + §5 tables below                                                          | Deterministic, reproducible byte/latency/write-amplification comparison parameterized from actual `writer_projection.rs` archetype `tsv` lengths and cited historical corpus anchors.          | Global optimality outside the specified search space or live production DDL evidence.   |

---

## 2. Authoritative Text Projection & `ts_rank_cd` Contract

### 2.1 Writer projection boundary

`bitmagnet-rs/crates/bitmagnet-processor/src/writer_projection.rs` (L139–L184) projects each `torrent_contents` row's `tsv` column from a base vector (empty for unattached rows; `content.tsv` carrying `A`/`B` weights for attached rows) in strict order:

1. **Metadata fields (weight `C`, unbounded):** `video_resolution` (stripped `V` prefix), `video_source`, `video_codec`, `video_3d` (emitting literal `"3D"` only for `V3D`/`V3DSBS`/`V3DOU`), `video_modifier`, `release_group`.
2. **Primary identity & title (weight `A`, unbounded):** `info_hash`, `classifier_input.name`.
3. **Reduced file paths (weight `D`, byte-budgeted):** `file_search_strings(classifier_input)` added via `Tsvector::add_texts_bounded` against remaining budget `MAX_TSVECTOR_BYTES - serialized_len` (`900,000` bytes). Each valid lexeme (`<= 2046` bytes) charges `lexeme.len() + 12`; the first valid lexeme exceeding remaining budget stops the scan immediately (strict prefix cutoff).
4. **Positional gap:** Every non-empty `add_text` / `add_text_bounded` starts at `max_pos + 2`, preventing spurious `<->` phrase matches across distinct fields while preserving exact `p, p + 1` adjacency within a field (including CJK token chains).

### 2.2 Formal Lean 4 proofs & negative controls

`bitmagnet-lean/Bitmagnet/StorageOpt/TextProjection.lean` (compiled with `--wfail` under pinned `slean v4.36.0-slean.1.31.0` and registered in `docs/dev/rust-rewrite/spec/campaigns.txt` under `[lean]`) proves 16 public theorems with standard Lean axioms only (`no axioms` / `propext` / `Quot.sound` / `Classical.choice`):

- **Preservation theorems (13):** `appendTokens_all_weight`, `appendTokensBounded_all_weight`, `addField_preserves_existing`, `addField_cross_field_gap`, `addField_within_field_adjacent`, `addTextBounded_nonpositive_budget_noop`, `addTextBounded_preserves_existing`, `addTextsBounded_preserves_existing`, `addTextBounded_budget_bounds`, `addTextsBounded_budget_bounds`, `addTextBounded_prefix_cutoff`, `projectRow_preserves_high_priority`, `projectRow_preserves_base`.
- **Negative-control theorems (3):**
  1. `strip_positions_breaks_phrase_and_rank_cd` — concrete witness `["the", "matrix"]` where `strip(tsv)` breaks both `"the" <-> "matrix"` phrase matching (`true -> false`) and `ts_rank_cd` (`> 0 -> 0`).
  2. `budget_reorder_or_drop_diverges` — concrete witness `budget = 16`, `["alpha", "go"]` where reordering or dropping the budget-crossing token `"alpha"` (cost `17 > 16`) illegally admits `"go"` (cost `14 <= 16`) and changes both the vector and prefix match set.
  3. `ts_rank_not_order_equivalent_to_ts_rank_cd` — concrete witness (`dClose` vs `dFar` with identical `A`-weighted lexeme multisets) where `ts_rank_cd` strictly prefers the tight cover (`5000 > 1666`), while position-blind `ts_rank` collapses them into a tie (`20 = 20`).

### 2.3 Rust implementation conformance & mutations

`bitmagnet-rs/crates/bitmagnet-processor/src/writer_projection/verification_805.rs` verifies the real production functions (`project_unattached_persistence`, `project_torrent_persistence`, `torrent_content_tsv`, `Tsvector::add_text_bounded`) against an independent `tsvector` parser and exact PostgreSQL `ts_rank_cd` cover-density evaluator:

- **Ephyra property campaign (`ephyra_text_projection_preserves_weights_positions_and_budget`, seed `20270805`, 120 cases):** exercises `A`/`B`/`C`/`D` weights, attached `content_tsv`, CJK phrases, cross-field gaps, and `MAX_TSVECTOR_BYTES` exhaustion.
- **Mutation 1 (`mutation_strip_positions_is_rejected_with_counterexample`):** strips positions from projected `The Matrix Reloaded` and asserts rejection with `phrase mismatch on 'the <-> matrix'` and `ts_rank_cd == 0.0`.
- **Mutation 2 (`mutation_budget_drop_or_reorder_is_rejected_with_counterexample`):** mutates token order and skips over-budget tokens at exact budget boundary (`16` bytes) and at `MAX_TSVECTOR_BYTES`; asserts rejection on both mutations.
- **Mutation 3 (`mutation_ts_rank_substitution_is_rejected_with_counterexample`):** substitutes position-blind `ts_rank` on two identical-multiset `A`-weighted projections (`Matrix Reloaded Director Cut Edition Special` vs `Matrix Director Cut Edition Special Reloaded`); asserts rejection (`Greater` vs `Equal` collapse).

---

## 3. Deferred Hydration: Go Eager `SelectAll` vs Rust `page then hydrate`

### 3.1 Behavioral comparison

| Property                            | Go (`internal/database/search/search_torrents.go:36-47`, `internal/model/torrents.go:17-31`)                               | Rust (`bitmagnet-rs/crates/bitmagnet-search-query/src/search.rs:232-280`, `query.rs`, `files.rs`)                                                                                                                                                                             |
| ----------------------------------- | -------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **Column projection**               | `query.SelectAll()` selects every column of `torrents` (including full TOASTed `torrents.files_data` blob).                | **Phase 1 (page):** lean `torrent_contents` identity + order aliases only (`ORDERING_SELECT`). **Phase 2 (hydrate):** `id`-keyed hydration omits `torrents.files_data` by default.                                                                                            |
| **Row-decode CPU & memory**         | `Torrent.AfterFind` eagerly runs `FilesDataDeserializer(t.FilesData)` (ZSTD decompress + MsgPack decode + sort) per row.   | Zero blob decode on ordinary pages (`HydrateOptions::default().is_deferred() == true`). On a 30-row page with 5 large packs (180 KiB compressed each) + 25 typical rows (900 B), saves ~922.5 KiB compressed (~4.5 MiB decompressed) per page.                                |
| **File-count fallback**             | Relies on `FilesCount` or deserialized `Files` slice.                                                                      | `files::columns()` enforces exact precedence `files_count > torrent_file_summary.file_count > length_of_list(substring(files_data FROM 1 FOR 131093))` guarded by `COALESCE(files_count, 0) = 0`.                                                                             |
| **File-aware search / blob refine** | Same eager select path.                                                                                                    | Explicit opt-in via `HydrateOptions { files_data: true, max_files_data_bytes }` in hydration/candidate SQL only; never enters membership/ordering SQL.                                                                                                                        |
| **Snapshot consistency**            | Single statement / separate preloads without explicit shared repeatable-read snapshot guarantee across all preload phases. | `Page::fetch` acquires a single repeatable-read `Snapshot` via `Racer` and threads it through `hydration_by_id_sql`, `TORRENT_SOURCES_BY_INFO_HASH_SQL`, and `TORRENT_TAGS_BY_INFO_HASH_SQL`; `assemble_items` fails closed (`SearchQueryError::Incomplete`) on missing rows. |

### 3.2 Instrumentation & verification

- **Prometheus instrumentation (`bitmagnet-search-query/src/query.rs`):**
  - `bitmagnet_search_hydration_deferred_pages_total` (incremented on ordinary deferred pages),
  - `bitmagnet_search_hydration_blob_pages_total` (incremented on explicit blob-refinement pages),
  - `bitmagnet_search_hydration_files_data_bytes_total` (tracks compressed `files_data` bytes actually materialized when `files_data: true`).
- **Verification & negative-control suite (`bitmagnet-search-query/src/search/deferred_hydration_805.rs`):**
  - Audits both `any_way` and `all_hits` statements from `Page::statements()` plus `hydration_by_id_sql` across 10 query classes: high-frequency words (`x264`, `x264 1080p`), exact `info_hash`/IMDb/TMDB IDs, CJK (`<->` adjacency), phrase + prefix queries, facets with `aggregation_budget` and `OR` logic, JSONB file-extension filters, tie-breaking with duplicate content rows per `info_hash`, `has_next_page` (`limit + 1`), and explicit `total_count_is_estimate` indicators.
  - Verifies real ZSTD+MsgPack `START_OF_LIST` (`131,093` bytes) count decoding on both small (3-file) and large (4,000-file) lists and saved-count precedence (`12,000` files with `files_data = None`).
  - Runs an Ephyra property campaign (`ephyra_snapshot_consistency_and_deferred_hydration_model`, seed `20270805`, 150 cases) over concurrent deletes and reclassifications with duplicate content rows per `info_hash`.
  - **Negative controls (`negative_controls_detect_eager_blob_leak_broken_fallback_and_torn_snapshot`):** verifies that (a) eagerly selecting `torrents.files_data AS torrent_files_data` on an ordinary page, (b) replacing `substring(..., 1, START_OF_LIST)` with full `torrents.files_data`, or (c) dropping single-snapshot isolation under concurrent delete/reclassify are all rejected with concrete counterexamples.

---

## 4. Candidate Storage Layouts & Rejected Unsound Variants

### 4.1 Unsound variants eliminated before cost ranking

All four unsound variants below are rejected by formal theorems or conformance mutation tests and excluded from the Pareto frontier:

1. **`U1` — `strip(tsv)` (strip positions/weights):** rejected by Lean theorem `strip_positions_breaks_phrase_and_rank_cd` and Rust test `mutation_strip_positions_is_rejected_with_counterexample`.
2. **`U2` — Budget-reordering / skipping path truncation:** rejected by Lean theorem `budget_reorder_or_drop_diverges` and Rust test `mutation_budget_drop_or_reorder_is_rejected_with_counterexample`.
3. **`U3` — Silent `ts_rank` or RUM `<=>` substitution for `ts_rank_cd`:** rejected by Lean theorem `ts_rank_not_order_equivalent_to_ts_rank_cd` and Rust test `mutation_ts_rank_substitution_is_rejected_with_counterexample` (additionally, RUM adds ~30–50 GiB and positional write amplification per `docs/dev/psx-campaign-RESULTS.md`).
4. **`U4` — Eager `files_data` projection on ordinary search pages:** rejected by `negative_controls_detect_eager_blob_leak_broken_fallback_and_torn_snapshot`.

### 4.2 Sound candidate families modeled

All sound candidates preserve exact `writer_projection.rs` `tsv` semantics (`A`/`B`/`C`/`D` weights, positions, `MAX_TSVECTOR_BYTES` cutoff), `ts_rank_cd` ranking, and Rust deferred hydration:

- **`C0` — Baseline:** Current `torrent_contents` wide row (`migrations/00001_init.sql` through `00042_drop_episodes_index.sql`), inline + `pglz` `EXTENDED` TOAST `tsv`, composite `GIN(content_type, tsv)`, `GIN(content_type, languages)`, ordering/filter B-trees, and repeated text/JSONB metadata.
- **`C1` — Narrow hot search projection + cold metadata detail split:** Moves cold display-only columns (`content_source`, `content_id`, `episodes`, `release_group`, `created_at`) to a sibling `id`-keyed cold table hydrated only for the `LIMIT k` page rows. Explicitly charged with cold table tuple headers + PK index (~11.53 GiB), extra per-page PK join (`+1.6 ms`), online dual-table backfill peak space, and dual-table reclassification writes.
- **`C2` — Dictionary / enum / bitmask metadata encoding:** Replaces repeated low-cardinality text/JSONB columns with `smallint` enum codes (`content_source`, 5× `video_*`), `int4` dictionary FK (`release_group`, ~85k distinct groups), and a 64-bit `bigint` bitmask for `languages` (covering all 62 ISO languages in `facets.rs:58-121`), eliminating `GIN(content_type, languages)` and shrinking secondary B-trees while preserving exact facet semantics.
- **`C3a` — `EXTENDED` + `LZ4` TOAST:** Switches `tsv` / `episodes` / `languages` TOAST compression from `pglz` to `lz4` (`COMPRESSION lz4`). Zero schema/query change; slightly higher compressed bytes (~+0.55 GiB) traded for faster decompression during `ts_rank_cd` heap scans.
- **`C3b` — `MAIN` / raised `toast_tuple_target = 6144`:** Pulls most TOASTed `tsv` rows inline (compressed) to reduce TOAST pointer chases, at the cost of a wider heap hurting non-text index-to-heap browse fetches.
- **`C3c` — Baseline PG + supported search sidecar:** Retains authoritative PG `tsv` + GIN for exact `ts_rank_cd` fallback while adding the measured 14.0 GiB per-torrent search sidecar (`docs/dev/space-savings-vs-torrent-files.md`), explicitly charging +14.0 GiB steady disk, +14.0 GiB rebuild/merge peak space, sidecar RPC + PG hydration latency, and dual-write reclassification cost.
- **`C2+C3a` — Composed dictionary/bitmask metadata + `LZ4` TOAST:** Combines `C2`'s heap/index/GIN(`languages`) savings with `C3a`'s faster `ts_rank_cd` decompression.

---

## 5. Offline Cost Model Results & Pareto Frontier

### 5.1 Model inputs & anchors (analytical, reproducible via `cargo test`)

Reproduce the exact table below with:

```bash
cd bitmagnet-rs && cargo test --locked -p bitmagnet-processor --lib deterministic_storage_cost_model_and_pareto_frontier -- --nocapture
```

1. **Real `writer_projection.rs` serialized `tsv` archetype lengths (weighted mean `569.8 B`):**
   - `single-file-movie` (40%): `150 B`
   - `small-multi-file-movie` (25%): `222 B`
   - `tv-season-pack-24` (18%): `497 B`
   - `cjk-release` (12%): `353 B`
   - `large-250-file-pack` (5%): `6,449 B`
2. **Corpus & latency anchors:** `48,035,320` `torrent_contents` rows; medium-selectivity `ts_rank_cd` baseline `2100 ms` (`sparks`, 35k matches); indexed browse baseline `4.9 ms` (`published_at`, 4.85 ms) from `docs/dev/psx-campaign-RESULTS.md`; 14.0 GiB per-torrent sidecar from `docs/dev/space-savings-vs-torrent-files.md`; 30-row ordinary page under Rust deferred hydration.

### 5.2 Candidate comparison table (analytical model estimates)

| Candidate                                   | Heap (GiB) | TOAST (GiB) | GIN `tsv` (GiB) | GIN `lang` (GiB) | B-trees (GiB) | Aux / Sidecar (GiB) | **Steady (GiB)** | Peak Rebuild (GiB) | Page Read (KiB) | Hydrate Join (ms) | Ranked p95 (ms) | Browse p95 (ms) | Reclassify Write (B) | Minimax Score (binding mix)    | Pareto? |
| ------------------------------------------- | ---------: | ----------: | --------------: | ---------------: | ------------: | ------------------: | ---------------: | -----------------: | --------------: | ----------------: | --------------: | --------------: | -------------------: | ------------------------------ | :-----: |
| **C0** Baseline (wide + pglz TOAST + GIN)   |      31.02 |        2.19 |           11.90 |             2.33 |         18.79 |                0.00 |        **66.22** |              66.22 |            42.0 |              1.20 |            2100 |             4.9 |                2,604 | `1.000` (reclassify-heavy)     |   No    |
| **C1** Narrow hot + cold detail split       |      28.44 |        2.19 |           11.90 |             2.33 |         18.79 |               11.53 |        **75.18** |             115.15 |            49.5 |              2.80 |            1940 |             5.4 |                2,803 | `1.079` (storage-constrained)  |   No    |
| **C2** Dictionary / enum / bitmask metadata |      28.65 |        2.19 |           11.90 |             0.00 |         15.78 |                0.01 |        **58.53** |              75.72 |            39.6 |              1.40 |            1990 |             4.5 |                2,390 | `0.925` (search-latency)       | **Yes** |
| **C3a** `EXTENDED` + `LZ4` TOAST            |      31.41 |        2.34 |           11.90 |             2.33 |         18.79 |                0.00 |        **66.77** |              69.11 |            42.6 |              1.15 |            1785 |             4.9 |                2,615 | `0.981` (reclassify-heavy)     |   No    |
| **C3b** `MAIN` / inline-biased TOAST        |      32.37 |        0.47 |           11.90 |             2.33 |         18.79 |                0.00 |        **65.86** |              98.23 |            46.5 |              1.20 |            2040 |             5.8 |                2,672 | `1.035` (search-latency)       |   No    |
| **C3c** PG + supported search sidecar       |      31.02 |        2.19 |           11.90 |             2.33 |         18.79 |               14.00 |        **80.22** |              94.22 |            50.0 |              1.80 |             680 |             4.9 |                3,554 | `1.116` (reclassify-heavy)     | **Yes** |
| **C2+C3a** Dictionary/bitmask + `LZ4` TOAST |      29.04 |        2.34 |           11.90 |             0.00 |         15.78 |                0.01 |        **59.08** |              78.84 |            40.2 |              1.35 |            1680 |             4.5 |                2,400 | **`0.896`** (reclassify-heavy) | **Yes** |

### 5.3 Key findings & caveats

1. **Why `C1` (narrow hot + cold split) is dominated in this model:** Splitting only ~74 B/row of cold metadata into a second PostgreSQL table pays a ~28 B tuple header + 56 B text PK (`id`) + ~76 B PK B-tree index per row (`+11.53 GiB` total), plus dual-table reclassification writes and extra PK probes during `hydration_by_id_sql`. A hot/cold split only becomes net space-positive if cold payloads are much larger (e.g., if `tsv` itself were moved cold — which breaks indexed `ts_rank_cd` unless paired with a separate ranking structure, see `#806`) or if the PK itself is narrowed (`#808`).
2. **Why `C2` and `C2+C3a` sit on the Pareto frontier:** Encoding `languages` as a 64-bit bitmask removes `GIN(content_type, languages)` (`-2.33 GiB` and one fewer GIN index updated on every reclassification), while `smallint`/`int4` encoding of repeated `video_*`/`content_source`/`release_group` shrinks both heap (`-2.37 GiB`) and secondary B-trees (`-3.01 GiB`), saving **~7.1–7.7 GiB (−10.8% to −11.6%)** with lower reclassification write amplification. Pairing with `LZ4` TOAST (`C2+C3a`) recovers faster `ts_rank_cd` decompression at `+0.55 GiB` steady cost and yields the lowest minimax normalized score (`0.896`) across the three modeled workload mixes.
3. **Why `C3a` (`LZ4` TOAST alone) is the lowest-risk near-term lever:** Zero schema or query-contract change, preserves all projection consumers during the Go→Rust transition, and improves `ts_rank_cd` TOAST decompression CPU.
4. **Why `C3c` (sidecar) sits on the latency frontier but not the storage frontier:** Adding a supported search sidecar cuts mixed ranked p95 (`2100 ms -> 680 ms`) while preserving PG `ts_rank_cd` fallback for exact cover-density queries, at the explicit cost of `+14.0 GiB` steady disk (`+28 GiB` peak with merge headroom) and `+36.5%` reclassification write cost.
5. **Explicit limitations (no global optimality claim):**
   - Steady/peak bytes and p95 latency deltas for `C1`, `C2`, `C3a`, and `C3b` are **analytical model estimates**, not live PostgreSQL DDL benchmarks. Before recommending any schema migration, validate actual `pg_column_size`, TOAST spill ratio, and `pg_relation_size` on a disposable production restore alongside `#804` (index portfolio selection) and `#806` (exact top-k stopping).
   - Keeping **`C0` + Rust deferred hydration** (with optional `C3a` `LZ4` TOAST) remains a validated, safe baseline during the Rust transition until physical restore measurements confirm `C2`'s exact real-corpus savings and migration cost.
