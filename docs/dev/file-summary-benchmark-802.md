# File-Summary Physical Candidate Benchmark (`dashed/bitmagnet#802`)

**Status:** Synthetic offline harness + Ephyra differential verification + live disposable-PG integration test implemented; **production adoption gated on disposable production-scale restore verification (`revise`)**.
**Umbrella:** `dashed/bitmagnet#793` · **Dependencies:** `#794` / `#797` (`bitmagnet-storage-opt`), `#795` (`bitmagnet-storage-bench`), FB-A1 (`docs/dev/fba1-jsonb-dropgate-results.md`), `migrations/00022_blob_indexes.sql`.

---

## 1. Executive Verdict

**Recommendation:** **`revise`** (`qualified_for_production_adoption = false` — synthetic wins alone never qualify a candidate for `adopt`).

1. **Immediate low-risk win (`jsonb_membership_only` vs `current_baseline`):** Removing the duplicated `torrent_file_summary_extensions_idx` GIN (`migrations/00022_blob_indexes.sql`) and redundant `torrent_file_summary` columns cuts marginal PostgreSQL footprint by **76.9%** (`106,496 B -> 24,576 B` on the 400-torrent benchmark corpus; aligns with FB-A1's measured `~3.3 GB` summary + duplicate GIN vs `+119 MB` `torrents_file_extensions_idx` on 16.96M multi-file torrents) and cuts recrawl write amplification by **52.0%** (`654 -> 314 B/update`), while preserving identical `0`-blob execution on FB-A1 extension queries (selective MKV, unfiltered MKV, rare VOB) and single-file `torrents.extension` lookups.
2. **Conditional size-aware candidates (`threshold_bins_4b`, `sparse_per_ext_max`, `occupancy_bitmaps_8b`):** If same-file `(extension, [min_size, max_size])` filtering becomes a committed PostgreSQL query path:
   - `threshold_bins_4b` (4-bit minimax-optimal partition synthesized via `bitmagnet-storage-opt` on the training split) cuts held-out fallback rate from **25.48%** (`jsonb_membership_only`) to **14.16%** (`396 -> 220` blobs/run) for only **+2,568 B** marginal PG overhead over `jsonb_membership_only` (`27,144 B` total — still **74.5% smaller** than `current_baseline`), with a modest **+0.79 pp** held-out generalization gap.
   - `sparse_per_ext_max` shines on one-sided lower bounds (`size >= t`, `0` blobs on deep-ties lower bound) and shifted distributions (**3.67%** shifted fallback, **56** blobs/run) at `35,336 B`, while `occupancy_bitmaps_8b` reaches **12.10%** held-out / **3.41%** shifted fallback at `35,336 B` + higher recrawl maintenance (`464 B/update`).
   - `adaptive_hybrid_3b` saves minor bytes on training extensions (`mkv, srt, jpg, mp4`), but degrades back to `jsonb_membership_only` (**12.66%** fallback, **193** blobs/run) under the shifted extension distribution (`flac, iso, epub, 7z, vob`), proving that fixed hot-extension lists lose value when extension popularity shifts.
3. **External sidecar (`parquet_path_sidecar`):** Achieves the lowest in-request blob fallback (**1.16%** held-out, **18** blobs/run; only file-row hydration and exact path refinement touch blobs), but charging **all** external Parquet (`37,239 B`) + keyed path-search (`395,802 B`) disk makes it **4.3×** larger than `current_baseline` (`457,617 B` total) and **18.6×** larger than `jsonb_membership_only`, with **866,082 B** peak rebuild headroom and **954 B/update** recrawl write amplification.
4. **Blocking gates before `adopt`:**
   - Synthetic results (`synthetic = true`) cannot alone qualify production adoption.
   - Before dropping `torrent_file_summary` or adding any new summary column, run `bitmagnet-storage-bench benchmark` + `pg-summary-compare` on a disposable production-scale PostgreSQL restore (`live_restore_verified = true`) to verify real `pg_relation_size`/TOAST/GIN sizes, `EXPLAIN (ANALYZE, BUFFERS)` plans, and `bitmagnet-search-serve` `refine_metadata` latency when `compressed_bytes` falls back from `torrent_file_summary` to `octet_length(torrents.files_data)`.

---

## 2. Methodology & Exact Semantics

### 2.1 Candidates Evaluated (All 8 Required Families, 10 Concrete Configs)

Implemented in `bitmagnet-rs/crates/bitmagnet-storage-bench/src/summary_candidates.rs` and `src/summary_bench.rs`:

1. **`current_baseline`** — `torrents.file_extensions` JSONB + `torrents_file_extensions_idx` GIN + `torrent_file_summary` table + PK B-tree + duplicate `torrent_file_summary_extensions_idx` GIN (`migrations/00022_blob_indexes.sql`) + single-file `torrents.extension` branch.
2. **`no_extra_summary`** — Exact blob decoding on demand, preserving the single-file `torrents.extension` branch.
3. **`jsonb_membership_only`** — Keeps `torrents.file_extensions` JSONB + `torrents_file_extensions_idx` GIN + single-file branch; removes `torrent_file_summary` and its duplicate GIN.
4. **`sparse_per_ext_max`** — JSONB membership + sparse per-extension maximum byte size (`ext -> max_size`).
5. **`threshold_bins_2b` / `threshold_bins_3b` / `threshold_bins_4b`** — JSONB membership + k-bit partition occupancy summaries synthesized from scratch over all `Bell(8) = 4,140` set partitions (`bitmagnet_storage_opt::minimax::enumerate_partitions`) strictly on the training split.
6. **`occupancy_bitmaps_8b`** — JSONB membership + full 8-bit bucket occupancy bitmap per `(torrent, extension)` plus secondary GIN tags.
7. **`adaptive_hybrid_3b`** — JSONB membership + inline 3-bit minimax partition summary only for the training-selected top-4 extensions (`mkv, srt, jpg, mp4`) + exact blob fallback for rare extensions.
8. **`parquet_path_sidecar`** — JSONB membership + external sorted Parquet columnar fact + keyed per-torrent ngram path-search sidecar (all external disk and recrawl delta writes charged in full).

### 2.2 Full Cost Accounting & Snapshot-Safe Prefilter Rules

Every candidate is checked fail-closed against `verify_cost_accounting` and an independent full-file scan oracle (`eval_query_oracle`):

- **Full PostgreSQL + external disk accounting:** Charges `HeapTupleHeader` (24 B), nullability bitmaps + 8-byte `MAXALIGN` padding, `ItemIdData` line pointers (4 B), 8 KiB page headers (24 B/page), inline JSONB/varlena/JEntry overhead, TOAST external chunking (> 2 KB threshold) + TOAST PK index, B-tree indexes (70% steady-state fillfactor), GIN `jsonb_path_ops` indexes (including duplicate summary GIN on `current_baseline`), recrawl WAL/heap/index/sidecar write amplification, peak rebuild headroom, and **all** external Parquet/path-search sidecar bytes.
- **Per-request blob deduplication:** Each request caches decoded blobs by `info_hash` so a torrent decoded for multi-predicate checking and file-row hydration within the same request is counted **once** as a blob fetch and tracked separately under `blob_reuses_within_request`.
- **Cheap negative filters before blobs:** Content type, selective text token, single-file `torrents.extension` + `torrents.size`, and `SummaryDecision::No` reject candidates before any blob fetch.
- **Positive summary non-sufficiency:** A positive existence/summary hit **never** supplies file rows, **never** proves a path substring match alone, and **never** authorizes an early page cut when further filtering remains. Pagination (`OFFSET`/`LIMIT`) is applied strictly after all exact filters.
- **Same-snapshot recheck, count precedence, and bounded admission:** Stale (`summary_version != snapshot_version`), partial, absent, or non-complete (`Partial`, `Stale`, `Missing`, `Damaged`, `AbsentByPolicy`) summaries always fall back to the same snapshot's authoritative blob. File counts follow `torrents.files_count` (> 0) → `torrent_file_summary.file_count` (> 0) → bounded 128 KiB blob prefix `length_of_list` (> 0) → `Unknown` (`0` means unknown). Blob admission enforces summary-first `compressed_bytes` (fallback `octet_length(files_data)`), `max_decompressed_bytes`, `max_owned_string_bytes`, and `max_files` caps tested at `limit - 1`, `limit`, and `limit + 1`.

### 2.3 Exact Workload Splits & Reproducibility

Reproduced via:

```bash
(cd bitmagnet-rs && cargo run --release --locked -p bitmagnet-storage-bench --bin bitmagnet-storage-bench -- \
  summary-bench --seed 802 --corpus-torrents 400 --replicates 11 --recrawl-updates 80)
```

- **`train` split (400 torrents):** Realistic video/audio/software/archive/ebook mix (`mkv`, `mp4`, `flac`, `mp3`, `zip`, `pdf`, `iso`, `vob`, single-file + multi-file, cross-file false-positive traps, tied timestamps). Used **exclusively** to synthesize 2/3/4-bit minimax partitions and select top-4 hot extensions.
- **`held_out` split (400 unseen torrents, distinct seed salt):** Evaluates frozen parameters on unseen corpora and **unaligned** byte intervals (`[1.5 GB, 3.2 GB]`, `[10 KB, 5 MB]`) straddling bucket boundaries.
- **`shifted_distribution` split (400 unseen torrents):** Shifts extension mix heavily toward `flac`, `iso`, `epub`, `7z`, and `vob` to measure robustness under extension/size drift.
- **Query classes (all 8 per split):** FB-A1 selective MKV (`LIMIT 21`), FB-A1 unfiltered MKV (`LIMIT 21`), FB-A1 rare VOB (`LIMIT 21`), multi-predicate same-file `(ext, [min, max])` + secondary predicate + lower bound + mid-range, path substring refinement (`extras/commentary` + `.mkv`), deep pagination with tied timestamps (`OFFSET 8 LIMIT 10`), empty-result queries (zero-passing category + impossible `vob >= 100 GB`), and file-row hydration (`return_file_rows = true`), plus 80 recrawl updates.

---

## 3. Trained Minimax Partitions (Synthesized on Training Split Only)

Eight logarithmic byte buckets (`1`: `<1 MiB`, `2`: `1–10 MiB`, `3`: `10–100 MiB`, `4`: `100–500 MiB`, `5`: `500 MiB–1 GiB`, `6`: `1–2 GiB`, `7`: `2–4 GiB`, `8`: `>=4 GiB`) were partitioned by exhaustive evaluation across all `Bell(8) = 4,140` partitions using a minimax objective over training intervals and all 36 bucket-aligned intervals:

| Bits | Contiguous | Partition Groups (Buckets `1..=8`) | Train Predicted Fallback |
| ---: | ---------- | ---------------------------------- | -----------------------: |
|    2 | yes        | `{1,2,3}, {4,5,6,7,8}`             |                   46.97% |
|    3 | yes        | `{1,2}, {3,4}, {5,6,7,8}`          |                   27.16% |
|    4 | yes        | `{1,2}, {3}, {4,5}, {6,7,8}`       |                    6.52% |

Trained top-4 hot extensions for `adaptive_hybrid_3b` (from `train` split only): `mkv, srt, jpg, mp4`.

---

## 4. Measured Results (`seed = 802`, `400` Torrents/Split, `11` Replicates, Release Build)

Every candidate achieved **0 parity mismatches** against the independent full-file scan oracle across all 3 splits (`train`, `held_out`, `shifted_distribution`).

### 4.1 Full Cost Accounting & Recrawl Maintenance

| Candidate               | PG Heap Hdr B | PG Inline B | PG TOAST B | PG B-Tree B | PG GIN B | PG Marginal B | Sidecar Parquet B | Sidecar Path B | **Total Footprint B** | Peak Rebuild B | Recrawl B/upd | Recrawl p50 / p95 ms |
| ----------------------- | ------------: | ----------: | ---------: | ----------: | -------: | ------------: | ----------------: | -------------: | --------------------: | -------------: | ------------: | -------------------: |
| `current_baseline`      |        16,384 |      49,152 |          0 |      24,576 |   16,384 |       106,496 |                 0 |              0 |           **106,496** |         49,152 |           654 |      0.0018 / 0.0028 |
| `no_extra_summary`      |             0 |           0 |          0 |           0 |        0 |             0 |                 0 |              0 |                 **0** |              0 |           174 |      0.0021 / 0.0036 |
| `jsonb_membership_only` |             0 |      16,384 |          0 |           0 |    8,192 |        24,576 |                 0 |              0 |            **24,576** |         16,384 |           314 |      0.0019 / 0.0027 |
| `sparse_per_ext_max`    |         2,568 |      24,576 |          0 |           0 |    8,192 |        35,336 |                 0 |              0 |            **35,336** |         16,384 |           359 |      0.0033 / 0.0046 |
| `threshold_bins_2b`     |         2,568 |      16,384 |          0 |           0 |    8,192 |        27,144 |                 0 |              0 |            **27,144** |         16,384 |           344 |      0.0034 / 0.0056 |
| `threshold_bins_3b`     |         2,568 |      16,384 |          0 |           0 |    8,192 |        27,144 |                 0 |              0 |            **27,144** |         16,384 |           344 |      0.0031 / 0.0040 |
| `threshold_bins_4b`     |         2,568 |      16,384 |          0 |           0 |    8,192 |        27,144 |                 0 |              0 |            **27,144** |         16,384 |           344 |      0.0031 / 0.0049 |
| `occupancy_bitmaps_8b`  |         2,568 |      16,384 |          0 |           0 |   16,384 |        35,336 |                 0 |              0 |            **35,336** |         32,768 |           464 |      0.0033 / 0.0061 |
| `adaptive_hybrid_3b`    |         2,256 |      16,384 |          0 |           0 |    8,192 |        26,832 |                 0 |              0 |            **26,832** |         16,384 |           334 |      0.0032 / 0.0046 |
| `parquet_path_sidecar`  |             0 |      16,384 |          0 |           0 |    8,192 |        24,576 |            37,239 |        395,802 |           **457,617** |        866,082 |           954 |      0.0151 / 0.0209 |

### 4.2 Train vs Held-Out vs Shifted Generalization & Pareto Frontier

| Candidate               | Total B | Recrawl B/upd | Train FB | Held-Out FB | Held-Out Gap | Shifted FB | Held-Out Blobs/Run | Shifted Blobs/Run | Held-Out p95 ms (±95% CI) | Pareto Frontier |
| ----------------------- | ------: | ------------: | -------: | ----------: | -----------: | ---------: | -----------------: | ----------------: | ------------------------: | --------------- |
| `no_extra_summary`      |       0 |           174 |  100.00% |     100.00% |     +0.00 pp |    100.00% |            1,554.0 |           1,524.0 |             1.605 ± 6.113 | **YES**         |
| `jsonb_membership_only` |  24,576 |           314 |   21.97% |      25.48% |     +3.52 pp |     12.66% |              396.0 |             193.0 |             0.783 ± 3.960 | **YES**         |
| `adaptive_hybrid_3b`    |  26,832 |           334 |   19.29% |      21.11% |     +1.81 pp |     12.66% |              328.0 |             193.0 |             0.778 ± 2.829 | **YES**         |
| `threshold_bins_2b`     |  27,144 |           344 |   20.88% |      24.32% |     +3.44 pp |     10.43% |              378.0 |             159.0 |             0.961 ± 3.942 | no (dominated)  |
| `threshold_bins_3b`     |  27,144 |           344 |   19.29% |      21.11% |     +1.81 pp |     11.02% |              328.0 |             168.0 |             0.839 ± 0.052 | no (dominated)  |
| `threshold_bins_4b`     |  27,144 |           344 |   13.37% |      14.16% |     +0.79 pp |      7.09% |              220.0 |             108.0 |             0.803 ± 0.026 | **YES**         |
| `sparse_per_ext_max`    |  35,336 |           359 |   14.31% |      14.93% |     +0.62 pp |      3.67% |              232.0 |              56.0 |             0.744 ± 3.949 | **YES**         |
| `occupancy_bitmaps_8b`  |  35,336 |           464 |   10.91% |      12.10% |     +1.19 pp |      3.41% |              188.0 |              52.0 |             0.775 ± 0.211 | **YES**         |
| `current_baseline`      | 106,496 |           654 |   18.79% |      19.05% |     +0.26 pp |      8.27% |              296.0 |             126.0 |             0.629 ± 0.047 | **YES**         |
| `parquet_path_sidecar`  | 457,617 |           954 |    1.30% |       1.16% |     -0.14 pp |      0.46% |               18.0 |               7.0 |             0.454 ± 3.989 | **YES**         |

> **Note on `±95% CI`:** Fallback rate is deterministic per fixed snapshot (`±0.00%` across repeated runs on the same corpus); latency 95% confidence intervals reflect host scheduling variance across the 11 replicates (dominated on occasional replicates by a single OS-preemption tail spike on sub-millisecond in-memory loops; compare `p50` alongside `p95` below).

### 4.3 Held-Out Per-Class Latency (`p50 / p95 / p99 ms`) & Unique Blobs/Run

| Candidate               | Selective MKV           | Unfiltered MKV          | Rare VOB                 | Multi-Pred Same-File      | Path Refine                | Deep Ties               | Empty                     | Hydrate Rows             |
| ----------------------- | ----------------------- | ----------------------- | ------------------------ | ------------------------- | -------------------------- | ----------------------- | ------------------------- | ------------------------ |
| `current_baseline`      | 0.018/0.039/0.048 (0b)  | 0.011/0.017/0.018 (0b)  | 0.048/0.079/0.090 (0b)   | 0.168/0.409/0.511 (127b)  | 0.637/0.872/1.001 (143b)   | 0.086/0.139/0.169 (18b) | 0.026/0.062/0.074 (0b)    | 0.045/0.069/0.073 (8b)   |
| `no_extra_summary`      | 0.116/0.137/0.145 (21b) | 0.196/0.216/0.220 (43b) | 1.508/1.536/1.543 (321b) | 0.380/1.584/36.290 (479b) | 1.575/1.684/1.714 (321b)   | 0.199/0.217/0.219 (36b) | 0.731/1.604/42.040 (321b) | 0.127/0.161/0.178 (12b)  |
| `jsonb_membership_only` | 0.029/0.049/0.050 (0b)  | 0.011/0.017/0.018 (0b)  | 0.051/0.091/0.091 (0b)   | 0.192/1.262/31.214 (219b) | 0.764/0.970/0.979 (143b)   | 0.094/0.119/0.128 (18b) | 0.050/0.179/0.187 (8b)    | 0.063/0.131/0.164 (8b)   |
| `sparse_per_ext_max`    | 0.025/0.061/0.088 (0b)  | 0.012/0.024/0.031 (0b)  | 0.050/0.113/0.159 (0b)   | 0.111/0.367/30.423 (81b)  | 0.744/0.828/0.846 (143b)   | 0.031/0.035/0.035 (0b)  | 0.032/0.071/0.077 (0b)    | 0.064/0.068/0.068 (8b)   |
| `threshold_bins_2b`     | 0.027/0.060/0.074 (0b)  | 0.013/0.044/0.050 (0b)  | 0.054/0.122/0.151 (0b)   | 0.269/5.144/33.269 (219b) | 0.814/1.306/1.535 (143b)   | 0.029/0.044/0.045 (0b)  | 0.057/0.178/0.200 (8b)    | 0.067/0.072/0.075 (8b)   |
| `threshold_bins_3b`     | 0.027/0.090/0.099 (0b)  | 0.014/0.022/0.027 (0b)  | 0.059/0.110/0.146 (0b)   | 0.219/0.636/0.789 (169b)  | 0.839/0.914/0.917 (143b)   | 0.032/0.037/0.038 (0b)  | 0.049/0.117/0.128 (8b)    | 0.066/0.074/0.074 (8b)   |
| `threshold_bins_4b`     | 0.023/0.043/0.056 (0b)  | 0.013/0.019/0.022 (0b)  | 0.055/0.093/0.120 (0b)   | 0.028/0.494/0.572 (65b)   | 0.812/0.896/0.925 (143b)   | 0.030/0.032/0.033 (0b)  | 0.039/0.088/0.180 (4b)    | 0.060/0.064/0.065 (8b)   |
| `occupancy_bitmaps_8b`  | 0.023/0.046/0.059 (0b)  | 0.013/0.020/0.023 (0b)  | 0.053/0.100/0.120 (0b)   | 0.035/0.342/0.377 (37b)   | 0.776/1.986/2.927 (143b)   | 0.036/0.051/0.060 (0b)  | 0.032/0.079/0.153 (0b)    | 0.063/0.070/0.074 (8b)   |
| `adaptive_hybrid_3b`    | 0.029/0.053/0.066 (0b)  | 0.013/0.026/0.030 (0b)  | 0.059/0.127/0.159 (0b)   | 0.195/0.926/1.422 (169b)  | 0.763/16.776/29.517 (143b) | 0.034/0.046/0.054 (0b)  | 0.047/0.148/0.223 (8b)    | 0.066/0.093/0.103 (8b)   |
| `parquet_path_sidecar`  | 0.017/0.064/0.070 (0b)  | 0.012/0.036/0.036 (0b)  | 0.055/0.211/0.220 (0b)   | 0.018/0.255/0.681 (0b)    | 0.433/0.715/0.769 (10b)    | 0.013/0.022/0.023 (0b)  | 0.029/0.072/0.102 (0b)    | 0.052/22.301/40.092 (8b) |

---

## 5. Verification Evidence

### 5.1 Ephyra (`bitmagnet-campaign`) Differential Suite & Planted Controls

`bitmagnet-rs/crates/bitmagnet-storage-bench/tests/summary_benchmark_ephyra.rs` runs:

- **160 randomized query + recrawl histories** across all 10 candidate configurations against `eval_query_oracle`, reaching all 12 coverage labels (`stale summary created by recrawl`, `partial summary created by recrawl`, `fresh recrawl summary`, `empty query result`, `non-empty query result`, `cheap negative filter rejected before blob`, `summary decided yes`, `summary decided no`, `summary triggered exact blob fallback`, `stale or partial summary rechecked against same snapshot`, `blob reused within single request`, `non-complete evidence handled safely`).
- **4 planted negative-control mutations** (each caught for its exact predicted refusal reason):
  1. `planted_negative_control_1_early_page_cut_on_positive_summary_caught`: cutting pagination on positive prefilter hits before finishing exact filtering fails with `candidate query result diverged from full-file oracle`.
  2. `planted_negative_control_2_stale_summary_trust_without_snapshot_recheck_caught`: trusting `summary_version < snapshot_version` after recrawls fails with `candidate query result diverged from full-file oracle`.
  3. `planted_negative_control_3_uncounted_sidecar_disk_caught`: omitting external sidecar bytes from `total_footprint_bytes` fails with `cost accounting invariant failed`.
  4. `planted_negative_control_4_broken_cap_admission_and_boundary_probes`: tests `limit - 1`, `limit`, and `limit + 1` across compressed bytes, decompressed bytes, owned string bytes, and file count, and confirms off-by-one cap rejection is caught on exact-limit admission.
- **Count precedence & synthetic-adopt guard tests:** Verifies all 4 count precedence tiers (`torrents.files_count` → `torrent_file_summary.file_count` → 128 KiB blob prefix → `Unknown`) and confirms `run_summary_benchmark` never emits `RecommendationDecision::Adopt` when `synthetic = true` or `live_restore_verified = false`.

### 5.2 Live Disposable PostgreSQL Integration Test (`test-search-pg` CI)

`bitmagnet-rs/crates/bitmagnet-storage-bench/tests/storage_bench_pg.rs` (`file_summary_candidates_pg_footprint_and_explain_comparison`) runs in `.github/workflows/rust.yml` job `test-search-pg` (`cargo test -p bitmagnet-storage-bench --test storage_bench_pg -- --ignored --test-threads=1`) against a disposable Goose-migrated PostgreSQL 16 database:

- Refuses execution without `--allow-disposable-dsn` (negative control).
- Materializes isolated disposable `bench802_*` tables (never modifying production tables/indexes; cleaned up after measurement) for `current_baseline`, `jsonb_membership_only`, `threshold_bins_3b`, and `occupancy_bitmaps_8b`.
- Measures real PostgreSQL `pg_table_size`, TOAST (`pg_total_relation_size(reltoastrelid)`), `pg_indexes_size`, and `pg_total_relation_size`, asserting `jsonb_membership_only` strictly reduces real index and total bytes versus `current_baseline`.
- Captures real `EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON)` plans for selective MKV, unfiltered MKV, rare VOB, and same-file `mkv` `[1 GiB, 4 GiB]`, asserting identical result sets across all layouts and strictly fewer blob decodes under `occupancy_bitmaps_8b`.
- Verifies authoritative count precedence and `compressed_bytes == octet_length(files_data)` directly against PostgreSQL rows.

---

## 6. Action Plan to Move from `revise` to `adopt`

1. Run `bitmagnet-storage-bench inventory` + `benchmark` + `pg-summary-compare` against a disposable production-scale PostgreSQL restore (`live_restore_verified = true`).
2. Confirm `torrent_file_summary_extensions_idx` has zero required callers outside retired summary-extension scans and verify `bitmagnet-search-serve` `refine_metadata` fallback cost if `torrent_file_summary` is thinned or retired.
3. Only adopt a size-aware inline summary (`threshold_bins_4b` or `sparse_per_ext_max`) if PostgreSQL same-file `(extension, size)` queries are a committed product requirement not already served by the Parquet sidecar; otherwise pursue the zero-new-column `jsonb_membership_only` simplification first.
