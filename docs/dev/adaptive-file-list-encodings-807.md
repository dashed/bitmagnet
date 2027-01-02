# Adaptive File-List Encodings, Compression, and Data Placement (`dashed/bitmagnet#807`)

**Status:** Offline codec & placement evaluator + Lean 4 unbounded proofs + Spock & native Everystate lifecycle models + Ephyra differential/boundary suite implemented; **production adoption gated on disposable production-scale restore verification (`revise`)**.
**Umbrella:** `dashed/bitmagnet#793` · **Related:** `#794` / `#797` (`bitmagnet-storage-opt`), `#795` (`bitmagnet-storage-bench`), `#796` (CEGIS/Pareto), `#798` (stale-blob alignment), `#800` (dual-write vs blob-only), `#802` (`docs/dev/file-summary-benchmark-802.md`).

---

## 1. Executive Verdict

**Recommendation:** **`revise`** (`qualified_for_production_adoption = false` — synthetic offline measurements alone never authorize a live blob format or placement migration).

1. **Best zero-dictionary encoding (`adaptive_pt_prefix_delta_zstd_l3`):** Cuts compressed wire bytes by **55.0%** (`911,727 B -> 409,995 B`) and inline PostgreSQL physical bytes by **54.8%** (`942,080 B -> 425,984 B`) over the deployed `bitmagnet_model::blob` MessagePack + ZSTD L3 baseline, with **0 B maximum per-torrent growth** (`7.81%` of tiny 1–3 file torrents pass through as raw unmodified baseline bytes with zero wrapper overhead) and **slightly faster point-read decoding** (`2.78 µs -> 2.61 µs` p50), while introducing **zero dictionary-lifetime operational risk**.
2. **Maximum compression with shared dictionary (`adaptive_pt_dict2_prefix_delta_l3`):** Cuts compressed wire bytes by **68.0%** (`911,727 B -> 291,879 B`) and total bytes **including the full 32 KiB trained dictionary** by **64.4%** (`324,647 B` total, `344,064 B` inline PG physical — **-63.5%**), with **0 B maximum per-torrent growth** (`7.50%` pass-through). However, shared dictionaries require durable dictionary versioning/retention so dictionary loss cannot strand committed blobs (verified in `blob_rewrite_placement.spock`) and increase per-call ZSTD decoder initialization overhead (`2.78 µs -> 2.94–8.38 µs` without a pooled `DDict` handle).
3. **Wire-compatible zero-migration tuning (`zstd_l6` / `zstd_l9`):** 100% readable by unmodified Go and Rust readers (`bitmagnet_model::deserialize_files`), saving **7.6%** (`zstd_l6`) to **10.1%** (`zstd_l9`) wire bytes, at a steep ingestion CPU cost (`19.02 MB/s -> 2.78 MB/s` at L6, `1.53 MB/s` at L9). Lowering to `zstd_l1` grows wire bytes by **+7.5%** (up to `+6,836 B` on a single torrent) and **newly declines 5 torrents** under the `64 KiB` `compressed_blob_cap` admission gate.
4. **Block-chunked large-list paging (`prefix_block256_zstd_l3`):** Cuts wire bytes by **43.4%** (`515,766 B`) while accelerating 50-file mid-list paging (`offset = 500, limit = 50`) on 2,000–4,200 file torrents by **3.76×** (`452.0 µs -> 120.1 µs` p50, decompressing only **2 of 13 blocks**).
5. **Data placement (`inline_postgres` vs `separate_payload_table` vs `parquet_read_sidecar`):**
   - **`inline_postgres` (`torrents.files_data`) wins on storage, point-read latency, and follower simplicity.**
   - **`separate_payload_table`** (`torrent_file_blobs`) adds **+49,152 B** (`+5.2%` on baseline, `+11.5%` on adaptive no-dict) for separate heap headers and the `info_hash` PK B-tree (`24,576 B`), **+1 extra random index lookup** per point read, and **+112 B/write** extra WAL/notification overhead to keep `PathSearchServer` (`follow.rs` L14–L23, subscribed to `ChangeSource::Torrents`) notified.
   - **`parquet_read_sidecar`** is a read-sidecar alongside authoritative PostgreSQL storage; charging its **316,010 B** external columnar Parquet footprint (`+33.5%` over inline baseline, `+74.2%` over inline adaptive), **304.6 ms** rebuild cost, and **2×** sidecar atomic-swap peak disk confirms it is justified only for analytical/bulk file queries (`#802`), not as a storage-reduction substitute for inline blobs.
6. **Mandatory admission-change review:** As proven in Lean 4 (`recompression_can_shift_admission_boundary`) and demonstrated empirically on `zstd_l1` (`5` newly declined torrents at `64 KiB` cap), changing `compressed_bytes` shifts the `bitmagnet-search-serve/src/composer.rs` (L472–L577) `compressed_blob_cap` refinement admission boundary. Any future live rewrite MUST update `compressed_bytes` transactionally with `files_data` and undergo explicit review for observable search-refinement admission changes.

---

## 2. Methodology, Wire Framing & Cost Accounting

### 2.1 Codec Variants Evaluated

Implemented in `bitmagnet-rs/crates/bitmagnet-storage-bench/src/adaptive_codec.rs` and benchmarked via `src/adaptive_bench.rs`:

- **`baseline_zstd_l3`**: Exact `bitmagnet_model::blob` wire format (`zstd(msgpack_named_array)` at level 3, magic `0x28 0xB5 0x2F 0xFD`, `0 B` extra framing header).
- **`zstd_l1` / `zstd_l6` / `zstd_l9`**: Same raw MessagePack + ZSTD wire format at levels 1, 6, and 9 (`100%` legacy Go/Rust reader compatible).
- **`prefix_delta_zstd_l3`**: `BMF\x02` container (`15 B` fixed header: 4 B magic `"BMF\x02"` disjoint from ZSTD magic, 1 B codec tag, 2 B `dict_id`, 4 B `file_count` enabling O(1) bounded count-prefix reads, 4 B `uncompressed_payload_len`) + ZSTD L3 over sorted front-coded UTF-8 paths + zigzag-delta original-position order table + zigzag-delta `index` (relative to `orig_pos`) + zigzag-delta `size` + lossless declared-extension override table (0 bytes per canonical file; exact byte-for-byte preservation on stale/historical extensions).
- **`prefix_block256_zstd_l3`**: `BMF\x02` container partitioning logical order into 256-file independently ZSTD-compressed prefix-delta blocks with an explicit uncompressed block-length index table (`4 + 8 * num_blocks` bytes, fully charged in serialized length) so `decode_page_bounded(offset, limit)` decompresses only intersecting blocks.
- **`dict1_msgpack_l3` / `dict2_prefix_delta_l3`**: Trained ZSTD dictionaries (`zstd::dict::from_samples`, `32,768 B` each) trained strictly on the **disjoint 240-torrent training split** (`seed = 807`), never on evaluation rows. Every byte of `dict_id` framing and the full `32,768 B` dictionary artifact is explicitly charged.
- **`adaptive_pt_prefix_delta_zstd_l3` / `adaptive_pt_dict2_prefix_delta_l3`**: Adaptive pass-through comparing **actual total serialized length including all 15 header bytes and dictionary ID** against raw baseline bytes (`candidate.len() <= baseline.len()`). Whenever the candidate would grow (typically 1–3 file torrents), raw unmodified baseline ZSTD bytes are emitted with **zero wrapper bytes**, guaranteeing exact header-inclusive no-growth and legacy reader compatibility on pass-through rows.

### 2.2 Lossless Conversion vs Historical Repair

- `ConversionMode::Lossless` preserves exact `(index, path, declared_extension, size)`, exact file ordering, and duplicate file entries verbatim.
- `ConversionMode::HistoricalRepair` explicitly canonicalizes `extension = file_extension_from_path(&path)` (matching `bitmagnet_model::serialize_files`) and counts repaired rows, keeping repair strictly separate from lossless format conversion.

### 2.3 Reproducibility

Reproduced in release mode via:

```bash
(cd bitmagnet-rs && cargo run --release --locked -p bitmagnet-storage-bench --bin bitmagnet-storage-bench -- \
  adaptive-bench --seed 807 --train-torrents 240 --eval-torrents 320 --dict-max-bytes 32768 --replicates 7)
```

Corpus (`320` unseen evaluation torrents, `63,803` files, `5,051,355 B` pure logical file-list bytes) spans five profiles: tiny 1–3 file releases (`30%`), TV season packs (`35%`), CJK/Unicode music discographies (`20%`), 150–450 file software/asset archives (`10%`), and 2,000–4,200 file large-list bundles (`5%`), alongside direct verification on all four real Go fixtures (`basic.blob`, `edge.blob`, `single.blob`, `empty.blob`).

---

## 3. Measured Results (`seed = 807`, `320` Eval Torrents, `63,803` Files, Release Build)

Every codec achieved **0 round-trip mismatches** and **0 bounded count-prefix mismatches** across all 320 evaluation torrents.

### 3.1 Logical vs Wire vs Total Codec Bytes & Latency

| Codec Variant                       | Legacy Compat | Logical B | Uncomp Wire B | Header/Tbl B | Comp Wire B | Dict B | **Total (Wire+Dict) B** | Ratio vs Base | Pass-Thru | Max Growth B | Ingest MB/s | Point Read p50/p95 µs | Large Page p50/p95 µs (Blks) | Admission Δ (`64 KiB` Cap) |
| ----------------------------------- | ------------- | --------: | ------------: | -----------: | ----------: | -----: | ----------------------: | ------------: | --------: | -----------: | ----------: | --------------------: | ---------------------------: | -------------------------: |
| `baseline_zstd_l3`                  | yes           | 5,051,355 |     5,519,143 |            0 |     911,727 |      0 |             **911,727** |        100.0% |      0.0% |            0 |       19.02 |           2.78 / 2.91 |          452.0 / 464.3 (1/1) |                        0/0 |
| `zstd_l1`                           | yes           | 5,051,355 |     5,519,143 |            0 |     979,798 |      0 |             **979,798** |        107.5% |      0.0% |       +6,836 |       30.41 |           2.64 / 2.74 |          422.2 / 437.0 (1/1) |        **-5 declined (!)** |
| `zstd_l6`                           | yes           | 5,051,355 |     5,519,143 |            0 |     842,419 |      0 |             **842,419** |         92.4% |      0.0% |          +68 |        2.78 |           2.48 / 2.57 |          436.5 / 439.6 (1/1) |                        0/0 |
| `zstd_l9`                           | yes           | 5,051,355 |     5,519,143 |            0 |     819,985 |      0 |             **819,985** |         89.9% |      0.0% |          +69 |        1.53 |           2.45 / 2.52 |          298.9 / 305.6 (1/1) |                        0/0 |
| `prefix_delta_zstd_l3`              | no            | 5,051,355 |     1,161,302 |        4,800 |     410,095 |      0 |             **410,095** |         45.0% |      0.0% |           +4 |       28.50 |           2.68 / 2.74 |          445.7 / 447.9 (1/1) |                        0/0 |
| `prefix_block256_zstd_l3`           | no            | 5,051,355 |     1,218,747 |       10,288 |     515,766 |      0 |             **515,766** |         56.6% |      0.0% |          +16 |       21.63 |           2.80 / 2.88 |     **120.1 / 123.6 (2/13)** |                        0/0 |
| `dict1_msgpack_l3`                  | no            | 5,051,355 |     5,519,143 |        4,800 |     873,165 | 32,768 |             **905,933** |         99.4% |      0.0% |         +175 |       16.87 |           8.29 / 8.52 |          482.0 / 484.8 (1/1) |                        0/0 |
| `dict2_prefix_delta_l3`             | no            | 5,051,355 |     1,161,302 |        4,800 |     291,929 | 32,768 |             **324,697** |         35.6% |      0.0% |           +4 |       17.11 |           8.38 / 8.53 |          376.8 / 405.2 (1/1) |                        0/0 |
| `adaptive_pt_prefix_delta_zstd_l3`  | passthrough   | 5,051,355 |     1,161,577 |        4,425 |     409,995 |      0 |             **409,995** |     **45.0%** |      7.8% |        **0** |        5.73 |       **2.61 / 2.74** |          462.5 / 488.1 (1/1) |                        0/0 |
| `adaptive_pt_dict2_prefix_delta_l3` | passthrough   | 5,051,355 |     1,161,566 |        4,440 |     291,879 | 32,768 |             **324,647** |     **35.6%** |      7.5% |        **0** |        7.92 |           2.94 / 3.07 |          452.9 / 494.0 (1/1) |                        0/0 |

### 3.2 Data Placement Comparison (Logical vs Wire vs Full Physical Bytes)

| Placement                | Codec                               | Logical B | Comp Wire B | PG Inline B | PG TOAST B | PG PK/FK Idx B | Dict B | Parquet B | **Total Physical B** | Phys/Wire | Peak Rewrite Disk B | Follower Notify B/wr | Extra Rnd Reads | Native Follower |
| ------------------------ | ----------------------------------- | --------: | ----------: | ----------: | ---------: | -------------: | -----: | --------: | -------------------: | --------: | ------------------: | -------------------: | --------------: | --------------- |
| `inline_postgres`        | `baseline_zstd_l3`                  | 5,051,355 |     911,727 |     106,496 |    835,584 |              0 |      0 |         0 |          **942,080** |     1.03× |           1,884,160 |                    0 |               0 | yes             |
| `separate_payload_table` | `baseline_zstd_l3`                  | 5,051,355 |     911,727 |     131,072 |    835,584 |         24,576 |      0 |         0 |          **991,232** |     1.09× |           1,957,888 |                  112 |               1 | **no**          |
| `parquet_read_sidecar`   | `baseline_zstd_l3`                  | 5,051,355 |     911,727 |     106,496 |    835,584 |              0 |      0 |   316,010 |        **1,258,090** |     1.38× |           1,574,100 |                    0 |               0 | yes             |
| `inline_postgres`        | `zstd_l6`                           | 5,051,355 |     842,419 |     106,496 |    770,048 |              0 |      0 |         0 |          **876,544** |     1.04× |           1,753,088 |                    0 |               0 | yes             |
| `separate_payload_table` | `zstd_l6`                           | 5,051,355 |     842,419 |     131,072 |    770,048 |         24,576 |      0 |         0 |          **925,696** |     1.10× |           1,826,816 |                  112 |               1 | **no**          |
| `parquet_read_sidecar`   | `zstd_l6`                           | 5,051,355 |     842,419 |     106,496 |    770,048 |              0 |      0 |   316,010 |        **1,192,554** |     1.42× |           1,508,564 |                    0 |               0 | yes             |
| `inline_postgres`        | `adaptive_pt_prefix_delta_zstd_l3`  | 5,051,355 |     409,995 |     114,688 |    311,296 |              0 |      0 |         0 |          **425,984** |     1.04× |             851,968 |                    0 |               0 | yes             |
| `separate_payload_table` | `adaptive_pt_prefix_delta_zstd_l3`  | 5,051,355 |     409,995 |     139,264 |    311,296 |         24,576 |      0 |         0 |          **475,136** |     1.16× |             925,696 |                  112 |               1 | **no**          |
| `parquet_read_sidecar`   | `adaptive_pt_prefix_delta_zstd_l3`  | 5,051,355 |     409,995 |     114,688 |    311,296 |              0 |      0 |   316,010 |          **741,994** |     1.81× |           1,058,004 |                    0 |               0 | yes             |
| `inline_postgres`        | `adaptive_pt_dict2_prefix_delta_l3` | 5,051,355 |     291,879 |      90,112 |    221,184 |              0 | 32,768 |         0 |          **344,064** |     1.18× |             655,360 |                    0 |               0 | yes             |
| `separate_payload_table` | `adaptive_pt_dict2_prefix_delta_l3` | 5,051,355 |     291,879 |     106,496 |    221,184 |         24,576 | 32,768 |         0 |          **385,024** |     1.32× |             712,704 |                  112 |               1 | **no**          |
| `parquet_read_sidecar`   | `adaptive_pt_dict2_prefix_delta_l3` | 5,051,355 |     291,879 |      90,112 |    221,184 |              0 | 32,768 |   316,010 |          **660,074** |     2.26× |             976,084 |                    0 |               0 | yes             |

> **Parquet rebuild cost:** Building the ZSTD-compressed columnar Parquet-equivalent sidecar (`316,010 B`) across `63,803` files took `304.6 ms` (`~15.8 MB/s` logical) and requires `2×` external sidecar disk headroom during atomic swap.

---

## 4. Formal Verification & Differential Evidence

### 4.1 Lean 4 Unbounded Proofs (`bitmagnet-lean/Bitmagnet/StorageOpt/AdaptiveEncoding.lean`)

Compiled under pinned `slean v4.36.0-slean.1.31.0` with zero `sorry`, standard axioms only, and registered in `docs/dev/rust-rewrite/spec/campaigns.txt` (**16 theorems**):

- **Lossless round-trip & repair separation (7 theorems):** `front_decode_step_roundtrip`, `front_coding_roundtrip`, `delta_coding_roundtrip`, `permutation_order_table_roundtrip`, `lossless_preserves_length_order_duplicates`, `historical_repair_distinct_from_lossless`, plus negative controls `negative_control_reorder_breaks_roundtrip` and `negative_control_dedup_breaks_roundtrip`.
- **Header-inclusive no-growth (4 theorems):** `adaptive_header_inclusive_no_growth`, `adaptive_preserves_roundtrip`, plus negative controls `negative_control_uncounted_header_breaks_nogrowth` and `negative_control_passthrough_tag_breaks_nogrowth`.
- **Bounded count-prefix & `compressed_bytes` admission (4 theorems):** `bounded_count_prefix_preserved`, `compressed_bytes_admission_monotone`, `recompression_can_shift_admission_boundary`, and negative control `negative_control_stale_compressed_bytes_breaks_admission`.

### 4.2 Spock & Native Everystate Lifecycle Models (`blob_rewrite_placement`)

Both `docs/dev/rust-rewrite/spec/blob_rewrite_placement.spock` and `docs/dev/rust-rewrite/spec/blob_rewrite_placement/BlobRewritePlacement.tla` (with `view.py` and 9 `.cfg` configs, all registered in `campaigns.txt`) achieve **exact distinct-state and depth parity** under `--exact`:

| Model / Config                    | Expected Outcome                             | Exact Distinct States | Depth |
| --------------------------------- | -------------------------------------------- | --------------------: | ----: |
| `inline_lifecycle`                | `ok` (Safety)                                |                   540 |    12 |
| `separate_table_lifecycle`        | `ok` (Safety)                                |                   540 |    12 |
| `rewrite_and_follower_progress`   | `ok` (Safety + Liveness `FollowerCatchesUp`) |                    12 |     5 |
| `bug_dict_loss_no_fallback`       | `invariant ReadersAlwaysDecode`              |                   167 |     6 |
| `bug_stale_compressed_bytes`      | `invariant CompressedBytesConsistent`        |                     3 |     2 |
| `bug_separate_table_skips_notify` | `invariant FollowerNeverMissesChange`        |                    46 |     4 |
| `bug_mixed_version_reader_crash`  | `invariant ReadersAlwaysDecode`              |                    17 |     3 |
| `bug_corrupt_interrupted_rewrite` | `invariant NoPartialRewriteExposed`          |                    67 |     5 |
| `bug_never_notifies_follower`     | `liveness FollowerCatchesUp`                 |                    12 |     5 |

### 4.3 Ephyra Differential, Cap `±1`, Real Go Fixtures & Planted Controls (`tests/adaptive_encoding_807.rs`)

- **120 randomized Ephyra campaigns** (`seed = 20270807`) across all 10 codec variants reaching all 8 coverage labels (`empty`, `single`, `multi`, `unicode/CJK`, `historical stale extension preserved losslessly`, `duplicate file entry preserved`, `adaptive passthrough kept raw baseline`, `adaptive codec beat baseline including header`).
- **Real Go fixture parity:** Verifies bounded count-prefix reads and lossless round-trip across all 10 codecs on `basic.blob`, `edge.blob`, `single.blob`, and `empty.blob`, plus explicit separation of `ConversionMode::HistoricalRepair` vs `ConversionMode::Lossless`.
- **Cap `±1` boundary probes (`limit - 1`, `limit`, `limit + 1`):** Verified for `max_compressed_bytes`, `max_decompressed_bytes`, `max_files`, `max_owned_string_bytes`, and `composer.rs` `compressed_blob_cap` admission.
- **Fail-closed fault handling:** Verified zero panics on dictionary loss (`MissingDictionary`), every byte truncation prefix `0..len` on both single-frame and block-chunked blobs, tampered header count/length, unknown codec tags, and invalid magic bytes.
- **5 planted negative controls:** Lossy reorder, lossy deduplication, Ephyra-refuted `UncountedHeaderGrowth`, 1-byte `PassthroughWrapperTag`, and stale `compressed_bytes` admission drift.

---

## 5. Remaining Assumptions & Action Plan Before `adopt`

1. **Synthetic vs live production corpus:** Real torrent file-list distributions (long-tail path entropy, single-file vs multi-file mix, and real PostgreSQL TOAST compression/fillfactor behavior) must be measured on a disposable production-scale restore (`live_restore_verified = true`) before adopting any new wire format.
2. **Rolling reader upgrade & Go/Rust parity:** `BMF\x02` containers require every Go and Rust reader to deploy dual-format decode support _before_ enabling any writer to emit `BMF\x02` (as verified in `bug_mixed_version_reader_crash`). Pass-through rows remain readable by legacy binaries, and `zstd_l6` requires no reader upgrade.
3. **Explicit admission review:** Before recompressing existing blobs on a restore, measure exact torrent count crossing `compressed_blob_cap` (`composer.rs` L472–L577) and obtain explicit sign-off on observable search-refinement admission changes.
4. **Shared dictionary governance (if pursued):** If `adaptive_pt_dict2_prefix_delta_l3` is evaluated on a live restore, dictionaries must be stored durably (immutable by `dict_id` with pooled `DDict` caching in readers) and never retired while any committed blob references them without a V1 fallback. Prefer `adaptive_pt_prefix_delta_zstd_l3` (zero dictionary lifecycle risk, `-55%` wire/physical bytes) unless live-restore measurements show dictionary compression yields a decisive marginal win at production scale.
