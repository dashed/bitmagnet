# Reproducible Storage Proofs and Pareto Comparisons in CI (`#809`)

This runbook documents how BitMagnet keeps storage-optimization proofs, bounded
enumeration, planted negative controls, and physical Pareto comparisons
reproducible locally and in CI (part of umbrella `#793`, building on `#794`,
`#795`, `#796`, `#797`, `#802`, and `#810`).

> **Strict Safety Boundary:** The storage optimizer, benchmark harness, and CI
> workflows are **strictly read-only or disposable-container only**. They can
> **never** deploy migrations, alter indexes, or rewrite any live database.
> Published artifacts contain only aggregate footprints, latency percentiles,
> variance intervals, query plan shapes, and SHA-256 fingerprints — **zero raw
> private data**.

## 1. Assurance Levels vs. Performance Evidence

BitMagnet keeps formal assurance levels strictly separate from empirical
performance measurements:

- **Assurance levels (`L1`–`L6`)** live in
  [`docs/dev/rust-rewrite/spec/assurance.toml`](rust-rewrite/spec/assurance.toml)
  and are backed by Lean 4 theorems (`Bitmagnet.StorageOpt.*` under pinned
  `slean`), Ephyra differential conformance (`file-filter-oracle`), Kani
  implementation proofs, Semguard structural rules (`storage-opt-accounting.dl`),
  and planted-bug controls (`planted/storage-opt.toml`).
- **Performance evidence** (PostgreSQL heap/TOAST/index + external sidecar
  bytes, p95/p99 latency, throughput, repeated-run CI95 uncertainty intervals,
  and Pareto frontiers) is empirical only. It **never** establishes or replaces
  an assurance level, and **no latency or disk saving can ever excuse a
  correctness, soundness, or parity failure**.

## 2. Fast Affected-Checks Lane (Required CI & Local)

Required CI (`.github/workflows/rust.yml`, job `storage-opt` plus `lean`,
`test`, `test-search-pg`, and `.github/workflows/semguard.yml`) verifies:

1. **Shared pinned `slean` toolchain (`#810`):** Verifies
   `bitmagnet-lean/slean-toolchain.json`, records the actual `slean` and `lean`
   compiler versions, and rejects official Lean or ambient `PATH`/`elan`
   fallbacks.
2. **Lean theorem & axiom inventory:** Builds `Bitmagnet.StorageOpt.*` and
   `file-filter-oracle`, checks theorem counts and axiom lists (allowing only
   `propext`, `Classical.choice`, `Quot.sound`), and rejects missing or
   substituted checks.
3. **Reference oracle conformance:** Runs 2,000 randomized Ephyra cases
   comparing Rust `bitmagnet-storage-opt::file_filter` against the executable
   Lean 4 `file-filter-oracle`.
4. **Bounded enumeration & CEGIS/Pareto/Z3 cross-check:** Verifies all
   `Bell(8) = 4,140` partitions (`38,154,240` cases), byte-for-byte
   deterministic CEGIS + Pareto/Minimax manifests, agreement across Exhaustive,
   Branch-and-Bound, and Z3, and all 5 `#809` negative controls.
5. **Planted negative controls (`planted/storage-opt.toml`):** Mutates
   authoritative decision owners and verifies nonzero selected cases, expected
   witnesses, and refusal of knowingly incorrect fast designs.
6. **Deterministic `#802` fixtures & Semguard structural guard:** Runs
   `summary_benchmark_ephyra`, a deterministic `summary-bench` smoke run, and
   Semguard rule `storage-opt-accounting.dl`.

### Exact Local Commands

Run these whenever you change schemas, file-summary codecs, query planners, or
workload definitions:

```bash
# 1. Activate and verify the pinned slean toolchain (#810)
eval "$(python3 -B bitmagnet-lean/toolchain.py print-env)"
python3 -B bitmagnet-lean/toolchain.py check --project bitmagnet-lean

# 2. Build StorageOpt Lean proofs and executable oracle
(cd bitmagnet-lean && "$LAKE" build --wfail \
  Bitmagnet.StorageOpt.FileFilter \
  Bitmagnet.StorageOpt.ParetoMinimax \
  Bitmagnet.StorageOpt.ExactTopK \
  Bitmagnet.StorageOpt.TextProjection \
  file-filter-oracle)

# 3. Run reference oracle conformance, minimax, CEGIS/Z3, and all 5 negative controls
BITMAGNET_LEAN_FILE_FILTER_ORACLE="$PWD/bitmagnet-lean/.lake/build/bin/file-filter-oracle" \
  cargo test --manifest-path bitmagnet-rs/Cargo.toml --locked \
    -p bitmagnet-storage-opt --test lean_file_filter -- --ignored --nocapture
cargo test --manifest-path bitmagnet-rs/Cargo.toml --locked \
  -p bitmagnet-storage-opt -p bitmagnet-storage-bench --no-fail-fast
cargo run --manifest-path bitmagnet-rs/Cargo.toml --locked \
  -p bitmagnet-storage-opt -- ci-check --with-z3 --json

# 4. Run planted negative controls (requires prebuilt Lean oracle helper)
mkdir -p /tmp/bitmagnet-helpers
cp bitmagnet-lean/.lake/build/bin/file-filter-oracle /tmp/bitmagnet-helpers/lean-file-filter-oracle
HELPERS=/tmp/bitmagnet-helpers python3 -B docs/dev/rust-rewrite/spec/planted_bugs.py run storage-opt

# 5. Verify Semguard structural rules and assurance matrix
(cd bitmagnet-rs && semguard check && python3 -B .semguard/check.py && python3 -B .semguard/public-names/check.py)
python3 -B docs/dev/rust-rewrite/spec/assurance.py check
python3 -B .github/limits.py
python3 -B .github/changed.py controls
```

## 3. Repeatable Larger Run on Disposable PostgreSQL

Trigger the opt-in disposable workflow on any branch (it provisions an
ephemeral `postgres:16-alpine` service container and never touches live data):

```bash
gh workflow run storage-opt-disposable.yml \
  --ref alberto/my-fork \
  -f seed=802 \
  -f corpus_torrents=240 \
  -f replicates=5 \
  -f smoke_torrents=96 \
  -f policy=balanced-minimax
```

To compare the new run directly against a previous disposable run's Pareto
frontier, pass the earlier workflow run ID:

```bash
gh workflow run storage-opt-disposable.yml \
  --ref alberto/my-fork \
  -f baseline_run_id=<PREVIOUS_RUN_ID>
```

Each run uploads the `storage-opt-disposable-report` artifact containing:

- `storage-opt-repro-report.json` and `storage-opt-repro-report.md` (git
  revision, runner OS/arch/CPU/RAM, PostgreSQL version & tracked GUC SHA-256,
  pinned `slean`/`lean`/`z3` versions, corpus & workload SHA-256 fingerprints,
  seed, query plans, per-class variance/CI95 uncertainty, Pareto frontier, and
  replay commands)
- `optimizer-manifest.json`, `ci-check.json`, `summary-bench.json`,
  `pg-benchmark.json`, `pg-summary-compare.json`, and `explain/` plans
- `frontier-comparison.json` / `frontier-comparison.md` when `baseline_run_id`
  is supplied

## 4. Comparing Against a Previous Frontier Locally

Download two `storage-opt-repro-report.json` artifacts and run the fail-closed
comparator:

```bash
cargo run --manifest-path bitmagnet-rs/Cargo.toml --locked \
  -p bitmagnet-storage-opt -- compare-reports \
  --baseline /path/to/previous/storage-opt-repro-report.json \
  --candidate /path/to/new/storage-opt-repro-report.json \
  --out-json /tmp/frontier-comparison.json \
  --out-md /tmp/frontier-comparison.md
```

### Interpreting Verdicts, Uncertainty, and Advisory Trial Guardrails

- **`Passed`:** Like environments matched, all required workloads (`rare_vob`,
  `selective_mkv`, `cjk`, `deep_pagination`) were present with sufficient
  repeated runs and bounded noise, every candidate passed full persistent disk
  reconciliation (including all sidecar bytes), and zero soundness or parity
  failures occurred.
- **`InsufficientEvidence` (non-zero exit):** Environment mismatch (hardware,
  PostgreSQL version, PG GUC config fingerprint, corpus/workload fingerprint,
  pinned toolchain/solver, or synthetic vs. live), stale/expired report, fewer
  than `min_run_count` replicates, or CI95 half-width exceeding 25% of the
  estimate. Rerun both baseline and candidate in the same environment before
  drawing conclusions.
- **`Rejected` (non-zero exit):** Hard integrity failure — any correctness or
  parity failure (`Refuted` or `Unknown` admitted), any candidate shifting disk
  to an uncounted sidecar, any omitted required workload, or a silently skipped
  checker (zero selected cases, missing compiler version, missing witnesses, or
  skipped oracle).
- **Optional Trial Guardrails (Advisory Only):** Reported alongside net disk
  savings for each applicable workload:
  - At most **5% p95 latency regression** (`500 bps`)
  - At most **10% p99 latency regression** (`1000 bps`)
  - At most **5% throughput loss** (`-500 bps`)
  - These thresholds are explicitly marked `enforced: false` until calibrated
    against repeated baselines on stable hardware. Always inspect the
    `uncertainty_overlaps` flag before acting on small deltas.

## 5. Five Mandatory Negative Controls Covered

| Defect class                   | Structural / Automated Check                                                               | Expected Outcome                                                           |
| ------------------------------ | ------------------------------------------------------------------------------------------ | -------------------------------------------------------------------------- |
| 1. Bypass / uncounted sidecar  | Semguard `storage-opt-accounting.dl` + `compare-reports` + `planted/storage-opt.toml`      | Hard `Rejected` (`UncountedSidecarOrDiskBypass`) / Semguard violation      |
| 2. Stale / incomparable report | `compare-reports` environment & expiry checks + `planted/storage-opt.toml`                 | `InsufficientEvidence` (`StaleReportExpired`, hardware/PG/corpus mismatch) |
| 3. Omitted workload            | `compare-reports` required classes (`rare_vob`, `selective_mkv`, `cjk`, `deep_pagination`) | Hard `Rejected` (`OmittedWorkload`)                                        |
| 4. Silently skipped checker    | `campaigns.py theorems`, `toolchain.py check`, `compare-reports` `CheckerIntegrityRecord`  | Hard `Rejected` (`SilentlySkippedChecker`)                                 |
| 5. Invalid fast design         | CEGIS soundness gate, `planted/storage-opt.toml`, `compare-reports`                        | Hard `Rejected` (`CorrectnessFailure`) regardless of latency or disk wins  |

## 6. Proposing a Reversible Storage Change

1. Update the formal model (`bitmagnet-lean/Bitmagnet/StorageOpt/*.lean`) and
   pure decision kernel (`bitmagnet-rs/crates/bitmagnet-storage-opt/`) first.
2. Run the full local verification suite from Section 2, including planted
   controls and Semguard.
3. Run `storage-opt-disposable.yml` with the same seed and corpus size as your
   baseline run, passing `baseline_run_id` to inspect the frontier diff, net
   disk savings (including all sidecars), uncertainty intervals, and advisory
   trial guardrails.
4. Keep every schema or codec proposal **additive and reversible** (dual-write
   or opt-in flag with a verified fallback path to the authoritative file list,
   plus an explicit rollback migration) and validate it on a disposable restore
   copy via `bitmagnet-storage-bench` before proposing a PR against
   `alberto/my-fork`.
