//! Live PostgreSQL integration tests for `bitmagnet-storage-bench` (#795).
//!
//! Runs against a disposable PostgreSQL database with Goose migrations applied
//! (`BITMAGNET_POSTGRES_DSN`). Exercises both Command 1 (`inventory`) and
//! Command 2 (`benchmark` / `smoke`) end-to-end through the real CLI binary,
//! including positive and negative controls.

use std::process::Command;

use serde_json::Value;

fn bin_path() -> &'static str {
    env!("CARGO_BIN_EXE_bitmagnet-storage-bench")
}

fn pg_dsn() -> String {
    std::env::var("BITMAGNET_POSTGRES_DSN")
        .or_else(|_| std::env::var("POSTGRES_DSN"))
        .expect("BITMAGNET_POSTGRES_DSN or POSTGRES_DSN must be set for ignored PG tests")
}

#[test]
#[ignore = "requires disposable PostgreSQL with Goose migrations applied (BITMAGNET_POSTGRES_DSN)"]
fn end_to_end_inventory_and_smoke_benchmark_against_disposable_pg() {
    let dsn = pg_dsn();
    let work = tempfile::tempdir().expect("tempdir");

    // 1. Negative control: benchmark without --allow-disposable-dsn MUST refuse.
    let refused_no_flag = Command::new(bin_path())
        .args(["benchmark", "--dsn", &dsn, "--mode", "smoke"])
        .output()
        .expect("run benchmark without allow flag");
    assert!(
        !refused_no_flag.status.success(),
        "benchmark must fail without --allow-disposable-dsn"
    );

    // 2. Negative control: benchmark against unmarked `bitmagnet` DB without
    //    --confirm-disposable-db MUST refuse.
    let refused_unmarked = Command::new(bin_path())
        .args([
            "benchmark",
            "--dsn",
            &dsn,
            "--mode",
            "smoke",
            "--allow-disposable-dsn",
        ])
        .output()
        .expect("run benchmark without confirmation on unmarked DB");
    assert!(
        !refused_unmarked.status.success(),
        "benchmark must fail on unmarked `bitmagnet` database without --confirm-disposable-db"
    );

    // 3. Positive control: full smoke benchmark (cold + warm + concurrent writes + EXPLAIN JSON).
    let explain_dir = work.path().join("explain");
    let bench_out = work.path().join("benchmark.json");
    let sidecar_dir = work.path().join("parquet_sidecar");
    std::fs::create_dir_all(&sidecar_dir).expect("create sidecar dir");
    std::fs::write(sidecar_dir.join("fact.parquet"), vec![7_u8; 4096]).expect("write sidecar file");
    let sidecar_arg = format!("parquet={}", sidecar_dir.display());

    let bench = Command::new(bin_path())
        .args([
            "benchmark",
            "--dsn",
            &dsn,
            "--mode",
            "smoke",
            "--allow-disposable-dsn",
            "--confirm-disposable-db",
            "bitmagnet",
            "--seed",
            "795",
            "--smoke-torrents",
            "48",
            "--cold-runs",
            "1",
            "--warm-runs",
            "2",
            "--concurrent-writes",
            "--sidecar-dir",
            &sidecar_arg,
            "--explain-dir",
            explain_dir.to_str().unwrap(),
            "--out",
            bench_out.to_str().unwrap(),
        ])
        .output()
        .expect("run smoke benchmark");
    assert!(
        bench.status.success(),
        "smoke benchmark failed:\nstdout={}\nstderr={}",
        String::from_utf8_lossy(&bench.stdout),
        String::from_utf8_lossy(&bench.stderr)
    );

    let bench_json: Value =
        serde_json::from_str(&std::fs::read_to_string(&bench_out).expect("read bench json"))
            .expect("parse bench json");
    assert_eq!(bench_json["synthetic"], Value::Bool(true));
    assert_eq!(bench_json["disposable_guard_passed"], Value::Bool(true));
    assert_eq!(bench_json["validation"]["passed"], Value::Bool(true));

    let phases = bench_json["phases"].as_array().expect("phases array");
    assert_eq!(
        phases.len(),
        3,
        "expected cold, warm, and concurrent phases"
    );
    for phase in phases {
        let classes = phase["classes"].as_object().expect("classes map");
        assert_eq!(classes.len(), 12, "all 12 query classes must be present");
        for (name, metrics) in classes {
            assert!(
                metrics["sample_count"].as_u64().unwrap_or(0) > 0,
                "class {name} must have > 0 samples"
            );
            assert_eq!(
                metrics["skipped_count"].as_u64().unwrap_or(1),
                0,
                "class {name} must have 0 skipped"
            );
            assert_eq!(
                metrics["error_count"].as_u64().unwrap_or(1),
                0,
                "class {name} must have 0 errors"
            );
            assert!(
                metrics["explain"].is_object(),
                "class {name} must have EXPLAIN summary"
            );
        }
        assert!(
            classes["fallback_query"]["full_blob_fetches"]
                .as_u64()
                .unwrap_or(0)
                > 0,
            "fallback_query must record full blob fetches"
        );
        assert!(
            classes["fallback_query"]["bytes_decoded"]
                .as_u64()
                .unwrap_or(0)
                > 0,
            "fallback_query must record decoded blob bytes"
        );
        assert!(
            classes["same_file_size_range"]["rejected_candidates"]
                .as_u64()
                .unwrap_or(0)
                > 0,
            "same_file_size_range must reject false-positive candidates"
        );
    }

    let concurrent_phase = &phases[2];
    assert!(
        concurrent_phase["ingestion"]["committed_saves"]
            .as_u64()
            .unwrap_or(0)
            > 0,
        "concurrent phase must record committed saves"
    );

    // 4. Positive control: read-only snapshot inventory + validate + reconcile.
    let inv_out = work.path().join("inventory.json");
    let inv = Command::new(bin_path())
        .args([
            "inventory",
            "--dsn",
            &dsn,
            "--synthetic",
            "--seed",
            "795",
            "--sidecar-dir",
            &sidecar_arg,
            "--out",
            inv_out.to_str().unwrap(),
        ])
        .output()
        .expect("run inventory");
    assert!(
        inv.status.success(),
        "inventory failed:\nstderr={}",
        String::from_utf8_lossy(&inv.stderr)
    );

    let inv_json: Value =
        serde_json::from_str(&std::fs::read_to_string(&inv_out).expect("read inv json"))
            .expect("parse inv json");
    assert_eq!(inv_json["read_only_verified"], Value::Bool(true));
    assert_eq!(inv_json["reconciliation"]["passed"], Value::Bool(true));
    assert_eq!(
        inv_json["sidecars"]["total_sidecar_bytes"],
        Value::from(4096)
    );

    let val_inv = Command::new(bin_path())
        .args([
            "validate",
            "--kind",
            "inventory",
            "--input",
            inv_out.to_str().unwrap(),
        ])
        .output()
        .expect("validate inventory");
    assert!(val_inv.status.success(), "validate inventory must pass");

    let val_bench = Command::new(bin_path())
        .args([
            "validate",
            "--kind",
            "benchmark",
            "--input",
            bench_out.to_str().unwrap(),
        ])
        .output()
        .expect("validate benchmark");
    assert!(val_bench.status.success(), "validate benchmark must pass");

    let rec_out = work.path().join("reconciled.json");
    let rec = Command::new(bin_path())
        .args([
            "reconcile",
            "--input",
            inv_out.to_str().unwrap(),
            "--out",
            rec_out.to_str().unwrap(),
        ])
        .output()
        .expect("reconcile inventory");
    assert!(rec.status.success(), "reconcile inventory must pass");

    // 5. Negative control on real emitted report: remove one query class -> validate MUST fail.
    let mut tampered = bench_json.clone();
    tampered["phases"][0]["classes"]
        .as_object_mut()
        .unwrap()
        .remove("cjk_search");
    let tampered_path = work.path().join("tampered_bench.json");
    std::fs::write(
        &tampered_path,
        serde_json::to_string_pretty(&tampered).unwrap(),
    )
    .expect("write tampered");
    let val_tampered = Command::new(bin_path())
        .args([
            "validate",
            "--kind",
            "benchmark",
            "--input",
            tampered_path.to_str().unwrap(),
        ])
        .output()
        .expect("validate tampered");
    assert!(
        !val_tampered.status.success(),
        "tampered benchmark missing a query class must fail closed"
    );
}

#[test]
#[ignore = "requires disposable PostgreSQL with Goose migrations applied (BITMAGNET_POSTGRES_DSN)"]
fn file_summary_candidates_pg_footprint_and_explain_comparison() {
    let dsn = pg_dsn();
    let work = tempfile::tempdir().expect("tempdir");

    // 1. Negative control: pg-summary-compare without --allow-disposable-dsn MUST refuse.
    let refused = Command::new(bin_path())
        .args(["pg-summary-compare", "--dsn", &dsn])
        .output()
        .expect("run pg-summary-compare without allow flag");
    assert!(
        !refused.status.success(),
        "pg-summary-compare must refuse without --allow-disposable-dsn"
    );

    // 2. Positive control: live disposable PG footprint + EXPLAIN (ANALYZE, BUFFERS) comparison.
    let out_path = work.path().join("pg_summary_compare.json");
    let run = Command::new(bin_path())
        .args([
            "pg-summary-compare",
            "--dsn",
            &dsn,
            "--allow-disposable-dsn",
            "--confirm-disposable-db",
            "bitmagnet",
            "--seed",
            "802",
            "--corpus-torrents",
            "96",
            "--out",
            out_path.to_str().unwrap(),
        ])
        .output()
        .expect("run pg-summary-compare");
    assert!(
        run.status.success(),
        "pg-summary-compare failed:\nstdout={}\nstderr={}",
        String::from_utf8_lossy(&run.stdout),
        String::from_utf8_lossy(&run.stderr)
    );

    let report: bitmagnet_storage_bench::pg_summary_compare::PgCandidateComparisonReport =
        serde_json::from_str(&std::fs::read_to_string(&out_path).expect("read comparison json"))
            .expect("parse PgCandidateComparisonReport");

    assert_eq!(report.corpus_torrents, 96);
    assert!(
        report.parity_verified,
        "all PostgreSQL candidate layouts must return identical torrent sets"
    );
    assert!(
        report.count_precedence_verified,
        "count precedence must match authoritative contract on live PostgreSQL rows"
    );
    assert!(
        report.compressed_bytes_admission_verified,
        "summary-first compressed_bytes must match octet_length(files_data) on live PostgreSQL rows"
    );

    let base = &report.footprints["current_baseline"];
    let jsonb_only = &report.footprints["jsonb_membership_only"];
    let bins = &report.footprints["threshold_bins_3b"];
    let bitmaps = &report.footprints["occupancy_bitmaps_8b"];

    assert!(base.total_bytes > 0);
    assert!(jsonb_only.total_bytes > 0);
    assert!(bins.total_bytes > 0);
    assert!(bitmaps.total_bytes > 0);

    // Dropping torrent_file_summary + its duplicate GIN MUST strictly reduce real PG index & total bytes!
    assert!(
        jsonb_only.indexes_bytes < base.indexes_bytes,
        "removing duplicate summary GIN must reduce real PostgreSQL indexes_bytes ({} vs {})",
        jsonb_only.indexes_bytes,
        base.indexes_bytes
    );
    assert!(
        jsonb_only.total_bytes < base.total_bytes,
        "removing torrent_file_summary + duplicate GIN must reduce real PostgreSQL total_bytes ({} vs {})",
        jsonb_only.total_bytes,
        base.total_bytes
    );

    // Verify EXPLAIN (ANALYZE, BUFFERS) captured for every candidate and query class,
    // and that threshold-bin / bitmap candidates decode strictly fewer blobs than baseline
    // on the same-file `mkv` [1 GiB, 4 GiB] query!
    let base_sf = report.queries["current_baseline"]
        .iter()
        .find(|q| q.query_name == "same_file_mkv_1g_4g")
        .expect("baseline same_file query");
    let bmp_sf = report.queries["occupancy_bitmaps_8b"]
        .iter()
        .find(|q| q.query_name == "same_file_mkv_1g_4g")
        .expect("bitmap same_file query");
    assert_eq!(base_sf.rows_returned, bmp_sf.rows_returned);
    assert!(
        bmp_sf.blobs_decoded < base_sf.blobs_decoded,
        "8-bit bucket bitmap must eliminate blob decodes on aligned [1 GiB, 4 GiB] query ({} vs {})",
        bmp_sf.blobs_decoded,
        base_sf.blobs_decoded
    );
    for (cand, qlist) in &report.queries {
        assert_eq!(
            qlist.len(),
            4,
            "candidate {cand} must have 4 PG EXPLAIN queries"
        );
        for q in qlist {
            assert!(
                !q.root_node_type.is_empty(),
                "candidate {cand} query {} missing EXPLAIN plan node",
                q.query_name
            );
        }
    }
}
