#[allow(
    dead_code,
    unused_imports,
    reason = "a local command has no HTTP probes"
)]
#[path = "../../bitmagnet-program/tests/support/mod.rs"]
mod support;

use std::fs;
use std::path::Path;
use support::Running;

/// Match the Go command's refusals, retry and exact published bytes.
fn rerun_matches_go(fixture_name: &str) -> serde_json::Value {
    let fixture = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../../testdata/parity/classifier-tape-rerun")
        .join(fixture_name);
    let output_dir = Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!(
        "bitmagnet-tape-rerun-cross-language-{fixture_name}-{}",
        std::process::id()
    ));
    fs::create_dir(&output_dir).expect("create output dir");
    let rust_report = output_dir.join("rust-report.json");
    let tape = fixture.join("tape");
    let expected = fs::read(fixture.join("go-report.json")).expect("read Go report");

    let run = |input: &Path, code: i32, reason: &str, published: Option<&[u8]>| {
        let said = Running::start(env!("CARGO_BIN_EXE_bitmagnet-tape-rerun"), |command| {
            command
                .current_dir(&output_dir)
                .arg("--tape-dir")
                .arg(input)
                .arg("--output")
                .arg(&rust_report);
        })
        .ends_with(code);
        if !reason.is_empty() {
            assert!(
                said.contains(reason),
                "expected a refusal mentioning {reason}"
            );
        }
        let files = fs::read_dir(&output_dir)
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        assert_eq!(files.len(), usize::from(published.is_some()));
        if let Some(report) = published {
            assert!(files[0].file_type().unwrap().is_file());
            let actual = fs::read(&rust_report).expect("read Rust report");
            assert!(actual.as_slice() == report, "unexpected report contents");
        }
    };

    run(&output_dir, 1, "load classifier tape", None);
    let previous = b"previous report\n";
    fs::write(&rust_report, previous).unwrap();
    run(&tape, 1, "publish create-only rerun report", Some(previous));
    fs::remove_file(&rust_report).unwrap();
    run(&tape, 0, "", Some(&expected));

    fs::remove_file(&rust_report).unwrap();
    fs::remove_dir(output_dir).unwrap();
    serde_json::from_slice(&expected).expect("decode Go report")
}

#[test]
fn rust_report_matches_go_byte_for_byte() {
    let report = rerun_matches_go("example");
    let records = report["records"].as_array().expect("report records");
    assert_eq!(report["schema"], "bitmagnet.classifier-tape-rerun/v2");
    assert_eq!(
        report["acquisitionPlanDigest"],
        "sha256:c6febd6d4dbcc762050d5a4d38d401dc0d56f50f901b88fc252a382a83b455fe"
    );
    for workflow in [
        "tape_evidence_action_entries",
        "tape_evidence_unmatched",
        "tape_evidence_deleted",
    ] {
        assert!(
            records.iter().any(|record| record["workflow"] == workflow),
            "fixture must cover {workflow}"
        );
    }
    assert!(
        records.iter().any(|record| {
            record["actionEntries"].as_array().is_some_and(|entries| {
                entries
                    .iter()
                    .any(|entry| entry["name"] == "attach_local_content_by_id")
            })
        }),
        "fixture must cover the by-ID action path"
    );
    assert!(
        records.iter().any(|record| {
            record["writeSet"]["contents"]
                .as_array()
                .is_some_and(|contents| {
                    contents.iter().any(|content| {
                        content["identifiers"]["imdb"]
                            .as_str()
                            .is_some_and(|identifier| !identifier.is_empty())
                    })
                })
        }),
        "fixture must cover non-empty content identifiers"
    );
    assert!(
        records.iter().any(|record| {
            record["classification"]["baseTitle"] == "Cinderella"
                && record["classification"]["date"]["year"] == 1950
        }),
        "fixture must cover classifier-only title and date evidence"
    );
    for record in records
        .iter()
        .filter(|record| record["outcome"] == "deleted" || record["outcome"] == "unmatched")
    {
        assert_eq!(record["classification"]["contentType"], "");
        assert!(record["classification"]["baseTitle"].is_null());
        assert!(record["classification"]["date"].is_null());
        assert_eq!(
            record["classification"]["outcome"], record["outcome"],
            "terminal classifier normalization must agree with the tape outcome"
        );
        assert!(record["classification"]["error"].is_string());
    }
}

/// Go's recorder writes `delete_content_types` by name; Rust reads those bytes
/// and must reach Go's verdict on each subject.
#[test]
fn delete_content_types_report_matches_go_byte_for_byte() {
    let report = rerun_matches_go("delete-content-types");
    let outcomes: Vec<_> = report["records"]
        .as_array()
        .expect("report records")
        .iter()
        .map(|record| {
            (
                record["subject"].as_str().expect("subject"),
                record["outcome"].as_str().expect("outcome"),
            )
        })
        .collect();
    assert_eq!(
        outcomes,
        [
            ("00000000000000000000000000000000de1e7e01", "deleted"),
            ("00000000000000000000000000000000de1e7e02", "completed"),
            ("00000000000000000000000000000000de1e7e03", "deleted"),
        ]
    );
}
