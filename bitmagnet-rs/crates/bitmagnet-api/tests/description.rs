//! What the program prints, and the bounds and accuracy of its OpenAPI description.

use std::os::fd::OwnedFd;
use std::os::unix::net::UnixStream;
use std::process::{Command, Stdio};

use bitmagnet_api::Api;
use serde_json::Value;

fn api() -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_bitmagnet-api"));
    cmd.env_clear();
    cmd
}

fn invalid_settings() -> Command {
    let mut cmd = api();
    cmd.env("LISTEN_ADDR", "invalid")
        .env("BITMAGNET_API_EXPECTED_GOOSE_VERSION", "invalid");
    cmd
}

fn closed_pipe() -> Stdio {
    let (output, gone) = UnixStream::pair().unwrap();
    drop(gone);
    OwnedFd::from(output).into()
}

#[test]
fn the_version_needs_no_server_settings() {
    for (flag, setting, version) in [
        ("--version", None, env!("CARGO_PKG_VERSION")),
        ("-v", Some("v0-fixture"), "v0-fixture"),
        ("--version", Some(""), ""),
    ] {
        let mut cmd = invalid_settings();
        if let Some(value) = setting {
            cmd.env("BITMAGNET_VERSION", value);
        }
        let printed = cmd.arg(flag).output().unwrap();
        assert!(printed.status.success(), "standalone version failed");
        assert_eq!(
            printed.stdout,
            format!("bitmagnet-api version {version}\n").as_bytes()
        );
        assert!(printed.stderr.is_empty());
    }
}

#[test]
fn the_version_flag_must_stand_alone() {
    for args in [
        &["--version", "describe"][..],
        &["describe", "--version"],
        &["--version", "-v"],
        &["--version=value"],
        &["-vv"],
    ] {
        let refused = api().args(args).output().unwrap();
        assert_eq!(refused.status.code(), Some(2));
        assert!(refused.stdout.is_empty());
    }
}

#[test]
fn a_version_that_nobody_gets_is_a_failure() {
    let failed = api().arg("-v").stdout(closed_pipe()).output().unwrap();
    assert_eq!(failed.status.code(), Some(1));
}

#[test]
fn the_program_prints_the_description() {
    for mut cmd in [api(), invalid_settings()] {
        let printed = cmd.arg("describe").output().unwrap();
        assert!(printed.status.success(), "standalone description failed");
        assert!(printed.stderr.is_empty());
        let printed: Value = serde_json::from_slice(&printed.stdout).unwrap();
        assert!(&printed == Api::new().description());
    }
}

/// Such as `describe | head`, or a full disk. The file is then not whole.
#[test]
fn a_description_that_nobody_gets_is_a_failure() {
    let failed = api()
        .arg("describe")
        .stdout(closed_pipe())
        .output()
        .unwrap();
    assert_eq!(failed.status.code(), Some(1), "{failed:?}");
}

#[test]
fn the_file_is_up_to_date() {
    let file: Value = serde_json::from_str(include_str!("../openapi.json")).expect("JSON");
    let api = Api::new();
    if &file != api.description() {
        // Whoever can't build it here takes it from the log of CI.
        println!("{:#}", api.description());
        panic!(
            "write it again: \
             cargo run -p bitmagnet-api -- describe > crates/bitmagnet-api/openapi.json"
        );
    }
}

/// Whoever adds an endpoint gets this for nothing: each list, text and number that a request can
/// have needs a bound, and each object has to refuse what it doesn't know.
#[test]
fn every_part_of_a_request_has_a_bound() {
    let api = Api::new();
    let description = api.description();
    let mut parts = 0;
    let paths = description["paths"].as_object().expect("paths");
    for (path, operations) in paths {
        for (method, operation) in operations.as_object().expect("operations") {
            let Some(body) = operation.get("requestBody") else {
                continue;
            };
            if path == "/import" {
                assert_eq!(method, "post");
                let lines = &body["content"]["application/x-ndjson"]["schema"];
                assert_eq!(lines["x-max-line-bytes"], bitmagnet_importer::LONGEST_LINE);
                let headers = operation["parameters"].as_array().expect("headers");
                assert_eq!(headers.len(), 2);
                for header in headers {
                    assert_eq!(header["in"], "header");
                    parts += bounded(description, &header["schema"], path);
                }
                let answers = &operation["responses"];
                assert_eq!(
                    answers["200"]["content"]["text/plain"]["schema"]["type"],
                    "string"
                );
                assert_eq!(
                    answers["default"]["content"]["application/json"]["schema"]["$ref"],
                    "#/components/schemas/ErrorAnswer"
                );
                continue;
            }
            let schema = &body["content"]["application/json"]["schema"];
            let at = format!("{method} {path}");
            parts += bounded(description, schema, &at);
        }
    }
    assert!(parts > 20, "only {parts} parts were looked at");
}

/// How many parts `schema` has. Panics at one that is without a bound.
fn bounded(description: &Value, schema: &Value, at: &str) -> usize {
    if let Some(name) = schema.get("$ref") {
        let pointer = name.as_str().expect("a reference").trim_start_matches('#');
        let target = description.pointer(pointer).expect(pointer);
        return bounded(description, target, at);
    }
    if let Some(choices) = schema.get("anyOf").or(schema.get("oneOf")) {
        let choices = choices.as_array().expect("choices").iter();
        return choices.map(|choice| bounded(description, choice, at)).sum();
    }
    if schema.get("enum").is_some() || schema.get("const").is_some() {
        return 1;
    }

    let types: Vec<_> = match &schema["type"] {
        Value::Array(types) => types.iter().filter_map(Value::as_str).collect(),
        one => one.as_str().into_iter().collect(),
    };
    assert!(!types.is_empty(), "{at} can be anything: {schema}");
    let has = |bound: &str| assert!(schema.get(bound).is_some(), "{at} has no {bound}");
    let mut parts = 1;
    for kind in types {
        match kind {
            "null" | "boolean" => {}
            "string" => has("maxLength"),
            "integer" | "number" => {
                has("minimum");
                has("maximum");
            }
            "array" => {
                has("maxItems");
                parts += bounded(description, &schema["items"], &format!("{at}[]"));
            }
            "object" => {
                let more = &schema["additionalProperties"];
                assert_eq!(more, false, "{at} takes what it doesn't know");
                for (name, property) in schema["properties"].as_object().expect("properties") {
                    parts += bounded(description, property, &format!("{at}.{name}"));
                }
            }
            other => panic!("{at} is {other}"),
        }
    }
    parts
}
