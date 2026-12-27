//! The OpenAPI description: that the file in the repository is the current one, that the program prints
//! it, and that no request is without bounds.

use std::os::fd::OwnedFd;
use std::os::unix::net::UnixStream;
use std::process::{Command, Output, Stdio};

use bitmagnet_api::Api;
use serde_json::Value;

fn describe(output: Stdio) -> Output {
    let mut api = Command::new(env!("CARGO_BIN_EXE_bitmagnet-api"));
    let api = api.arg("describe").stdout(output).stderr(Stdio::piped());
    api.spawn().unwrap().wait_with_output().unwrap()
}

#[test]
fn the_program_prints_the_description() {
    let printed = describe(Stdio::piped());
    assert!(printed.status.success(), "{printed:?}");
    let printed: Value = serde_json::from_slice(&printed.stdout).unwrap();
    assert!(&printed == Api::new().description());
}

/// Such as `describe | head`, or a full disk. The file is then not whole.
#[test]
fn a_description_that_nobody_gets_is_a_failure() {
    let (output, gone) = UnixStream::pair().unwrap();
    drop(gone);
    let failed = describe(OwnedFd::from(output).into());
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
