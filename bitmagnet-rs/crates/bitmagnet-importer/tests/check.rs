//! `bitmagnet-import check`, as somebody starts it.

use std::io::Write as _;
use std::process::{Command, Output, Stdio};

use bitmagnet_importer::LONGEST_LINE;

fn check(file: &str, input: &[u8]) -> Output {
    let mut child = Command::new(env!("CARGO_BIN_EXE_bitmagnet-import"))
        .args(["check", file])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("the command starts");
    let mut stdin = child.stdin.take().expect("its standard input");
    // It can end before it has read everything, if it can't open the file.
    let _ = stdin.write_all(input);
    drop(stdin);
    child.wait_with_output().expect("the command ends")
}

fn line(number: u8) -> String {
    format!(
        r#"{{"infoHash":"{}","name":"n"}}"#,
        format!("{number:02x}").repeat(20)
    )
}

#[test]
fn every_bad_line_is_named_and_costs_no_other() {
    let long = format!(r#"{{"name":"{}"}}"#, "x".repeat(LONGEST_LINE));
    let lines = [
        line(1),
        "{".to_owned(),
        String::new(),
        long,
        line(2).replace(r#""name""#, r#""title""#),
        r#"{"name":"a"}"#.to_owned(),
        // The last line has no newline.
        line(3),
    ];
    let output = check("-", lines.join("\n").as_bytes());
    let expected = "\
line 2 refused: not a JSON object: EOF while parsing an object at character 1
line 4 refused: it has more than 65536 bytes
line 5: its hints are left out, as it has no `contentType`
line 6 refused: it has no `infoHash`
3 lines can be saved, 3 refused
";
    assert_eq!(String::from_utf8_lossy(&output.stdout), expected);
    assert_eq!(output.status.code(), Some(3), "{output:?}");
}

#[test]
fn a_file_that_is_good_ends_with_0() {
    let output = check("-", format!("{}\n{}\n", line(1), line(2)).as_bytes());
    let answer = String::from_utf8_lossy(&output.stdout);
    assert_eq!(answer, "2 lines can be saved, 0 refused\n");
    assert_eq!(output.status.code(), Some(0), "{output:?}");
}

#[test]
fn a_file_that_is_not_there_is_an_error() {
    let output = check("/not/there.jsonl", b"");
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    let error = String::from_utf8_lossy(&output.stderr);
    assert!(error.contains("could not open /not/there.jsonl"), "{error}");
}
