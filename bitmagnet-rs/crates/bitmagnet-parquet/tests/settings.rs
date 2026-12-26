//! What the real program says of a setting that isn't text. `settings_drive` has all other cases.

use std::ffi::OsStr;
use std::os::unix::ffi::OsStrExt as _;
use std::process::Command;

const MEMORY: &str = "BITMAGNET_SORT_MEMORY";
const THREADS: &str = "BITMAGNET_SORT_THREADS";

/// How the program ends that finds nothing to fold, and what it writes.
fn fold(variables: &[&str], flag: &[u8]) -> (Option<i32>, String) {
    let not_text = OsStr::from_bytes(b"1\xff");
    let root = tempfile::tempdir().unwrap();
    let ended = Command::new(env!("CARGO_BIN_EXE_bitmagnet-parquet"))
        .env_clear()
        .envs(variables.iter().map(|variable| (variable, not_text)))
        .arg("--root")
        .arg(root.path())
        .arg(OsStr::from_bytes(flag))
        .args(["fold", "--tier", "0"])
        .output()
        .unwrap();
    let said = [ended.stdout, ended.stderr].concat();
    (
        ended.status.code(),
        String::from_utf8_lossy(&said).into_owned(),
    )
}

/// A flag hides the variable of its setting, so that one is not the reason.
#[test]
fn the_message_names_the_variable_that_counts() {
    let (code, said) = fold(&[MEMORY, THREADS], b"--sort-memory=1GB");
    assert_eq!(code, Some(2), "{said}");
    assert!(said.contains(THREADS), "{said}");
    assert!(!said.contains(MEMORY), "{said}");

    let (code, said) = fold(&[MEMORY], b"--sort-memory=1GB");
    assert_eq!(code, Some(0), "{said}");
}

/// clap doesn't say which flag it is, and it is none of the variables.
#[test]
fn a_flag_that_is_not_text_is_not_taken_for_a_variable() {
    let (code, said) = fold(&[MEMORY, THREADS], b"--sort-memory=1\xff");
    assert_eq!(code, Some(2), "{said}");
    assert!(!said.contains(MEMORY) && !said.contains(THREADS), "{said}");
}
