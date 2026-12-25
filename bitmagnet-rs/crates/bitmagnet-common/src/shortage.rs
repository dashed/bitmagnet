//! For tests of a process that has no file descriptor left for a while.

use std::fs::File;
use std::future::Future;
use std::process::Command;

const CHILD: &str = "BITMAGNET_TEST_SHORTAGE";

/// Runs `body` in a process of its own, with 64 descriptors, and returns what that process wrote to
/// its log. `test` is the whole name of the test that calls this. In that process it returns nothing.
pub(crate) fn with_few_descriptors<F>(test: &str, body: impl FnOnce() -> F) -> Option<String>
where
    F: Future<Output = ()>,
{
    if std::env::var_os(CHILD).is_some() {
        tracing_subscriber::fmt()
            .with_max_level(tracing::Level::DEBUG)
            .with_writer(std::io::stderr)
            .init();
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("test Tokio runtime builds")
            .block_on(body());
        return None;
    }
    let child = Command::new("sh")
        .args(["-c", "ulimit -n 64 && exec \"$0\" \"$@\""])
        .arg(std::env::current_exe().expect("the test has a path"))
        .args([test, "--exact", "--nocapture"])
        .env(CHILD, "1")
        .output()
        .expect("the test starts itself again");
    let log = String::from_utf8_lossy(&child.stderr).into_owned();
    let last_lines = log.lines().rev().take(40).collect::<Vec<_>>();
    assert!(
        child.status.success(),
        "from the last line: {last_lines:#?}"
    );
    Some(log)
}

/// Takes all that are left. Dropping them ends the shortage.
pub(crate) fn all_descriptors() -> Vec<File> {
    let mut hoard = Vec::new();
    while let Ok(file) = File::open("/dev/null") {
        hoard.push(file);
    }
    assert!(!hoard.is_empty() && hoard.len() < 64, "{}", hoard.len());
    hoard
}
