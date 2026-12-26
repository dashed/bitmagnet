//! A panic hook that prints each URL without its query, as an error of a job
//! shows it. Rust's default hook prints a panic's message to stderr as it is.

use std::backtrace::{Backtrace, BacktraceStatus};
use std::io::Write;
use std::panic::PanicHookInfo;
use std::sync::atomic::{AtomicBool, Ordering};

use bitmagnet_queue::without_url_queries;

/// Replace the panic hook with one that prints the default hook's report,
/// `thread '<name>' panicked at <file>:<line>:<column>:` and then the
/// message, with each URL without its query ([`without_url_queries`]).
/// A backtrace follows when `RUST_BACKTRACE` asks for one; otherwise the
/// first panic notes how to get one, as the default hook does. Unlike the
/// default hook, it does not print the OS thread id.
pub fn install_redacting_panic_hook() {
    std::panic::set_hook(Box::new(|info| {
        let report = panic_report(info);
        // A failed write has nowhere to go.
        let _ = std::io::stderr().lock().write_all(report.as_bytes());
    }));
}

fn panic_report(info: &PanicHookInfo<'_>) -> String {
    static NOTED: AtomicBool = AtomicBool::new(false);
    let thread = std::thread::current();
    let name = thread.name().unwrap_or("<unnamed>");
    let payload = info.payload();
    let message = payload
        .downcast_ref::<&str>()
        .copied()
        .or_else(|| payload.downcast_ref::<String>().map(String::as_str))
        .unwrap_or("Box<dyn Any>");
    let location = info
        .location()
        .map_or_else(|| "<unknown>".to_owned(), ToString::to_string);
    let mut report = format!("\nthread '{name}' panicked at {location}:\n{message}\n");
    let backtrace = Backtrace::capture();
    match backtrace.status() {
        BacktraceStatus::Captured => report.push_str(&format!("stack backtrace:\n{backtrace}\n")),
        BacktraceStatus::Disabled if !NOTED.swap(true, Ordering::Relaxed) => report.push_str(
            "note: run with `RUST_BACKTRACE=1` environment variable to display a backtrace\n",
        ),
        _ => {}
    }
    without_url_queries(&report)
}

#[cfg(test)]
mod tests {
    use std::process::Command;

    use super::install_redacting_panic_hook;

    /// Set in the child process this test runs.
    const CHILD: &str = "BITMAGNET_PANIC_HOOK_TEST_CHILD";

    /// A process with the hook prints a panic whose message has a URL as the
    /// default hook would, but without the query.
    /// The test runs itself in a child process, which installs the hook and
    /// panics, so the hook never replaces this harness's own.
    #[test]
    fn a_panic_prints_a_url_without_its_query() {
        if std::env::var_os(CHILD).is_some() {
            install_redacting_panic_hook();
            panic!(
                "TMDB request http://tmdb.invalid/3/configuration?api_key=k1&language=en fell over"
            );
        }
        let output = Command::new(std::env::current_exe().expect("the test binary"))
            .args([
                "panic_hook::tests::a_panic_prints_a_url_without_its_query",
                "--exact",
                "--nocapture",
                "--test-threads=1",
            ])
            .env(CHILD, "1")
            .env_remove("RUST_BACKTRACE")
            .env_remove("RUST_LIB_BACKTRACE")
            .output()
            .expect("run the child");
        let stdout = String::from_utf8(output.stdout).expect("utf-8 stdout");
        let stderr = String::from_utf8(output.stderr).expect("utf-8 stderr");
        assert!(!output.status.success(), "{stdout}{stderr}");
        assert!(
            stderr.contains("' panicked at crates/bitmagnet-processor/src/panic_hook.rs:"),
            "{stderr}"
        );
        assert!(
            stderr.contains(
                ":\nTMDB request http://tmdb.invalid/3/configuration?… \
                 fell over\nnote: run with `RUST_BACKTRACE=1`"
            ),
            "{stderr}"
        );
        assert!(
            !stdout.contains("k1") && !stderr.contains("k1"),
            "{stdout}{stderr}"
        );
    }
}
