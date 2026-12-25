//! The start of the real batch worker. The drivers see the rest of it.

#[path = "../../bitmagnet-program/tests/support/silent_database.rs"]
mod silent_database;
#[path = "../../bitmagnet-program/tests/support/mod.rs"]
mod support;

use silent_database::a_signal_ends_the_wait_for_a_database;
use support::Running;

#[test]
fn a_signal_ends_a_batch_worker_that_waits_for_its_database() {
    let program = env!("CARGO_BIN_EXE_bitmagnet-process-torrent-batch");
    let said = a_signal_ends_the_wait_for_a_database(|database, _http, metrics| {
        Running::start(program, |command| {
            command
                .env("BITMAGNET_METRICS_ADDR", metrics.to_string())
                .args(["--postgres-dsn", database])
                .args(["--shutdown-grace-seconds", "24"]);
        })
    });
    assert!(
        said.contains("terminationGracePeriodSeconds of 31"),
        "{said}"
    );
}
