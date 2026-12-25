//! The real program, from its start to its end.

#[path = "../../bitmagnet-program/tests/support/silent_database.rs"]
mod silent_database;
#[path = "../../bitmagnet-program/tests/support/mod.rs"]
mod support;

use silent_database::a_signal_ends_the_wait_for_a_database;
use support::Running;

#[test]
fn a_signal_ends_an_api_that_waits_for_its_database() {
    let said = a_signal_ends_the_wait_for_a_database(|database, http, metrics| {
        Running::start(env!("CARGO_BIN_EXE_bitmagnet-api"), |command| {
            command
                .env("BITMAGNET_POSTGRES_DSN", database)
                .env("BITMAGNET_METRICS_ADDR", metrics.to_string())
                .env("BITMAGNET_API_TIME_LIMIT", "30s")
                .env("BITMAGNET_API_EXPECTED_GOOSE_VERSION", "1")
                .args(["--listen-addr", &http.to_string()]);
        })
    });
    assert!(
        said.contains("terminationGracePeriodSeconds of 38"),
        "{said}"
    );
}
