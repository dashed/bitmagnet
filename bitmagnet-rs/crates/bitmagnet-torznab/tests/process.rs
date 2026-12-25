//! The real program, from its start to its end. `feed_drive` and `parity_pg` ask it for feeds.

#[path = "../../bitmagnet-program/tests/support/silent_database.rs"]
mod silent_database;
#[path = "../../bitmagnet-program/tests/support/mod.rs"]
mod support;

use silent_database::a_signal_ends_the_wait_for_a_database;
use support::Running;

#[test]
fn a_signal_ends_a_torznab_that_waits_for_its_database() {
    let program = env!("CARGO_BIN_EXE_bitmagnet-torznab");
    let said = a_signal_ends_the_wait_for_a_database(|database, http, metrics| {
        Running::start(program, |command| {
            command
                .env("BITMAGNET_POSTGRES_DSN", database)
                .env("BITMAGNET_METRICS_ADDR", metrics.to_string())
                .env("SEARCH_TIME_LIMIT", "22s")
                .args(["--listen-addr", &http.to_string()])
                .args(["--expected-goose-version", "1"]);
        })
    });
    // One second for the rest of a request, one for its answer, five for the end, and two for
    // Kubernetes.
    assert!(
        said.contains("terminationGracePeriodSeconds of 31"),
        "{said}"
    );
}
