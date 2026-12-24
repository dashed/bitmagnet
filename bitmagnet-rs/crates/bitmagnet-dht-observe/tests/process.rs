//! The real program, from its start to the end that a signal asks for.

#[path = "../../bitmagnet-program/tests/support/mod.rs"]
mod support;

use support::{a_free_address, get, Running};

#[test]
fn a_signal_ends_the_observer_well() {
    let http = a_free_address();
    let metrics = a_free_address();
    let mut observer = Running::start(env!("CARGO_BIN_EXE_bitmagnet-dht-observe"), |command| {
        command
            .env("BITMAGNET_METRICS_ADDR", metrics.to_string())
            .args(["--http-server-local-address", &http.to_string()])
            .args(["--dht-server-port", "0"])
            // Nobody answers there.
            .args(["--dht-crawler-bootstrap-nodes", "127.0.0.1:9"]);
    });
    observer.runs_until("ready", || {
        get(http, "/readyz").is_some_and(|(_, body)| body.contains(r#""lifecycle":"ready""#))
    });
    assert_eq!(get(http, "/livez").unwrap().0, 200);
    assert_eq!(
        get(http, "/readyz").unwrap().0,
        503,
        "nobody has answered it"
    );
    let (status, metrics) = get(metrics, "/metrics").unwrap();
    assert_eq!(status, 200);
    assert!(metrics.contains("\nbitmagnet_dht_observe_runtime_active 1\n"));

    observer.terminate();
    assert_eq!(observer.exit_code(), Some(0));
}
