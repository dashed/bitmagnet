//! The real program, from its start to its end.

#[path = "../../bitmagnet-program/tests/support/silent_database.rs"]
mod silent_database;
#[path = "../../bitmagnet-program/tests/support/mod.rs"]
mod support;

use std::net::SocketAddr;

use bitmagnet_db::NEWEST_MIGRATION;
use silent_database::a_signal_ends_the_wait_for_a_database;
use support::{a_free_address, get, Running};

const TEST_DATABASE_URL: &str = "BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL";

fn start(database: &str, http: SocketAddr, metrics: SocketAddr) -> Running {
    Running::start(env!("CARGO_BIN_EXE_bitmagnet-dht-crawler"), |command| {
        command
            .env("BITMAGNET_POSTGRES_DSN", database)
            .env("BITMAGNET_METRICS_ADDR", metrics.to_string())
            .args(["--expected-goose-version", &NEWEST_MIGRATION.to_string()])
            .args(["--http-server-local-address", &http.to_string()])
            .args(["--dht-server-port", "0"])
            // Nobody answers there.
            .args(["--dht-crawler-bootstrap-nodes", "127.0.0.1:9"]);
    })
}

#[test]
fn a_signal_ends_a_crawler_that_waits_for_its_database() {
    a_signal_ends_the_wait_for_a_database(start);
}

#[test]
fn a_crawler_with_wrong_settings_does_not_start() {
    let crawler = start(
        "postgres://crawler@127.0.0.1:1/none?no_such_setting=1",
        a_free_address(),
        a_free_address(),
    );
    crawler.ends_with(1);
}

#[test]
#[ignore = "requires BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL pointing at a disposable, fully migrated PostgreSQL"]
fn a_signal_ends_the_crawler_well() {
    let database = std::env::var(TEST_DATABASE_URL)
        .unwrap_or_else(|_| panic!("{TEST_DATABASE_URL} must be set for ignored gate"));
    assert!(
        database.contains("/bitmagnet_writer_gate"),
        "only for the database that is made for this"
    );
    let (http, metrics) = (a_free_address(), a_free_address());
    let mut crawler = start(&database, http, metrics);
    crawler.runs_until("ready", || {
        get(http, "/readyz").is_some_and(|(_, body)| body.contains(r#""lifecycle":"ready""#))
    });
    assert_eq!(get(http, "/livez").unwrap().0, 200);
    let (status, metrics) = get(metrics, "/metrics").unwrap();
    assert_eq!(status, 200);
    assert!(metrics.contains("\nbitmagnet_dht_crawler_runtime_active 1\n"));

    crawler.terminate();
    crawler.ends_with(0);
}
