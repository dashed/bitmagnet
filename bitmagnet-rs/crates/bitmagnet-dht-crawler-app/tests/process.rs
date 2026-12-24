//! The real program, from its start to its end.

#[path = "../../bitmagnet-program/tests/support/mod.rs"]
mod support;

use std::net::{SocketAddr, TcpListener};

use bitmagnet_db::NEWEST_MIGRATION;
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

/// A database that takes the connection and never says a word would hold up the start for 20
/// seconds.
#[test]
fn a_signal_ends_a_crawler_that_waits_for_its_database() {
    let silent = TcpListener::bind("127.0.0.1:0").unwrap();
    silent.set_nonblocking(true).unwrap();
    let database = format!("postgres://crawler@{}/none", silent.local_addr().unwrap());
    let (http, metrics) = (a_free_address(), a_free_address());
    let mut crawler = start(&database, http, metrics);
    let mut connection = None;
    crawler.runs_until("it asks its database", || {
        connection = silent.accept().ok();
        connection.is_some()
    });
    assert_eq!(
        get(metrics, "/metrics").unwrap().0,
        200,
        "whoever watches it sees the start"
    );

    crawler.terminate();
    assert_eq!(crawler.exit_code(), Some(0), "nothing was lost");
    drop(TcpListener::bind(http).expect("nobody has its address any more"));
}

#[test]
fn a_crawler_with_wrong_settings_does_not_start() {
    let crawler = start(
        "postgres://crawler@127.0.0.1:1/none?no_such_setting=1",
        a_free_address(),
        a_free_address(),
    );
    assert_eq!(crawler.exit_code(), Some(1));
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
    assert_eq!(crawler.exit_code(), Some(0));
}
