//! The real program, from its start to its end.

#[path = "../../bitmagnet-program/tests/support/silent_database.rs"]
mod silent_database;
#[path = "../../bitmagnet-program/tests/support/mod.rs"]
mod support;

use std::net::SocketAddr;

use bitmagnet_db::NEWEST_MIGRATION;
use silent_database::a_signal_ends_the_wait_for_a_database;
use sqlx::{AssertSqlSafe, Connection as _, PgConnection};
use support::{a_free_address, get, Running};

const TEST_DATABASE_URL: &str = "BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL";

/// The migrated database of these tests.
fn database() -> String {
    let database = std::env::var(TEST_DATABASE_URL)
        .unwrap_or_else(|_| panic!("{TEST_DATABASE_URL} must be set for ignored gate"));
    assert!(
        database.contains("/bitmagnet_writer_gate"),
        "only for the database that is made for this"
    );
    database
}

fn is_ready(http: SocketAddr) -> bool {
    get(http, "/readyz").is_some_and(|(_, body)| body.contains(r#""lifecycle":"ready""#))
}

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
    let (http, metrics) = (a_free_address(), a_free_address());
    let mut crawler = start(&database(), http, metrics);
    crawler.runs_until("ready", || is_ready(http));
    assert_eq!(get(http, "/livez").unwrap().0, 200);
    let (status, metrics) = get(metrics, "/metrics").unwrap();
    assert_eq!(status, 200);
    assert!(metrics.contains("\nbitmagnet_dht_crawler_runtime_active 1\n"));

    crawler.terminate();
    crawler.ends_with(0);
}

/// The filter of blocked torrents belongs to the role that made it. A crawler that can't read it would
/// say that it is ready, drop each hash that it finds, and save nothing.
#[tokio::test]
#[ignore = "requires BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL pointing at a disposable, fully migrated PostgreSQL"]
async fn a_crawler_starts_only_with_its_rights_on_the_filter() {
    const ROLE: &str = "crawler_beside_a_filter";
    const CLEAN_UP: &str = "SELECT lo_unlink(oid) FROM bloom_filters WHERE oid IS NOT NULL; \
        DELETE FROM bloom_filters; \
        DO $$ BEGIN \
          IF EXISTS (SELECT FROM pg_roles WHERE rolname = 'crawler_beside_a_filter') THEN \
            DROP OWNED BY crawler_beside_a_filter; DROP ROLE crawler_beside_a_filter; \
          END IF; \
        END $$";
    let url = database();
    let mut admin = PgConnection::connect(&url).await.expect("connect");
    let mut run = async |sql: String| {
        sqlx::raw_sql(AssertSqlSafe(sql))
            .execute(&mut admin)
            .await
            .expect("change what the crawler finds");
    };
    let (_, server) = url.split_once('@').expect("a user in the URL");
    let as_crawler = format!("postgres://{ROLE}:test@{server}");
    let (http, metrics) = (a_free_address(), a_free_address());

    run(CLEAN_UP.into()).await;
    run(include_str!("../../../../testdata/roles/dht_crawler.sql").replace("{runtime}", ROLE))
        .await;
    let mut without_filter = start(&as_crawler, http, metrics);
    without_filter.runs_until("ready, and there is no filter", || is_ready(http));
    without_filter.terminate();
    let said = without_filter.ends_with(0);
    assert!(
        said.contains("no filter of blocked torrents yet"),
        "it says nothing of the filter: {said}"
    );

    run(
        "INSERT INTO bloom_filters (key, oid, created_at, updated_at) \
         VALUES ('blocked_torrents', lo_from_bytea(0, 'another role made it'), now(), now())"
            .into(),
    )
    .await;
    let said = start(&as_crawler, http, metrics).ends_with(1);
    let why = format!("the role \"{ROLE}\" lacks: SELECT, UPDATE ON LARGE OBJECT ");
    assert!(said.contains(&why), "{said}");

    run(format!(
        "DO $$ BEGIN EXECUTE (SELECT format('GRANT SELECT, UPDATE ON LARGE OBJECT %s TO {ROLE}', oid) \
         FROM bloom_filters); END $$"
    ))
    .await;
    let mut with_grant = start(&as_crawler, http, metrics);
    with_grant.runs_until("ready, with the grant", || is_ready(http));
    with_grant.terminate();
    with_grant.ends_with(0);
    run(CLEAN_UP.into()).await;
}
