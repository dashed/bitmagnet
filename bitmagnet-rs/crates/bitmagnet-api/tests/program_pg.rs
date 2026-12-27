//! The real program with a real PostgreSQL.

#[path = "../../bitmagnet-program/tests/support/mod.rs"]
mod support;

use std::time::{Duration, Instant};

use bitmagnet_db::NEWEST_MIGRATION;
use sqlx::{Connection as _, Executor as _, PgConnection};
use support::{a_free_address, ask, get, Running};

fn database() -> String {
    std::env::var("BITMAGNET_SEARCH_TEST_DATABASE_URL").expect("the address of a migrated database")
}

/// A server for a database with this version of the schema.
fn start(version: i64, settings: &[(&str, &str)]) -> Running {
    Running::start(env!("CARGO_BIN_EXE_bitmagnet-api"), |command| {
        command
            .env("BITMAGNET_POSTGRES_DSN", database())
            .env("BITMAGNET_API_EXPECTED_GOOSE_VERSION", version.to_string())
            .envs(settings.iter().copied());
    })
}

#[test]
#[ignore = "requires migrated PostgreSQL (set BITMAGNET_SEARCH_TEST_DATABASE_URL)"]
fn a_server_for_another_schema_does_not_start() {
    let address = a_free_address().to_string();
    let api = start(NEWEST_MIGRATION - 1, &[("LISTEN_ADDR", &address)]);
    let said = api.ends_with(1);
    let why = format!(
        "Goose migration head is {NEWEST_MIGRATION}; required version {}",
        NEWEST_MIGRATION - 1
    );
    assert!(said.contains(&why), "{said}");
}

/// The setting for a role that may change something, which here is the same one.
const CHANGES: &str = "BITMAGNET_API_CHANGES_POSTGRES_DSN";

#[test]
#[ignore = "requires migrated PostgreSQL (set BITMAGNET_SEARCH_TEST_DATABASE_URL)"]
fn a_server_changes_something_only_with_a_role_for_it() {
    let purge = |settings: &[(&str, &str)]| {
        let http = a_free_address();
        let address = http.to_string();
        let mut all = vec![("LISTEN_ADDR", address.as_str())];
        all.extend_from_slice(settings);
        let mut api = start(NEWEST_MIGRATION, &all);
        api.runs_until("it answers", || get(http, "/api/version").is_some());
        // A server with the changes role still needs an import role to accept an upload.
        let (status, answer) = ask(http, "POST /import", "{}").expect("an answer");
        assert_eq!(status, 403, "the changes role cannot authorize an import");
        assert!(answer.contains("read_only"), "{answer}");
        let request = r#"{"queues":["there is none"],"statuses":null}"#;
        let answer = ask(http, "POST /api/queue/purge", request).expect("an answer");
        let (_, health) = get(http, "/api/health").expect("an answer");
        api.terminate();
        (answer, health, api.ends_with(0))
    };

    let ((status, answer), health, said) = purge(&[]);
    assert_eq!(status, 403, "{answer}");
    assert!(answer.contains("read_only"), "{answer}");
    assert!(health.contains(r#""readOnly":true"#), "{health}");
    assert!(said.contains("this server only reads"), "{said}");

    let ((status, answer), health, said) = purge(&[(CHANGES, &database())]);
    assert_eq!(status, 200, "{answer}");
    assert!(answer.contains(r#""done":true"#), "{answer}");
    assert!(health.contains(r#""readOnly":false"#), "{health}");
    assert!(!said.contains(&database()), "{said}");
}

/// The address of the changes can lead to another database than that of the reads.
#[test]
#[ignore = "requires migrated PostgreSQL (set BITMAGNET_SEARCH_TEST_DATABASE_URL)"]
fn a_server_does_not_start_if_it_could_change_another_database() {
    let database = database();
    let (server, _) = database.rsplit_once('/').expect("a database");
    let address = a_free_address().to_string();
    let api = start(
        NEWEST_MIGRATION,
        &[
            ("LISTEN_ADDR", &address),
            (CHANGES, &format!("{server}/postgres")),
        ],
    );
    let said = api.ends_with(1);
    assert!(said.contains("the database for changes"), "{said}");
}

/// With the default limits, a search of 21 seconds is nearly the longest that there can be. The
/// metrics count how it ended.
#[tokio::test]
#[ignore = "requires migrated PostgreSQL (set BITMAGNET_SEARCH_TEST_DATABASE_URL)"]
async fn a_stop_waits_for_a_request_that_takes_nearly_its_whole_limit() {
    let (http, metrics) = (a_free_address(), a_free_address());
    let mut api = start(
        NEWEST_MIGRATION,
        &[
            ("LISTEN_ADDR", &http.to_string()),
            ("BITMAGNET_METRICS_ADDR", &metrics.to_string()),
            ("SEARCH_TIME_LIMIT", "21s"),
        ],
    );
    api.runs_until("it answers", || get(http, "/api/version").is_some());

    // The search waits for this table longer than it may.
    let mut owner = PgConnection::connect(&database()).await.unwrap();
    owner
        .execute("BEGIN; LOCK TABLE torrent_contents IN ACCESS EXCLUSIVE MODE")
        .await
        .unwrap();
    let client = std::thread::spawn(move || {
        let answer = ask(http, "POST /api/torrents/search", "{}");
        (answer, Instant::now())
    });
    let waits = "SELECT EXISTS (SELECT FROM pg_locks \
                 WHERE NOT granted AND relation = 'torrent_contents'::regclass)";
    let is_asked = async {
        while !sqlx::query_scalar::<_, bool>(waits)
            .fetch_one(&mut owner)
            .await
            .unwrap()
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(60), is_asked)
        .await
        .expect("the search gets to PostgreSQL");

    let stopped = Instant::now();
    api.terminate();
    // Only while the search has to wait. Who asks at the program's very end gets no answer.
    let mut page = String::new();
    while stopped.elapsed() < Duration::from_secs(19) {
        let (status, now) = get(metrics, "/metrics").expect("it still runs");
        assert_eq!(status, 200, "{now}");
        page = now;
        std::thread::sleep(Duration::from_millis(50));
    }
    let (answer, answered) = client.join().unwrap();
    let (status, answer) = answer.unwrap();
    assert_eq!(status, 504, "{answer}");
    assert!(answer.contains("timed_out"), "{answer}");
    let waited = answered.duration_since(stopped);
    assert!(waited > Duration::from_secs(19), "{waited:?}");
    assert!(
        page.contains(r#"_duration_seconds_count{path="/api/version",status="200"}"#),
        "{page}"
    );
    let said = api.ends_with(0);
    assert!(!said.contains("terminationGracePeriodSeconds"), "{said}");
}
