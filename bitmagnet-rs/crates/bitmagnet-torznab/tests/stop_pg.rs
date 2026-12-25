//! A stop of the real program while PostgreSQL still works on a feed.

#[path = "../../bitmagnet-program/tests/support/mod.rs"]
mod support;

use std::net::TcpStream;
use std::time::Duration;

use sqlx::{Connection as _, Executor as _, PgConnection};
use support::{a_free_address, get, Running};

#[tokio::test]
#[ignore = "requires migrated PostgreSQL (set BITMAGNET_TORZNAB_TEST_DATABASE_URL, and POSTGRES_DSN for its owner)"]
async fn a_stop_waits_for_a_feed_that_is_under_way() {
    let reader = std::env::var("BITMAGNET_TORZNAB_TEST_DATABASE_URL").expect("the reader's DSN");
    let owner = std::env::var("POSTGRES_DSN").expect("the owner's DSN");
    let mut owner = PgConnection::connect(&owner).await.unwrap();
    let address = a_free_address();
    let version = bitmagnet_db::NEWEST_MIGRATION.to_string();
    let mut program = Running::start(env!("CARGO_BIN_EXE_bitmagnet-torznab"), |command| {
        command
            .env("BITMAGNET_POSTGRES_DSN", &reader)
            .args(["--listen-addr", &address.to_string()])
            .args(["--expected-goose-version", &version]);
    });
    program.runs_until("it answers", || get(address, "/healthz").is_some());

    // The search waits for this table until its owner lets it go.
    owner
        .execute("BEGIN; LOCK TABLE torrent_contents IN ACCESS EXCLUSIVE MODE")
        .await
        .unwrap();
    let feed = std::thread::spawn(move || get(address, "/torznab/?t=search"));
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

    program.terminate();
    program.runs_until("it takes no new client", || {
        TcpStream::connect(address).is_err()
    });
    // A frame that hurries its clients gives them little more than a second.
    std::thread::sleep(Duration::from_secs(3));
    assert!(!feed.is_finished(), "PostgreSQL has not answered yet");
    owner.execute("ROLLBACK").await.unwrap();

    let (status, feed) = feed.join().unwrap().expect("an answer");
    assert_eq!(status, 200, "{feed}");
    assert!(feed.contains("<rss"), "{feed}");
    program.ends_with(0);
}
