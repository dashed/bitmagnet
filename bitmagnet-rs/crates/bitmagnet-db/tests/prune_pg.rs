//! The record of deletions is pruned while torrents are deleted. Needs a migrated database, and
//! leaves nothing in it:
//!
//! ```sh
//! BITMAGNET_POSTGRES_DSN=postgres://... cargo test -p bitmagnet-db --test prune_pg -- --ignored
//! ```

use std::time::Duration;

use bitmagnet_db::prune_deleted_torrents;
use sqlx::postgres::{PgConnection, PgPool, PgPoolOptions};
use sqlx::Connection;

/// Older than every deletion that anybody else records.
const OLD: i64 = 1_000;
const TORRENTS: [[u8; 20]; 3] = [[0xd1; 20], [0xd2; 20], [0xd3; 20]];
/// How long PostgreSQL may take, on a busy machine.
const SOON: Duration = Duration::from_secs(20);

async fn delete(transaction: &mut PgConnection, torrents: &[[u8; 20]]) -> sqlx::Result<u64> {
    let hashes: Vec<&[u8]> = torrents.iter().map(|hash| &hash[..]).collect();
    sqlx::query("DELETE FROM torrents WHERE info_hash = ANY($1)")
        .bind(hashes)
        .execute(transaction)
        .await
        .map(|done| done.rows_affected())
}

/// Three torrents that were deleted long ago and have come back.
async fn deleted_and_back(pool: &PgPool) {
    clean(pool).await;
    for hash in TORRENTS {
        sqlx::query("INSERT INTO deleted_torrents VALUES ($1, to_timestamp($2))")
            .bind(&hash[..])
            .bind(OLD)
            .execute(pool)
            .await
            .expect("an old deletion");
        sqlx::query(
            "INSERT INTO torrents (info_hash, name, size, private, created_at, updated_at) \
             VALUES ($1, 'back', 1, false, now(), now())",
        )
        .bind(&hash[..])
        .execute(pool)
        .await
        .expect("a torrent");
    }
}

async fn clean(pool: &PgPool) {
    let hashes: Vec<&[u8]> = TORRENTS.iter().map(|hash| &hash[..]).collect();
    for sql in [
        "DELETE FROM torrents WHERE info_hash = ANY($1)",
        "DELETE FROM deleted_torrents WHERE info_hash = ANY($1)",
    ] {
        sqlx::query(sql)
            .bind(&hashes)
            .execute(pool)
            .await
            .expect("clean up");
    }
}

/// How many of the three have a deletion on record, and how many of those are old.
async fn on_record(pool: &PgPool) -> (i64, i64) {
    let hashes: Vec<&[u8]> = TORRENTS.iter().map(|hash| &hash[..]).collect();
    sqlx::query_as(
        "SELECT count(*), count(*) FILTER (WHERE deleted_at <= to_timestamp($2)) \
         FROM deleted_torrents WHERE info_hash = ANY($1)",
    )
    .bind(hashes)
    .bind(OLD)
    .fetch_one(pool)
    .await
    .expect("the record")
}

/// Until the prune is done, or waits for a lock.
async fn done_or_waiting(
    admin: &PgPool,
    prune: &tokio::task::JoinHandle<bitmagnet_db::Result<u64>>,
) {
    let waiting = "SELECT EXISTS (SELECT FROM pg_stat_activity \
                   WHERE application_name = 'prune_pg' AND wait_event_type = 'Lock')";
    tokio::time::timeout(SOON, async {
        while !prune.is_finished()
            && !sqlx::query_scalar::<_, bool>(waiting)
                .fetch_one(admin)
                .await
                .expect("look for a wait")
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the prune neither ends nor waits for a lock");
}

/// Whoever deletes these torrents again writes the rows that the prune deletes. It holds the second
/// and then wants the first and the third, so a prune that waits deadlocks with it, whichever of
/// the three it takes first.
#[tokio::test]
#[ignore = "requires a live PostgreSQL (set BITMAGNET_POSTGRES_DSN)"]
async fn a_prune_and_a_deletion_never_wait_in_a_circle() {
    let dsn = std::env::var("BITMAGNET_POSTGRES_DSN").expect("set BITMAGNET_POSTGRES_DSN");
    let options: sqlx::postgres::PgConnectOptions = dsn.parse().expect("a DSN");
    let admin = PgPool::connect_with(options.clone())
        .await
        .expect("connect");
    let pruner = PgPoolOptions::new()
        .max_connections(1)
        .connect_with(options.application_name("prune_pg"))
        .await
        .expect("connect");
    deleted_and_back(&admin).await;
    let [first, second, third] = TORRENTS;

    let mut worker = PgConnection::connect(&dsn).await.expect("connect");
    let mut deletion = worker.begin().await.expect("begin");
    assert_eq!(
        delete(&mut deletion, &[second]).await.expect("the second"),
        1
    );
    let prune = tokio::spawn({
        let pruner = pruner.clone();
        async move { prune_deleted_torrents(&pruner, OLD).await }
    });
    done_or_waiting(&admin, &prune).await;
    let rest = delete(&mut deletion, &[first, third]).await;
    assert_eq!(rest.expect("the deletion ends"), 2);
    deletion.commit().await.expect("commit");

    // The row that was being written stays, and has the new time by now.
    assert_eq!(prune.await.expect("no panic").expect("the prune ends"), 2);
    assert_eq!(on_record(&admin).await, (3, 0));

    // If the deletion is taken back, the row stays as it was, for the next prune.
    deleted_and_back(&admin).await;
    let mut deletion = worker.begin().await.expect("begin");
    assert_eq!(
        delete(&mut deletion, &[second]).await.expect("the second"),
        1
    );
    let pruned = tokio::time::timeout(SOON, prune_deleted_torrents(&pruner, OLD)).await;
    assert_eq!(pruned.expect("no wait").expect("the prune ends"), 2);
    deletion.rollback().await.expect("roll back");
    assert_eq!(on_record(&admin).await, (1, 1));
    let pruned = prune_deleted_torrents(&pruner, OLD).await;
    assert_eq!(pruned.expect("the prune ends"), 1);

    clean(&admin).await;
}
