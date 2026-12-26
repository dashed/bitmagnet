//! What becomes of a pool whose connections fall silent. Needs a real server:
//!
//! ```sh
//! BITMAGNET_POSTGRES_DSN=postgres://... cargo test -p bitmagnet-db --test connections_pg -- --ignored
//! ```

mod support;

use std::sync::Arc;
use std::time::Duration;

use bitmagnet_db::{BoundedError, BoundedTransaction};
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use sqlx::PgPool;
use support::Proxy;
use tokio::time::{timeout, Instant};

/// How long the pool may take to notice, on a busy machine.
const SOON: Duration = Duration::from_secs(15);

/// A pool that has opened all its connections, and what stands between it and PostgreSQL.
async fn pool_of(connections: u32) -> (PgPool, Arc<Proxy>) {
    let dsn = std::env::var("BITMAGNET_POSTGRES_DSN").expect("set BITMAGNET_POSTGRES_DSN");
    let options: PgConnectOptions = dsn.parse().expect("a DSN");
    let (proxy, options) = Proxy::start(options).await;
    let pool = PgPoolOptions::new()
        .max_connections(connections)
        .connect_with(options)
        .await
        .expect("connect through the proxy");
    let mut used = Vec::new();
    for _ in 0..connections {
        used.push(begin(&pool).await.expect("begin"));
    }
    for transaction in used {
        transaction.commit().await.expect("commit");
    }
    let all_are_back = async {
        while pool.num_idle() < connections as usize {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    };
    timeout(SOON, all_are_back).await.expect("they come back");
    (pool, proxy)
}

async fn begin(pool: &PgPool) -> Result<BoundedTransaction, BoundedError> {
    BoundedTransaction::begin(pool, Instant::now() + SOON).await
}

/// sqlx asks each connection that comes back whether it still works. The answer to the `COMMIT` is
/// there, and that one never comes.
#[tokio::test]
#[ignore = "requires a live PostgreSQL (set BITMAGNET_POSTGRES_DSN)"]
async fn a_connection_that_falls_silent_on_its_way_back_keeps_no_place() {
    let (pool, proxy) = pool_of(1).await;
    let transaction = begin(&pool).await.expect("begin");
    proxy.hold_after(1);
    transaction.commit().await.expect("commit");
    timeout(SOON, proxy.holds.notified())
        .await
        .expect("it is asked on its way back");
    proxy.silence();
    proxy.open();

    let next = begin(&pool).await.expect("a new connection works");
    next.commit().await.expect("commit");
    timeout(SOON, pool.close()).await.expect("the pool closes");
}

#[tokio::test]
#[ignore = "requires a live PostgreSQL (set BITMAGNET_POSTGRES_DSN)"]
async fn one_caller_gets_past_ten_silent_connections() {
    let (pool, proxy) = pool_of(10).await;
    proxy.silence();
    let transaction = begin(&pool).await.expect("a new connection works");
    transaction.commit().await.expect("commit");
}

/// A caller with little time ends a wait, and not a connection that works.
#[tokio::test]
#[ignore = "requires a live PostgreSQL (set BITMAGNET_POSTGRES_DSN)"]
async fn a_caller_that_leaves_takes_no_connection_with_it() {
    let (pool, proxy) = pool_of(1).await;
    proxy.hold_after(0);
    let soon = Instant::now() + Duration::from_millis(100);
    let left = BoundedTransaction::begin(&pool, soon).await;
    assert!(matches!(left, Err(BoundedError::NoConnection)), "{left:?}");
    assert_eq!(pool.size(), 1, "it is asked for longer than that");
    proxy.open();

    let next = begin(&pool).await.expect("the same connection works");
    next.commit().await.expect("commit");
    assert_eq!(proxy.connections(), 1);
}

/// The limit is for the whole wait, whatever it is that the caller waits for.
#[tokio::test]
#[ignore = "requires a live PostgreSQL (set BITMAGNET_POSTGRES_DSN)"]
async fn a_caller_hears_in_time_that_there_is_no_connection() {
    let limit = Duration::from_secs(4);
    let (pool, proxy) = pool_of(1).await;
    let mut held = Some(begin(&pool).await.expect("begin"));
    for what in ["the only one is in use", "no new one answers"] {
        let since = Instant::now();
        let none = BoundedTransaction::begin(&pool, since + limit).await;
        let took = since.elapsed();
        assert!(
            matches!(none, Err(BoundedError::NoConnection)),
            "{what}: {none:?}"
        );
        assert!(took >= limit && took < limit * 2, "{what}: took {took:?}");
        // This closes it.
        drop(held.take());
        proxy.hold_after(0);
    }
}
