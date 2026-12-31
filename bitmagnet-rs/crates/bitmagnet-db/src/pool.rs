//! Connection-pool construction and health check.

use std::time::Duration;

use sqlx::postgres::PgPoolOptions;
use sqlx::PgPool;
use tokio::time::Instant;

use crate::config::DbConfig;
use crate::error::Result;
use crate::Reader;

/// Bound for a single liveness ping (`SELECT 1`).
const PING_TIMEOUT: Duration = Duration::from_secs(30);

/// Opens a pooled connection to PostgreSQL using `cfg`.
///
/// Establishes (and validates) one connection eagerly, so a bad DSN or an
/// unreachable server surfaces here rather than on first query.
pub async fn connect(cfg: &DbConfig) -> Result<PgPool> {
    let options = cfg.connect_options()?;
    tracing::debug!(db = %cfg.log_target(), "connecting to postgres");
    let pool = PgPoolOptions::new()
        .max_connections(cfg.max_connections)
        .connect_with(options)
        .await?;
    Ok(pool)
}

/// Runs a trivial `SELECT 1` to confirm the pool can reach the database.
pub async fn ping(pool: &PgPool) -> Result<()> {
    let _ = Reader::until(pool, Instant::now() + PING_TIMEOUT)
        .fetch_one(sqlx::query("SELECT 1"))
        .await?;
    Ok(())
}
