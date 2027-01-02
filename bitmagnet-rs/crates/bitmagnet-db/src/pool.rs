//! Connection-pool construction, health check, and the bounded pool choke point.

use std::time::Duration;

use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use sqlx::PgPool;
use tokio::time::{timeout_at, Instant};

use crate::config::DbConfig;
use crate::error::{DbError, Result};
use crate::{BoundedError, Reader, Write};

/// Bound for opening the initial pool connection in [`connect`].
const CONNECT_TIMEOUT: Duration = Duration::from_secs(30);

/// Bound for a single liveness ping (`SELECT 1`).
const PING_TIMEOUT: Duration = Duration::from_secs(30);

/// A PostgreSQL connection pool that admits only bounded operations.
///
/// Unlike [`PgPool`], `BoundedPool` does not implement `Deref<Target = PgPool>`,
/// [`sqlx::Executor`], or [`sqlx::Acquire`]. Handing it directly to `sqlx` does
/// not compile, so callers must pass an explicit in-process deadline (`until`)
/// for every read, write, ping, connect, or close:
///
/// ```compile_fail,E0277
/// # async fn bypass(pool: &bitmagnet_db::BoundedPool) -> Result<(), sqlx::Error> {
/// let _ = sqlx::query("SELECT 1").fetch_one(pool).await?;
/// # Ok(())
/// # }
/// ```
#[derive(Debug, Clone)]
pub struct BoundedPool(PgPool);

impl BoundedPool {
    /// Opens a pooled connection to PostgreSQL using `cfg`, ending at or before `until`.
    ///
    /// Establishes and validates one connection eagerly within `until`. If PostgreSQL
    /// falls silent during TCP/TLS/startup handshake or `until` has already elapsed,
    /// returns [`DbError::Bounded`]`(`[`BoundedError::NoConnection`]`)`.
    pub async fn connect_until(cfg: &DbConfig, until: Instant) -> Result<Self> {
        let options = cfg.connect_options()?;
        tracing::debug!(db = %cfg.log_target(), "connecting to postgres");
        Self::connect_options_until(options, cfg.max_connections, until).await
    }

    /// Opens a pooled connection from explicit `PgConnectOptions`, ending at or before `until`.
    pub async fn connect_options_until(
        options: PgConnectOptions,
        max_connections: u32,
        until: Instant,
    ) -> Result<Self> {
        let pool = connect_options_bounded(options, max_connections, until).await?;
        Ok(Self(pool))
    }

    /// Creates a lazy pool from explicit `PgConnectOptions` without touching the network.
    ///
    /// Every subsequent operation still enforces its caller-supplied deadline in this process.
    #[must_use]
    pub fn connect_lazy_with(options: PgConnectOptions, max_connections: u32) -> Self {
        let pool = PgPoolOptions::new()
            .max_connections(max_connections)
            .connect_lazy_with(options);
        Self(pool)
    }

    /// Returns a bounded read-only handle whose queries must complete by `until`.
    #[must_use]
    pub const fn reader(&self, until: Instant) -> Reader<'_> {
        Reader::until(&self.0, until)
    }

    /// Begins a lock-ordered bounded write transaction that must finish by `until`.
    ///
    /// # Errors
    ///
    /// As [`Write::begin`].
    pub async fn write(&self, until: Instant) -> std::result::Result<Write, BoundedError> {
        Write::begin(&self.0, until).await
    }

    /// Runs `SELECT 1` through [`Reader`], ending at or before `until`.
    pub async fn ping(&self, until: Instant) -> Result<()> {
        let _ = self
            .reader(until)
            .fetch_one(sqlx::query("SELECT 1"))
            .await?;
        Ok(())
    }

    /// Closes the pool, waiting no longer than `until`.
    ///
    /// If a connection is stuck in a silent `COMMIT` or held by a caller past `until`,
    /// returns [`DbError::Bounded`]`(`[`BoundedError::TimedOut`]`)` rather than hanging
    /// shutdown indefinitely.
    pub async fn close(&self, until: Instant) -> Result<()> {
        if until <= Instant::now() {
            return Err(DbError::Bounded(BoundedError::TimedOut));
        }
        timeout_at(until, self.0.close())
            .await
            .map_err(|_| DbError::Bounded(BoundedError::TimedOut))
    }

    /// Number of connections currently open in the pool (both idle and checked out).
    #[must_use]
    pub fn size(&self) -> u32 {
        self.0.size()
    }

    /// Number of idle connections currently in the pool.
    #[must_use]
    pub fn num_idle(&self) -> usize {
        self.0.num_idle()
    }

    /// Whether the pool has been closed.
    #[must_use]
    pub fn is_closed(&self) -> bool {
        self.0.is_closed()
    }
}

async fn connect_options_bounded(
    options: PgConnectOptions,
    max_connections: u32,
    until: Instant,
) -> Result<PgPool> {
    let left = until.saturating_duration_since(Instant::now());
    if left.is_zero() {
        return Err(DbError::Bounded(BoundedError::NoConnection));
    }
    let connected = timeout_at(
        until,
        PgPoolOptions::new()
            .max_connections(max_connections)
            .acquire_timeout(left.max(CONNECT_TIMEOUT))
            .connect_with(options),
    )
    .await
    .map_err(|_| DbError::Bounded(BoundedError::NoConnection))?;
    match connected {
        Ok(pool) => Ok(pool),
        Err(sqlx::Error::PoolTimedOut) => Err(DbError::Bounded(BoundedError::NoConnection)),
        Err(error) => Err(DbError::Sqlx(error)),
    }
}

/// Opens a pooled connection to PostgreSQL using `cfg`.
///
/// Establishes (and validates) one connection eagerly within [`CONNECT_TIMEOUT`],
/// so a bad DSN, unreachable server, or silent socket surfaces here rather than
/// hanging indefinitely.
pub async fn connect(cfg: &DbConfig) -> Result<PgPool> {
    BoundedPool::connect_until(cfg, Instant::now() + CONNECT_TIMEOUT)
        .await
        .map(|pool| pool.0)
}

/// Runs a trivial `SELECT 1` to confirm the pool can reach the database.
pub async fn ping(pool: &PgPool) -> Result<()> {
    let _ = Reader::until(pool, Instant::now() + PING_TIMEOUT)
        .fetch_one(sqlx::query("SELECT 1"))
        .await?;
    Ok(())
}
