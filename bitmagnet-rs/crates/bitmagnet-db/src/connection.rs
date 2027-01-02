//! Connections from a pool. No wait for one, or for what is heard on one that nobody uses, is without a
//! limit.

use std::iter::from_fn;
use std::ops::{Deref, DerefMut};
use std::sync::LazyLock;
use std::time::Duration;

use bitmagnet_common::metrics::register_int_counter;
use prometheus::IntCounter;
use sqlx::pool::PoolConnection;
use sqlx::{Connection as _, PgConnection, PgPool, Postgres};
use tokio::runtime::Handle;
use tokio::sync::mpsc;
use tokio::time::{timeout, timeout_at, Instant};

/// How long PostgreSQL may take to say that it is there. It has nothing else to do on such a connection.
pub(crate) const ANSWERS_WITHIN: Duration = Duration::from_secs(2);

static SILENT: LazyLock<IntCounter> = LazyLock::new(|| {
    register_int_counter(
        "bitmagnet_postgres_silent_connections_total",
        "Unused connections to PostgreSQL that were closed because it did not answer on them.",
    )
});

/// Why there is no connection.
#[derive(Debug)]
pub(crate) enum NoConnection {
    /// Until the limit, all were in use or silent.
    InTime,
    /// None could be opened.
    Failed(sqlx::Error),
}

/// A connection that is closed when it is dropped. It goes back to its pool instead if nobody has used
/// it, or after [`Self::give_back`].
#[derive(Debug)]
pub(crate) struct Connection {
    /// Until it is dropped.
    held: Option<PoolConnection<Postgres>>,
    is_in_order: bool,
}

impl Connection {
    /// A connection on which PostgreSQL has answered just now.
    ///
    /// Of the open ones, it asks one, and if that doesn't answer, all others at once: what has silenced
    /// one has often silenced all. If none is left, it opens one or waits for one.
    ///
    /// # Errors
    ///
    /// [`NoConnection::InTime`] at `until`.
    pub(crate) async fn from(pool: &PgPool, until: Instant) -> Result<Self, NoConnection> {
        LazyLock::force(&SILENT);
        if until <= Instant::now() {
            return Err(NoConnection::InTime);
        }
        for at_once in [1, usize::MAX] {
            let open = from_fn(|| pool.try_acquire()).take(at_once).collect();
            let answers = timeout_at(until, first_that_answers(open)).await;
            if let Some(connection) = answers.map_err(|_| NoConnection::InTime)? {
                return Ok(connection);
            }
        }
        match timeout_at(until, pool.acquire()).await {
            Ok(Ok(held)) => Ok(Self::new(held)),
            Ok(Err(sqlx::Error::PoolTimedOut)) | Err(_) => Err(NoConnection::InTime),
            Ok(Err(error)) => Err(NoConnection::Failed(error)),
        }
    }

    fn new(held: PoolConnection<Postgres>) -> Self {
        Self {
            held: Some(held),
            is_in_order: true,
        }
    }

    /// It has no open transaction, and no answer is under way.
    pub(crate) fn give_back(mut self) {
        self.is_in_order = true;
    }
}

/// The others go back to the pool when they answer, also if nobody waits for this any more.
async fn first_that_answers(open: Vec<PoolConnection<Postgres>>) -> Option<Connection> {
    let (answered, mut first) = mpsc::unbounded_channel();
    for held in open {
        let answered = answered.clone();
        tokio::spawn(async move {
            // It is closed unless it answers.
            let mut asked = Connection::new(held);
            match timeout(ANSWERS_WITHIN, asked.ping()).await {
                Ok(Ok(())) => {
                    asked.is_in_order = true;
                    let _ = answered.send(asked);
                }
                Ok(Err(error)) => tracing::info!(%error, "a connection to PostgreSQL had ended"),
                Err(_) => count_silent(),
            }
        });
    }
    drop(answered);
    first.recv().await
}

fn count_silent() {
    SILENT.inc();
    tracing::warn!("closed a connection because PostgreSQL did not answer on it");
}

impl Deref for Connection {
    type Target = PgConnection;

    fn deref(&self) -> &PgConnection {
        self.held.as_ref().expect("held until it is dropped")
    }
}

/// Whoever uses it can leave something behind on it.
impl DerefMut for Connection {
    fn deref_mut(&mut self) -> &mut PgConnection {
        self.is_in_order = false;
        self.held.as_mut().expect("held until it is dropped")
    }
}

impl Drop for Connection {
    fn drop(&mut self) {
        let Some(mut held) = self.held.take() else {
            return;
        };
        match Handle::try_current() {
            Ok(runtime) if self.is_in_order => {
                // sqlx asks it once more, and by itself it would wait for the answer for ever. The
                // connection would keep its place in the pool all that time.
                let goes_back = held.return_to_pool();
                runtime.spawn(async {
                    if timeout(ANSWERS_WITHIN, goes_back).await.is_err() {
                        count_silent();
                    }
                });
            }
            _ => drop(held.detach()),
        }
    }
}
