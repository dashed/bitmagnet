//! Has real transactions take the steps that `spock test` picks from `silent_connections.spock`, on
//! PostgreSQL. A proxy stands between them and falls silent when a step says so.
//!
//! The time of the pool stands still, and passes only in a step of the model.

#[path = "../../bitmagnet-common/tests/support/spock.rs"]
mod spock;
mod support;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::{Duration, Instant as Real};

use anyhow::{bail, Context as _, Result};
use bitmagnet_common::metrics::gather_text;
use bitmagnet_db::{BoundedError, BoundedTransaction};
use serde_json::{json, Value};
use spock::{answer_spock, args_of_spock, Run};
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use sqlx::PgPool;
use support::Proxy;
use tokio::task::{spawn_blocking, JoinHandle};
use tokio::time::{advance, timeout, Instant};

/// Any database will do, as nothing is saved.
const DATABASE_URL: &str = "BITMAGNET_SEARCH_TEST_DATABASE_URL";

/// A bit longer than PostgreSQL may take to answer on a connection that nobody uses.
const WHILE: Duration = Duration::from_millis(2_100);

/// How long PostgreSQL may take for a step, in real time.
const PATIENCE: Duration = Duration::from_secs(10);
/// Nothing may change for so long after that.
const STILL: Duration = Duration::from_millis(30);

fn main() -> Result<()> {
    let Some(given) = args_of_spock()? else {
        return Ok(());
    };
    let number = |name: &str| -> Result<u32> {
        let given = given.get(name).with_context(|| format!("{name}=N"))?;
        Ok(given.parse()?)
    };
    let (places, whiles) = (number("places")?, number("limit")?);
    // It ends in the middle of a while, so that nothing else ends at the same time.
    let limit = match given.get("bug").map(String::as_str) {
        None => WHILE * whiles + WHILE / 3,
        Some("gives-nobody-any") => Duration::ZERO,
        Some(other) => bail!("{other} is no bug"),
    };
    let url = std::env::var(DATABASE_URL).with_context(|| format!("{DATABASE_URL} not set"))?;
    let options: PgConnectOptions = url.parse()?;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .build()?;
    let (done, until_done) = std::sync::mpsc::channel::<()>();
    runtime.block_on(async {
        // Tokio lets no time pass by itself as long as such a task runs.
        let stands_still = spawn_blocking(move || until_done.recv());
        let result =
            answer_spock(async || Drive::start(options.clone(), places, limit).await).await;
        drop(done);
        let _ = stands_still.await;
        result
    })
}

type Begun = Result<BoundedTransaction, BoundedError>;

struct Drive {
    limit: Duration,
    pool: PgPool,
    proxy: Arc<Proxy>,
    waiting: BTreeMap<i64, JoinHandle<Begun>>,
    has: BTreeMap<i64, BoundedTransaction>,
    refused: BTreeSet<i64>,
    /// How many silent connections were counted before the last step.
    counted_before: u64,
}

/// How many silent connections the program has counted.
fn counted() -> Result<u64> {
    const NAME: &str = "bitmagnet_postgres_silent_connections_total ";
    let text = gather_text();
    let line = text.lines().find_map(|line| line.strip_prefix(NAME));
    line.map_or(Ok(0), |count| Ok(count.parse()?))
}

impl Drive {
    async fn start(options: PgConnectOptions, places: u32, limit: Duration) -> Result<Self> {
        let (proxy, options) = Proxy::start(options).await;
        let pool = PgPoolOptions::new()
            .max_connections(places)
            .idle_timeout(None)
            .max_lifetime(None)
            .connect_lazy_with(options);
        Ok(Self {
            limit,
            pool,
            proxy,
            waiting: BTreeMap::new(),
            has: BTreeMap::new(),
            refused: BTreeSet::new(),
            counted_before: counted()?,
        })
    }

    /// Lets the pool go on until nothing moves any more.
    async fn settle(&mut self) -> Result<()> {
        let since = Real::now();
        let mut still_since = Real::now();
        let mut last = None;
        while still_since.elapsed() < STILL && since.elapsed() < PATIENCE {
            // Real time, in which the tasks go on.
            spawn_blocking(|| std::thread::sleep(Duration::from_millis(3))).await?;
            let over: Vec<i64> = (self.waiting.iter())
                .filter(|(_, begins)| begins.is_finished())
                .map(|(caller, _)| *caller)
                .collect();
            for caller in over {
                let begun = self.waiting.remove(&caller).expect("it was waiting");
                match begun.await? {
                    Ok(transaction) => drop(self.has.insert(caller, transaction)),
                    Err(BoundedError::NoConnection) => drop(self.refused.insert(caller)),
                    Err(error) => return Err(error).context("begin a transaction"),
                }
            }
            let now = Some((
                self.waiting.len(),
                self.pool.size(),
                self.pool.num_idle(),
                counted()?,
            ));
            if now != last || self.proxy.is_busy() {
                last = now;
                still_since = Real::now();
            }
        }
        Ok(())
    }

    async fn commit(&mut self, caller: i64) -> Result<()> {
        let transaction = self.has.remove(&caller).context("it has no transaction")?;
        Ok(transaction.commit().await?)
    }
}

impl Run for Drive {
    async fn step(&mut self, action: &str, args: &Value) -> Result<Option<bool>> {
        let caller = || args[0].as_i64().context("a caller");
        self.counted_before = counted()?;
        match action {
            "asks" => {
                let caller = caller()?;
                self.refused.remove(&caller);
                let (pool, until) = (self.pool.clone(), Instant::now() + self.limit);
                let begins = async move { BoundedTransaction::begin(&pool, until).await };
                self.waiting.insert(caller, tokio::spawn(begins));
            }
            "commits" => self.commit(caller()?).await?,
            "commits_before_a_silence" => {
                self.proxy.hold_after(1);
                self.commit(caller()?).await?;
                timeout(WHILE, self.proxy.holds.notified())
                    .await
                    .context("nobody asks on the connection that comes back")?;
                self.proxy.silence();
                self.proxy.open();
            }
            "leaves" => {
                let caller = caller()?;
                if let Some(begins) = self.waiting.remove(&caller) {
                    begins.abort();
                    let _ = begins.await;
                } else {
                    drop(self.has.remove(&caller).context("it isn't there")?);
                }
            }
            "falls_silent" | "is_back" => self.proxy.silence(),
            "goes_away" => self.proxy.silence_all(),
            "a_while_passes" => {
                // First, the time of some callers is over.
                advance(WHILE / 2).await;
                self.settle().await?;
                advance(WHILE / 2).await;
            }
            _ => return Ok(None),
        }
        self.settle().await?;
        Ok(Some(true))
    }

    /// What can't be seen from outside is left out.
    async fn state(&mut self) -> Result<Value> {
        Ok(json!({
            "has": self.has.keys().collect::<Vec<_>>(),
            "waiting": self.waiting.keys().collect::<Vec<_>>(),
            "refused": self.refused,
            "idle": self.pool.num_idle(),
            "open": self.pool.size(),
            "counted": counted()? - self.counted_before,
        }))
    }

    /// The program counts for all runs together, so nothing of this one may be left for the next.
    async fn end(mut self) -> Result<()> {
        for begins in std::mem::take(&mut self.waiting).into_values() {
            begins.abort();
        }
        self.has.clear();
        self.settle().await?;
        advance(WHILE).await;
        self.settle().await
    }
}
