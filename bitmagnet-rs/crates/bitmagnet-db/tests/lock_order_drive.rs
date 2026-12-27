//! Takes the steps `spock test` picks from `docs/dev/rust-rewrite/spec/lock_order.spock` with real
//! transactions, on PostgreSQL. `docs/dev/rust-rewrite/spec/drive-lock-order.sh` starts it.
//!
//! What is real: [`Write`], whose types decide which step can follow which, and the locks. Each lock
//! of the model is a row of a table that the driver makes. Which rows a statement of our programs
//! locks is not the question here.
//!
//! Who has which lock, and who waits for which, is read back from PostgreSQL.

#[allow(dead_code)] // Its other users need the roles in it too.
#[path = "../../bitmagnet-processor/tests/drive/mod.rs"]
mod drive;

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

use anyhow::{bail, ensure, Context as _, Result};
use bitmagnet_db::{place, BoundedError, Commit, OpenTransaction, Write};
use bitmagnet_lock_order::Lock;
use drive::{Database, Drive};
use serde_json::{json, Value};
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use sqlx::{ConnectOptions as _, PgConnection, PgPool};
use tokio::task::JoinHandle;
use tokio::time::Instant;

/// Names a migrated database. The driver works in a copy of it.
const TEMPLATE_URL: &str = "BITMAGNET_PROCESSOR_TEST_DATABASE_URL";
/// The names of the programs, such as `p,q`, and then perhaps a mistake.
const SETTINGS: &str = "SPOCK_DRIVE_LOCK_ORDER";
const SORTS_THE_OTHER_WAY: &str = "sorts-the-other-way";
const FORGETS_THE_CLAIM: &str = "forgets-the-claim";

const TIMEOUT: Duration = Duration::from_secs(60);

const TABLE: &str = "CREATE TABLE locks (kind text, key int, PRIMARY KEY (kind, key))";
const ROW: &str = "INSERT INTO locks SELECT $1, generate_series(1, 2)";

const WAIT: &str =
    "SELECT key FROM locks WHERE kind = $1 AND key = ANY($2) ORDER BY key FOR UPDATE";
const WAIT_THE_OTHER_WAY: &str =
    "SELECT key FROM locks WHERE kind = $1 AND key = ANY($2) ORDER BY key DESC FOR UPDATE";
const TAKE: &str =
    "SELECT key FROM locks WHERE kind = $1 AND key = ANY($2) ORDER BY key FOR UPDATE SKIP LOCKED";

/// A row names the last transaction that locked it. It has the lock as long as it runs.
const HAS: &str = "
    SELECT application_name, kind, key FROM locks
    JOIN pg_stat_activity ON backend_xid = locks.xmax
    ORDER BY application_name, kind, key";
/// Whoever is first in the line for a row has PostgreSQL's lock for its place, and waits for the
/// transaction. The others wait for that place.
const LINE: &str = "
    SELECT application_name, kind, key FROM pg_locks waits
    JOIN pg_stat_activity USING (pid)
    JOIN pg_locks place USING (pid)
    JOIN locks ON locks.ctid = format('(%s,%s)', place.page, place.tuple)::tid
    WHERE NOT waits.granted AND waits.waitstart IS NOT NULL
      AND place.locktype = 'tuple' AND place.relation = 'locks'::regclass
    ORDER BY waits.waitstart";
const OPEN: &str = "
    SELECT count(*) FROM pg_stat_activity
    WHERE datname = current_database() AND pid <> pg_backend_pid() AND state <> 'idle'";

#[tokio::main]
async fn main() -> Result<()> {
    // `cargo test` runs this too. Only spock talks to it.
    let Ok(settings) = std::env::var(SETTINGS) else {
        println!("{SETTINGS} not set: run by spock test");
        return Ok(());
    };
    let (names, mistake) = settings.split_once(' ').unwrap_or((&settings, ""));
    ensure!(
        ["", SORTS_THE_OTHER_WAY, FORGETS_THE_CLAIM].contains(&mistake),
        "unknown mistake {mistake}"
    );
    let database = Database::copy(TEMPLATE_URL, "bitmagnet_lock_order").await?;
    let answered = match LockOrder::new(&database.url, names, mistake).await {
        Ok(mut drive) => drive::answer(&mut drive).await,
        Err(error) => Err(error),
    };
    database.drop().await?;
    answered
}

/// A transaction, at the place that its type says.
#[derive(Debug)]
enum Got {
    Nothing(Write),
    Claim(Write<place::Claim>),
    Torrents(Write<place::Torrents>),
    Sources(Write<place::Sources>),
    Films(Write<place::Films>),
}

type Step = Pin<Box<dyn Future<Output = Result<Got, BoundedError>> + Send>>;

impl Got {
    fn place(&self) -> Option<Lock> {
        match self {
            Self::Nothing(_) => None,
            Self::Claim(_) => Some(Lock::Claim),
            Self::Torrents(_) => Some(Lock::Torrents),
            Self::Sources(_) => Some(Lock::Sources),
            Self::Films(_) => Some(Lock::Films),
        }
    }

    /// The step to `kind`, or the transaction again if there is no such step. These are all that
    /// compile.
    fn step(self, kind: Lock, keys: Vec<i32>, sql: &'static str) -> Result<Step, Self> {
        macro_rules! ways {
            ($($from:ident => $($to:ident.$step:ident)*;)*) => {
                match (self, kind) {
                    $($((Self::$from(write), Lock::$to) => Ok(Box::pin(async move {
                        let work = async move |tx: OpenTransaction<'_>, ()| lock(tx, kind, &keys, sql).await;
                        Ok(Self::$to(write.$step(place::$to, work).await?))
                    })),)*)*
                    (got, _) => Err(got),
                }
            };
        }
        ways! {
            Nothing => Claim.step Torrents.without_a_job Sources.without_a_job Films.step;
            Claim => Torrents.without_a_job Sources.without_a_job Films.step;
            Torrents => Sources.without_a_job Films.step;
            Sources => Films.step;
        }
    }

    async fn commit(self) -> Result<()> {
        is_done(match self {
            Self::Nothing(write) => write.commit().await,
            Self::Claim(write) => write.commit().await,
            Self::Torrents(write) => write.commit().await,
            Self::Sources(write) => write.commit().await,
            Self::Films(write) => write.commit().await,
        })
    }
}

fn is_done(commit: Commit<()>) -> Result<()> {
    match commit {
        Commit::Done(()) => Ok(()),
        Commit::RolledBack(error) | Commit::Unknown(error) => Err(error).context("commit"),
    }
}

async fn lock(
    mut transaction: OpenTransaction<'_>,
    kind: Lock,
    keys: &[i32],
    sql: &'static str,
) -> Result<(), BoundedError> {
    sqlx::query(sql)
        .bind(format!("{kind:?}"))
        .bind(keys)
        .execute(&mut *transaction)
        .await?;
    Ok(())
}

struct Program {
    /// Its connections have its name.
    pool: PgPool,
    claim: Option<Write<place::Claim>>,
    got: Option<Got>,
    running: Option<Running>,
}

struct Running {
    kind: Lock,
    keys: BTreeSet<i32>,
    ends: JoinHandle<Result<Got, BoundedError>>,
}

impl Program {
    fn new(options: &PgConnectOptions, name: &str) -> Self {
        Self {
            pool: PgPoolOptions::new()
                .max_connections(2)
                .connect_lazy_with(options.clone().application_name(name)),
            claim: None,
            got: None,
            running: None,
        }
    }

    fn place(&self) -> Option<Lock> {
        match &self.running {
            Some(running) => Some(running.kind),
            None => self.got.as_ref().and_then(Got::place),
        }
    }

    /// Takes the job if nobody else has it, and begins to write beside it.
    async fn claim(&mut self, key: i32, mistake: &str) -> Result<bool> {
        if self.claim.is_some() || self.got.is_some() || self.running.is_some() {
            return Ok(false);
        }
        let claim = Write::begin(&self.pool, soon()).await?;
        let claimed = claim
            .step(place::Claim, async |mut tx, ()| {
                let found = sqlx::query(TAKE)
                    .bind("Claim")
                    .bind(vec![key])
                    .fetch_optional(&mut *tx)
                    .await
                    .map_err(|error| Some(error.into()))?;
                // `None`: somebody has it.
                found.map(|_| ()).ok_or(None::<BoundedError>)
            })
            .await;
        self.claim = match claimed {
            Ok(claim) => Some(claim),
            Err(None) => return Ok(false),
            Err(Some(error)) => return Err(error.into()),
        };
        self.got = Some(if mistake == FORGETS_THE_CLAIM {
            Got::Nothing(Write::begin(&self.pool, soon()).await?)
        } else {
            Got::Claim(Write::beside(place::Claim, &self.pool, soon()).await?)
        });
        Ok(true)
    }

    async fn step(&mut self, kind: Lock, keys: Vec<i32>, sql: &'static str) -> Result<bool> {
        if keys.is_empty() || self.running.is_some() {
            return Ok(false);
        }
        let begun = self.got.is_some();
        let got = match self.got.take() {
            Some(got) => got,
            None => Got::Nothing(Write::begin(&self.pool, soon()).await?),
        };
        match got.step(kind, keys.clone(), sql) {
            Ok(step) => {
                self.running = Some(Running {
                    kind,
                    keys: keys.into_iter().collect(),
                    ends: tokio::spawn(step),
                });
                Ok(true)
            }
            Err(got) => {
                self.got = begun.then_some(got);
                Ok(false)
            }
        }
    }

    /// Takes what a step that has ended leaves.
    async fn hear(&mut self) -> Result<()> {
        if let Some(running) = self.running.take_if(|running| running.ends.is_finished()) {
            self.got = Some(running.ends.await??);
        }
        Ok(())
    }

    async fn end(&mut self) -> Result<bool> {
        if self.running.is_some() || self.got.is_none() {
            return Ok(false);
        }
        if let Some(got) = self.got.take() {
            got.commit().await?;
        }
        if let Some(claim) = self.claim.take() {
            is_done(claim.commit().await)?;
        }
        Ok(true)
    }
}

/// Nothing here takes so long, unless it hangs.
fn soon() -> Instant {
    Instant::now() + 10 * TIMEOUT
}

struct LockOrder {
    /// Reads the state.
    admin: PgConnection,
    options: PgConnectOptions,
    programs: BTreeMap<String, Program>,
    mistake: String,
}

impl LockOrder {
    async fn new(url: &str, names: &str, mistake: &str) -> Result<Self> {
        let options: PgConnectOptions = url.parse()?;
        let mut admin = options.clone().application_name("driver").connect().await?;
        sqlx::raw_sql(TABLE).execute(&mut admin).await?;
        for kind in Lock::ALL {
            sqlx::query(ROW)
                .bind(format!("{kind:?}"))
                .execute(&mut admin)
                .await?;
        }
        let programs = names
            .split(',')
            .map(|name| (name.to_owned(), Program::new(&options, name)))
            .collect();
        Ok(Self {
            admin,
            options,
            programs,
            mistake: mistake.to_owned(),
        })
    }

    fn program(&mut self, args: &Value) -> Result<&mut Program> {
        let name = args[0].as_str().context("a program")?;
        self.programs.get_mut(name).context("an unknown program")
    }

    async fn locks(&mut self, sql: &'static str) -> Result<Vec<(String, String, i32)>> {
        Ok(sqlx::query_as(sql).fetch_all(&mut self.admin).await?)
    }

    /// Until every step has ended, or waits. All that has to wait is in one answer of PostgreSQL, so
    /// nobody who is in it is about to go on.
    async fn settle(&mut self) -> Result<()> {
        let by = Instant::now() + TIMEOUT;
        loop {
            for program in self.programs.values_mut() {
                program.hear().await?;
            }
            let line = self.locks(LINE).await?;
            let is_settled = |(name, program): (&String, &Program)| {
                program.running.is_none() || line.iter().any(|(waits, ..)| waits == name)
            };
            if self.programs.iter().all(is_settled) {
                return Ok(());
            }
            ensure!(Instant::now() < by, "a step neither ends nor waits");
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    }
}

fn kind(args: &Value) -> Result<Lock> {
    let name = args[1].as_str().context("a kind")?;
    let mut all = Lock::ALL.into_iter();
    all.find(|kind| format!("{kind:?}") == name)
        .with_context(|| format!("there is no {name} in the code"))
}

fn keys(args: &Value) -> Result<Vec<i32>> {
    Ok(serde_json::from_value(args[2].clone())?)
}

impl Drive for LockOrder {
    async fn reset(&mut self) -> Result<()> {
        // All of them let go before anything here waits, because one can wait for another one. What a
        // transaction drops is a closed connection, so nothing has to be given back to a pool.
        for (name, program) in &mut self.programs {
            if let Some(running) = program.running.take() {
                running.ends.abort();
            }
            *program = Program::new(&self.options, name);
        }
        let by = Instant::now() + TIMEOUT;
        while sqlx::query_scalar::<_, i64>(OPEN)
            .fetch_one(&mut self.admin)
            .await?
            > 0
        {
            ensure!(Instant::now() < by, "a transaction of the last run is open");
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        Ok(())
    }

    async fn step(&mut self, action: &str, args: &Value) -> Result<&'static str> {
        let mistake = self.mistake.clone();
        let wait = if mistake == SORTS_THE_OTHER_WAY {
            WAIT_THE_OTHER_WAY
        } else {
            WAIT
        };
        let program = self.program(args)?;
        let took = match action {
            "claim" => {
                let key = args[1].as_i64().context("a key")?;
                program.claim(key.try_into()?, &mistake).await?
            }
            "step" => program.step(kind(args)?, keys(args)?, wait).await?,
            "take" => match kind(args)? {
                // It is on a connection of its own.
                Lock::Claim => false,
                kind => program.step(kind, keys(args)?, TAKE).await?,
            },
            "end" => program.end().await?,
            // One lock of a step alone. PostgreSQL asks for them all.
            "ask" => return Ok("unsupported"),
            action => bail!("unknown action {action}"),
        };
        self.settle().await?;
        Ok(if took { "took" } else { "refused" })
    }

    async fn state(&mut self) -> Result<Value> {
        let has = self.locks(HAS).await?;
        let line = self.locks(LINE).await?;
        let mut order = Lock::ALL;
        order.sort_by_key(|kind| kind.rank());
        let name = |kind: Lock| format!("{kind:?}");
        let each = |value: &dyn Fn(&String, &Program) -> Value| {
            let each = self.programs.iter();
            each.map(|(name, program)| json!([name, value(name, program)]))
                .collect::<Value>()
        };
        let its = |owner: &String| {
            let its = has.iter().filter(move |(name, ..)| name == owner);
            its.map(|(_, kind, key)| (kind.clone(), *key))
                .collect::<BTreeSet<_>>()
        };
        Ok(json!({
            "order": order.map(name),
            "place": each(&|_, program| match program.place() {
                None => json!("None"),
                Some(kind) => json!({ "Some": name(kind) }),
            }),
            "has": each(&|owner, _| json!(its(owner))),
            "todo": each(&|owner, program| match &program.running {
                None => json!([]),
                Some(Running { kind, keys, .. }) => {
                    let asked: BTreeSet<_> = keys.iter().map(|&key| (name(*kind), key)).collect();
                    json!(asked.difference(&its(owner)).collect::<Vec<_>>())
                }
            }),
            "line": line.iter().map(|(name, kind, key)| json!([name, [kind, key]])).collect::<Value>(),
        }))
    }
}
