//! The code on PostgreSQL, and those who act beside it.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::str::FromStr as _;
use std::sync::atomic::Ordering;
use std::sync::{Mutex, PoisonError};
use std::time::Duration;

use bitmagnet_model::InfoHash;
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use sqlx::{AssertSqlSafe, Connection as _, PgConnection, PgPool, Row as _};
use tokio::runtime::Runtime;
use tokio::task::JoinHandle;

use super::super::{hold_unchanged, Hold, InputVersion, UnchangedTorrents, BEGIN_SQL};
use super::gate::Gate;
use super::histories::{Key, Part, Verb};

pub(super) const TABLES: [&str; 4] = [
    "torrents",
    "torrent_hints",
    "torrent_contents",
    "torrents_torrent_sources",
];

/// Whoever has this lock stops each statement of the code between its snapshot
/// and its first lock: a policy on the tables waits for it.
const STOP: i64 = 7_410;

const CONTENT_TYPES: [&str; 2] = ["movie", "tv_show"];

pub(super) fn hash(torrent: u8) -> InfoHash {
    InfoHash::from_slice(&[torrent; 20]).expect("20 bytes")
}

fn torrents_of<'a>(hashes: impl IntoIterator<Item = &'a InfoHash>) -> Vec<u8> {
    let mut torrents: Vec<_> = hashes.into_iter().map(|hash| hash.as_slice()[0]).collect();
    torrents.sort_unstable();
    torrents
}

impl Key {
    fn table(self) -> &'static str {
        TABLES[match self.part {
            Part::Torrent => 0,
            Part::Hint => 1,
            Part::Content(_) => 2,
            Part::Source => 3,
        }]
    }

    fn content_type(self) -> &'static str {
        match self.part {
            Part::Content(id) => CONTENT_TYPES[usize::from(id) - 1],
            _ => CONTENT_TYPES[0],
        }
    }

    fn condition(self) -> String {
        let hash = format!("info_hash = '\\x{}'", hash(self.torrent));
        match self.part {
            Part::Torrent | Part::Hint => hash,
            Part::Content(_) => format!("{hash} AND content_type = '{}'", self.content_type()),
            Part::Source => format!("{hash} AND source = 'dht'"),
        }
    }

    pub(super) fn insert(self) -> String {
        let (columns, values) = match self.part {
            Part::Torrent => ("name, size, private", "'a torrent', 1, false".to_owned()),
            Part::Hint | Part::Content(_) => ("content_type", format!("'{}'", self.content_type())),
            Part::Source => ("source", "'dht'".to_owned()),
        };
        format!(
            "INSERT INTO {} (info_hash, {columns}, created_at, updated_at) \
             VALUES ('\\x{}', {values}, now(), now())",
            self.table(),
            hash(self.torrent),
        )
    }

    pub(super) fn sql(self, verb: Verb) -> String {
        let (table, condition) = (self.table(), self.condition());
        match verb {
            Verb::Locks(how) => format!("SELECT FROM {table} WHERE {condition} FOR {how}"),
            // It counts as a change, also if no value is another one.
            Verb::Writes => {
                format!("UPDATE {table} SET updated_at = updated_at WHERE {condition}")
            }
            Verb::Adds => self.insert(),
            Verb::Deletes => format!("DELETE FROM {table} WHERE {condition}"),
        }
    }
}

pub(super) async fn run(connection: &mut PgConnection, sql: String) -> sqlx::Result<u64> {
    let done = sqlx::raw_sql(AssertSqlSafe(sql))
        .execute(connection)
        .await?;
    Ok(done.rows_affected())
}

/// A copy of the migrated database, which goes with the test.
pub(super) struct Database {
    pub(super) runtime: Runtime,
    pub(super) server: PgConnectOptions,
    pub(super) name: String,
}

impl Database {
    pub(super) fn copy(test: &str) -> Self {
        // PostgreSQL copies a database only while nobody uses it.
        static ONE_AT_A_TIME: Mutex<()> = Mutex::new(());
        let _alone = ONE_AT_A_TIME.lock().unwrap_or_else(PoisonError::into_inner);
        let variable = "BITMAGNET_BLOCKING_TEST_DATABASE_URL";
        let template = std::env::var(variable)
            .unwrap_or_else(|_| panic!("{variable} must name a migrated database"));
        let server = PgConnectOptions::from_str(&template).expect("its URL");
        let from = server.get_database().expect("a database").to_owned();
        let name = format!("bitmagnet_versions_{test}_{}", std::process::id());
        let database = Self {
            runtime: Runtime::new().expect("a runtime"),
            server,
            name,
        };
        database.runtime.block_on(async {
            let mut admin = database.connect("postgres").await;
            let copy = format!(r#"CREATE DATABASE "{}" TEMPLATE "{from}""#, database.name);
            run(&mut admin, copy).await.expect("copy the database");
            let mut copy = database.connect(&database.name).await;
            // No vacuum comes in between. The code runs with a role of its own, because a
            // policy doesn't stop a superuser.
            let mut setup = format!(
                "ALTER DATABASE \"{0}\" SET synchronous_commit = off; \
                 CREATE ROLE \"{0}\"; \
                 GRANT ALL ON ALL TABLES IN SCHEMA public TO \"{0}\"; \
                 GRANT ALL ON ALL SEQUENCES IN SCHEMA public TO \"{0}\"; \
                 INSERT INTO torrent_sources (key, name, created_at, updated_at) \
                   VALUES ('dht', 'DHT', now(), now()) ON CONFLICT DO NOTHING; \
                 CREATE FUNCTION wait_here() RETURNS boolean LANGUAGE plpgsql AS $$ BEGIN \
                   PERFORM pg_advisory_lock_shared({STOP}); \
                   PERFORM pg_advisory_unlock_shared({STOP}); RETURN true; END $$;",
                database.name
            );
            for table in TABLES {
                setup.push_str(&format!(
                    "ALTER TABLE {table} SET (autovacuum_enabled = false); \
                     ALTER TABLE {table} ENABLE ROW LEVEL SECURITY; \
                     CREATE POLICY wait_here ON {table} USING (wait_here());"
                ));
            }
            run(&mut copy, setup).await.expect("prepare the copy");
        });
        database
    }

    pub(super) async fn connect(&self, name: &str) -> PgConnection {
        PgConnection::connect_with(&self.server.clone().database(name))
            .await
            .expect("connect")
    }

    pub(super) fn drop(self) {
        self.runtime.block_on(async {
            let mut admin = self.connect("postgres").await;
            run(
                &mut admin,
                format!(r#"DROP DATABASE "{}" WITH (FORCE)"#, self.name),
            )
            .await
            .expect("drop the copy");
            run(&mut admin, format!(r#"DROP ROLE "{}""#, self.name))
                .await
                .expect("drop the role");
        });
    }
}

type Call = JoinHandle<sqlx::Result<UnchangedTorrents>>;

/// What has become of the call of the code.
enum Ours {
    Nothing,
    Runs(Call),
    Holds(UnchangedTorrents),
}

pub(super) struct Session {
    options: PgConnectOptions,
    /// Reads what is committed, and holds [`STOP`].
    pub(super) observer: PgConnection,
    pool: PgPool,
    /// The connection of the code.
    pid: i32,
    pub(super) gate: Gate,
    idle: Vec<PgConnection>,
    open: BTreeMap<u64, PgConnection>,
    /// The numbers of PostgreSQL for those of the history.
    numbers: HashMap<String, u64>,
    pub(super) read: BTreeMap<InfoHash, InputVersion>,
    asked: Vec<u8>,
    ours: Ours,
    /// Where the code is, in the words of Lean.
    pub(super) at: &'static str,
    /// Where it is if the statement ended before the stop, because it found nothing.
    ended_early: Option<&'static str>,
}

/// What the code answers for the torrents that it was asked for.
#[derive(Debug, Default, PartialEq, Eq)]
pub(super) struct Answers {
    pub(super) saves: Vec<u8>,
    pub(super) deletes: Vec<u8>,
    pub(super) changed: Vec<u8>,
    pub(super) gone: Vec<u8>,
}

fn is_lock_timeout(error: &sqlx::Error) -> bool {
    let code = error.as_database_error().and_then(|error| error.code());
    code.as_deref() == Some("55P03")
}

impl Session {
    pub(super) async fn open(database: &Database) -> Self {
        let mut observer = database.connect(&database.name).await;
        // Whatever a history that failed has left.
        sqlx::query(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity \
             WHERE datname = current_database() AND pid <> pg_backend_pid()",
        )
        .execute(&mut observer)
        .await
        .expect("end the other connections");
        let options = database.server.clone().database(&database.name);
        let (gate, through) = Gate::open(&options).await;
        let pool = PgPoolOptions::new()
            .max_connections(1)
            .test_before_acquire(false)
            .idle_timeout(None)
            .max_lifetime(None)
            .connect_with(through.options([("role", &database.name)]))
            .await
            .expect("connect through the gate");
        let pid = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&pool)
            .await
            .expect("its process");
        Self {
            options,
            observer,
            pool,
            pid,
            gate,
            idle: Vec::new(),
            open: BTreeMap::new(),
            numbers: HashMap::new(),
            read: BTreeMap::new(),
            asked: Vec::new(),
            ours: Ours::Nothing,
            at: "returned",
            ended_early: None,
        }
    }

    pub(super) async fn begin(&mut self, rows: &[Key]) -> sqlx::Result<()> {
        self.numbers.clear();
        self.read.clear();
        self.asked.clear();
        self.at = "returned";
        self.gate.got.store(0, Ordering::SeqCst);
        run(&mut self.observer, "DELETE FROM torrents".to_owned()).await?;
        let mut writes = "BEGIN;".to_owned();
        let mut rows = rows.to_vec();
        rows.sort_by_key(|key| key.part);
        for key in rows {
            writes.push_str(&key.insert());
            writes.push(';');
        }
        run(&mut self.observer, writes).await?;
        let number = Self::number(&mut self.observer).await?;
        self.numbers.insert(number, 1);
        run(&mut self.observer, "COMMIT".to_owned()).await.map(drop)
    }

    async fn number(connection: &mut PgConnection) -> sqlx::Result<String> {
        sqlx::query_scalar("SELECT pg_current_xact_id()::xid::text")
            .fetch_one(connection)
            .await
    }

    /// Waits until the code is at the gate, has returned, or waits for somebody.
    pub(super) async fn settle(&mut self) -> Result<(), String> {
        let Ours::Runs(call) = &mut self.ours else {
            return Ok(());
        };
        for _ in 0..20_000 {
            tokio::select! {
                biased;
                Some(stop) = self.gate.stops.recv() => {
                    self.at = stop;
                    return Ok(());
                }
                returned = &mut *call => {
                    let held = returned.expect("no panic").map_err(|error| error.to_string())?;
                    self.ours = Ours::Holds(held);
                    self.at = "returned";
                    return Ok(());
                }
                () = tokio::time::sleep(Duration::from_millis(1)) => {
                    let waits: bool =
                        sqlx::query_scalar("SELECT cardinality(pg_blocking_pids($1)) > 0")
                            .bind(self.pid)
                            .fetch_one(&mut self.observer)
                            .await
                            .map_err(|error| error.to_string())?;
                    if waits {
                        self.at = "waits";
                        return Ok(());
                    }
                }
            }
        }
        Err("the code doesn't go on".to_owned())
    }

    pub(super) fn call(&mut self, saves: &[u8], deletes: &[u8], flush: bool) {
        let versions = |torrents: &[u8]| -> BTreeMap<_, _> {
            let there = torrents.iter().map(|torrent| hash(*torrent));
            there
                .filter_map(|hash| Some((hash, self.read.get(&hash)?.clone())))
                .collect()
        };
        let (saves, deletes) = (versions(saves), versions(deletes));
        self.asked = torrents_of(saves.keys().chain(deletes.keys()));
        let pool = self.pool.clone();
        self.ours = Ours::Runs(tokio::spawn(async move {
            if !flush {
                return UnchangedTorrents::begin(&pool, &saves, &deletes).await;
            }
            let mut transaction = pool.begin_with(BEGIN_SQL).await?;
            let held = hold_unchanged(&mut transaction, &deletes, Hold::DeleteOnceFree).await?;
            Ok(UnchangedTorrents {
                transaction,
                saves: Vec::new(),
                deletes: held.unchanged,
                changed: held.changed,
            })
        }));
    }

    async fn stop(&mut self, stops: bool) -> sqlx::Result<()> {
        let verb = if stops { "lock" } else { "unlock" };
        run(
            &mut self.observer,
            format!("SELECT pg_advisory_{verb}({STOP})"),
        )
        .await
        .map(drop)
    }

    pub(super) async fn snapshot(&mut self) -> Result<(), String> {
        self.stop(true).await.map_err(|error| error.to_string())?;
        self.gate.opens.send(()).expect("the gate");
        self.settle().await?;
        self.ended_early = (self.at != "waits").then_some(self.at);
        self.at = "snapshot";
        Ok(())
    }

    pub(super) async fn next(&mut self) -> Result<(), String> {
        if self.at == "snapshot" {
            self.stop(false).await.map_err(|error| error.to_string())?;
            if let Some(at) = self.ended_early.take() {
                self.at = at;
                return Ok(());
            }
        } else {
            self.gate.opens.send(()).expect("the gate");
        }
        self.settle().await
    }

    /// Everybody else is done, so nothing waits any more.
    pub(super) async fn finish(&mut self) -> Result<Answers, String> {
        while matches!(self.ours, Ours::Runs(_)) {
            if self.at == "waits" {
                return Err("the code waits for nobody".to_owned());
            }
            self.next().await?;
        }
        let Ours::Holds(mut held) = std::mem::replace(&mut self.ours, Ours::Nothing) else {
            return Ok(Answers::default());
        };
        let mut answers = Answers {
            saves: torrents_of(held.to_save()),
            deletes: torrents_of(&held.deletes),
            changed: Vec::new(),
            gone: Vec::new(),
        };
        let write = async {
            for torrent in &answers.saves {
                for id in [1, 2] {
                    let key = Key {
                        torrent: *torrent,
                        part: Part::Content(id),
                    };
                    let upsert = format!(
                        "{} ON CONFLICT (id) DO UPDATE SET updated_at = now()",
                        key.insert()
                    );
                    run(held.transaction(), upsert).await?;
                }
            }
            held.commit().await
        };
        let changed = write.await.map_err(|error| error.to_string())?;
        answers.changed = torrents_of(&changed);
        let known: BTreeSet<_> = [&answers.saves, &answers.deletes, &answers.changed]
            .into_iter()
            .flatten()
            .collect();
        answers.gone = self.asked.clone();
        answers.gone.retain(|torrent| !known.contains(torrent));
        Ok(answers)
    }

    /// The transaction with this number, which begins if it hasn't yet.
    async fn other(&mut self, by: u64) -> sqlx::Result<&mut PgConnection> {
        if !self.open.contains_key(&by) {
            let mut connection = match self.idle.pop() {
                Some(connection) => connection,
                None => PgConnection::connect_with(&self.options).await?,
            };
            run(
                &mut connection,
                "BEGIN; SET LOCAL lock_timeout = '3s'".to_owned(),
            )
            .await?;
            let number = Self::number(&mut connection).await?;
            self.numbers.insert(number, by);
            self.open.insert(by, connection);
        }
        Ok(self.open.get_mut(&by).expect("it is open"))
    }

    /// Whether it could be done or has to wait. A transaction can't go on after an
    /// error, so one that is expected to wait goes back to a savepoint.
    pub(super) async fn does(
        &mut self,
        by: u64,
        sql: String,
        waits: bool,
    ) -> Result<&'static str, String> {
        let other = self.other(by).await.map_err(|error| error.to_string())?;
        let result = async {
            if waits {
                let short = "SAVEPOINT before; SET LOCAL lock_timeout = '20ms'";
                run(&mut *other, short.to_owned()).await?;
            }
            let result = run(&mut *other, sql.clone()).await;
            if waits && result.is_err() {
                run(&mut *other, "ROLLBACK TO before; RELEASE before".to_owned()).await?;
            }
            result
        };
        match result.await {
            Ok(1) => Ok("yes"),
            Ok(rows) => Err(format!("{sql}: {rows} rows")),
            Err(error) if is_lock_timeout(&error) => Ok("waits"),
            Err(error) => Err(format!("{sql}: {error}")),
        }
    }

    pub(super) async fn ends(&mut self, by: u64, how: &str) -> sqlx::Result<()> {
        self.other(by).await?;
        let mut connection = self.open.remove(&by).expect("it is open");
        run(&mut connection, how.to_owned()).await?;
        self.idle.push(connection);
        Ok(())
    }

    /// The committed rows, each with the transaction that wrote it. Ours is 0.
    pub(super) async fn rows(&mut self) -> sqlx::Result<BTreeSet<(Key, u64)>> {
        let rows = sqlx::query(
            "SELECT get_byte(info_hash, 0) AS torrent, 'torrent' AS part, xmin::text FROM torrents \
             UNION ALL SELECT get_byte(info_hash, 0), 'hint', xmin::text FROM torrent_hints \
             UNION ALL SELECT get_byte(info_hash, 0), content_type, xmin::text FROM torrent_contents \
             UNION ALL SELECT get_byte(info_hash, 0), 'source', xmin::text \
             FROM torrents_torrent_sources",
        )
        .fetch_all(&mut self.observer)
        .await?;
        let read = |row: &sqlx::postgres::PgRow| {
            let part = match row.get("part") {
                "torrent" => Part::Torrent,
                "hint" => Part::Hint,
                "source" => Part::Source,
                content => {
                    let at = CONTENT_TYPES.iter().position(|known| *known == content);
                    Part::Content(at.expect("a known type") as u8 + 1)
                }
            };
            let torrent = u8::try_from(row.get::<i32, _>("torrent")).expect("a byte");
            let version = self.numbers.get(row.get::<&str, _>("xmin")).copied();
            (Key { torrent, part }, version.unwrap_or(0))
        };
        Ok(rows.iter().map(read).collect())
    }
}
