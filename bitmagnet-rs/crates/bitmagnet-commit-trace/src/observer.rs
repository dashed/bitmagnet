//! Records what each transaction committed.
//!
//! [`Observer::start`] adds triggers and a schema of its own, `committed_effects`, to a
//! disposable test database, and [`Observer::finish`] removes them. The application's tables
//! keep their columns, and the program under test needs no change.
//!
//! **What was committed.** A row trigger copies each write, old row and new, into an audit table
//! inside the transaction that made it. A rollback takes the copies with it.
//!
//! **In which order.** The last thing a writing transaction does before it commits is to take
//! the next number from `committed_effects.clock`, an ordinary row, in a deferred trigger. Its
//! row lock lasts until the transaction ends, so the next transaction can take a number only
//! after this one has committed, and a rollback gives the number back. The numbers are therefore
//! the commit order, without gaps. They don't come from a sequence, a time or a log.
//!
//! **What was rolled back.** The trigger also draws a number from a sequence for each write, and
//! a sequence keeps its value through a rollback. Numbers drawn without a copy are writes that
//! were undone. The sequence is used only for that count, and for the order of the writes inside
//! one transaction.
//!
//! **What is not known yet.** While a transaction that has written is still open, its outcome is
//! unknown, and [`Look::undone`] is `None`. A program's error is no evidence of a rollback: a
//! commit can succeed and its reply get lost. Only the database decides.
//!
//! **Whether anything was missed.** [`History::check`] replays the commits on the rows that were
//! there at the start. Each write must find its row as the commits before it left it, and the
//! end must equal what a new connection reads from the tables themselves.
//!
//! What it changes: two transactions that write to watched tables no longer commit at the same
//! moment, though they still overlap until then. One that runs at `REPEATABLE READ` or above
//! fails if another commits meanwhile. `TRUNCATE` fires no row trigger, so a history with one
//! does not add up.

use std::collections::{BTreeMap, BTreeSet};
use std::str::FromStr;
use std::time::Duration;

use bitmagnet_db::place::Settled;
use bitmagnet_db::{BoundedError, BoundedPool, Commit as WriteCommit, DbError, Reader};
use sqlx::postgres::PgConnectOptions;
use sqlx::{AssertSqlSafe, PgConnection, Row};
use tokio::time::Instant;

/// How long [`Observer::look`] waits for open transactions to end.
const PATIENCE: Duration = Duration::from_secs(10);
/// Far more than a read takes, also while the machine is busy.
const ANSWER_WITHIN: Duration = Duration::from_secs(60);

/// So that every session, and the last read, writes the same row as the same text.
const RENDER: [&str; 4] = [
    "TimeZone = 'UTC'",
    "IntervalStyle = 'postgres'",
    "extra_float_digits = '1'",
    "bytea_output = 'hex'",
];

const SCHEMA: &str = "\
CREATE SCHEMA committed_effects;
CREATE TABLE committed_effects.clock (position bigint NOT NULL);
INSERT INTO committed_effects.clock VALUES (0);
CREATE TABLE committed_effects.commits (
  position bigint PRIMARY KEY,
  xid xid8 NOT NULL UNIQUE,
  author text NOT NULL
);
CREATE SEQUENCE committed_effects.attempts;
CREATE TABLE committed_effects.writes (
  attempt bigint PRIMARY KEY,
  xid xid8 NOT NULL,
  relation text NOT NULL,
  old text,
  new text
);
CREATE FUNCTION committed_effects.record() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp {RENDER} AS $$
BEGIN
  INSERT INTO committed_effects.writes VALUES (
    nextval('committed_effects.attempts'), pg_current_xact_id(), TG_ARGV[0],
    CASE WHEN TG_OP <> 'INSERT' THEN to_jsonb(OLD)::text END,
    CASE WHEN TG_OP <> 'DELETE' THEN to_jsonb(NEW)::text END);
  RETURN NULL;
END $$;
CREATE FUNCTION committed_effects.commit() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
BEGIN
  IF NOT EXISTS (SELECT FROM committed_effects.commits WHERE xid = pg_current_xact_id()) THEN
    WITH next AS (
      UPDATE committed_effects.clock SET position = position + 1 RETURNING position
    )
    INSERT INTO committed_effects.commits
    SELECT position, pg_current_xact_id(), current_setting('application_name') FROM next;
  END IF;
  RETURN NULL;
END $$;
CREATE CONSTRAINT TRIGGER commit AFTER INSERT ON committed_effects.writes
DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION committed_effects.commit();
";

/// Dropping the functions drops the triggers that call them.
const REMOVE: &str = "DROP SCHEMA IF EXISTS committed_effects CASCADE";

/// Transactions of other clients of this database that have written or locked a row, and have
/// not ended.
const OPEN: &str = "\
SELECT count(*) FROM pg_locks l JOIN pg_stat_activity a USING (pid) \
WHERE l.locktype = 'transactionid' AND l.mode = 'ExclusiveLock' AND l.granted \
  AND a.datname = current_database() AND a.backend_type = 'client backend' \
  AND l.pid <> pg_backend_pid()";

#[derive(Debug, thiserror::Error)]
pub enum ObserverError {
    #[error(transparent)]
    Database(#[from] sqlx::Error),
    #[error("the observer adds triggers, so it runs only on the disposable database {expected}, not on {found}")]
    WrongDatabase { expected: String, found: String },
    #[error("a committed write to {relation} has no commit number")]
    Unnumbered { relation: String },
    #[error(transparent)]
    History(#[from] HistoryError),
}

impl From<BoundedError> for ObserverError {
    fn from(error: BoundedError) -> Self {
        Self::Database(error.into())
    }
}

impl From<DbError> for ObserverError {
    fn from(error: DbError) -> Self {
        match error {
            DbError::Sqlx(error) => Self::Database(error),
            DbError::Bounded(error) => Self::Database(error.into()),
            other => Self::Database(sqlx::Error::Protocol(other.to_string())),
        }
    }
}

/// Why a history cannot be all that happened.
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub enum HistoryError {
    #[error("commit {found} comes where commit {expected} should")]
    Gap { expected: i64, found: i64 },
    #[error("commit {position} changed a row of {relation} that the commits before it did not leave: {row}")]
    Discontinuous {
        position: i64,
        relation: String,
        row: String,
    },
    #[error("the commits end with other rows than the database.\nonly after the commits: {only_after_commits:#?}\nonly in the database: {only_in_database:#?}")]
    EndsElsewhere {
        only_after_commits: Vec<String>,
        only_in_database: Vec<String>,
    },
}

/// The rows of the watched tables at one moment, each as the text of its `jsonb`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Image(BTreeMap<String, BTreeSet<String>>);

impl Image {
    /// The rows of `relation`, in no meaningful order.
    pub fn rows<'a>(&'a self, relation: &str) -> impl Iterator<Item = &'a str> {
        self.0
            .get(relation)
            .into_iter()
            .flatten()
            .map(String::as_str)
    }

    /// Makes `commit`'s writes.
    ///
    /// # Errors
    ///
    /// If a row is not as the writes before left it.
    pub fn apply(&mut self, commit: &Commit) -> Result<(), HistoryError> {
        for write in &commit.writes {
            let rows = self.0.entry(write.relation.clone()).or_default();
            let gone = write.old.as_ref().filter(|old| !rows.remove(*old));
            let twice = write
                .new
                .as_ref()
                .filter(|new| !rows.insert((*new).clone()));
            if let Some(row) = gone.or(twice) {
                return Err(HistoryError::Discontinuous {
                    position: commit.position,
                    relation: write.relation.clone(),
                    row: row.clone(),
                });
            }
        }
        Ok(())
    }

    /// The rows that `other` does not have, each after its table's name.
    fn without(&self, other: &Self) -> Vec<String> {
        self.0
            .iter()
            .flat_map(|(relation, rows)| {
                rows.iter()
                    .filter(|row| {
                        !other
                            .0
                            .get(relation)
                            .is_some_and(|rows| rows.contains(*row))
                    })
                    .map(move |row| format!("{relation} {row}"))
            })
            .collect()
    }
}

/// One change of one row. Without `old` it is an insert, and without `new` a delete.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Write {
    pub relation: String,
    pub old: Option<String>,
    pub new: Option<String>,
}

/// One transaction that wrote to a watched table and committed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Commit {
    /// Its place in the commit order, from 1.
    pub position: i64,
    /// Who made it: the name given to [`Observer::connect_as`].
    pub author: String,
    /// In the order they were made.
    pub writes: Vec<Write>,
}

/// What happened since the last look.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Look {
    pub commits: Vec<Commit>,
    /// How many row writes were rolled back. `None` if a transaction that has written is still
    /// open, so that nobody can say yet.
    pub undone: Option<i64>,
}

/// A whole run.
#[derive(Debug, Clone)]
pub struct History {
    pub start: Image,
    pub commits: Vec<Commit>,
    /// The tables as a new connection read them after the run, not derived from `commits`.
    pub end: Image,
}

impl History {
    /// Whether the commits lead from the start to the end.
    ///
    /// # Errors
    ///
    /// If one is missing, out of order, or made up.
    pub fn check(&self) -> Result<(), HistoryError> {
        let mut image = self.start.clone();
        for (expected, commit) in (1..).zip(&self.commits) {
            if commit.position != expected {
                return Err(HistoryError::Gap {
                    expected,
                    found: commit.position,
                });
            }
            image.apply(commit)?;
        }
        let only_after_commits = image.without(&self.end);
        let only_in_database = self.end.without(&image);
        if only_after_commits.is_empty() && only_in_database.is_empty() {
            Ok(())
        } else {
            Err(HistoryError::EndsElsewhere {
                only_after_commits,
                only_in_database,
            })
        }
    }
}

/// Records the transactions on one database. See the [module](self) for how.
pub struct Observer {
    options: PgConnectOptions,
    tables: Vec<String>,
    patience: Duration,
    /// Bounded connection pool for the observer's own schema and look queries.
    observer_pool: BoundedPool,
    /// For [`Self::reader`] and [`Self::history`]. Connects lazily on first read.
    reader_pool: BoundedPool,
    start: Image,
    commits: Vec<Commit>,
    /// Writes undone up to the last look.
    undone: i64,
}

impl Observer {
    /// Starts recording writes to `tables` in the database at `url`, which must be called
    /// `database`: a guard against a URL that is not a disposable one. Each table needs a
    /// primary key.
    ///
    /// # Errors
    ///
    /// If it is another database, or PostgreSQL refuses.
    pub async fn start(url: &str, database: &str, tables: &[&str]) -> Result<Self, ObserverError> {
        let options = PgConnectOptions::from_str(url)?;
        let observer_pool = BoundedPool::connect_options_until(
            options.clone().application_name("observer"),
            1,
            Instant::now() + ANSWER_WITHIN,
        )
        .await?;
        let found: String = observer_pool
            .reader(Instant::now() + ANSWER_WITHIN)
            .fetch_one(sqlx::query("SELECT current_database()"))
            .await?
            .try_get(0)?;
        if found != database {
            let _ = observer_pool.close(Instant::now() + ANSWER_WITHIN).await;
            return Err(ObserverError::WrongDatabase {
                expected: database.to_owned(),
                found,
            });
        }
        let owned_tables: Vec<String> = tables.iter().map(|table| (*table).to_owned()).collect();
        // One transaction, whose CREATE TRIGGER keeps writers out until it commits: nothing is
        // written between the first image and the first trigger.
        let start = match observer_pool
            .write(Instant::now() + ANSWER_WITHIN)
            .await?
            .step(Settled, async |mut tx, ()| {
                run(&mut tx, format!("SET LOCAL lock_timeout = '10s'; {REMOVE}")).await?;
                let render = RENDER.map(|setting| format!("SET {setting}")).join(" ");
                run(&mut tx, SCHEMA.replace("{RENDER}", &render)).await?;
                for table in &owned_tables {
                    run(
                        &mut tx,
                        format!(
                            "CREATE TRIGGER committed_effects AFTER INSERT OR UPDATE OR DELETE ON {table} \
                             FOR EACH ROW EXECUTE FUNCTION committed_effects.record('{table}')"
                        ),
                    )
                    .await?;
                }
                read(&mut tx, &owned_tables)
                    .await
                    .map_err(BoundedError::from)
            })
            .await?
            .commit()
            .await
        {
            WriteCommit::Done(start) => start,
            WriteCommit::RolledBack(error) | WriteCommit::Unknown(error) => {
                return Err(error.into());
            }
        };
        let reader_pool =
            BoundedPool::connect_lazy_with(options.clone().application_name("reader"), 1);
        Ok(Self {
            options,
            tables: owned_tables,
            patience: PATIENCE,
            observer_pool,
            reader_pool,
            start,
            commits: Vec::new(),
            undone: 0,
        })
    }

    /// Waits this long for open transactions, instead of ten seconds.
    #[must_use]
    pub fn with_patience(mut self, patience: Duration) -> Self {
        self.patience = patience;
        self
    }

    /// How a program connects so that its commits carry the name `author`.
    #[must_use]
    pub fn connect_as(&self, author: &str) -> PgConnectOptions {
        self.options.clone().application_name(author)
    }

    /// For what no row of a table shows.
    pub(crate) fn reader(&self) -> Reader<'_> {
        self.reader_pool.reader(Instant::now() + ANSWER_WITHIN)
    }

    /// The rows before the first commit.
    #[must_use]
    pub fn start_image(&self) -> &Image {
        &self.start
    }

    /// What happened since the last look. Call it when the program is between two operations,
    /// so that no transaction begins meanwhile. One that is still ending is waited for.
    ///
    /// # Errors
    ///
    /// If PostgreSQL fails, or a write was committed without a number.
    pub async fn look(&mut self) -> Result<Look, ObserverError> {
        let open = self.wait_for_open_transactions().await?;
        let rows = self
            .observer_pool
            .reader(Instant::now() + ANSWER_WITHIN)
            .fetch_all(
                sqlx::query(
                    "SELECT c.position, c.author, w.relation, w.old, w.new \
                     FROM committed_effects.writes w LEFT JOIN committed_effects.commits c USING (xid) \
                     WHERE c.position IS NULL OR c.position > $1 ORDER BY c.position, w.attempt",
                )
                .bind(i64::try_from(self.commits.len()).expect("a count of commits")),
            )
            .await?;
        let mut commits: Vec<Commit> = Vec::new();
        for row in rows {
            let relation: String = row.try_get("relation")?;
            let Some(position) = row.try_get::<Option<i64>, _>("position")? else {
                return Err(ObserverError::Unnumbered { relation });
            };
            if commits.last().is_none_or(|last| last.position != position) {
                commits.push(Commit {
                    position,
                    author: row.try_get("author")?,
                    writes: Vec::new(),
                });
            }
            commits.last_mut().expect("just added").writes.push(Write {
                relation,
                old: row.try_get("old")?,
                new: row.try_get("new")?,
            });
        }
        self.commits.extend(commits.iter().cloned());
        let undone = if open {
            None
        } else {
            let total: i64 = self
                .observer_pool
                .reader(Instant::now() + ANSWER_WITHIN)
                .fetch_one(sqlx::query(
                    "SELECT (SELECT CASE WHEN is_called THEN last_value ELSE 0 END \
                             FROM committed_effects.attempts) \
                          - (SELECT count(*) FROM committed_effects.writes)",
                ))
                .await?
                .try_get(0)?;
            let since = total - self.undone;
            self.undone = total;
            Some(since)
        };
        Ok(Look { commits, undone })
    }

    /// Whether one is still open when the patience is at its end.
    async fn wait_for_open_transactions(&mut self) -> Result<bool, ObserverError> {
        let deadline = Instant::now() + self.patience;
        loop {
            let open: i64 = self
                .observer_pool
                .reader(Instant::now() + ANSWER_WITHIN)
                .fetch_one(sqlx::query(OPEN))
                .await?
                .try_get(0)?;
            if open == 0 {
                return Ok(false);
            }
            if Instant::now() >= deadline {
                return Ok(true);
            }
            #[expect(
                clippy::disallowed_methods,
                reason = "a test looks again, up to a time limit"
            )]
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    /// Begins another run, from the rows of now, and forgets the last one. Between two runs the
    /// tables can be changed freely. This saves making the triggers again.
    ///
    /// # Errors
    ///
    /// If PostgreSQL refuses, for one because a transaction that has written does not end.
    pub async fn restart(&mut self) -> Result<(), ObserverError> {
        let tables = &self.tables;
        // TRUNCATE waits for whoever has written, and keeps writers out until this commits.
        let start = match self
            .observer_pool
            .write(Instant::now() + ANSWER_WITHIN)
            .await?
            .step(Settled, async |mut tx, ()| {
                run(
                    &mut tx,
                    "SET LOCAL lock_timeout = '10s'; \
                     TRUNCATE committed_effects.writes, committed_effects.commits; \
                     UPDATE committed_effects.clock SET position = 0; \
                     ALTER SEQUENCE committed_effects.attempts RESTART"
                        .to_owned(),
                )
                .await?;
                read(&mut tx, tables).await.map_err(BoundedError::from)
            })
            .await?
            .commit()
            .await
        {
            WriteCommit::Done(start) => start,
            WriteCommit::RolledBack(error) | WriteCommit::Unknown(error) => {
                return Err(error.into());
            }
        };
        self.start = start;
        self.commits.clear();
        self.undone = 0;
        Ok(())
    }

    /// Reads the tables on a new connection, and checks the history. Commits since the last look
    /// belong to it too.
    ///
    /// # Errors
    ///
    /// If the commits do not lead to what the database holds.
    pub async fn history(&mut self) -> Result<History, ObserverError> {
        self.look().await?;
        let snapshot = self.reader().snapshot().await?;
        let (end, snapshot) = snapshot
            .work(async |mut tx| {
                read(&mut tx, &self.tables)
                    .await
                    .map_err(BoundedError::from)
            })
            .await?;
        snapshot.end().await?;
        let history = History {
            start: self.start.clone(),
            commits: self.commits.clone(),
            end,
        };
        history.check()?;
        Ok(history)
    }

    /// Removes the triggers. Returns the [history](Self::history).
    ///
    /// # Errors
    ///
    /// As [`Self::history`].
    pub async fn finish(mut self) -> Result<History, ObserverError> {
        let history = self.history().await;
        let removed = self
            .observer_pool
            .write(Instant::now() + ANSWER_WITHIN)
            .await?
            .step(Settled, async |mut tx, ()| {
                run(&mut tx, format!("SET LOCAL lock_timeout = '10s'; {REMOVE}")).await?;
                Ok::<_, BoundedError>(())
            })
            .await?
            .commit()
            .await;
        if let WriteCommit::RolledBack(error) | WriteCommit::Unknown(error) = removed {
            return Err(error.into());
        }
        let _ = self
            .observer_pool
            .close(Instant::now() + ANSWER_WITHIN)
            .await;
        let _ = self.reader_pool.close(Instant::now() + ANSWER_WITHIN).await;
        history
    }
}

async fn run(connection: &mut PgConnection, sql: String) -> Result<(), sqlx::Error> {
    sqlx::raw_sql(AssertSqlSafe(sql))
        .execute(connection)
        .await?;
    Ok(())
}

/// Every row of `tables`, in the transaction that is open on `connection`.
async fn read(connection: &mut PgConnection, tables: &[String]) -> Result<Image, sqlx::Error> {
    let render = RENDER.map(|setting| format!("SET LOCAL {setting}"));
    run(connection, render.join("; ")).await?;
    let mut image = Image::default();
    for table in tables {
        let sql = format!("SELECT to_jsonb(t)::text FROM {table} t");
        let rows: Vec<String> = sqlx::query_scalar(AssertSqlSafe(sql))
            .fetch_all(&mut *connection)
            .await?;
        image.0.insert(table.clone(), rows.into_iter().collect());
    }
    Ok(image)
}
