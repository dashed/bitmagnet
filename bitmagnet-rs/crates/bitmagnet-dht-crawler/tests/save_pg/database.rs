//! A copy of the migrated database, and what the tests read from it.
//!
//! Everything is read over connections of the test's own. Nothing here asks the
//! crawler or a worker what it did.

use std::collections::BTreeMap;
use std::str::FromStr as _;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bitmagnet_db::PgPool;
use bitmagnet_dht::InfoHash;
use bitmagnet_dht_crawler::{DhtOtherNameBlocker, PgBlockedTorrents, PgDhtTorrentTriageLookup};
use serde_json::Value;
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use sqlx::{AssertSqlSafe, Connection as _, PgConnection, Row as _};

const TEMPLATE_URL: &str = "BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL";

/// The tables that a save writes, in its order.
pub(super) const STAGES: [&str; 6] = [
    "torrents",
    "torrent_files",
    "torrent_file_summary",
    "torrents_torrent_sources",
    "torrent_pieces",
    "queue_jobs",
];

/// The tables that a save writes next to `torrents`.
const PARTS: [&str; 4] = [
    "torrent_files",
    "torrent_file_summary",
    "torrents_torrent_sources",
    "torrent_pieces",
];

pub(super) struct Database {
    server: PgConnectOptions,
    name: String,
    /// As a superuser.
    pub(super) options: PgConnectOptions,
    pub(super) pool: PgPool,
    /// As the crawler, with the role of `testdata/roles/dht_crawler.sql`.
    pub(super) crawler_options: PgConnectOptions,
    pub(super) crawler_pool: PgPool,
}

fn lazy_pool(options: &PgConnectOptions) -> PgPool {
    PgPoolOptions::new()
        .max_connections(8)
        .connect_lazy_with(options.clone())
}

/// What a save leaves of one torrent.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Torrent {
    /// How often its row was written, by saves that were committed.
    pub(super) version: u64,
    /// Its rows in each of [`PARTS`].
    pub(super) parts: [i64; 4],
}

/// A row of `queue_jobs`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Job {
    pub(super) id: String,
    pub(super) queue: String,
    pub(super) status: String,
    pub(super) fingerprint: String,
    pub(super) row: Value,
}

impl Job {
    pub(super) fn is_active(&self) -> bool {
        ["pending", "retry"].contains(&self.status.as_str())
    }
}

/// Release the copy even if a writer or reader fails.
pub(super) async fn in_copy<T>(name: &str, run: impl AsyncFnOnce(&Database) -> T) -> T {
    use std::panic::{resume_unwind, AssertUnwindSafe};

    use futures::FutureExt as _;

    let db = Database::copy(name).await;
    // Drop an interrupted save and its held requests before closing the pools.
    let saved = AssertUnwindSafe(async {
        tokio::time::timeout(Duration::from_secs(60), run(&db))
            .await
            .expect("the writers and their readers finish")
    })
    .catch_unwind()
    .await;
    let dropped = AssertUnwindSafe(db.drop()).catch_unwind().await;
    // Preserve the original failure even if releasing the copy also failed.
    let result = saved.unwrap_or_else(|panic| resume_unwind(panic));
    dropped.unwrap_or_else(|panic| resume_unwind(panic));
    result
}

impl Database {
    /// An empty copy of the database that the variable names. It must be migrated,
    /// and nothing may be connected to it.
    pub(super) async fn copy(purpose: &str) -> Self {
        let template = std::env::var(TEMPLATE_URL)
            .unwrap_or_else(|_| panic!("{TEMPLATE_URL} must name a migrated database"));
        let options = PgConnectOptions::from_str(&template).expect("its URL");
        let from = options.get_database().expect("a database").to_owned();
        let name = format!("bitmagnet_save_{purpose}_{}", std::process::id());
        let server = options.clone().database("postgres");
        let mut admin = PgConnection::connect_with(&server)
            .await
            .expect("connect to copy the database");
        // One statement each: neither runs in a transaction.
        for sql in [
            format!(r#"DROP DATABASE IF EXISTS "{name}" WITH (FORCE)"#),
            // It belongs to the whole server, so it has the name of the one database that it is for.
            format!(r#"DROP ROLE IF EXISTS "{name}""#),
            format!(r#"CREATE DATABASE "{name}" TEMPLATE "{from}""#),
        ] {
            sqlx::raw_sql(AssertSqlSafe(sql))
                .execute(&mut admin)
                .await
                .expect("copy the database");
        }
        let options = options.database(&name);
        let pool = PgPoolOptions::new()
            .max_connections(8)
            .connect_with(options.clone())
            .await
            .expect("connect to the copy");
        // Whatever the tests add from now on is no part of what the crawler needs, so its role may use it.
        let role = include_str!("../../../../../testdata/roles/dht_crawler.sql")
            .replace("{runtime}", &format!(r#""{name}""#));
        sqlx::raw_sql(AssertSqlSafe(format!(
            "{role}; ALTER DEFAULT PRIVILEGES GRANT ALL ON TABLES TO \"{name}\"; \
             ALTER DEFAULT PRIVILEGES GRANT USAGE ON SCHEMAS TO \"{name}\""
        )))
        .execute(&pool)
        .await
        .expect("make the crawler's role");
        let crawler_options = options.clone().username(&name).password("test");
        let crawler_pool = lazy_pool(&crawler_options);
        // A write that is rolled back leaves no line here, so the lines are the
        // versions of a torrent. A torrent that is deleted keeps its lines.
        sqlx::raw_sql(
            "CREATE TABLE public.test_writes (info_hash bytea NOT NULL); \
             CREATE INDEX ON public.test_writes (info_hash); \
             CREATE FUNCTION public.test_write() RETURNS trigger LANGUAGE plpgsql AS $$ \
             BEGIN INSERT INTO public.test_writes VALUES (NEW.info_hash); RETURN NULL; END $$; \
             CREATE TRIGGER test_write AFTER INSERT OR UPDATE ON public.torrents \
               FOR EACH ROW EXECUTE FUNCTION public.test_write(); \
             CREATE TABLE public.test_refused (info_hash text PRIMARY KEY); \
             CREATE FUNCTION public.test_refuse_torrent() RETURNS trigger LANGUAGE plpgsql AS $$ \
             BEGIN \
               IF EXISTS (SELECT FROM public.test_refused \
                 WHERE info_hash = encode(NEW.info_hash, 'hex')) THEN \
                 RAISE EXCEPTION 'test: this torrent is refused' USING ERRCODE = '22021'; \
               END IF; \
               RETURN NEW; \
             END $$; \
             CREATE TRIGGER test_refuse_torrent BEFORE INSERT ON public.torrents \
               FOR EACH ROW EXECUTE FUNCTION public.test_refuse_torrent()",
        )
        .execute(&pool)
        .await
        .expect("count the writes of each torrent");
        let database = Self {
            server,
            name,
            options,
            pool,
            crawler_options,
            crawler_pool,
        };
        database.empty().await;
        database.forget_the_filter(false).await;
        database
    }

    /// Nothing is blocked any more. The filter belongs to the role that makes it, so the crawler couldn't
    /// read one that another test has left in the template. `has_row` leaves a row without a filter.
    pub(super) async fn forget_the_filter(&self, has_row: bool) {
        let row = if has_row {
            "INSERT INTO bloom_filters (key, created_at, updated_at) \
             VALUES ('blocked_torrents', now(), now())"
        } else {
            ""
        };
        sqlx::raw_sql(AssertSqlSafe(format!(
            "SELECT lo_unlink(oid) FROM bloom_filters WHERE oid IS NOT NULL; \
             DELETE FROM bloom_filters; {row}"
        )))
        .execute(&self.pool)
        .await
        .expect("forget the filter");
    }

    /// The same database, over connections that nothing has used yet.
    pub(super) async fn reconnected(&self) -> Self {
        let pool = (PgPoolOptions::new()
            .connect_with(self.options.clone())
            .await)
            .expect("connect once more");
        let crawler_pool = lazy_pool(&self.crawler_options);
        Self {
            server: self.server.clone(),
            name: self.name.clone(),
            options: self.options.clone(),
            pool,
            crawler_options: self.crawler_options.clone(),
            crawler_pool,
        }
    }

    /// What blocks the other hash of a torrent that is blocked. Each crawler asks it on the same pool, apart
    /// from its proxy, because it has transactions of its own.
    pub(super) fn other_names(&self) -> DhtOtherNameBlocker {
        let blocked = Arc::new(PgBlockedTorrents::new(self.crawler_pool.clone()));
        let saved = Arc::new(PgDhtTorrentTriageLookup::new(self.crawler_pool.clone()));
        DhtOtherNameBlocker::new(blocked, saved)
    }

    pub(super) async fn drop(self) {
        self.pool.close().await;
        self.crawler_pool.close().await;
        let mut admin = PgConnection::connect_with(&self.server)
            .await
            .expect("connect to drop the copy");
        // One statement each, and the role last: the database has rights of it.
        for what in ["DATABASE", "ROLE"] {
            let force = if what == "DATABASE" {
                "WITH (FORCE)"
            } else {
                ""
            };
            sqlx::raw_sql(AssertSqlSafe(format!(
                r#"DROP {what} "{}" {force}"#,
                self.name
            )))
            .execute(&mut admin)
            .await
            .expect("drop the copy and its role");
        }
    }

    /// From now on a statement fails if [`Self::set_fault`] or [`Self::set_stuck`] says so. This is for
    /// connections that are made after it.
    pub(super) async fn install_faults(&self) {
        let triggers: String = (STAGES.iter())
            .map(|table| {
                format!(
                    "CREATE TRIGGER test_fault BEFORE INSERT ON public.{table} \
                     FOR EACH STATEMENT EXECUTE FUNCTION public.test_fault();"
                )
            })
            .collect();
        sqlx::raw_sql(AssertSqlSafe(format!(
            "CREATE TABLE public.test_faults (program text, stage text, code text); \
             CREATE TABLE public.test_stuck (program text); \
             CREATE FUNCTION public.test_fault() RETURNS trigger LANGUAGE plpgsql AS $$ \
             DECLARE error text; \
             BEGIN \
               SELECT code INTO error FROM public.test_faults \
               WHERE stage = COALESCE(TG_ARGV[0], TG_TABLE_NAME::text) AND current_setting('application_name') LIKE program; \
               IF NOT FOUND THEN \
                 SELECT '53100' INTO error FROM public.test_stuck \
                 WHERE current_setting('application_name') LIKE program \
                 AND NOT EXISTS (SELECT FROM public.test_faults AS fault \
                   WHERE current_setting('application_name') LIKE fault.program); \
               END IF; \
               IF error IS NOT NULL THEN \
                 RAISE EXCEPTION 'test: this statement fails' USING ERRCODE = error; \
               END IF; \
               RETURN NULL; \
             END $$; \
             {triggers} \
             CREATE SCHEMA test_first; \
             CREATE FUNCTION test_first.pg_logical_emit_message(boolean, text, text) \
               RETURNS pg_lsn LANGUAGE plpgsql AS $$ \
             BEGIN \
               IF EXISTS (SELECT FROM public.test_stuck \
                 WHERE current_setting('application_name') LIKE program) THEN \
                 RAISE EXCEPTION 'test: nothing can be saved' USING ERRCODE = '53100'; \
               END IF; \
               RETURN pg_catalog.pg_logical_emit_message($1, $2, $3); \
             END $$; \
             ALTER DATABASE \"{}\" SET search_path = test_first, pg_catalog, public",
            self.name
        )))
        .execute(&self.pool)
        .await
        .expect("install the faults");
    }

    /// From now on PostgreSQL refuses each `COMMIT` of a transaction that has written a source.
    pub(super) async fn refuse_commits(&self) {
        sqlx::raw_sql(
            "CREATE FUNCTION public.test_refuse() RETURNS trigger LANGUAGE plpgsql AS $$ \
             BEGIN \
               RAISE EXCEPTION 'test: this commit is refused' USING ERRCODE = '23514'; \
             END $$; \
             CREATE CONSTRAINT TRIGGER test_refuse \
               AFTER INSERT OR UPDATE ON public.torrents_torrent_sources \
               DEFERRABLE INITIALLY DEFERRED \
               FOR EACH ROW EXECUTE FUNCTION public.test_refuse()",
        )
        .execute(&self.pool)
        .await
        .expect("refuse commits");
    }

    /// Fail at this table or at the stage named by a trigger argument.
    pub(super) async fn set_fault(&self, program: &str, stage: &str, code: &str) {
        sqlx::query("INSERT INTO test_faults VALUES ($1, $2, $3)")
            .bind(program)
            .bind(stage)
            .bind(code)
            .execute(&self.pool)
            .await
            .expect("set a fault");
    }

    /// Whether PostgreSQL can save nothing for the program, as when its disk is full. If there is a fault
    /// too, that one comes first.
    pub(super) async fn set_stuck(&self, program: &str, is_stuck: bool) {
        let sql = if is_stuck {
            "INSERT INTO test_stuck VALUES ($1)"
        } else {
            "DELETE FROM test_stuck WHERE program = $1"
        };
        sqlx::query(sql)
            .bind(program)
            .execute(&self.pool)
            .await
            .expect("set whether anything can be saved");
    }

    /// From now on PostgreSQL refuses these torrents and no others, whatever they come with.
    pub(super) async fn refuse(&self, torrents: &[String]) {
        sqlx::query(
            "WITH others AS (DELETE FROM test_refused WHERE info_hash <> ALL ($1)) \
             INSERT INTO test_refused SELECT unnest($1::text[]) ON CONFLICT DO NOTHING",
        )
        .bind(torrents)
        .execute(&self.pool)
        .await
        .expect("refuse torrents");
    }

    pub(super) async fn clear_fault(&self, program: &str) {
        sqlx::query("DELETE FROM test_faults WHERE program = $1")
            .bind(program)
            .execute(&self.pool)
            .await
            .expect("clear a fault");
    }

    pub(super) async fn empty(&self) {
        sqlx::raw_sql("TRUNCATE queue_jobs, torrents, test_writes CASCADE")
            .execute(&self.pool)
            .await
            .expect("empty the tables");
    }

    /// The torrents that are saved.
    pub(super) async fn torrents(&self) -> BTreeMap<String, Torrent> {
        let counts = PARTS.map(|table| {
            format!("(SELECT count(*) FROM {table} p WHERE p.info_hash = t.info_hash)")
        });
        let sql = format!(
            "SELECT encode(t.info_hash, 'hex') AS info_hash, \
                    (SELECT count(*) FROM test_writes w WHERE w.info_hash = t.info_hash) AS version, \
                    ARRAY[{}] AS parts FROM torrents t",
            counts.join(", ")
        );
        sqlx::query(AssertSqlSafe(sql))
            .fetch_all(&self.pool)
            .await
            .expect("read the torrents")
            .iter()
            .map(|row| {
                let parts: Vec<i64> = row.get("parts");
                let torrent = Torrent {
                    version: u64::try_from(row.get::<i64, _>("version")).expect("a count"),
                    parts: parts.try_into().expect("a count for each table"),
                };
                (row.get("info_hash"), torrent)
            })
            .collect()
    }

    /// Every row of `queue_jobs`, the oldest first.
    pub(super) async fn jobs(&self) -> Vec<Job> {
        sqlx::query(
            "SELECT id, queue, status::text AS status, fingerprint, to_jsonb(queue_jobs) AS row \
             FROM queue_jobs ORDER BY created_at, id",
        )
        .fetch_all(&self.pool)
        .await
        .expect("read the jobs")
        .iter()
        .map(|row| Job {
            id: row.get("id"),
            queue: row.get("queue"),
            status: row.get("status"),
            fingerprint: row.get("fingerprint"),
            row: row.get("row"),
        })
        .collect()
    }

    /// The jobs whose rows someone has locked, by their IDs.
    pub(super) async fn locked_jobs(&self) -> Vec<String> {
        let mut tx = self.pool.begin().await.expect("begin");
        let free: Vec<String> =
            sqlx::query_scalar("SELECT id FROM queue_jobs FOR UPDATE SKIP LOCKED")
                .fetch_all(&mut *tx)
                .await
                .expect("read the jobs that are free");
        tx.rollback().await.expect("roll back");
        let mut jobs = self.jobs().await;
        jobs.retain(|job| !free.contains(&job.id));
        jobs.into_iter().map(|job| job.id).collect()
    }

    /// Waits until PostgreSQL has ended every session of the program with this name.
    pub(super) async fn no_session_of(&self, name: &str) {
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            let is_there: bool = sqlx::query_scalar(
                "SELECT EXISTS (SELECT FROM pg_stat_activity \
                 WHERE application_name = $1 AND datname = current_database())",
            )
            .bind(name)
            .fetch_one(&self.pool)
            .await
            .expect("ask for sessions");
            if !is_there {
                return;
            }
            assert!(Instant::now() < deadline, "{name} left a session open");
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }

    /// Waits until PostgreSQL has ended every transaction of the program with this
    /// name. It takes a moment to notice that a connection is gone.
    pub(super) async fn no_transaction_of(&self, name: &str) {
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            let is_open: bool = sqlx::query_scalar(
                "SELECT EXISTS (SELECT FROM pg_stat_activity \
                 WHERE application_name = $1 AND datname = current_database() \
                 AND xact_start IS NOT NULL)",
            )
            .bind(name)
            .fetch_one(&self.pool)
            .await
            .expect("ask for open transactions");
            if !is_open {
                return;
            }
            assert!(Instant::now() < deadline, "{name} left a transaction open");
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }

    /// Waits until a statement of the program with this name sleeps.
    pub(super) async fn sleeps(&self, name: &str) {
        self.waits(name, "PgSleep").await;
    }

    /// Waits until a statement of the program with this name waits for somebody else's transaction.
    pub(super) async fn is_blocked(&self, name: &str) {
        self.waits(name, "transactionid").await;
    }

    /// Waits until a statement of the program with this name waits for an advisory lock, such as the one
    /// of the filter of blocked torrents.
    pub(super) async fn waits_for_an_advisory_lock(&self, name: &str) {
        self.waits(name, "advisory").await;
    }

    async fn waits(&self, name: &str, event: &str) {
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            let waits: bool = sqlx::query_scalar(
                "SELECT EXISTS (SELECT FROM pg_stat_activity \
                 WHERE application_name = $1 AND datname = current_database() \
                 AND wait_event = $2)",
            )
            .bind(name)
            .bind(event)
            .fetch_one(&self.pool)
            .await
            .expect("ask who waits");
            if waits {
                return;
            }
            assert!(Instant::now() < deadline, "{name} has no {event}");
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }

    /// Whether the program with this name waits for a transaction that another
    /// crawler has left open. Any other wait ends by itself.
    pub(super) async fn waits_for_another_save(&self, name: &str) -> bool {
        sqlx::query_scalar(
            "SELECT EXISTS (SELECT FROM pg_stat_activity AS waiting \
             JOIN pg_stat_activity AS other ON other.pid = ANY (pg_blocking_pids(waiting.pid)) \
             WHERE waiting.application_name = $1 AND waiting.datname = current_database() \
             AND other.application_name LIKE 'crawler %' AND other.state = 'idle in transaction')",
        )
        .bind(name)
        .fetch_one(&self.pool)
        .await
        .expect("ask who waits")
    }
}

pub(super) fn hex(id: InfoHash) -> String {
    id.as_bytes()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}
