//! A copy of the migrated database, and what the tests read from it.
//!
//! Everything is read over connections of the test's own. Nothing here asks the
//! crawler or a worker what it did.

use std::collections::BTreeMap;
use std::str::FromStr as _;
use std::time::{Duration, Instant};

use bitmagnet_db::PgPool;
use bitmagnet_dht::Id20;
use serde_json::Value;
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use sqlx::{AssertSqlSafe, Connection as _, PgConnection, Row as _};

const TEMPLATE_URL: &str = "BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL";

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
    pub(super) options: PgConnectOptions,
    pub(super) pool: PgPool,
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
    pub(super) names: Vec<String>,
    pub(super) row: Value,
}

impl Job {
    pub(super) fn is_active(&self) -> bool {
        ["pending", "retry"].contains(&self.status.as_str())
    }
}

impl Database {
    /// Copies the database that the variable names. It must be migrated, and
    /// nothing may be connected to it.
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
        // A write that is rolled back leaves no line here, so the lines are the
        // versions of a torrent. A torrent that is deleted keeps its lines.
        sqlx::raw_sql(
            "CREATE TABLE public.test_writes (info_hash bytea NOT NULL); \
             CREATE INDEX ON public.test_writes (info_hash); \
             CREATE FUNCTION public.test_write() RETURNS trigger LANGUAGE plpgsql AS $$ \
             BEGIN INSERT INTO public.test_writes VALUES (NEW.info_hash); RETURN NULL; END $$; \
             CREATE TRIGGER test_write AFTER INSERT OR UPDATE ON public.torrents \
               FOR EACH ROW EXECUTE FUNCTION public.test_write()",
        )
        .execute(&pool)
        .await
        .expect("count the writes of each torrent");
        Self {
            server,
            name,
            options,
            pool,
        }
    }

    pub(super) async fn drop(self) {
        self.pool.close().await;
        let mut admin = PgConnection::connect_with(&self.server)
            .await
            .expect("connect to drop the copy");
        sqlx::raw_sql(AssertSqlSafe(format!(
            r#"DROP DATABASE "{}" WITH (FORCE)"#,
            self.name
        )))
        .execute(&mut admin)
        .await
        .expect("drop the copy");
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
            "SELECT id, queue, status::text AS status, payload, to_jsonb(queue_jobs) AS row \
             FROM queue_jobs ORDER BY created_at, id",
        )
        .fetch_all(&self.pool)
        .await
        .expect("read the jobs")
        .iter()
        .map(|row| {
            let payload: Value = row.get("payload");
            Job {
                id: row.get("id"),
                queue: row.get("queue"),
                status: row.get("status"),
                names: serde_json::from_value(payload["InfoHashes"].clone()).expect("InfoHashes"),
                row: row.get("row"),
            }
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

pub(super) fn hex(id: Id20) -> String {
    id.as_bytes()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}
