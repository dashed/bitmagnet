//! A copy of the migrated database, and what the tests read from it.

use std::collections::{BTreeMap, BTreeSet};
use std::str::FromStr as _;
use std::time::{Duration, Instant};

use serde_json::Value;
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use sqlx::{AssertSqlSafe, Connection as _, PgConnection, PgPool, Row as _};

const TEMPLATE_URL: &str = "BITMAGNET_IMPORTER_TEST_DATABASE_URL";

/// The title of a hint that this copy of the database refuses.
pub(super) const REFUSED: &str = "refused";

pub(super) struct Database {
    server: PgConnectOptions,
    name: String,
    pub(super) options: PgConnectOptions,
    pub(super) pool: PgPool,
}

/// What the database has of the torrents, each by the last byte of its info hash.
#[derive(Debug, Default, PartialEq, Eq)]
pub(super) struct Saved {
    /// Which sources have which torrents.
    pub(super) links: BTreeSet<(String, i32)>,
    /// The titles of the hints.
    pub(super) hints: BTreeMap<i32, Option<String>>,
    /// The torrents of the active jobs.
    pub(super) asked: BTreeSet<i32>,
}

impl Database {
    /// An empty copy of the database that the variable names. It must be migrated, and nothing may be
    /// connected to it.
    pub(super) async fn copy(purpose: &str) -> Self {
        let template = std::env::var(TEMPLATE_URL)
            .unwrap_or_else(|_| panic!("{TEMPLATE_URL} must name a migrated database"));
        let options = PgConnectOptions::from_str(&template).expect("its URL");
        let from = options.get_database().expect("a database").to_owned();
        let name = format!("bitmagnet_import_{purpose}_{}", std::process::id());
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
            .max_connections(4)
            .connect_with(options.clone())
            .await
            .expect("connect to the copy");
        // The importer checks what it can, so only a rule of the test's own makes the database refuse
        // a line. The lock shows to others which torrents an open transaction writes.
        sqlx::raw_sql(AssertSqlSafe(format!(
            "CREATE FUNCTION public.test_refuse() RETURNS trigger LANGUAGE plpgsql AS $$ \
             BEGIN RAISE check_violation USING MESSAGE = 'the test refuses this'; END $$; \
             CREATE TRIGGER test_refuse BEFORE INSERT ON public.torrent_hints \
               FOR EACH ROW WHEN (NEW.title = '{REFUSED}') \
               EXECUTE FUNCTION public.test_refuse(); \
             CREATE FUNCTION public.test_show() RETURNS trigger LANGUAGE plpgsql AS $$ \
             BEGIN \
               PERFORM pg_advisory_xact_lock(1, get_byte(NEW.info_hash, 19)); \
               RETURN NEW; \
             END $$; \
             CREATE TRIGGER test_show BEFORE INSERT ON public.torrents_torrent_sources \
               FOR EACH ROW EXECUTE FUNCTION public.test_show()"
        )))
        .execute(&pool)
        .await
        .expect("install the triggers");
        let database = Self {
            server,
            name,
            options,
            pool,
        };
        database.empty().await;
        database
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

    /// From now on it refuses every line.
    pub(super) async fn refuse_everything(&self) {
        self.run(
            "CREATE TRIGGER test_refuse_all BEFORE INSERT ON public.torrents \
             FOR EACH ROW EXECUTE FUNCTION public.test_refuse()",
        )
        .await;
    }

    pub(super) async fn empty(&self) {
        self.run("TRUNCATE queue_jobs, torrents, torrent_sources CASCADE")
            .await;
    }

    pub(super) async fn run(&self, sql: &'static str) {
        sqlx::raw_sql(sql)
            .execute(&self.pool)
            .await
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
    }

    /// The rows of a query, each as an object.
    pub(super) async fn rows(&self, sql: &str) -> Vec<Value> {
        let sql = format!("SELECT to_jsonb(one) FROM ({sql}) AS one");
        sqlx::query_scalar(AssertSqlSafe(sql))
            .fetch_all(&self.pool)
            .await
            .expect("read the rows")
    }

    pub(super) async fn saved(&self) -> Saved {
        let mut saved = Saved::default();
        let rows = sqlx::query(
            "SELECT 'link' AS kind, get_byte(info_hash, 19) AS torrent, source AS text \
               FROM torrents_torrent_sources \
             UNION ALL \
             SELECT 'hint', get_byte(info_hash, 19), title FROM torrent_hints \
             UNION ALL \
             SELECT 'job', get_byte(decode(info_hash, 'hex'), 19), NULL \
               FROM queue_jobs, jsonb_array_elements_text(payload -> 'InfoHashes') AS info_hash \
               WHERE queue = 'process_torrent' AND status IN ('pending', 'retry')",
        )
        .fetch_all(&self.pool)
        .await
        .expect("read what is saved");
        for row in rows {
            let (torrent, text): (i32, Option<String>) = (row.get("torrent"), row.get("text"));
            match row.get("kind") {
                "link" => {
                    saved.links.insert((text.expect("a source"), torrent));
                }
                "hint" => {
                    saved.hints.insert(torrent, text);
                }
                _ => {
                    saved.asked.insert(torrent);
                }
            }
        }
        saved
    }

    /// The torrents that the open transactions of the program with this name have written.
    pub(super) async fn written_by(&self, name: &str) -> BTreeSet<i32> {
        sqlx::query_scalar(
            "SELECT locks.objid::integer FROM pg_locks AS locks \
             JOIN pg_stat_activity AS activity USING (pid) \
             WHERE locks.locktype = 'advisory' AND locks.classid = 1 AND locks.granted \
             AND activity.datname = current_database() AND activity.application_name = $1",
        )
        .bind(name)
        .fetch_all(&self.pool)
        .await
        .expect("ask what is written")
        .into_iter()
        .collect()
    }

    /// Waits until PostgreSQL has ended every transaction of the program with this name. It takes a
    /// moment to notice that a connection is gone.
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

    /// Whether the program with this name waits for a transaction that another importer has left open.
    /// Any other wait ends by itself.
    pub(super) async fn waits_for_another(&self, name: &str) -> bool {
        sqlx::query_scalar(
            "SELECT EXISTS (SELECT FROM pg_stat_activity AS waiting \
             JOIN pg_stat_activity AS other ON other.pid = ANY (pg_blocking_pids(waiting.pid)) \
             WHERE waiting.application_name = $1 AND waiting.datname = current_database() \
             AND other.application_name LIKE 'importer %' AND other.state = 'idle in transaction')",
        )
        .bind(name)
        .fetch_one(&self.pool)
        .await
        .expect("ask who waits")
    }
}
