//! A copy of the migrated database, and what the tests read from it.

use std::collections::{BTreeMap, BTreeSet};
use std::str::FromStr as _;

use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use sqlx::{AssertSqlSafe, Connection as _, PgConnection, PgPool};

const TEMPLATE_URL: &str = "BITMAGNET_QUEUE_TEST_DATABASE_URL";

/// `test_changes` has a line for each change of a torrent that somebody has to
/// read. It locks nothing, so only the jobs can hold up a transaction.
///
/// A caller stops after each insert, whether the queue took the job or not. Its
/// `application_name` says where it is, which others see before it commits, and
/// so do the locks for the jobs that it has added. It goes on once `test_gate`
/// lets it pass its nth insert. The trigger runs with the search path of
/// `ensure_process_torrent_jobs`, which has no `public`.
///
/// `test_left` has the torrents that a job puts back when it ends. They are
/// changes too, which commit with the end of the job.
const FIXTURE: &str = r"
CREATE EXTENSION pgrowlocks;
CREATE TABLE test_changes (torrent text NOT NULL);
CREATE TABLE test_left (job text NOT NULL, torrent text NOT NULL);
CREATE TABLE test_gate (caller text PRIMARY KEY, passes integer NOT NULL);

CREATE FUNCTION test_insert() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
  who text := current_setting('application_name');
  own text := split_part(who, ' #', 1);
  nth integer := coalesce(nullif(current_setting('test.nth', true), ''), '0')::integer;
BEGIN
  IF who NOT LIKE 'caller %' THEN
    RETURN NEW;
  END IF;
  IF TG_WHEN = 'BEFORE' THEN
    PERFORM set_config('test.nth', (nth + 1)::text, false);
    PERFORM set_config('application_name',
      format('%s #%s inserts %s', own, nth + 1, left(NEW.fingerprint, 16)), false);
  ELSIF TG_LEVEL = 'ROW' THEN
    PERFORM pg_advisory_xact_lock(1, ('x' || left(NEW.fingerprint, 8))::bit(32)::integer);
    PERFORM set_config('application_name', replace(who, 'inserts', 'added'), false);
  ELSE
    PERFORM set_config('application_name', replace(who, 'inserts', 'refused'), false);
    WHILE NOT EXISTS (SELECT FROM public.test_gate WHERE caller = own AND passes >= nth) LOOP
      PERFORM pg_sleep(0.001);
    END LOOP;
  END IF;
  RETURN NEW;
END $$;
CREATE TRIGGER test_1 BEFORE INSERT ON queue_jobs FOR EACH ROW EXECUTE FUNCTION test_insert();
CREATE TRIGGER test_2 AFTER INSERT ON queue_jobs FOR EACH ROW EXECUTE FUNCTION test_insert();
CREATE TRIGGER test_3 AFTER INSERT ON queue_jobs FOR EACH STATEMENT EXECUTE FUNCTION test_insert();

CREATE FUNCTION test_end() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  INSERT INTO test_changes SELECT torrent FROM test_left WHERE job = NEW.id;
  RETURN NULL;
END $$;
CREATE TRIGGER test_end AFTER UPDATE ON queue_jobs FOR EACH ROW
  WHEN (NEW.status = 'processed') EXECUTE FUNCTION test_end();
";

pub(super) struct Database {
    server: PgConnectOptions,
    name: String,
    pub(super) options: PgConnectOptions,
    pub(super) pool: PgPool,
}

/// An active row of `queue_jobs`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Job {
    pub(super) id: String,
    pub(super) fingerprint: String,
    /// The callers that have locked it.
    pub(super) held_by: BTreeSet<String>,
    /// Someone else has locked it.
    pub(super) is_claimed: bool,
}

/// How often each torrent was changed.
pub(super) type Changes = BTreeMap<String, u64>;

impl Database {
    /// Copies the database that the variable names. It must be migrated, and
    /// nothing may be connected to it.
    pub(super) async fn copy(purpose: &str) -> Self {
        let template = std::env::var(TEMPLATE_URL)
            .unwrap_or_else(|_| panic!("{TEMPLATE_URL} must name a migrated database"));
        let options = PgConnectOptions::from_str(&template).expect("its URL");
        let from = options.get_database().expect("a database").to_owned();
        let name = format!("bitmagnet_ensure_{purpose}_{}", std::process::id());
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
            .connect_with(options.clone().application_name("test"))
            .await
            .expect("connect to the copy");
        sqlx::raw_sql(FIXTURE)
            .execute(&pool)
            .await
            .expect("install the fixture");
        let database = Self {
            server,
            name,
            options,
            pool,
        };
        // Other tests may have left jobs in the template.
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

    /// The URL of the template with the name of the copy. sqlx can write one, but
    /// adds options of its own, which Go's client hands on to the server.
    pub(super) fn url(&self) -> String {
        let template = std::env::var(TEMPLATE_URL).expect("read before");
        let (address, options) = template.split_once('?').unwrap_or((&template, ""));
        let (server, _) = address.rsplit_once('/').expect("a database");
        format!("{server}/{}?{options}", self.name)
    }

    pub(super) async fn empty(&self) {
        sqlx::raw_sql("TRUNCATE queue_jobs, test_changes, test_left, test_gate")
            .execute(&self.pool)
            .await
            .expect("empty the tables");
    }

    pub(super) async fn changes(&self) -> Changes {
        let rows: Vec<(String, i64)> =
            sqlx::query_as("SELECT torrent, count(*) FROM test_changes GROUP BY torrent")
                .fetch_all(&self.pool)
                .await
                .expect("read the changes");
        rows.into_iter()
            .map(|(torrent, count)| (torrent, u64::try_from(count).expect("a count")))
            .collect()
    }

    /// The jobs that the callers have added in transactions that are still open:
    /// the first eight digits of their fingerprints.
    pub(super) async fn added(&self) -> BTreeMap<String, BTreeSet<String>> {
        let rows: Vec<(String, String)> = sqlx::query_as(
            "SELECT split_part(application_name, ' #', 1), lpad(to_hex(objid::bigint), 8, '0') \
             FROM pg_locks JOIN pg_stat_activity USING (pid) \
             WHERE locktype = 'advisory' AND classid = 1 AND datname = current_database()",
        )
        .fetch_all(&self.pool)
        .await
        .expect("read the locks");
        let mut added = BTreeMap::<_, BTreeSet<_>>::new();
        for (caller, fingerprint) in rows {
            added.entry(caller).or_default().insert(fingerprint);
        }
        added
    }

    /// The jobs that wait or run, and who has locked them.
    pub(super) async fn active_jobs(&self) -> Vec<Job> {
        let rows: Vec<(String, String, Vec<String>)> = sqlx::query_as(
            "SELECT id, fingerprint, \
               ARRAY(SELECT split_part(application_name, ' #', 1) FROM pg_stat_activity \
                     WHERE pid = ANY (locks.pids)) \
             FROM queue_jobs \
             LEFT JOIN pgrowlocks('public.queue_jobs') AS locks ON locked_row = queue_jobs.ctid \
             WHERE status IN ('pending', 'retry') ORDER BY created_at, id",
        )
        .fetch_all(&self.pool)
        .await
        .expect("read the jobs");
        rows.into_iter()
            .map(|(id, fingerprint, by)| {
                let (held_by, others): (BTreeSet<_>, BTreeSet<_>) =
                    by.into_iter().partition(|name| name.starts_with("caller "));
                Job {
                    id,
                    fingerprint,
                    held_by,
                    is_claimed: !others.is_empty(),
                }
            })
            .collect()
    }
}
