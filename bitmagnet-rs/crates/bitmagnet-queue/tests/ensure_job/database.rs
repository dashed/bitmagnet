//! A copy of the migrated database, and what the tests read from it.

use std::collections::{BTreeMap, BTreeSet};
use std::str::FromStr as _;
use std::sync::atomic::{AtomicU32, Ordering};

use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use sqlx::{AssertSqlSafe, Connection as _, PgConnection, PgPool};

const TEMPLATE_URL: &str = "BITMAGNET_QUEUE_TEST_DATABASE_URL";

/// How many copies this process has made.
static COPIES: AtomicU32 = AtomicU32::new(0);

/// `test_changes` has a line for each change of a torrent that somebody has to
/// read. It locks nothing, so only the jobs can hold up a transaction.
///
/// `test_stop` holds a [`Session`](super::session::Session) at a place. A caller stops
/// after each insert, whether the queue took the job or not. A session that splits
/// stops before each insert, before it settles its job, and before its commit. The
/// locks for the jobs that a session has added say so before it commits. The triggers
/// run with the search path of `ensure_process_torrent_jobs`, which has no `public`.
///
/// `test_left` has the torrents that a job puts back when it ends. They are
/// changes too, which commit with the end of the job.
const FIXTURE: &str = r"
CREATE EXTENSION pgrowlocks;
CREATE TABLE test_changes (torrent text NOT NULL);
CREATE TABLE test_left (job text NOT NULL, torrent text NOT NULL);
CREATE TABLE test_gate (caller text PRIMARY KEY, passes integer NOT NULL);

CREATE FUNCTION test_stop(own text, nth integer, place text) RETURNS void LANGUAGE plpgsql AS $$
BEGIN
  PERFORM set_config('test.nth', nth::text, false);
  PERFORM set_config('application_name', format('%s #%s %s', own, nth, place), false);
  WHILE NOT EXISTS (SELECT FROM public.test_gate WHERE caller = own AND passes >= nth) LOOP
    PERFORM pg_sleep(0.001);
  END LOOP;
END $$;
CREATE FUNCTION test_passed() RETURNS integer LANGUAGE sql AS $$
  SELECT coalesce(nullif(current_setting('test.nth', true), ''), '0')::integer
$$;

CREATE FUNCTION test_insert() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
  who text := current_setting('application_name');
  own text := split_part(who, ' #', 1);
  nth integer := public.test_passed();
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
    PERFORM public.test_stop(own, nth,
      replace(split_part(who, format(' #%s ', nth), 2), 'inserts', 'refused'));
  END IF;
  RETURN NEW;
END $$;
CREATE TRIGGER test_1 BEFORE INSERT ON queue_jobs FOR EACH ROW EXECUTE FUNCTION test_insert();
CREATE TRIGGER test_2 AFTER INSERT ON queue_jobs FOR EACH ROW EXECUTE FUNCTION test_insert();
CREATE TRIGGER test_3 AFTER INSERT ON queue_jobs FOR EACH STATEMENT EXECUTE FUNCTION test_insert();

CREATE FUNCTION test_split() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
  own text := split_part(current_setting('application_name'), ' #', 1);
BEGIN
  IF own NOT LIKE 'split %' THEN
    RETURN NEW;
  END IF;
  IF TG_ARGV[0] = 'added' THEN
    PERFORM pg_advisory_xact_lock(1, ('x' || left(NEW.fingerprint, 8))::bit(32)::integer);
  ELSE
    PERFORM public.test_stop(own, public.test_passed() + 1,
      format('%s %s', TG_ARGV[0], left(NEW.fingerprint, 16)));
  END IF;
  RETURN NEW;
END $$;
CREATE TRIGGER test_4 BEFORE INSERT ON queue_jobs FOR EACH ROW EXECUTE FUNCTION test_split('asks');
CREATE TRIGGER test_5 AFTER INSERT ON queue_jobs FOR EACH ROW EXECUTE FUNCTION test_split('added');
CREATE TRIGGER test_6 BEFORE UPDATE ON queue_jobs FOR EACH ROW
  WHEN (NEW.status = 'processed') EXECUTE FUNCTION test_split('settles');
CREATE CONSTRAINT TRIGGER test_7 AFTER UPDATE ON queue_jobs DEFERRABLE INITIALLY DEFERRED
  FOR EACH ROW WHEN (NEW.status = 'processed') EXECUTE FUNCTION test_split('commits');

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
    /// The sessions that have locked it, and how. The mode of a lock begins with
    /// `For`, and that of a change that is not committed doesn't.
    pub(super) locks: BTreeMap<String, String>,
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
        // Two tests with one purpose would drop each other's database.
        let copy = COPIES.fetch_add(1, Ordering::Relaxed);
        let name = format!("bitmagnet_ensure_{purpose}_{}_{copy}", std::process::id());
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

    /// Puts `instead` in the place of a part of `ensure_process_torrent_jobs`. A call
    /// that has begun before goes on without it.
    pub(super) async fn change_ensure_jobs(&self, part: &str, instead: &str) {
        let source: String =
            sqlx::query_scalar("SELECT pg_get_functiondef('ensure_process_torrent_jobs'::regproc)")
                .fetch_one(&self.pool)
                .await
                .expect("read the function");
        // Both the lookup and the second check after waiting must change.
        assert_eq!(
            source.matches(part).count(),
            2,
            "expected the same condition in both lookups: {part:?}"
        );
        sqlx::raw_sql(AssertSqlSafe(source.replace(part, instead)))
            .execute(&self.pool)
            .await
            .expect("change the function");
    }

    /// Holds a look where it has read the queue and locked nothing yet, for as long
    /// as somebody has the lock 2.
    pub(super) async fn pause_looks(&self) {
        self.change_ensure_jobs(
            "WHERE fingerprint = ANY (copies)",
            "WHERE pg_advisory_xact_lock_shared(2) IS NOT NULL AND fingerprint = ANY (copies)",
        )
        .await;
    }

    /// Takes the lock that holds every look from now on.
    pub(super) async fn hold_looks(&self) -> PgConnection {
        let mut holder = PgConnection::connect_with(&self.options)
            .await
            .expect("connect to hold the look");
        sqlx::query("SELECT pg_advisory_lock(2)")
            .execute(&mut holder)
            .await
            .expect("hold the look");
        holder
    }

    /// Waits until somebody is held in a look.
    pub(super) async fn is_looked_at(&self) {
        let is_held = "SELECT EXISTS (SELECT FROM pg_locks \
             WHERE locktype = 'advisory' AND NOT granted AND objid = 2 AND objsubid = 1 \
             AND database = (SELECT oid FROM pg_database WHERE datname = current_database()))";
        while !sqlx::query_scalar::<_, bool>(is_held)
            .fetch_one(&self.pool)
            .await
            .expect("ask for the locks")
        {
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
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

    /// The URL of the template with the name of the copy. sqlx can write one, but
    /// adds options of its own, which Go's client hands on to the server.
    pub(super) fn url(&self, application_name: &str) -> String {
        let template = std::env::var(TEMPLATE_URL).expect("read before");
        let (address, options) = template.split_once('?').unwrap_or((&template, ""));
        let (server, _) = address.rsplit_once('/').expect("a database");
        let application = application_name.replace(' ', "%20");
        format!(
            "{server}/{}?{options}&application_name={application}",
            self.name
        )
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
        let rows: Vec<(String, String, Vec<String>, Vec<String>)> = sqlx::query_as(
            "SELECT id, fingerprint, holders, kinds FROM queue_jobs \
             LEFT JOIN pgrowlocks('public.queue_jobs') AS locks ON locked_row = queue_jobs.ctid \
             CROSS JOIN LATERAL ( \
               SELECT coalesce(array_agg(split_part(application_name, ' #', 1)), '{}') AS holders, \
                      coalesce(array_agg(mode), '{}') AS kinds \
               FROM unnest(locks.pids, locks.modes) AS one(pid, mode) \
               JOIN pg_stat_activity USING (pid) \
             ) AS held \
             WHERE status IN ('pending', 'retry') ORDER BY created_at, id",
        )
        .fetch_all(&self.pool)
        .await
        .expect("read the jobs");
        rows.into_iter()
            .map(|(id, fingerprint, holders, modes)| {
                let locks: BTreeMap<_, _> = holders.into_iter().zip(modes).collect();
                let (held_by, others): (BTreeSet<_>, BTreeSet<_>) =
                    (locks.keys().cloned()).partition(|name| name.starts_with("caller "));
                Job {
                    id,
                    fingerprint,
                    locks,
                    held_by,
                    is_claimed: !others.is_empty(),
                }
            })
            .collect()
    }
}
