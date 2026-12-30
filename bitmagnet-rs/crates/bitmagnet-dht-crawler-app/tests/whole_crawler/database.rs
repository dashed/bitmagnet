//! A database for one crawler, and what the crawler leaves in it.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::str::FromStr as _;
use std::sync::atomic::{AtomicU32, Ordering};

use bitmagnet_blocking::{delete_and_block, Doomed};
use bitmagnet_commit_trace::observer::Observer;
use bitmagnet_crawler_network::{At, World};
use bitmagnet_model::{deserialize_files, InfoHash};
use serde_json::{json, Value};
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use sqlx::{AssertSqlSafe, ConnectOptions as _, Connection as _, PgConnection, Row as _};
use tokio::runtime::Runtime;

const TEMPLATE_URL: &str = "BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL";

/// The tables that a crawler writes, except for the jobs.
const TABLES: [&str; 5] = [
    "torrents",
    "torrent_files",
    "torrent_file_summary",
    "torrents_torrent_sources",
    "torrent_pieces",
];

pub(crate) struct Database<'a> {
    runtime: &'a Runtime,
    has_crawler_role: bool,
    server: PgConnectOptions,
    name: String,
}

/// What the database has of one torrent, without what depends on when it was saved, and in which
/// batch.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Saved {
    /// By their tables.
    pub(crate) rows: BTreeMap<&'static str, Vec<Value>>,
    /// Without the torrents that share them.
    pub(crate) jobs: Vec<Value>,
}

impl Saved {
    /// One reference per entry. A job that names a hybrid's other hash does
    /// not refer to this row, even though both hashes have the same name.
    pub(super) fn job_keys_match(&self) -> bool {
        if self.jobs.is_empty() {
            return true;
        }
        let Some([row]) = self.rows.get("torrents").map(Vec::as_slice) else {
            return false;
        };
        let Some(key) = row["info_hash"]
            .as_str()
            .and_then(|s| s.strip_prefix("\\x"))
        else {
            return false;
        };
        self.jobs.iter().all(|job| {
            matches!(
                job["payload"]["InfoHashes"].as_array().map(Vec::as_slice),
                Some([one]) if one.as_str() == Some(key)
            )
        })
    }

    /// Only the comparison between programs may ignore which key each used.
    pub(super) fn by_name(&self, names: &BTreeMap<String, String>) -> Self {
        let mut copy = self.clone();
        for row in copy.rows.values_mut().flatten().chain(&mut copy.jobs) {
            rename(row, names);
        }
        copy
    }

    pub(crate) fn is_there(&self) -> bool {
        self.rows.contains_key("torrents")
    }

    /// How many seeders and leechers it has, if that's known.
    pub(crate) fn counts(&self) -> Option<(u64, u64)> {
        let [row] = &self.rows.get("torrents_torrent_sources")?[..] else {
            return None;
        };
        Some((row["seeders"].as_u64()?, row["leechers"].as_u64()?))
    }
}

/// By the names of the torrents.
pub(crate) type Everything = BTreeMap<String, Saved>;

impl<'a> Database<'a> {
    /// A copy of the migrated database that the variable names.
    pub(crate) fn copy(runtime: &'a Runtime, purpose: &str) -> Self {
        static NEXT: AtomicU32 = AtomicU32::new(0);
        let id = NEXT.fetch_add(1, Ordering::Relaxed);
        let template = std::env::var(TEMPLATE_URL)
            .unwrap_or_else(|_| panic!("{TEMPLATE_URL} must name a migrated database"));
        let options = PgConnectOptions::from_str(&template).expect("its URL");
        let from = options.get_database().expect("a database").to_owned();
        let name = format!("bitmagnet_network_{purpose}_{}_{id}", std::process::id());
        let server = options.database("postgres");
        let copy = format!(r#"CREATE DATABASE "{name}" TEMPLATE "{from}""#);
        runtime
            .block_on(Self::manage(&server, copy))
            .expect("copy the database");
        Self {
            runtime,
            has_crawler_role: false,
            server,
            name,
        }
    }

    /// The role belongs to the whole server. Give it the name of its one disposable database.
    pub(crate) fn add_crawler_role(&mut self) {
        let role = include_str!("../../../../../testdata/roles/dht_crawler.sql")
            .replace("{runtime}", &format!(r#""{}""#, self.name));
        self.runtime.block_on(async {
            let mut session = PgConnection::connect_with(&self.options())
                .await
                .expect("connect");
            sqlx::raw_sql(AssertSqlSafe(role))
                .execute(&mut session)
                .await
                .expect("the crawler's role");
        });
        self.has_crawler_role = true;
    }

    async fn manage(server: &PgConnectOptions, sql: String) -> Result<(), sqlx::Error> {
        let mut admin = PgConnection::connect_with(server).await?;
        sqlx::raw_sql(AssertSqlSafe(sql))
            .execute(&mut admin)
            .await?;
        Ok(())
    }

    async fn remove(&self) -> Result<(), sqlx::Error> {
        Self::manage(
            &self.server,
            format!(r#"DROP DATABASE "{}" WITH (FORCE)"#, self.name),
        )
        .await?;
        if self.has_crawler_role {
            Self::manage(&self.server, format!(r#"DROP ROLE "{}""#, self.name)).await?;
        }
        Ok(())
    }

    /// Writes down every commit from now on.
    pub(crate) async fn observe(&self, tables: &[&str]) -> Observer {
        let observer =
            Observer::start(&self.owner_address(self.server()), &self.name, tables).await;
        observer.expect("watch the commits")
    }

    /// The server that all databases of the test are on.
    pub(crate) fn server(&self) -> SocketAddr {
        let ip = self
            .server
            .get_host()
            .parse()
            .expect("an address, not a name");
        SocketAddr::new(ip, self.server.get_port())
    }

    /// Go still uses the owner, as does the test's independent observer.
    pub(crate) fn owner_address(&self, proxy: SocketAddr) -> String {
        Self::via(self.options(), proxy)
    }

    /// Used also by the setup that makes the large object of the filter.
    fn crawler_options(&self) -> PgConnectOptions {
        if self.has_crawler_role {
            self.options().username(&self.name).password("test")
        } else {
            self.options()
        }
    }

    pub(crate) fn rust_address(&self, proxy: SocketAddr) -> String {
        Self::via(self.crawler_options(), proxy)
    }

    /// Check what the child will actually receive, separately from building the URL.
    pub(crate) fn check_rust_address(&self, address: &str) {
        let options = PgConnectOptions::from_str(address).expect("the crawler's URL");
        assert_eq!(
            options.get_username(),
            self.name,
            "Rust must use its copy's crawler role"
        );
        assert_eq!(
            options.get_database(),
            Some(self.name.as_str()),
            "the wrong database"
        );
    }

    fn via(options: PgConnectOptions, proxy: SocketAddr) -> String {
        let options = options.host(&proxy.ip().to_string()).port(proxy.port());
        let mut address = options.to_url_lossy();
        // sqlx has parameters of its own there, and Go would hand them to PostgreSQL. Both know this
        // one, and the proxy knows no TLS.
        address.set_query(Some("sslmode=disable"));
        address.into()
    }

    /// Puts in what the database knows before the crawler starts.
    pub(crate) async fn prepare(&self, world: &World) {
        let options = self.server.clone().database(&self.name);
        let pool = (PgPoolOptions::new().connect_with(options).await).expect("connect");
        let mut blocked = Vec::new();
        for torrent in &world.torrents {
            let is_old = match torrent.at {
                At::New => continue,
                At::Blocked => {
                    blocked.extend(torrent.info.hashes().into_iter().map(InfoHash::new));
                    continue;
                }
                At::Known => false,
                At::Old => true,
            };
            let hash = torrent.info.hashes()[0];
            sqlx::query(
                "INSERT INTO torrents (info_hash, name, size, private, created_at, updated_at, files_status) \
                 VALUES ($1, 'an older name', 5000, false, now(), now(), 'single')",
            )
            .bind(&hash[..])
            .execute(&pool)
            .await
            .expect("a torrent that is there");
            // Counts from 60 days ago are due again. A crawler asks after 30.
            sqlx::query(
                "INSERT INTO torrents_torrent_sources \
                   (source, info_hash, seeders, leechers, created_at, updated_at) \
                 SELECT 'dht', $1, 200, 200, at, at \
                 FROM (SELECT now() - make_interval(days => $2) AS at) t",
            )
            .bind(&hash[..])
            .bind(if is_old { 60 } else { 0 })
            .execute(&pool)
            .await
            .expect("its counts");
        }
        pool.close().await;
        if !blocked.is_empty() {
            // The crawler will reopen the large object that this call creates.
            let pool = PgPoolOptions::new().connect_lazy_with(self.crawler_options());
            (delete_and_block(&pool, Doomed::AskedFor(&blocked)).await).expect("block them");
            pool.close().await;
        }
    }

    /// How to get to it, as its owner.
    pub(crate) fn options(&self) -> PgConnectOptions {
        self.server.clone().database(&self.name)
    }

    /// How many torrents there are.
    pub(crate) async fn torrents(&self) -> usize {
        let mut session =
            (PgConnection::connect_with(&self.options()).await).expect("a new session");
        let count: i64 = sqlx::query_scalar("SELECT count(*) FROM public.torrents")
            .fetch_one(&mut session)
            .await
            .expect("a count");
        let _ = session.close().await;
        usize::try_from(count).expect("a count")
    }

    /// Read over a connection that nobody has used before. `names` says what to call a hash: two
    /// crawlers may know the same hybrid by different ones.
    pub(crate) async fn everything(&self, names: &BTreeMap<String, String>) -> Everything {
        let options = self.server.clone().database(&self.name);
        let mut session = (PgConnection::connect_with(&options).await).expect("a new session");
        // All tables as they are at the same time.
        let mut session = session.begin().await.expect("begin");
        sqlx::raw_sql("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
            .execute(&mut *session)
            .await
            .expect("one snapshot");
        let mut all = Everything::new();
        for table in TABLES {
            // The two compress the list of files differently, and so its size differs too.
            let sql = format!(
                "SELECT to_jsonb(t) AS row, \
                        (SELECT octet_length(files_data) FROM public.torrents o \
                         WHERE o.info_hash = t.info_hash) AS packed \
                 FROM public.{table} t"
            );
            let found = (sqlx::query(AssertSqlSafe(sql))
                .fetch_all(&mut *session)
                .await)
                .expect(table);
            for found in found {
                let mut row = without_times(found.get("row"));
                if let Some(files) = row.get_mut("files_data") {
                    *files = files.as_str().map_or(Value::Null, unpack);
                }
                if let Some(size) = row.get_mut("compressed_bytes") {
                    let packed: Option<i32> = found.get("packed");
                    assert_eq!(size.as_i64(), packed.map(i64::from), "the size of {row}");
                    *size = Value::from("as it is");
                }
                let torrent = group(&row["info_hash"], names);
                let saved = all.entry(torrent).or_default();
                saved.rows.entry(table).or_default().push(row);
            }
        }
        let jobs = sqlx::query("SELECT to_jsonb(j) AS row FROM public.queue_jobs j")
            .fetch_all(&mut *session)
            .await
            .expect("the jobs");
        for job in jobs {
            add_job(&mut all, names, job.get("row"));
        }
        for saved in all.values_mut() {
            for rows in saved.rows.values_mut() {
                rows.sort_by_key(Value::to_string);
            }
        }
        all
    }
}

// The synchronous test owns the copy outside every block_on, including when a check fails.
impl Drop for Database<'_> {
    fn drop(&mut self) {
        if let Err(error) = self.runtime.block_on(self.remove()) {
            if std::thread::panicking() {
                eprintln!("Could not remove {}: {error}", self.name);
            } else {
                panic!("Could not remove {}: {error}", self.name);
            }
        }
    }
}

/// Use the logical name as an index, keeping the physical keys in the observations.
fn group(key: &Value, names: &BTreeMap<String, String>) -> String {
    let mut group = key.clone();
    rename(&mut group, names);
    group.as_str().expect("a hash").to_owned()
}

pub(super) fn add_job(all: &mut Everything, names: &BTreeMap<String, String>, job: Value) {
    let mut job = without_times(job);
    let row = job.as_object_mut().expect("a row");
    // They depend on which torrents share the job.
    row.remove("id");
    row.remove("fingerprint");
    let hashes = row["payload"]["InfoHashes"].take();
    for hash in hashes.as_array().expect("hashes") {
        job["payload"]["InfoHashes"] = json!([hash]);
        let saved = all.entry(group(hash, names)).or_default();
        saved.jobs.push(job.clone());
    }
}

fn without_times(row: Value) -> Value {
    let Value::Object(mut row) = row else {
        panic!("a row is an object");
    };
    for (column, value) in &mut row {
        if column.ends_with("_at") || column == "run_after" {
            *value = json!(if value.is_null() { "never" } else { "once" });
        }
    }
    Value::Object(row)
}

fn rename(value: &mut Value, names: &BTreeMap<String, String>) {
    match value {
        Value::String(text) => {
            if let Some(name) = names.get(text.strip_prefix("\\x").unwrap_or(text)) {
                text.clone_from(name);
            }
        }
        Value::Array(values) => values.iter_mut().for_each(|value| rename(value, names)),
        Value::Object(values) => values.values_mut().for_each(|value| rename(value, names)),
        _ => {}
    }
}

fn unpack(files: &str) -> Value {
    let digits = files.strip_prefix("\\x").expect("bytes");
    let bytes: Vec<u8> = (0..digits.len())
        .step_by(2)
        .map(|at| u8::from_str_radix(&digits[at..at + 2], 16).expect("a byte"))
        .collect();
    json!(format!(
        "{:?}",
        deserialize_files(&bytes).expect("a list of files")
    ))
}
