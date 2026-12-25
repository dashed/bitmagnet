//! A database for one crawler, and what the crawler leaves in it.

use std::collections::{BTreeMap, BTreeSet};
use std::str::FromStr as _;

use bitmagnet_model::deserialize_files;
use serde_json::{json, Value};
use sqlx::postgres::PgConnectOptions;
use sqlx::{AssertSqlSafe, ConnectOptions as _, Connection as _, PgConnection, Row as _};

const TEMPLATE_URL: &str = "BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL";

/// The tables that a crawler writes, except for the jobs.
const TABLES: [&str; 5] = [
    "torrents",
    "torrent_files",
    "torrent_file_summary",
    "torrents_torrent_sources",
    "torrent_pieces",
];

pub(crate) struct Database {
    server: PgConnectOptions,
    name: String,
}

/// What does not depend on when it was saved, and in which batch.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Rows {
    /// By their tables.
    pub(crate) rows: BTreeMap<&'static str, Vec<Value>>,
    /// The jobs of each torrent, without the torrents that share them.
    pub(crate) jobs: BTreeMap<String, Vec<Value>>,
}

impl Rows {
    pub(crate) fn torrents(&self) -> BTreeSet<String> {
        self.hashes_in("torrents", |_| true)
    }

    /// Those whose seeders have been counted.
    pub(crate) fn counted(&self) -> BTreeSet<String> {
        self.hashes_in("torrents_torrent_sources", |row| row["seeders"].is_number())
    }

    fn hashes_in(&self, table: &str, is_so: impl Fn(&Value) -> bool) -> BTreeSet<String> {
        let rows = self.rows.get(table).into_iter().flatten();
        rows.filter(|row| is_so(row))
            .map(|row| row["info_hash"].as_str().expect("a hash").to_owned())
            .collect()
    }
}

impl Database {
    /// A copy of the migrated database that the variable names.
    pub(crate) async fn copy(purpose: &str) -> Self {
        let template = std::env::var(TEMPLATE_URL)
            .unwrap_or_else(|_| panic!("{TEMPLATE_URL} must name a migrated database"));
        let options = PgConnectOptions::from_str(&template).expect("its URL");
        let from = options.get_database().expect("a database").to_owned();
        let database = Self {
            server: options.database("postgres"),
            name: format!("bitmagnet_network_{purpose}_{}", std::process::id()),
        };
        database.drop().await;
        let copy = format!(r#"CREATE DATABASE "{}" TEMPLATE "{from}""#, database.name);
        database.manage(copy).await;
        database
    }

    pub(crate) async fn drop(&self) {
        self.manage(format!(
            r#"DROP DATABASE IF EXISTS "{}" WITH (FORCE)"#,
            self.name
        ))
        .await;
    }

    async fn manage(&self, sql: String) {
        let mut admin = (PgConnection::connect_with(&self.server).await).expect("connect");
        (sqlx::raw_sql(AssertSqlSafe(sql)).execute(&mut admin).await).expect("copy or drop it");
    }

    /// For the crawlers.
    pub(crate) fn address(&self) -> String {
        let mut address = self.server.clone().database(&self.name).to_url_lossy();
        // sqlx has parameters of its own there, and Go would hand them to PostgreSQL.
        address.set_query(None);
        address.into()
    }

    /// Read over a connection that nobody has used before. `names` says what to call a hash: two
    /// crawlers may know the same hybrid by different ones.
    pub(crate) async fn rows(&self, names: &BTreeMap<String, String>) -> Rows {
        let options = self.server.clone().database(&self.name);
        let mut session = (PgConnection::connect_with(&options).await).expect("a new session");
        // All tables as they are at the same time.
        let mut session = session.begin().await.expect("begin");
        sqlx::raw_sql("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
            .execute(&mut *session)
            .await
            .expect("one snapshot");
        let mut all = Rows::default();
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
            let mut rows: Vec<_> = (found.iter())
                .map(|found| {
                    let mut row = comparable(found.get("row"), names);
                    if let Some(files) = row.get_mut("files_data") {
                        *files = files.as_str().map_or(Value::Null, unpack);
                    }
                    if let Some(size) = row.get_mut("compressed_bytes") {
                        let packed: Option<i32> = found.get("packed");
                        assert_eq!(size.as_i64(), packed.map(i64::from), "the size of {row}");
                        *size = Value::from("as it is");
                    }
                    row
                })
                .collect();
            rows.sort_by_key(Value::to_string);
            all.rows.insert(table, rows);
        }
        let jobs = sqlx::query("SELECT to_jsonb(j) AS row FROM public.queue_jobs j")
            .fetch_all(&mut *session)
            .await
            .expect("the jobs");
        for job in jobs {
            let mut job = comparable(job.get("row"), names);
            let row = job.as_object_mut().expect("a row");
            // They depend on which torrents share the job.
            row.remove("id");
            row.remove("fingerprint");
            let hashes = row["payload"]["InfoHashes"].take();
            for hash in hashes.as_array().expect("hashes") {
                let hash = hash.as_str().expect("a hash").to_owned();
                all.jobs.entry(hash).or_default().push(job.clone());
            }
        }
        all
    }
}

/// Times only for being there, and hashes by the names of their torrents.
fn comparable(row: Value, names: &BTreeMap<String, String>) -> Value {
    let Value::Object(mut row) = row else {
        panic!("a row is an object");
    };
    for (column, value) in &mut row {
        if column.ends_with("_at") || column == "run_after" {
            *value = json!(if value.is_null() { "never" } else { "once" });
        }
    }
    let mut row = Value::Object(row);
    rename(&mut row, names);
    row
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
