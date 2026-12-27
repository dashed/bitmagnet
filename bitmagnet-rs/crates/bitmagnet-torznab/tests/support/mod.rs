//! What the drivers of the Torznab server share: a database with a role that may only read, the real
//! server on it, and its answers.

#[path = "../../../bitmagnet-common/tests/support/address.rs"]
mod address;
#[path = "../../../bitmagnet-common/tests/support/spock.rs"]
mod spock;

use std::collections::BTreeMap;
use std::fs::File;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::time::Duration;

use address::a_free_address;
use anyhow::{ensure, Context as _, Result};
use quick_xml::events::Event;
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use sqlx::{ConnectOptions as _, PgPool};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpStream;
use tokio::time::{sleep, Instant};

pub(crate) use spock::{answer_spock, args_of_spock, Run};

/// Names a migrated database. The driver works in a copy of it.
const TEMPLATE_URL: &str = "BITMAGNET_SEARCH_TEST_DATABASE_URL";

/// The longest that anything may take which should happen at once.
pub(crate) const PATIENCE: Duration = Duration::from_secs(60);

/// Makes the database, has `work` use it, and removes it.
pub(crate) fn in_a_place(work: impl AsyncFnOnce(&Place, &PgPool) -> Result<()>) -> Result<()> {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()?
        .block_on(async {
            let place = Place::new()?;
            place.make().await?;
            let pool = PgPoolOptions::new().max_connections(2);
            let pool = pool.connect_with(place.admin()).await?;
            let worked = work(&place, &pool).await;
            worked.and(place.remove().await)
        })
}

/// The driver's own database and role, so that several drivers can run at once.
pub(crate) struct Place {
    template: PgConnectOptions,
    pub(crate) name: String,
}

impl Place {
    pub(crate) fn new() -> Result<Self> {
        let url = std::env::var(TEMPLATE_URL).with_context(|| format!("{TEMPLATE_URL} not set"))?;
        Ok(Self {
            template: url.parse()?,
            name: format!("bitmagnet_torznab_drive_{}", std::process::id()),
        })
    }

    pub(crate) fn admin(&self) -> PgConnectOptions {
        self.template.clone().database(&self.name)
    }

    /// For the server, with a role that has `SELECT` and nothing else.
    fn reader_url(&self) -> String {
        let (host, port) = (self.template.get_host(), self.template.get_port());
        let name = &self.name;
        format!("postgres://{name}:{name}@{host}:{port}/{name}?sslmode=disable")
    }

    async fn make(&self) -> Result<()> {
        let from = self
            .template
            .get_database()
            .context("no database is named")?;
        let name = &self.name;
        run(
            &self.template.clone().database("postgres"),
            &[
                &format!("DROP DATABASE IF EXISTS {name} WITH (FORCE)"),
                &format!("DROP ROLE IF EXISTS {name}"),
                &format!(r#"CREATE DATABASE {name} TEMPLATE "{from}""#),
                &format!(
                    "CREATE ROLE {name} LOGIN PASSWORD '{name}' NOSUPERUSER NOCREATEDB \
                     NOCREATEROLE NOINHERIT NOREPLICATION NOBYPASSRLS"
                ),
            ],
        )
        .await?;
        run(
            &self.admin(),
            &[
                &format!("GRANT USAGE ON SCHEMA public TO {name}"),
                &format!("GRANT SELECT ON ALL TABLES IN SCHEMA public TO {name}"),
                "INSERT INTO torrent_sources (key, name, created_at, updated_at) \
                 VALUES ('drive', 'Drive', now(), now())",
            ],
        )
        .await
    }

    /// PostgreSQL reads the feed from its index on the date, as it does in a large table.
    pub(crate) async fn read_by_index(&self) -> Result<()> {
        let off = |what: &str| format!("ALTER ROLE {} SET enable_{what} = off", self.name);
        run(&self.admin(), &[&off("seqscan"), &off("bitmapscan")]).await
    }

    async fn remove(&self) -> Result<()> {
        let name = &self.name;
        run(
            &self.template.clone().database("postgres"),
            &[
                &format!("DROP DATABASE IF EXISTS {name} WITH (FORCE)"),
                &format!("DROP ROLE IF EXISTS {name}"),
            ],
        )
        .await
    }
}

/// One statement at a time: some of them cannot be in a transaction.
async fn run(options: &PgConnectOptions, statements: &[&str]) -> Result<()> {
    let mut connection = options.connect().await?;
    for statement in statements {
        sqlx::raw_sql(sqlx::AssertSqlSafe((*statement).to_owned()))
            .execute(&mut connection)
            .await
            .with_context(|| (*statement).to_owned())?;
    }
    Ok(())
}

/// The real program. It is killed when this is dropped.
pub(crate) struct Server {
    child: Child,
    pub(crate) port: u16,
    pub(crate) metrics_port: u16,
    log: PathBuf,
}

impl Server {
    /// With `options` beside those that every server needs.
    pub(crate) async fn start(
        place: &Place,
        pool: &PgPool,
        connections: u32,
        options: &[String],
    ) -> Result<Self> {
        let port = a_free_address().port();
        let metrics_port = a_free_address().port();
        let migration: i64 = sqlx::query_scalar("SELECT max(version_id) FROM goose_db_version")
            .fetch_one(pool)
            .await?;
        let built = env!("CARGO_BIN_EXE_bitmagnet-torznab").into();
        // Another program instead of the one from this source, such as the one of an image.
        let program = std::env::var_os("BITMAGNET_TORZNAB_PROGRAM").unwrap_or(built);
        let log = std::env::temp_dir().join(format!("{}.log", place.name));
        let child = Command::new(program)
            .env_clear()
            .env("BITMAGNET_POSTGRES_DSN", place.reader_url())
            .env(
                "BITMAGNET_POSTGRES_MAX_CONNECTIONS",
                connections.to_string(),
            )
            .env(
                "BITMAGNET_METRICS_ADDR",
                format!("127.0.0.1:{metrics_port}"),
            )
            .env("RUST_LOG", "info")
            .arg(format!("--listen-addr=127.0.0.1:{port}"))
            .arg(format!("--expected-goose-version={migration}"))
            .args(options)
            .stdin(Stdio::null())
            .stdout(File::create(&log)?)
            .spawn()?;
        let mut server = Self {
            child,
            port,
            metrics_port,
            log,
        };
        let begun = Instant::now();
        while get(port, "/healthz".to_owned()).await.is_err() {
            ensure!(server.child.try_wait()?.is_none(), "the server has ended");
            ensure!(begun.elapsed() < PATIENCE, "the server does not answer");
            sleep(Duration::from_millis(20)).await;
        }
        Ok(server)
    }

    /// What it has said so far.
    pub(crate) fn log(&self) -> Result<String> {
        Ok(std::fs::read_to_string(&self.log)?)
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = std::fs::remove_file(&self.log);
    }
}

pub(crate) struct Reply {
    pub(crate) status: u16,
    pub(crate) body: String,
}

/// One request on a connection of its own. Dropping the future closes the connection.
pub(crate) async fn get(port: u16, path: String) -> Result<Reply> {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).await?;
    let request = format!("GET {path} HTTP/1.1\r\nHost: feed\r\nConnection: close\r\n\r\n");
    stream.write_all(request.as_bytes()).await?;
    let mut reply = String::new();
    stream.read_to_string(&mut reply).await?;
    let (head, body) = reply.split_once("\r\n\r\n").context("no whole reply")?;
    // Without its length, a client could not tell an answer that is cut off.
    let length = (head.lines().filter_map(|line| line.split_once(": ")))
        .find(|(name, _)| name.eq_ignore_ascii_case("content-length"))
        .map(|(_, length)| length.parse::<usize>());
    ensure!(length == Some(Ok(body.len())), "a length of {length:?}");
    let status = head.split(' ').nth(1).context("no status")?.parse()?;
    Ok(Reply {
        status,
        body: body.to_owned(),
    })
}

/// The items of a feed: the text of each element, and the value of each `torznab:attr`.
pub(crate) fn items(body: &str) -> Result<Vec<BTreeMap<String, String>>> {
    let mut reader = quick_xml::Reader::from_str(body);
    let mut items = Vec::new();
    let mut item: Option<BTreeMap<String, String>> = None;
    let mut element = String::new();
    let mut open = 0;
    loop {
        match reader.read_event()? {
            Event::Start(start) => {
                open += 1;
                element = String::from_utf8(start.name().as_ref().to_vec())?;
                if element == "item" {
                    item = Some(BTreeMap::new());
                } else if element == "torznab:attr" {
                    let value = |name: &str| -> Result<String> {
                        let attribute = start.try_get_attribute(name)?.context("an attribute")?;
                        Ok(String::from_utf8(attribute.value.to_vec())?)
                    };
                    if let Some(item) = &mut item {
                        // The category here is the number, not the name in the element.
                        item.insert(value("name")?, value("value")?);
                    }
                }
            }
            Event::Text(text) => {
                if let Some(item) = &mut item {
                    let text = String::from_utf8(text.to_vec())?;
                    item.entry(element.clone()).or_default().push_str(&text);
                }
            }
            Event::End(end) => {
                open -= 1;
                element.clear();
                if end.name().as_ref() == b"item" {
                    items.extend(item.take());
                }
            }
            Event::Eof => {
                ensure!(open == 0 && body.contains("<channel>"), "no feed: {body}");
                return Ok(items);
            }
            _ => {}
        }
    }
}

/// The model's order of torrents is the order of their hashes.
pub(crate) fn hash(torrent: i64) -> Vec<u8> {
    vec![u8::try_from(16 + torrent).expect("a few torrents"); 20]
}

pub(crate) fn hex(torrent: i64) -> String {
    format!("{:02x}", 16 + torrent).repeat(20)
}
