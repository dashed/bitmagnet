//! Takes the steps that `spock test` picks from `docs/dev/rust-rewrite/spec/torznab_feed.spock`
//! with the real Torznab server. `docs/dev/rust-rewrite/spec/drive-torznab-feed.sh` starts it.
//!
//! What is real: the server, in a process of its own, with a database role that may only read;
//! PostgreSQL; and the client's connection, which the driver closes when the client leaves. The
//! trouble is real too: a lock that a query waits for, a table that the role may not read, a value
//! that makes no sense, and a connection that PostgreSQL ends.
//!
//! Every reply is read back: the torrents from PostgreSQL, the pages from the XML, and the queries
//! of the server from `pg_stat_activity`. The driver counts only the changes that it made.

#[allow(dead_code)] // The other driver reads the log too.
mod support;

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use anyhow::{bail, ensure, Context as _, Result};
use serde_json::{json, Value};
use sqlx::{ConnectOptions as _, PgConnection, PgPool};
use support::{
    answer_spock, args_of_spock, get, hash, hex, in_a_place, items, Place, Reply, Run, Server,
    PATIENCE,
};
use tokio::task::JoinHandle;
use tokio::time::{sleep, timeout, Instant};

/// The model's first date, in epoch seconds.
const BEGIN: i64 = 1_700_000_000;
const DAY: i64 = 86_400;
/// Torrents of a category that only the requests with an odd page size ask for.
const OTHERS: i64 = 120;

/// How long after its request a query may still be there, or a request after its limit.
const SOON: Duration = Duration::from_secs(8);

fn main() -> Result<()> {
    let Some(given) = args_of_spock()? else {
        return Ok(());
    };
    let setup = Setup::parse(given)?;
    in_a_place(async |place, pool| {
        if setup.by_index {
            place.read_by_index().await?;
        }
        add_the_other_torrents(pool).await?;
        let limit = setup.limit.unwrap_or(PATIENCE * 10);
        let limit = format!("--search-time-limit={}ms", limit.as_millis());
        // One connection, so that a request that keeps it stops the next one.
        let server = Server::start(place, pool, 1, &[limit]).await?;
        answer_spock(async || Drive::start(&setup, place, pool, server.port).await).await
    })
}

/// What a test block passes in `args`: the model's constants, when there are changes, the server's
/// time limit, how PostgreSQL sorts, and a bug.
#[derive(Debug, Clone)]
struct Setup {
    torrents: i64,
    page: usize,
    changes: i64,
    /// Changes come only while a request waits.
    under_way: bool,
    /// If the limit can pass during a run.
    limit: Option<Duration>,
    /// PostgreSQL reads the feed from its index on the date, as it does in a large table.
    by_index: bool,
    bug: String,
}

impl Setup {
    fn parse(mut given: BTreeMap<String, String>) -> Result<Self> {
        let mut take = |name: &str| given.remove(name).with_context(|| format!("no {name}="));
        let setup = Self {
            torrents: take("torrents")?.parse()?,
            page: take("page")?.parse()?,
            changes: take("changes")?.parse()?,
            under_way: take("change").is_ok_and(|when| when == "under-way"),
            limit: match take("limit_ms") {
                Ok(limit) => Some(Duration::from_millis(limit.parse()?)),
                Err(_) => None,
            },
            by_index: take("plan").is_ok_and(|plan| plan == "index"),
            bug: take("bug").unwrap_or_else(|_| "none".to_owned()),
        };
        ensure!(given.is_empty(), "unknown arguments {given:?}");
        Ok(setup)
    }
}

async fn add_the_other_torrents(pool: &PgPool) -> Result<()> {
    let hash = "decode(md5(n::text) || '00000000', 'hex')";
    for (what, count) in [
        (
            format!(
                "INSERT INTO torrents (info_hash, name, size, private, created_at, updated_at) \
                 SELECT {hash}, 'other ' || n, 1, false, now(), now() FROM generate_series(1, $1) n"
            ),
            OTHERS,
        ),
        (
            format!(
                "INSERT INTO torrent_contents \
                 (info_hash, content_type, languages, size, published_at, created_at, updated_at) \
                 SELECT {hash}, 'music', '[]', 1, to_timestamp({BEGIN}), now(), now() \
                 FROM generate_series(1, $1) n"
            ),
            OTHERS,
        ),
    ] {
        sqlx::query(sqlx::AssertSqlSafe(what))
            .bind(count)
            .execute(pool)
            .await?;
    }
    Ok(())
}

/// The torrents of the feed, with their dates, and those of another category.
type Moment = (BTreeMap<i64, i64>, BTreeSet<i64>);

struct Drive {
    setup: Setup,
    role: String,
    pool: PgPool,
    /// Holds the lock that makes PostgreSQL slow.
    locks: PgConnection,
    port: u16,
    database: &'static str,
    /// What repairs the database.
    broken: Option<String>,
    request: Option<JoinHandle<Result<Reply>>>,
    since: BTreeSet<Moment>,
    pages: Vec<Vec<(i64, bool)>>,
    failed: bool,
    most: usize,
    changes: i64,
}

impl Drive {
    /// A new run: all torrents but the last are there, with one date.
    async fn start(setup: &Setup, place: &Place, pool: &PgPool, port: u16) -> Result<Self> {
        let drive = Self {
            setup: setup.clone(),
            role: place.name.clone(),
            pool: pool.clone(),
            locks: place.admin().connect().await?,
            port,
            database: "Up",
            broken: None,
            request: None,
            since: BTreeSet::new(),
            pages: Vec::new(),
            failed: false,
            most: 0,
            changes: 0,
        };
        for torrent in 0..setup.torrents {
            drive.remove(torrent).await?;
        }
        for torrent in 0..setup.torrents - 1 {
            drive.write(torrent, 0).await?;
        }
        Ok(drive)
    }

    // --- The client

    fn is_at_the_end(&self) -> bool {
        self.pages
            .last()
            .is_some_and(|page| page.len() < self.setup.page)
    }

    async fn ask(&mut self) -> Result<bool> {
        if self.request.is_some() || self.is_at_the_end() {
            return Ok(false);
        }
        let skip = match self.setup.bug.as_str() {
            "ignores-the-offset" => 0,
            _ => self.pages.len() * self.setup.page,
        };
        let path = format!(
            "/torznab/api?t=search&cat=2000&limit={}&offset={skip}",
            self.setup.page
        );
        self.since = BTreeSet::from([self.moment().await?]);
        self.request = Some(tokio::spawn(get(self.port, path)));
        let begun = Instant::now();
        while !self.hear(Duration::from_millis(5)).await? {
            // Only a query that waits for the driver's lock is a reason to go on without an answer.
            if self.waits_for_the_lock().await? {
                break;
            }
            ensure!(begun.elapsed() < PATIENCE, "neither an answer nor a query");
        }
        Ok(true)
    }

    /// Takes the answer of the open request, if it comes in this time.
    async fn hear(&mut self, within: Duration) -> Result<bool> {
        let request = self.request.as_mut().context("no request is open")?;
        let Ok(reply) = timeout(within, request).await else {
            return Ok(false);
        };
        self.request = None;
        let mut reply = reply??;
        match self.setup.bug.as_str() {
            "failure-is-empty" if reply.status != 200 => reply = empty_feed(),
            "always-empty" => reply = empty_feed(),
            "always-fails" => reply.status = 500,
            _ => {}
        }
        // The torrents can have changed until now, whenever the answer was sent.
        let now = self.moment().await?;
        self.since.insert(now);
        if reply.status == 200 {
            let page = self.read_page(&reply.body)?;
            self.pages.push(page);
            self.failed = false;
        } else {
            self.failed = true;
        }
        self.since.clear();
        Ok(true)
    }

    /// The torrents of a page, and whether what it says of each is true.
    fn read_page(&self, body: &str) -> Result<Vec<(i64, bool)>> {
        let mut page = Vec::new();
        for item in items(body)? {
            let text = |name: &str| item.get(name).map(String::as_str).unwrap_or_default();
            let guid = text("guid");
            let torrent = i64::from_str_radix(guid.get(..2).context("a hash")?, 16)? - 16;
            ensure!(guid == hex(torrent), "an unknown torrent {guid}");
            let date = chrono::DateTime::parse_from_rfc2822(text("pubDate"))?.timestamp();
            let had_that_date = |moment: &Moment| moment.0.get(&torrent) == Some(&day(date));
            let is_true = text("title") == name_of(torrent)
                && text("size") == size_of(torrent).to_string()
                && text("infohash") == guid
                && text("category") == "2000"
                && text("seeders") == seeders_of(torrent).to_string()
                && self.since.iter().any(had_that_date);
            page.push((torrent, is_true));
        }
        Ok(page)
    }

    async fn ask_for_too_many(&mut self, size: &str) -> Result<bool> {
        if self.request.is_some() || self.database != "Up" {
            return Ok(false);
        }
        let limit = match size {
            "Missing" => "",
            "Zero" => "&limit=0",
            "Negative" => "&limit=-5",
            "NoNumber" => "&limit=many",
            "TooLarge" => "&limit=101",
            // One more than fits in 32 bits.
            "FarTooLarge" => "&limit=4294967297",
            _ => bail!("unknown size {size}"),
        };
        let path = format!("/torznab/api?t=search&cat=3000{limit}");
        let reply = timeout(PATIENCE, get(self.port, path)).await??;
        ensure!(reply.status == 200, "{}: {}", reply.status, reply.body);
        self.most = items(&reply.body)?.len();
        Ok(true)
    }

    // --- PostgreSQL

    async fn slow_down(&mut self, frozen: bool) -> Result<bool> {
        if self.request.is_some() || self.database != "Up" {
            return Ok(false);
        }
        // The page is found in torrent_contents. Only the query for its rows needs the other one,
        // and nothing that the driver writes does.
        let (table, database) = if frozen {
            ("torrent_contents", "Frozen")
        } else {
            ("content_attributes", "Slow")
        };
        let lock = format!("BEGIN; LOCK TABLE {table} IN ACCESS EXCLUSIVE MODE");
        sqlx::raw_sql(sqlx::AssertSqlSafe(lock))
            .execute(&mut self.locks)
            .await?;
        self.database = database;
        Ok(true)
    }

    async fn unlock(&mut self) -> Result<()> {
        sqlx::raw_sql("ROLLBACK").execute(&mut self.locks).await?;
        Ok(())
    }

    async fn waits_for_the_lock(&self) -> Result<bool> {
        Ok(sqlx::query_scalar(
            "SELECT count(*) > 0 FROM pg_stat_activity \
             WHERE usename = $1 AND wait_event_type = 'Lock'",
        )
        .bind(&self.role)
        .fetch_one(&self.pool)
        .await?)
    }

    /// As an administrator does, or a restart of PostgreSQL.
    async fn cut_off(&mut self) -> Result<bool> {
        if self.request.is_none() {
            return Ok(false);
        }
        sqlx::query("SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE usename = $1")
            .bind(&self.role)
            .execute(&self.pool)
            .await?;
        // If the server asks again instead, the request is still open.
        self.hear(SOON).await?;
        Ok(true)
    }

    async fn break_down(&mut self, table: &str) -> Result<bool> {
        if self.request.is_some() || self.database != "Up" {
            return Ok(false);
        }
        let forbidden = |table: &str| {
            let role = &self.role;
            (
                format!("REVOKE SELECT ON {table} FROM {role}"),
                format!("GRANT SELECT ON {table} TO {role}"),
            )
        };
        let (harm, repair) = match table {
            "Contents" => forbidden("torrent_contents"),
            "Torrents" => forbidden("torrents"),
            "Sources" => forbidden("torrents_torrent_sources"),
            "Tags" => forbidden("torrent_tags"),
            // The seasons of a torrent are an object.
            "Values" => (
                "UPDATE torrent_contents SET episodes = '[1]'".to_owned(),
                "UPDATE torrent_contents SET episodes = NULL".to_owned(),
            ),
            _ => bail!("unknown table {table}"),
        };
        sqlx::raw_sql(sqlx::AssertSqlSafe(harm))
            .execute(&self.pool)
            .await?;
        self.broken = Some(repair);
        self.database = "Broken";
        Ok(true)
    }

    async fn mend(&mut self) -> Result<()> {
        if let Some(repair) = self.broken.take() {
            sqlx::raw_sql(sqlx::AssertSqlSafe(repair))
                .execute(&self.pool)
                .await?;
        }
        Ok(())
    }

    // --- Changes. The model's rules on them are rules on the world, so the driver keeps them.

    fn can_change(&self) -> bool {
        self.changes < self.setup.changes
            && self.database != "Frozen"
            && (self.request.is_some() || !self.setup.under_way)
    }

    async fn has_changed(&mut self) -> Result<()> {
        self.changes += 1;
        if self.request.is_some() {
            let now = self.moment().await?;
            self.since.insert(now);
        }
        Ok(())
    }

    async fn write(&self, torrent: i64, date: i64) -> Result<()> {
        let mut tx = self.pool.begin().await?;
        sqlx::query(
            "INSERT INTO torrents (info_hash, name, size, private, created_at, updated_at) \
             VALUES ($1, $2, $3, false, now(), now())",
        )
        .bind(hash(torrent))
        .bind(name_of(torrent))
        .bind(size_of(torrent))
        .execute(&mut *tx)
        .await?;
        sqlx::query(
            "INSERT INTO torrents_torrent_sources \
             (source, info_hash, seeders, created_at, updated_at) \
             VALUES ('drive', $1, $2, now(), now())",
        )
        .bind(hash(torrent))
        .bind(seeders_of(torrent))
        .execute(&mut *tx)
        .await?;
        sqlx::query(
            "INSERT INTO torrent_contents \
             (info_hash, content_type, languages, size, published_at, created_at, updated_at) \
             VALUES ($1, 'movie', '[]', $2, to_timestamp($3), now(), now())",
        )
        .bind(hash(torrent))
        .bind(size_of(torrent))
        .bind(BEGIN + date * DAY)
        .execute(&mut *tx)
        .await?;
        Ok(tx.commit().await?)
    }

    /// The rows in the other tables go with it.
    async fn remove(&self, torrent: i64) -> Result<()> {
        sqlx::query("DELETE FROM torrents WHERE info_hash = $1")
            .bind(hash(torrent))
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    /// As the processor does: the torrent's row goes, and another one comes, with another id.
    async fn reclassify(&self, torrent: i64) -> Result<()> {
        let done = sqlx::query(
            "WITH old AS (DELETE FROM torrent_contents WHERE info_hash = $1 RETURNING *) \
             INSERT INTO torrent_contents \
             (info_hash, content_type, languages, size, published_at, created_at, updated_at) \
             SELECT info_hash, CASE content_type WHEN 'movie' THEN 'tv_show' ELSE 'movie' END, \
             languages, size, published_at, created_at, now() FROM old",
        )
        .bind(hash(torrent))
        .execute(&self.pool)
        .await?;
        ensure!(done.rows_affected() == 1, "torrent {torrent} has one row");
        Ok(())
    }

    // --- What there is, read back

    async fn moment(&mut self) -> Result<Moment> {
        let query = sqlx::query_as(
            "SELECT get_byte(info_hash, 0)::bigint - 16, extract(epoch FROM published_at)::bigint, \
             content_type FROM torrent_contents WHERE content_type <> 'music'",
        );
        // While the table is locked, only the lock's own connection can read it.
        let rows: Vec<(i64, i64, String)> = if self.database == "Frozen" {
            query.fetch_all(&mut self.locks).await?
        } else {
            query.fetch_all(&self.pool).await?
        };
        let others = rows.iter().filter(|row| row.2 != "movie");
        let others = others.map(|row| row.0).collect();
        let dates: BTreeMap<_, _> = rows.iter().map(|row| (row.0, day(row.1))).collect();
        ensure!(dates.len() == rows.len(), "two rows for one torrent");
        Ok((dates, others))
    }

    async fn runs_a_query(&self) -> Result<bool> {
        Ok(sqlx::query_scalar(
            "SELECT count(*) > 0 FROM pg_stat_activity WHERE usename = $1 AND state <> 'idle'",
        )
        .bind(&self.role)
        .fetch_one(&self.pool)
        .await?)
    }
}

impl Run for Drive {
    async fn end(mut self) -> Result<()> {
        if let Some(request) = self.request.take() {
            request.abort();
        }
        self.unlock().await?;
        self.mend().await?;
        // What a run left running would be found in the next one.
        sqlx::query("SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE usename = $1")
            .bind(&self.role)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    async fn step(&mut self, action: &str, args: &Value) -> Result<Option<bool>> {
        let number = |at: usize| args[at].as_i64().with_context(|| format!("args {args}"));
        Ok(Some(match action {
            "ask" => self.ask().await?,
            "read_again" => {
                let can = self.request.is_none() && !self.pages.is_empty();
                if can {
                    self.pages.clear();
                    self.failed = false;
                }
                can
            }
            "ask_for_too_many" => {
                let size = args[0].as_str().context("a size")?;
                self.ask_for_too_many(size).await?
            }
            "leave" => match self.request.take() {
                Some(request) => {
                    request.abort();
                    self.since.clear();
                    true
                }
                None => false,
            },
            "slow_down" => {
                let frozen = args[0].as_bool().context("frozen")?;
                self.slow_down(frozen).await?
            }
            "speed_up" => {
                let was_slow = ["Slow", "Frozen"].contains(&self.database);
                if was_slow {
                    self.unlock().await?;
                    self.database = "Up";
                    if self.request.is_some() {
                        ensure!(self.hear(PATIENCE).await?, "no answer from a fast database");
                    }
                }
                was_slow
            }
            "cut_off" => self.cut_off().await?,
            "run_out_of_time" => match (&self.request, self.setup.limit) {
                // If there is no answer, the request is still open, and that is what the state says.
                (Some(_), Some(limit)) => {
                    self.hear(limit + SOON).await?;
                    true
                }
                _ => false,
            },
            "break_down" => {
                let table = args[0].as_str().context("a table")?;
                self.break_down(table).await?
            }
            "mend" => {
                let was_broken = self.database == "Broken";
                if was_broken {
                    self.mend().await?;
                    self.database = "Up";
                }
                was_broken
            }
            "add" => {
                let (torrent, date) = (number(0)?, number(1)?);
                let can = self.can_change() && !self.moment().await?.0.contains_key(&torrent);
                if can {
                    self.write(torrent, date).await?;
                    self.has_changed().await?;
                }
                can
            }
            "delete" => {
                let torrent = number(0)?;
                let can = self.can_change() && self.moment().await?.0.contains_key(&torrent);
                if can {
                    self.remove(torrent).await?;
                    self.has_changed().await?;
                }
                can
            }
            "reclassify" => {
                let torrent = number(0)?;
                let can = self.can_change() && self.moment().await?.0.contains_key(&torrent);
                if can {
                    self.reclassify(torrent).await?;
                    self.has_changed().await?;
                }
                can
            }
            "touch" => {
                let torrent = number(0)?;
                let can = self.can_change() && self.moment().await?.0.contains_key(&torrent);
                if can {
                    sqlx::query(
                        "UPDATE torrent_contents SET seeders = coalesce(seeders, 0) + 1, \
                         updated_at = now() WHERE info_hash = $1",
                    )
                    .bind(hash(torrent))
                    .execute(&self.pool)
                    .await?;
                    self.changes += 1;
                }
                can
            }
            _ => return Ok(None),
        }))
    }

    async fn state(&mut self) -> Result<Value> {
        // A query without a request has a moment to end.
        let begun = Instant::now();
        while self.request.is_none() && self.runs_a_query().await? && begun.elapsed() < SOON {
            sleep(Duration::from_millis(20)).await;
        }
        let (dates, others) = self.moment().await?;
        let since: Vec<Value> = self.since.iter().map(moment_value).collect();
        let mut state = json!({
            "dates": pairs(&dates),
            "others": others,
            "database": self.database,
            "phase": if self.request.is_some() { "Waiting" } else { "Idle" },
            "since": since,
            "pages": self.pages,
            "failed": self.failed,
            "most": self.most,
            "changes": self.changes,
        });
        // With a near limit the query can be over although the client has not looked yet.
        if self.request.is_none() || self.setup.limit.is_none() {
            state["query_runs"] = json!(self.runs_a_query().await?);
        }
        Ok(state)
    }
}

fn empty_feed() -> Reply {
    Reply {
        status: 200,
        body: "<rss><channel></channel></rss>".to_owned(),
    }
}

fn moment_value((dates, others): &Moment) -> Value {
    json!([pairs(dates), others])
}

fn pairs(map: &BTreeMap<i64, i64>) -> Vec<(i64, i64)> {
    map.iter()
        .map(|(torrent, date)| (*torrent, *date))
        .collect()
}

fn day(epoch: i64) -> i64 {
    (epoch - BEGIN) / DAY
}

fn name_of(torrent: i64) -> String {
    format!("Torrent {torrent}")
}

fn size_of(torrent: i64) -> i64 {
    1_000 + torrent
}

fn seeders_of(torrent: i64) -> i32 {
    10 + i32::try_from(torrent).expect("a few torrents")
}
