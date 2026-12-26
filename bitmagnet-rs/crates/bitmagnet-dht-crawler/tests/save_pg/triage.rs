//! The real triage with its real questions to PostgreSQL.
//!
//! [`drive`] takes the steps that `spock test` picks from
//! `docs/dev/rust-rewrite/spec/triage.spock`; `drive-triage.sh` starts it.
//! [`super::triage_batches`] has larger batches. Both write the rows by hand, and only read
//! what the triage sends on and what it counts.
//!
//! One moment of the model is a microsecond here, the smallest step of a time in PostgreSQL.
//! So the test is exactly about the moment at which counts are old.

use std::collections::HashSet;
use std::error::Error;
use std::io::{BufRead as _, Write as _};
use std::net::{Ipv4Addr, SocketAddr};
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{bail, ensure, Context as _, Result};
use async_trait::async_trait;
use bitmagnet_blocking::delete_and_block;
use bitmagnet_db::PgPool;
use bitmagnet_dht::{
    dht_get_peers_channel, dht_info_hash_triage_channel, dht_scrape_channel,
    DhtInfoHashTriageRequest, Id20,
};
use bitmagnet_dht_crawler::{
    DhtInfoHashBlockFilter, DhtInfoHashTriageClock, DhtInfoHashTriageConfig,
    DhtInfoHashTriageStats, DhtInfoHashTriageWorker, DhtInfoHashTriageWorkerExit,
    DhtTorrentTriageLookup, DhtTorrentTriageRow, PgBlockedTorrents, PgDhtTorrentTriageLookup,
};
use bitmagnet_model::{FilesStatus, InfoHash};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha1::{Digest as _, Sha1};

use super::database::Database;

const DRIVE: &str = "SPOCK_DRIVE_TRIAGE";
const REPLIES: &str = "SPOCK_DRIVE_REPLIES";
const TIMEOUT: Duration = Duration::from_secs(60);
/// The constants of the model.
pub(super) const OLD_AFTER: i64 = 2;
pub(super) const FILES_SAVED: u64 = 1;
/// All hashes of the larger model.
const HASHES: [&str; 3] = ["a", "b", "c"];
/// Some moment, in microseconds.
const START: i64 = 1_767_225_600_123_456;
/// The node of the first place of a batch has this port, that of the next one the next.
const FIRST_PORT: u16 = 10_000;

type Answer<T> = Result<T, Box<dyn Error + Send + Sync>>;

/// The model's `Option`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) enum Maybe {
    None,
    Some(i64),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) enum Files {
    Nothing,
    Single,
    Several,
    TooMany,
}

/// The model's struct of that name.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct Row {
    pub(super) files: Files,
    pub(super) number: Maybe,
    pub(super) seeders: bool,
    pub(super) leechers: bool,
    pub(super) age: Maybe,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) enum Trouble {
    NoTrouble,
    FilterFails,
    FilterLies,
    LookupFails,
    OtherHashFails,
}

/// How the driven system is broken on purpose.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Mistake {
    None,
    RefusesEverything,
    KnowsEverything,
    BlockedGoesOn,
    NewCountsAreOld,
    ADoubleHidesAnotherHash,
}

/// What became of a batch: the places that went on, in the order in which they did, and the
/// counters.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Outcome {
    pub(super) peers: Vec<usize>,
    pub(super) counts: Vec<usize>,
    pub(super) left: DhtInfoHashTriageStats,
}

/// The real questions, but some of them go to a database that is gone, and the rows may come
/// in the opposite order.
struct Questions {
    pool: PgPool,
    gone: PgPool,
    trouble: Trouble,
    turned: bool,
    now: i64,
    mistake: Mistake,
}

impl Questions {
    fn pool(&self, fails: Trouble) -> PgPool {
        let pool = if self.trouble == fails {
            &self.gone
        } else {
            &self.pool
        };
        pool.clone()
    }
}

#[async_trait]
impl DhtInfoHashBlockFilter for Questions {
    async fn filter(&self, info_hashes: &[Id20]) -> Answer<Vec<Id20>> {
        let filter = PgBlockedTorrents::new(self.pool(Trouble::FilterFails));
        let mut allowed = filter.filter(info_hashes).await?;
        if self.mistake == Mistake::BlockedGoesOn {
            allowed = info_hashes.to_vec();
        }
        if self.trouble == Trouble::FilterLies {
            allowed.push(hash_of("somebody else"));
        }
        if self.turned {
            allowed.reverse();
        }
        Ok(allowed)
    }
}

#[async_trait]
impl DhtTorrentTriageLookup for Questions {
    async fn lookup(&self, info_hashes: &[Id20]) -> Answer<Vec<DhtTorrentTriageRow>> {
        let lookup = PgDhtTorrentTriageLookup::new(self.pool(Trouble::LookupFails));
        let mut rows = lookup.lookup(info_hashes).await?;
        if self.turned {
            rows.reverse();
        }
        match self.mistake {
            Mistake::NewCountsAreOld => {
                // As far before the moment as they are after it, and the other way round.
                for row in &mut rows {
                    let old_before = self.now - OLD_AFTER;
                    let counted_at = &mut row.dht_updated_at_unix_micros;
                    *counted_at = counted_at.map(|moment| 2 * old_before - moment);
                }
            }
            Mistake::KnowsEverything => {
                rows = Vec::new();
                for hash in info_hashes {
                    rows.push(DhtTorrentTriageRow {
                        info_hash: *hash,
                        files_status: FilesStatus::Single,
                        files_count: None,
                        dht_seeders: Some(1),
                        dht_leechers: Some(1),
                        dht_updated_at_unix_micros: Some(self.now),
                    });
                }
            }
            _ => {}
        }
        Ok(rows)
    }

    async fn saved_under_other_hash(&self, info_hashes: &[Id20]) -> Answer<HashSet<Id20>> {
        let lookup = PgDhtTorrentTriageLookup::new(self.pool(Trouble::OtherHashFails));
        lookup.saved_under_other_hash(info_hashes).await
    }
}

impl DhtInfoHashTriageClock for Questions {
    fn now_unix_micros(&self) -> i64 {
        self.now
    }
}

/// A database with torrents that somebody writes by hand, and a clock that only the test moves.
pub(super) struct World {
    pub(super) database: Database,
    /// A question that goes here fails.
    gone: PgPool,
    pub(super) now: i64,
}

impl World {
    pub(super) async fn start(purpose: &str) -> Self {
        let database = Database::copy(purpose).await;
        let gone = PgPool::connect_lazy_with(database.options.clone());
        gone.close().await;
        let sql = "INSERT INTO torrent_sources (key, name, created_at, updated_at) \
                   VALUES ('import', 'import', now(), now())";
        (sqlx::query(sql).execute(&database.pool).await).expect("another source");
        Self {
            database,
            gone,
            now: START,
        }
    }

    /// The database has exactly this under the hash. Another source has just counted too, which
    /// says nothing about the DHT.
    pub(super) async fn save(&self, hash: Id20, row: &Row) -> Result<()> {
        self.forget(hash).await?;
        let files = match row.files {
            Files::Nothing => "no_info",
            Files::Single => "single",
            Files::Several => "multi",
            Files::TooMany => "over_threshold",
        };
        let number = match row.number {
            Maybe::None => None,
            Maybe::Some(number) => Some(number),
        };
        self.insert(hash, Some(hash), None, files, number).await?;
        self.count(hash, "import", self.now, true, true).await?;
        if let Maybe::Some(age) = row.age {
            let counted_at = self.now - age;
            self.count(hash, "dht", counted_at, row.seeders, row.leechers)
                .await?;
        }
        Ok(())
    }

    async fn insert(
        &self,
        hash: Id20,
        v1: Option<Id20>,
        v2: Option<[u8; 32]>,
        files: &str,
        number: Option<i64>,
    ) -> Result<()> {
        let sql = "INSERT INTO torrents (info_hash, info_hash_v1, info_hash_v2, name, size, private, \
                     files_status, files_count, created_at, updated_at) \
                   VALUES ($1, $2, $3, 'a torrent', 1, false, $4::\"FilesStatus\", $5::integer, now(), now())";
        sqlx::query(sql)
            .bind(hash.as_bytes().as_slice())
            .bind(v1.as_ref().map(|v1| v1.as_bytes().as_slice()))
            .bind(v2.as_ref().map(<[u8; 32]>::as_slice))
            .bind(files)
            .bind(number)
            .execute(&self.database.pool)
            .await?;
        Ok(())
    }

    async fn count(
        &self,
        hash: Id20,
        source: &str,
        at: i64,
        seeders: bool,
        leechers: bool,
    ) -> Result<()> {
        let sql = "INSERT INTO torrents_torrent_sources \
                     (source, info_hash, seeders, leechers, created_at, updated_at) \
                   VALUES ($1, $2, $3, $4, now(), 'epoch'::timestamptz + $5 * interval '1 microsecond')";
        sqlx::query(sql)
            .bind(source)
            .bind(hash.as_bytes().as_slice())
            .bind(seeders.then_some(3))
            .bind(leechers.then_some(0))
            .bind(at)
            .execute(&self.database.pool)
            .await?;
        Ok(())
    }

    /// The database has the torrent, but this is its other hash: that of version 1, or the
    /// first bytes of that of version 2.
    pub(super) async fn save_elsewhere(&self, hash: Id20, is_v2: bool) -> Result<()> {
        self.forget(hash).await?;
        let here = elsewhere(hash);
        let (v1, v2) = if is_v2 {
            let mut v2 = [7; 32];
            v2[..20].copy_from_slice(hash.as_bytes());
            (None, Some(v2))
        } else {
            (Some(hash), None)
        };
        self.insert(here, v1, v2, "single", None).await?;
        self.count(here, "dht", self.now, true, true).await
    }

    async fn forget(&self, hash: Id20) -> Result<()> {
        let sql = "DELETE FROM torrents WHERE info_hash IN ($1, $2)";
        sqlx::query(sql)
            .bind(hash.as_bytes().as_slice())
            .bind(elsewhere(hash).as_bytes().as_slice())
            .execute(&self.database.pool)
            .await?;
        Ok(())
    }

    pub(super) async fn block(&self, hash: Id20) -> Result<()> {
        self.forget(hash).await?;
        delete_and_block(&self.database.pool, &[model_hash(hash)]).await?;
        Ok(())
    }

    /// The triage gets this batch at once, and then nobody sends it any more.
    pub(super) async fn sort_out(
        &self,
        batch: &[Id20],
        trouble: Trouble,
        turned: bool,
        mistake: Mistake,
    ) -> Result<Outcome> {
        let size = NonZeroUsize::new(batch.len()).context("a batch")?;
        let (input, requests) = dht_info_hash_triage_channel(size);
        let (get_peers, mut asks_peers) = dht_get_peers_channel();
        let (scrape, mut asks_for_counts) = dht_scrape_channel();
        let questions = Arc::new(Questions {
            pool: self.database.pool.clone(),
            gone: self.gone.clone(),
            trouble,
            turned,
            now: self.now,
            mistake,
        });
        let config = DhtInfoHashTriageConfig {
            batch_limit: size,
            save_files_threshold: FILES_SAVED,
            rescrape_threshold: Duration::from_micros(OLD_AFTER.unsigned_abs()),
            ..DhtInfoHashTriageConfig::default()
        };
        let (worker, stats) = DhtInfoHashTriageWorker::with_config(
            requests,
            get_peers,
            scrape,
            questions.clone(),
            questions.clone(),
            questions,
            config,
        );
        for (place, hash) in batch.iter().enumerate() {
            let port = FIRST_PORT + u16::try_from(place)?;
            input
                .send(DhtInfoHashTriageRequest {
                    info_hash: *hash,
                    source_node_addr: SocketAddr::from((Ipv4Addr::new(192, 0, 2, 1), port)),
                })
                .await?;
        }
        drop(input);
        let (mut peers, mut counts) = (Vec::new(), Vec::new());
        let all = async {
            tokio::join!(
                worker.run(std::future::pending()),
                async {
                    while let Some(request) = asks_peers.recv().await {
                        peers.push((request.info_hash, request.source_node_addr));
                    }
                },
                async {
                    while let Some(request) = asks_for_counts.recv().await {
                        counts.push((request.info_hash, request.source_node_addr));
                    }
                },
            )
        };
        let (ended, (), ()) = tokio::time::timeout(TIMEOUT, all).await?;
        ensure!(
            ended == DhtInfoHashTriageWorkerExit::InputClosed,
            "{ended:?}"
        );
        // Each place came from a node of its own, and has to go on with it.
        let places = |sent: Vec<(Id20, SocketAddr)>| {
            let place = |(hash, node): (Id20, SocketAddr)| {
                let place = usize::from(node.port().wrapping_sub(FIRST_PORT));
                ensure!(
                    batch.get(place) == Some(&hash),
                    "{hash:?} goes on with the node of place {place}"
                );
                Ok(place)
            };
            sent.into_iter().map(place).collect::<Result<Vec<_>>>()
        };
        Ok(Outcome {
            peers: places(peers)?,
            counts: places(counts)?,
            left: stats.snapshot(),
        })
    }
}

/// The hash under which the database has a torrent whose other hash is this one.
fn elsewhere(hash: Id20) -> Id20 {
    let elsewhere: [u8; 20] = Sha1::digest(hash.as_bytes()).into();
    elsewhere.into()
}

pub(super) fn hash_of(name: &str) -> Id20 {
    let hash: [u8; 20] = Sha1::digest(name).into();
    hash.into()
}

fn model_hash(hash: Id20) -> InfoHash {
    InfoHash::new(*hash.as_bytes())
}

struct Drive {
    mistake: Mistake,
    world: World,
    /// Each run has hashes of its own, so what others have left behind doesn't matter.
    run: u64,
    last: Option<Outcome>,
}

/// Works in a copy of the database, so that others can use the original.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "started by docs/dev/rust-rewrite/spec/drive-triage.sh"]
async fn drive() {
    let Ok(mistake) = std::env::var(DRIVE) else {
        println!("{DRIVE} is not set, run by spock test");
        return;
    };
    let mistake = match mistake.as_str() {
        "right" => Mistake::None,
        "refuses-everything" => Mistake::RefusesEverything,
        "knows-everything" => Mistake::KnowsEverything,
        "blocked-goes-on" => Mistake::BlockedGoesOn,
        "new-counts-are-old" => Mistake::NewCountsAreOld,
        "a-double-hides-another-hash" => Mistake::ADoubleHidesAnotherHash,
        _ => panic!("unknown mistake {mistake}"),
    };
    let replies = std::env::var_os(REPLIES).expect("the way back to spock");
    let mut replies = std::fs::OpenOptions::new()
        .write(true)
        .open(replies)
        .expect("open the way back to spock");
    let mut drive = Drive {
        mistake,
        world: World::start("triage").await,
        run: 0,
        last: None,
    };
    for line in std::io::stdin().lock().lines() {
        let request: Value = serde_json::from_str(&line.expect("a request")).expect("JSON");
        let taken = match request["op"].as_str() {
            Some("quit") => break,
            Some("reset") => {
                (drive.run, drive.last) = (drive.run + 1, None);
                Ok(true)
            }
            Some("step") if mistake == Mistake::RefusesEverything => Ok(false),
            Some("step") => drive.step(&request).await,
            _ => panic!("unknown request {request}"),
        };
        let reply = match taken {
            Ok(took) => (drive.state().await).map(
                |state| json!({ "outcome": if took { "took" } else { "refused" }, "state": state }),
            ),
            Err(error) => Err(error),
        };
        let reply = reply.unwrap_or_else(|error| json!({ "error": format!("{error:#}") }));
        writeln!(replies, "{reply}").expect("answer spock");
    }
    drive.world.database.drop().await;
}

fn arg<T: serde::de::DeserializeOwned>(request: &Value, at: usize) -> Result<T> {
    let arg = &request["args"][at];
    serde_json::from_value(arg.clone()).with_context(|| format!("argument {at}: {arg}"))
}

impl Drive {
    fn hash(&self, name: &str) -> Id20 {
        hash_of(&format!("{name} of run {}", self.run))
    }

    async fn step(&mut self, request: &Value) -> Result<bool> {
        let action = request["action"].as_str().unwrap_or_default();
        let action = action.rsplit("::").next().unwrap_or_default();
        if action == "a_batch_comes" {
            let names: Vec<String> = arg(request, 0)?;
            let mut batch: Vec<_> = names.iter().map(|name| self.hash(name)).collect();
            if self.mistake == Mistake::ADoubleHidesAnotherHash {
                let is_double = |place: usize| batch[..place].contains(&batch[place]);
                if let Some(double) = (0..batch.len()).find(|place| is_double(*place)) {
                    let first = batch[0];
                    batch[double..].fill(first);
                }
            }
            let (trouble, turned) = (arg(request, 1)?, arg(request, 2)?);
            let outcome = self.world.sort_out(&batch, trouble, turned, self.mistake);
            self.last = Some(outcome.await?);
            return Ok(true);
        }
        let took = self.changes(action, request).await?;
        if took {
            self.last = None;
        }
        Ok(took)
    }

    /// What others do. A step that would change nothing is refused.
    async fn changes(&mut self, action: &str, request: &Value) -> Result<bool> {
        if action == "time_passes" {
            self.world.now += 1;
            return Ok(true);
        }
        let name: String = arg(request, 0)?;
        let hash = self.hash(&name);
        match action {
            "is_saved" => {
                let row: Row = arg(request, 1)?;
                if self.row(hash).await? == Some(row) {
                    return Ok(false);
                }
                self.world.save(hash, &row).await?;
            }
            "is_saved_elsewhere" => {
                if self.is_elsewhere(hash).await? {
                    return Ok(false);
                }
                // Each of the two ways has its own index.
                self.world.save_elsewhere(hash, name == "b").await?;
            }
            "is_blocked" => {
                if self.is_blocked(hash).await? {
                    return Ok(false);
                }
                self.world.block(hash).await?;
            }
            _ => bail!("unknown action {action}"),
        }
        Ok(true)
    }

    async fn state(&self) -> Result<Value> {
        let (mut rows, mut elsewhere, mut blocked) = (Vec::new(), Vec::new(), Vec::new());
        for name in HASHES {
            let hash = self.hash(name);
            if let Some(row) = self.row(hash).await? {
                rows.push(json!([name, row]));
            }
            if self.is_elsewhere(hash).await? {
                elsewhere.push(name);
            }
            if self.is_blocked(hash).await? {
                blocked.push(name);
            }
        }
        let nothing = Outcome {
            peers: Vec::new(),
            counts: Vec::new(),
            left: DhtInfoHashTriageStats::default(),
        };
        let last = self.last.as_ref().unwrap_or(&nothing);
        Ok(json!({
            "rows": rows,
            "elsewhere": elsewhere,
            "blocked": blocked,
            "peers": last.peers,
            "counts": last.counts,
            "left": {
                "double": last.left.input_duplicates_dropped,
                "blocked": last.left.blocked,
                "known": last.left.known,
                "known_elsewhere": last.left.known_other_name,
                "filter_failed": last.left.filter_failure_dropped,
                "filter_lied": last.left.filter_contract_dropped,
                "lookup_failed": last.left.lookup_failure_dropped,
            },
        }))
    }

    /// What the database has under this hash, read without the code of the crawler.
    async fn row(&self, hash: Id20) -> Result<Option<Row>> {
        type Columns = (String, Option<i32>, Option<i32>, Option<i32>, Option<i64>);
        let sql = "SELECT files_status::text, files_count, dht.seeders, dht.leechers, \
                     (extract(epoch FROM dht.updated_at) * 1000000)::bigint \
                   FROM torrents LEFT JOIN \
                     (SELECT * FROM torrents_torrent_sources WHERE source = 'dht') AS dht \
                     USING (info_hash) \
                   WHERE info_hash = $1";
        let row = sqlx::query_as::<_, Columns>(sql).bind(hash.as_bytes().as_slice());
        let row = row.fetch_optional(&self.world.database.pool).await?;
        let Some((files, number, seeders, leechers, counted_at)) = row else {
            return Ok(None);
        };
        let or_none = |value: Option<i64>| value.map_or(Maybe::None, Maybe::Some);
        // The model has one age for all that is old.
        let age = counted_at.map(|moment| (self.world.now - moment).min(OLD_AFTER + 1));
        Ok(Some(Row {
            files: match files.as_str() {
                "no_info" => Files::Nothing,
                "single" => Files::Single,
                "multi" => Files::Several,
                "over_threshold" => Files::TooMany,
                _ => bail!("unknown status {files}"),
            },
            number: or_none(number.map(i64::from)),
            seeders: seeders.is_some(),
            leechers: leechers.is_some(),
            age: or_none(age),
        }))
    }

    async fn is_elsewhere(&self, hash: Id20) -> Result<bool> {
        let sql = "SELECT EXISTS (SELECT FROM torrents WHERE info_hash <> $1 \
                     AND (info_hash_v1 = $1 OR substring(info_hash_v2 FROM 1 FOR 20) = $1))";
        let there = sqlx::query_scalar(sql).bind(hash.as_bytes().as_slice());
        Ok(there.fetch_one(&self.world.database.pool).await?)
    }

    async fn is_blocked(&self, hash: Id20) -> Result<bool> {
        let hash = model_hash(hash);
        let mut connection = self.world.database.pool.acquire().await?;
        let blocked = bitmagnet_blocking::blocked(&mut connection, &[hash]).await?;
        Ok(blocked.contains(&hash))
    }
}
