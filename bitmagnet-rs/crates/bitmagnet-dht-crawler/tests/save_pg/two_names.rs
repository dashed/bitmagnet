//! Takes the steps that `spock test` picks from
//! `docs/dev/rust-rewrite/spec/torrent_two_names.spock`, with the real triage, the real
//! save and the real list of blocked hashes. `drive-two-names-rust.sh` starts it.
//!
//! After each step it reads from PostgreSQL which torrents are saved, and asks the filter
//! which hashes are blocked. The driver itself is the nodes that name hashes, the peers
//! that have every torrent, and somebody who deletes torrents.

use std::collections::{BTreeMap, HashSet};
use std::io::{BufRead as _, Write as _};
use std::net::{Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{bail, ensure, Context as _, Result};
use async_trait::async_trait;
use bitmagnet_blocking::{delete_and_block, Doomed};
use bitmagnet_db::{PgPool, Reader, SaveError};
use bitmagnet_dht::{
    dht_get_peers_channel, dht_info_hash_triage_channel, dht_scrape_channel,
    DhtInfoHashTriageRequest,
};
use bitmagnet_dht_crawler::{
    dht_persist_torrent_channel, DhtBatchWriter, DhtInfoHashTriageWorker, DhtLookupError,
    DhtOtherNameBlocker, DhtOtherNameMarker, DhtPersistTorrentRequest, DhtPersistTorrentWorker,
    DhtPersistTorrentWorkerConfig, DhtPersistTorrentWorkerExit, DhtPersistTorrentWorkerStatsHandle,
    DhtTorrentTriageLookup, DhtTorrentTriageRow, DhtTorrentWrite, PgBlockedTorrents,
    PgDhtTorrentBatchWriter, PgDhtTorrentTriageLookup, PgDhtTorrentV2Lookup,
};
use bitmagnet_metainfo::CheckedInfo;
use bitmagnet_model::InfoHash;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha1::{Digest as _, Sha1};
use sha2::Sha256;
use sqlx::postgres::PgPoolOptions;
use sqlx::Row as _;

use super::blocked::save_row;
use super::database::{hex, Database};

const DRIVE: &str = "SPOCK_DRIVE_TWO_NAMES";
const REPLIES: &str = "SPOCK_DRIVE_REPLIES";
const TIMEOUT: Duration = Duration::from_secs(60);
const SOURCE: (Ipv4Addr, u16) = (Ipv4Addr::new(192, 0, 2, 1), 6_881);
const TORRENTS: [&str; 2] = ["a", "b"];

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
enum Name {
    One,
    Other,
}

/// The model's struct of that name.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
struct Hash {
    torrent: String,
    name: Name,
}

/// How the driven system is broken on purpose.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Mistake {
    None,
    RefusesEverything,
    TriageKnowsOneName,
    SaveAsksAboutOneName,
    BlocksAlthoughThereIsARow,
}

/// The real writer, but it hears of the other hashes only after the save. So it doesn't ask about them.
struct AsksAboutOneName {
    crawler: PgPool,
    /// Only the planted mistake changes a saved identity.
    fixture: PgPool,
}

#[async_trait]
impl DhtBatchWriter<DhtTorrentWrite> for AsksAboutOneName {
    async fn write_batch(&self, torrents: &[DhtTorrentWrite]) -> Result<Vec<InfoHash>, SaveError> {
        // Use the valid single-version identity of the primary hash. Without one the writer
        // would refuse the torrent before it asked the filter, a different failure.
        let with_one_name = |torrent: &DhtTorrentWrite| {
            let mut single = torrent.clone();
            if single.info_hash_v1 == Some(single.info_hash) {
                single.meta_version = 1;
                single.info_hash_v2 = None;
            } else {
                single.info_hash_v1 = None;
            }
            single
        };
        let batch: Vec<_> = torrents.iter().map(with_one_name).collect();
        let left_out = PgDhtTorrentBatchWriter::new(self.crawler.clone())
            .write_batch(&batch)
            .await
            .expect("save under the primary hash alone");
        for torrent in torrents {
            if left_out.contains(&torrent.info_hash) {
                continue;
            }
            let sql =
                "UPDATE torrents SET info_hash_v1 = $2, info_hash_v2 = $3, meta_version = $4 \
                       WHERE info_hash = $1";
            let restored = sqlx::query(sql)
                .bind(torrent.info_hash.as_bytes().as_slice())
                .bind(torrent.info_hash_v1.map(|hash| hash.as_bytes().to_vec()))
                .bind(torrent.info_hash_v2.map(|hash| hash.to_vec()))
                .bind(i16::try_from(torrent.meta_version).expect("a version"))
                .execute(&self.fixture)
                .await
                .expect("say the other hashes");
            assert_eq!(restored.rows_affected(), 1);
        }
        Ok(left_out)
    }

    async fn can_save(&self) -> bool {
        PgDhtTorrentBatchWriter::new(self.crawler.clone())
            .can_save()
            .await
    }
}

/// The real lookup, but it doesn't know that a torrent can have another hash.
struct KnowsOneName(PgDhtTorrentTriageLookup);

#[async_trait]
impl DhtTorrentTriageLookup for KnowsOneName {
    async fn lookup(
        &self,
        info_hashes: &[InfoHash],
    ) -> Result<Vec<DhtTorrentTriageRow>, DhtLookupError> {
        self.0.lookup(info_hashes).await
    }

    async fn saved_under_other_hash(
        &self,
        _: &[InfoHash],
    ) -> Result<HashSet<InfoHash>, DhtLookupError> {
        Ok(HashSet::new())
    }
}

fn model_hash(hash: InfoHash) -> InfoHash {
    InfoHash::from_slice(hash.as_bytes()).expect("20 bytes")
}

/// For the deliberately broken driver only. A stale lookup alone can no longer
/// cause a deletion, so also give that driver the former direct operation.
struct DeletesInstead(PgPool);

#[async_trait]
impl DhtOtherNameMarker for DeletesInstead {
    async fn mark_if_absent(
        &self,
        requested: InfoHash,
        _: InfoHash,
    ) -> Result<bool, Box<dyn std::error::Error + Send + Sync>> {
        delete_and_block(&self.0, Doomed::CrawlerBlock(&[model_hash(requested)])).await?;
        Ok(true)
    }
}

/// Another writer commits after the real lookup has taken its answer.
struct SavedMeanwhile {
    lookup: PgDhtTorrentTriageLookup,
    writer: PgPool,
    under: InfoHash,
}

#[async_trait]
impl DhtTorrentTriageLookup for SavedMeanwhile {
    async fn lookup(
        &self,
        info_hashes: &[InfoHash],
    ) -> Result<Vec<DhtTorrentTriageRow>, DhtLookupError> {
        assert!(info_hashes.contains(&self.under));
        let rows = self.lookup.lookup(info_hashes).await?;
        assert!(rows.is_empty());
        save_row(&self.writer, self.under)
            .await
            .expect("save in the gap");
        Ok(rows)
    }

    async fn saved_under_other_hash(
        &self,
        _: &[InfoHash],
    ) -> Result<HashSet<InfoHash>, DhtLookupError> {
        unreachable!("only the earlier lookup uses this adapter")
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL"]
async fn a_second_mark_preserves_a_row_saved_after_the_lookup() -> Result<()> {
    let mut drive = Drive::start(Mistake::None).await;
    for (requested, other) in [(Name::One, Name::Other), (Name::Other, Name::One)] {
        for saved in [requested, other] {
            drive.reset();
            let database = &drive.database;
            database.empty().await;
            let hash = |name| Hash {
                torrent: TORRENTS[0].to_owned(),
                name,
            };
            let request = drive.torrent(&hash(requested));
            let blocked = hash(other);
            let under = drive.id(&hash(saved));
            let pool = &database.crawler_pool;
            delete_and_block(pool, Doomed::AskedFor(&[model_hash(drive.id(&blocked))])).await?;
            let earlier = SavedMeanwhile {
                lookup: PgDhtTorrentTriageLookup::new(pool.clone()),
                writer: database.pool.clone(),
                under,
            };
            let other_names = DhtOtherNameBlocker::new(
                Arc::new(PgBlockedTorrents::new(pool.clone())),
                Arc::new(earlier),
            );
            let (worker, stats) = drive.worker_with(pool, vec![request], other_names).await?;
            let exit = tokio::time::timeout(
                TIMEOUT,
                worker.run(bitmagnet_dht_crawler::test_stage_stop(
                    std::future::pending(),
                )),
            )
            .await?;
            assert_eq!(exit, DhtPersistTorrentWorkerExit::InputClosed);
            let stats = stats.snapshot();
            assert_eq!(stats.blocked_dropped, 1);
            assert_eq!(stats.projected_persisted, 0);
            assert_eq!(stats.scrape_sent, 0);

            let rows = database.torrents().await;
            assert_eq!(rows.len(), 1, "the later row must survive");
            assert_eq!(rows[&hex(under)].version, 1);
            assert_eq!(
                drive.blocked().await?,
                [blocked],
                "no second mark beside a row"
            );
            let audited: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM public.deleted_torrents WHERE info_hash = $1",
            )
            .bind(under.as_bytes().as_slice())
            .fetch_one(&database.pool)
            .await?;
            assert_eq!(audited, 0);
            assert!(database.jobs().await.is_empty());
        }
    }
    drive.database.drop().await;
    Ok(())
}

struct Drive {
    mistake: Mistake,
    database: Database,
    /// Nothing is ever saved here.
    empty: Option<Database>,
    /// Where a save ends that finds no database.
    gone: PgPool,
    /// Each run has torrents of its own, so what others have left behind doesn't matter.
    run: u64,
    waiting: Vec<Hash>,
}

/// For each batch the triage uses the v1 and v2 indexes (never a sequential scan of the table)
/// across both small and large batch sizes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL"]
async fn the_triage_finds_the_other_hash_with_the_indexes() {
    let database = Database::copy("other_hash").await;
    // Large enough that a 1,000-hash batch is a small slice of the table, and few rows carry v2.
    let (saved, with_v2) = (250_000, 500);
    sqlx::query(
        "INSERT INTO torrents (info_hash, info_hash_v1, info_hash_v2, name, size, private, \
           files_status, created_at, updated_at) \
         SELECT hash, hash, CASE WHEN i % $2 = 0 THEN sha256(('v2' || i)::bytea) END, \
           'torrent ' || i, i, false, 'single', now(), now() \
         FROM generate_series(1, $1) AS i, \
           LATERAL (SELECT substring(sha256(i::text::bytea) FROM 1 FOR 20) AS hash)",
    )
    .bind(saved)
    .bind(with_v2)
    .execute(&database.pool)
    .await
    .expect("save them");
    // One connection, since each counts for itself what it has read until it says so.
    let options = PgPoolOptions::new().max_connections(1);
    let pool = options
        .connect_with(database.crawler_options.clone())
        .await
        .expect("connect");
    // Populate both planner statistics and the visibility map so Index Only Scan needs no heap fetches.
    sqlx::raw_sql("VACUUM ANALYZE torrents")
        .execute(&database.pool)
        .await
        .expect("look at the table");
    let reads = || async {
        sqlx::raw_sql("SELECT pg_stat_force_next_flush()")
            .execute(&pool)
            .await
            .expect("say what was read");
        let sql = "SELECT seq_scan, (SELECT array_agg(idx_scan ORDER BY indexrelname) \
                     FROM pg_stat_user_indexes \
                     WHERE indexrelname IN ('torrents_info_hash_v1_idx', 'torrents_info_hash_v2_idx')) \
                   FROM pg_stat_user_tables WHERE relname = 'torrents'";
        let row = sqlx::query_as::<_, (i64, Vec<i64>)>(sql);
        row.fetch_one(&pool).await.expect("what was read")
    };
    let v1 = |i: i32| InfoHash::from_slice(&Sha256::digest(i.to_string())[..20]).expect("20 bytes");
    let v2 =
        |i: i32| InfoHash::from_slice(&Sha256::digest(format!("v2{i}"))[..20]).expect("20 bytes");
    let lookup = PgDhtTorrentTriageLookup::new(pool.clone());

    for missing in [8_i32, 998_i32] {
        // Nobody has the first `missing` hashes; the last two match v1 and v2 respectively.
        let mut hashes: Vec<_> = (saved + 1..=saved + missing).map(v1).collect();
        hashes.extend([v1(7), v2(with_v2)]);
        let batch_len = i64::try_from(hashes.len()).expect("batch length");

        let (tables, indexes) = reads().await;
        let found = lookup.saved_under_other_hash(&hashes).await;
        let (tables_then, indexes_then) = reads().await;
        assert_eq!(found.expect("an answer"), [v1(7), v2(with_v2)].into());
        assert_eq!(tables_then, tables, "it has read the whole table");
        let by_index: Vec<_> = indexes_then
            .iter()
            .zip(indexes)
            .map(|(after, before)| after - before)
            .collect();
        // `info_hash_v1 = ANY($1::bytea[])` uses `torrents_info_hash_v1_idx` via ScalarArrayOp
        // (PG 16 counts one `idx_scan` per array element; PG 17+ counts fewer via primitive SAOP);
        // the v2 prefix branch probes `torrents_info_hash_v2_idx` once per asked hash.
        assert!(
            (1..=batch_len).contains(&by_index[0]),
            "expected v1 index scans in 1..={batch_len}, got {by_index:?}"
        );
        assert_eq!(
            by_index[1], batch_len,
            "expected {batch_len} v2 index scans, got {by_index:?}"
        );
    }

    pool.close().await;
    database.drop().await;
}

/// Covers NULL `info_hash_v1`/`info_hash_v2`, duplicate inputs, and v1-only, v2-only, and hybrid rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL"]
async fn saved_under_other_hash_handles_nulls_duplicates_and_all_versions() {
    let database = Database::copy("other_hash_versions").await;
    let hash20 = |tag: &str| InfoHash::from_slice(&Sha256::digest(tag)[..20]).expect("20 bytes");
    let hash32 = |tag: &str| Sha256::digest(tag).to_vec();

    // v1-only row: info_hash_v2 is NULL
    let v1_only = hash20("v1-only");
    // pure v2 row: info_hash_v1 is NULL
    let v2_only_full = hash32("v2-only");
    let v2_only = InfoHash::from_slice(&v2_only_full[..20]).expect("20 bytes");
    // hybrid saved under v1, asked under v2
    let hybrid_a_v1 = hash20("hybrid-a-v1");
    let hybrid_a_v2_full = hash32("hybrid-a-v2");
    let hybrid_a_v2 = InfoHash::from_slice(&hybrid_a_v2_full[..20]).expect("20 bytes");
    // hybrid saved under v2, asked under v1
    let hybrid_b_v1 = hash20("hybrid-b-v1");
    let hybrid_b_v2_full = hash32("hybrid-b-v2");
    let hybrid_b_v2 = InfoHash::from_slice(&hybrid_b_v2_full[..20]).expect("20 bytes");
    // unknown hash (absent from both columns)
    let unknown = hash20("unknown");

    for (pk, v1, v2, version, name) in [
        (v1_only, Some(v1_only), None, 1_i16, "v1 only"),
        (
            v2_only,
            None,
            Some(v2_only_full.as_slice()),
            2_i16,
            "v2 only",
        ),
        (
            hybrid_a_v1,
            Some(hybrid_a_v1),
            Some(hybrid_a_v2_full.as_slice()),
            3_i16,
            "hybrid a",
        ),
        (
            hybrid_b_v2,
            Some(hybrid_b_v1),
            Some(hybrid_b_v2_full.as_slice()),
            3_i16,
            "hybrid b",
        ),
    ] {
        sqlx::query(
            "INSERT INTO torrents (info_hash, info_hash_v1, info_hash_v2, meta_version, \
               name, size, private, files_status, created_at, updated_at) \
             VALUES ($1, $2, $3, $4, $5, 1, false, 'single', now(), now())",
        )
        .bind(pk.as_bytes().as_slice())
        .bind(v1.map(|h| h.as_bytes().to_vec()))
        .bind(v2)
        .bind(version)
        .bind(name)
        .execute(&database.pool)
        .await
        .expect("insert torrent");
    }

    let lookup = PgDhtTorrentTriageLookup::new(database.crawler_pool.clone());
    // Include duplicates and hashes hitting each branch (as well as unknown).
    let asked = vec![
        v1_only,
        v1_only,
        v2_only,
        hybrid_a_v2,
        hybrid_a_v2,
        hybrid_b_v1,
        hybrid_b_v1,
        unknown,
        unknown,
    ];
    let found = lookup
        .saved_under_other_hash(&asked)
        .await
        .expect("an answer");
    assert_eq!(found, [v1_only, v2_only, hybrid_a_v2, hybrid_b_v1].into());

    database.drop().await;
}

/// Works in a copy of the database, so that others can use the original.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "started by docs/dev/rust-rewrite/spec/drive-two-names-rust.sh"]
async fn drive() {
    let Ok(mistake) = std::env::var(DRIVE) else {
        println!("{DRIVE} is not set, run by spock test");
        return;
    };
    let mistake = match mistake.as_str() {
        "right" => Mistake::None,
        "refuses-everything" => Mistake::RefusesEverything,
        "the-triage-knows-one-name" => Mistake::TriageKnowsOneName,
        "the-save-asks-about-one-name" => Mistake::SaveAsksAboutOneName,
        "blocks-although-there-is-a-row" => Mistake::BlocksAlthoughThereIsARow,
        _ => panic!("unknown mistake {mistake}"),
    };
    let replies = std::env::var_os(REPLIES).expect("the way back to spock");
    let mut replies = std::fs::OpenOptions::new()
        .write(true)
        .open(replies)
        .expect("open the way back to spock");
    let mut drive = Drive::start(mistake).await;
    for line in std::io::stdin().lock().lines() {
        let request: Value = serde_json::from_str(&line.expect("a request")).expect("JSON");
        let taken = match request["op"].as_str() {
            Some("quit") => break,
            Some("reset") => {
                drive.reset();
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
    if let Some(empty) = drive.empty {
        empty.drop().await;
    }
    drive.database.drop().await;
}

impl Drive {
    async fn start(mistake: Mistake) -> Self {
        let database = Database::copy("two_names").await;
        let gone = PgPool::connect_lazy_with(database.crawler_options.clone());
        gone.close().await;
        let empty = match mistake {
            Mistake::BlocksAlthoughThereIsARow => Some(Database::copy("two_names_empty").await),
            _ => None,
        };
        Self {
            mistake,
            empty,
            gone,
            run: 0,
            database,
            waiting: Vec::new(),
        }
    }

    fn reset(&mut self) {
        self.run += 1;
        self.waiting.clear();
    }

    async fn step(&mut self, request: &Value) -> Result<bool> {
        let args = &request["args"];
        let hash = |arg: usize| -> Result<Hash> {
            serde_json::from_value(args[arg].clone()).context("a hash")
        };
        let name = |arg: usize| -> Result<Name> {
            serde_json::from_value(args[arg].clone()).context("a name")
        };
        let torrent = || args[0].as_str().map(str::to_owned).context("a torrent");
        let action = request["action"].as_str().unwrap_or_default();
        match action.rsplit("::").next().unwrap_or_default() {
            "hears_of" => {
                let (torrent, name) = (torrent()?, name(1)?);
                self.hears_of(Hash { torrent, name }).await
            }
            "saves" => self.saves(name(0)?).await,
            "fails_to_save" => {
                if self.waiting.is_empty() {
                    return Ok(false);
                }
                let batch = self.take_batch(Name::One);
                self.loses(batch).await?;
                Ok(true)
            }
            "misses_files" => {
                let sql = "UPDATE torrents SET files_status = 'no_info' \
                           WHERE info_hash = $1 AND files_status <> 'no_info'";
                self.changes(sql, &hash(0)?).await
            }
            "is_deleted" => {
                let blocks = args[1].as_bool().context("whether it blocks")?;
                self.is_deleted(&torrent()?, blocks).await
            }
            "filter_is_wrong_about" => {
                let hash = hash(0)?;
                let is_new = !self.blocked().await?.contains(&hash);
                if is_new {
                    self.filter_takes_for_blocked(self.id(&hash)).await?;
                }
                Ok(is_new)
            }
            // The process ends without a farewell. A stage keeps nothing else in memory.
            "starts_again" => {
                self.waiting.clear();
                Ok(true)
            }
            _ => bail!("unknown action {action}"),
        }
    }

    async fn changes(&self, sql: &'static str, hash: &Hash) -> Result<bool> {
        let hash = self.id(hash);
        let query = sqlx::query(sql).bind(hash.as_bytes().as_slice());
        Ok(query.execute(&self.database.pool).await?.rows_affected() > 0)
    }

    /// The filter gets the hash as if it were blocked, but a torrent that has it stays: while it is
    /// blocked, another table is in the place of the torrents.
    async fn filter_takes_for_blocked(&self, hash: InfoHash) -> Result<()> {
        let pool = &self.database.pool;
        sqlx::raw_sql(
            "BEGIN; ALTER TABLE public.torrents RENAME TO torrents_hidden; \
             CREATE TABLE public.torrents (info_hash bytea); COMMIT",
        )
        .execute(pool)
        .await?;
        delete_and_block(
            &self.database.crawler_pool,
            Doomed::CrawlerBlock(&[model_hash(hash)]),
        )
        .await?;
        sqlx::raw_sql(
            "BEGIN; DROP TABLE public.torrents; \
             ALTER TABLE public.torrents_hidden RENAME TO torrents; COMMIT",
        )
        .execute(pool)
        .await?;
        Ok(())
    }

    /// The triage gets a batch of one hash, and ends.
    async fn hears_of(&mut self, hash: Hash) -> Result<bool> {
        if self.waiting.contains(&hash) {
            return Ok(false);
        }
        let crawler = &self.database.crawler_pool;
        let (input, requests) = dht_info_hash_triage_channel(1.try_into()?);
        let (get_peers, mut asked_for) = dht_get_peers_channel();
        let (scrape, _scrapes) = dht_scrape_channel();
        let filter = Arc::new(PgBlockedTorrents::new(crawler.clone()));
        let lookup = PgDhtTorrentTriageLookup::new(crawler.clone());
        let lookup: Arc<dyn DhtTorrentTriageLookup> = match self.mistake {
            Mistake::TriageKnowsOneName => Arc::new(KnowsOneName(lookup)),
            _ => Arc::new(lookup),
        };
        let (worker, _stats) =
            DhtInfoHashTriageWorker::new(requests, get_peers, scrape, filter, lookup);
        let request = DhtInfoHashTriageRequest {
            info_hash: self.id(&hash),
            source_node_addr: SOURCE.into(),
        };
        input.send(request).await?;
        drop(input);
        tokio::time::timeout(
            TIMEOUT,
            worker.run(bitmagnet_dht_crawler::test_stage_stop(
                std::future::pending(),
            )),
        )
        .await?;
        if asked_for.try_recv().is_ok() {
            self.waiting.push(hash);
        }
        Ok(true)
    }

    async fn saves(&mut self, first: Name) -> Result<bool> {
        if self.waiting.is_empty() {
            return Ok(false);
        }
        let batch = self.take_batch(first);
        self.save(batch).await?;
        Ok(true)
    }

    /// All that waits. If a torrent is there under both names, this one comes first.
    fn take_batch(&mut self, first: Name) -> Vec<DhtPersistTorrentRequest> {
        let mut waiting = std::mem::take(&mut self.waiting);
        waiting.sort_by_key(|hash| hash.name != first);
        let batch = waiting.iter().map(|hash| self.torrent(hash));
        batch.collect()
    }

    /// The save gets one batch, and ends.
    async fn save(&self, batch: Vec<DhtPersistTorrentRequest>) -> Result<()> {
        let (worker, _) = self.worker(&self.database.crawler_pool, batch).await?;
        let exit = tokio::time::timeout(
            TIMEOUT,
            worker.run(bitmagnet_dht_crawler::test_stage_stop(
                std::future::pending(),
            )),
        )
        .await?;
        ensure!(exit == DhtPersistTorrentWorkerExit::InputClosed, "{exit:?}");
        Ok(())
    }

    /// The database is gone, so the batch waits for it. Then the process ends, and the batch with it. A
    /// batch that the database doesn't refuse is lost in no other way.
    async fn loses(&self, batch: Vec<DhtPersistTorrentRequest>) -> Result<()> {
        let (worker, stats) = self.worker(&self.gone, batch).await?;
        let it_waits = async move {
            while stats.snapshot().not_saving_for.is_none() {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        };
        let exit = tokio::time::timeout(
            TIMEOUT,
            worker.run(bitmagnet_dht_crawler::test_stage_stop(it_waits)),
        )
        .await?;
        ensure!(
            exit != DhtPersistTorrentWorkerExit::InputClosed,
            "nothing was lost"
        );
        Ok(())
    }

    /// The stage that saves, with one batch in its queue, and nobody who sends another one.
    async fn worker(
        &self,
        pool: &PgPool,
        batch: Vec<DhtPersistTorrentRequest>,
    ) -> Result<(DhtPersistTorrentWorker, DhtPersistTorrentWorkerStatsHandle)> {
        let saved_in = self
            .empty
            .as_ref()
            .map_or(pool, |empty| &empty.crawler_pool);
        let marker: Arc<dyn DhtOtherNameMarker> = match self.mistake {
            Mistake::BlocksAlthoughThereIsARow => Arc::new(DeletesInstead(pool.clone())),
            _ => Arc::new(PgBlockedTorrents::new(pool.clone())),
        };
        let other_names = DhtOtherNameBlocker::new(
            marker,
            Arc::new(PgDhtTorrentTriageLookup::new(saved_in.clone())),
        );
        self.worker_with(pool, batch, other_names).await
    }

    async fn worker_with(
        &self,
        pool: &PgPool,
        batch: Vec<DhtPersistTorrentRequest>,
        other_names: DhtOtherNameBlocker,
    ) -> Result<(DhtPersistTorrentWorker, DhtPersistTorrentWorkerStatsHandle)> {
        let writer: Arc<dyn DhtBatchWriter<DhtTorrentWrite>> = match self.mistake {
            Mistake::SaveAsksAboutOneName => Arc::new(AsksAboutOneName {
                crawler: pool.clone(),
                fixture: self.database.pool.clone(),
            }),
            _ => Arc::new(PgDhtTorrentBatchWriter::new(pool.clone())),
        };
        let (input, requests) = dht_persist_torrent_channel();
        let (scrape, _scrapes) = dht_scrape_channel();
        let worker = DhtPersistTorrentWorker::with_config(
            requests,
            scrape,
            other_names,
            Arc::new(PgDhtTorrentV2Lookup::new(pool.clone())),
            writer,
            DhtPersistTorrentWorkerConfig {
                pause: Duration::ZERO,
                ..DhtPersistTorrentWorkerConfig::default()
            },
        );
        for torrent in batch {
            input.send(torrent).await?;
        }
        Ok(worker)
    }

    async fn is_deleted(&mut self, torrent: &str, blocks: bool) -> Result<bool> {
        let rows = self.rows().await?;
        let rows: Vec<_> = rows.keys().filter(|row| row.torrent == torrent).collect();
        if rows.is_empty() {
            return Ok(false);
        }
        if !blocks {
            for row in rows {
                self.changes("DELETE FROM torrents WHERE info_hash = $1", row)
                    .await?;
            }
            return Ok(true);
        }
        let hashes: Vec<_> = rows.iter().map(|row| model_hash(self.id(row))).collect();
        // As the crawler, since the filter belongs to whoever makes it.
        delete_and_block(&self.database.crawler_pool, Doomed::CrawlerBlock(&hashes)).await?;
        Ok(true)
    }

    async fn state(&self) -> Result<Value> {
        let rows = self.rows().await?;
        let incomplete = rows.iter().filter(|(_, status)| *status == "no_info");
        let incomplete: Vec<_> = incomplete.map(|(row, _)| row).collect();
        Ok(json!({
            "rows": rows.keys().collect::<Vec<_>>(),
            "incomplete": incomplete,
            "waiting": self.waiting,
            "blocked": self.blocked().await?,
            "blocked_in_memory": [],
            "remembered": [],
        }))
    }

    /// The torrents that are saved, and the status of their files.
    async fn rows(&self) -> Result<BTreeMap<Hash, String>> {
        let mut rows = BTreeMap::new();
        for hash in all() {
            let sql = "SELECT files_status::text FROM torrents WHERE info_hash = $1";
            let id = self.id(&hash);
            let row = sqlx::query(sql).bind(id.as_bytes().as_slice());
            if let Some(row) = row.fetch_optional(&self.database.pool).await? {
                rows.insert(hash, row.try_get(0)?);
            }
        }
        Ok(rows)
    }

    /// The hashes that are blocked for every process.
    async fn blocked(&self) -> Result<Vec<Hash>> {
        let hashes: Vec<_> = all().map(|hash| model_hash(self.id(&hash))).collect();
        let soon = tokio::time::Instant::now() + Duration::from_secs(60);
        let reader = Reader::until(&self.database.pool, soon);
        let blocked = bitmagnet_blocking::blocked(reader, &hashes).await?;
        Ok(all()
            .filter(|hash| blocked.contains(&model_hash(self.id(hash))))
            .collect())
    }

    fn id(&self, hash: &Hash) -> InfoHash {
        let raw = self.info(&hash.torrent);
        match hash.name {
            Name::One => {
                let v1: [u8; 20] = Sha1::digest(raw).into();
                v1.into()
            }
            Name::Other => InfoHash::from_slice(&Sha256::digest(raw)[..20]).expect("20 bytes"),
        }
    }

    fn torrent(&self, hash: &Hash) -> DhtPersistTorrentRequest {
        let (info_hash, raw) = (self.id(hash), self.info(&hash.torrent));
        let info = CheckedInfo::new(*info_hash.as_bytes(), raw.as_bytes());
        DhtPersistTorrentRequest {
            info_hash,
            source_node_addr: SocketAddr::from(SOURCE),
            meta_info: Arc::new(info.and_then(CheckedInfo::admit).expect("a hybrid").into()),
        }
    }

    /// A torrent of versions 1 and 2, with one file.
    fn info(&self, torrent: &str) -> String {
        let name = format!("{torrent} of run {}", self.run);
        let (name, root, piece) = (
            format!("{}:{name}", name.len()),
            "r".repeat(32),
            "p".repeat(20),
        );
        format!(
            "d9:file treed{name}d0:d6:lengthi1024e11:pieces root32:{root}eee6:lengthi1024e\
             12:meta versioni2e4:name{name}12:piece lengthi16384e6:pieces20:{piece}e"
        )
    }
}

/// All hashes of the model.
fn all() -> impl Iterator<Item = Hash> {
    TORRENTS.into_iter().flat_map(|torrent| {
        [Name::One, Name::Other].map(|name| Hash {
            torrent: torrent.to_owned(),
            name,
        })
    })
}
