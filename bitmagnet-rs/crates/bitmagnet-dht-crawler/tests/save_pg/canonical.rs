//! Two names per torrent. One old job has already read the last torrent.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::num::NonZeroUsize;
use std::panic::{resume_unwind, AssertUnwindSafe};
use std::sync::Arc;
use std::time::Duration;

use bitmagnet_dht::dht_scrape_channel_with_capacity;
use bitmagnet_dht_crawler::{
    dht_persist_torrent_channel, DhtPersistTorrentRequest, DhtPersistTorrentWorker,
    DhtPersistTorrentWorkerConfig, DhtPersistTorrentWorkerExit, DhtTorrentPlanConfig,
    PgDhtTorrentBatchWriter, PgDhtTorrentV2Lookup,
};
use bitmagnet_queue::JobVerdict;
use futures::FutureExt as _;
use serde_json::{json, Value};
use sha2::{Digest as _, Sha256};

use super::crawler::{hybrid_info, request, request_as};
use super::database::{hex, Database};
use super::worker;

struct Hybrid {
    n: u8,
    names: [DhtPersistTorrentRequest; 2],
    full: String,
}

impl Hybrid {
    fn new(n: u8) -> Self {
        let path = format!("{n:03}.mkv");
        let files = [(path.as_str(), 4096 + u64::from(n)), ("sub.srt", 512)];
        let raw = hybrid_info(&format!("Episode {n}"), files, n);
        let full = Sha256::digest(&raw);
        let short = full[..20].try_into().unwrap();
        Self {
            n,
            names: [request(&raw), request_as(short, &raw)],
            full: format!("{full:x}"),
        }
    }

    fn key(&self, which: usize) -> String {
        hex(self.names[which].info_hash)
    }

    fn written(&self, version: u8) -> Value {
        let n = self.n;
        let size = 4096 + u64::from(n);
        json!([
            self.key(0),
            self.full,
            format!("Episode {n}"),
            size + 512,
            version,
            [[0, format!("{n:03}.mkv"), size], [1, "sub.srt", 512]],
            [2, size + 512, size],
            [16384, format!("{n:02x}").repeat(20)],
            [["dht", 1]]
        ])
    }
}

fn node(n: u8) -> SocketAddr {
    SocketAddr::from(([192, 0, 2, n], 6_800 + u16::from(n)))
}

async fn save(db: &Database, batch: Vec<DhtPersistTorrentRequest>) -> Vec<(String, SocketAddr)> {
    let (input, requests) = dht_persist_torrent_channel();
    let (scrape, mut output) =
        dht_scrape_channel_with_capacity(NonZeroUsize::new(batch.len()).unwrap());
    let pool = &db.crawler_pool;
    let (worker, stats) = DhtPersistTorrentWorker::with_config(
        requests,
        scrape,
        db.other_names(),
        Arc::new(PgDhtTorrentV2Lookup::new(pool.clone())),
        Arc::new(PgDhtTorrentBatchWriter::new(pool.clone())),
        DhtPersistTorrentWorkerConfig {
            lookup_chunk_limit: NonZeroUsize::new(100).unwrap(),
            plan_config: DhtTorrentPlanConfig {
                save_pieces: true,
                ..Default::default()
            },
            ..Default::default()
        },
    );
    for request in batch {
        input.send(request).await.unwrap();
    }
    drop(input);
    let exit = worker
        .run(bitmagnet_dht_crawler::test_stage_stop(
            std::future::pending(),
        ))
        .await;
    assert_eq!(exit, DhtPersistTorrentWorkerExit::InputClosed);
    let counts = stats.snapshot();
    assert_eq!(counts.dequeued, 104);
    assert_eq!(counts.projected_persisted, 101);
    assert_eq!(counts.planner_primary_dropped, 1);
    assert_eq!(counts.planner_v2_dropped, 2);
    assert_eq!(counts.lookup_failures, 0);
    assert_eq!(counts.writer_calls, 1);
    assert_eq!(counts.writer_successes, 1);
    assert_eq!(counts.writer_halvings, 0);
    assert_eq!(counts.scrape_sent, 101);
    let mut sent = Vec::new();
    while let Ok(item) = output.try_recv() {
        sent.push((hex(item.info_hash), item.source_node_addr));
    }
    sent
}

async fn observe(db: &Database) -> BTreeMap<String, Value> {
    let rows: Vec<(String, Value)> = sqlx::query_as(
        "SELECT encode(t.info_hash, 'hex'), jsonb_build_array(\
           encode(t.info_hash_v1, 'hex'), encode(t.info_hash_v2, 'hex'), t.name, t.size, \
           (SELECT count(*) FROM test_writes w WHERE w.info_hash = t.info_hash), \
           (SELECT jsonb_agg(jsonb_build_array(f.index, f.path, f.size) ORDER BY f.index) \
            FROM torrent_files f WHERE f.info_hash = t.info_hash), \
           (SELECT jsonb_build_array(file_count, total_size, largest_file_size) \
            FROM torrent_file_summary s WHERE s.info_hash = t.info_hash), \
           (SELECT jsonb_build_array(piece_length, encode(pieces, 'hex')) \
            FROM torrent_pieces p WHERE p.info_hash = t.info_hash), \
           (SELECT jsonb_agg(jsonb_build_array(source, seen_count) ORDER BY source) \
            FROM torrents_torrent_sources l WHERE l.info_hash = t.info_hash)) FROM torrents t",
    )
    .fetch_all(&db.pool)
    .await
    .unwrap();
    rows.into_iter().collect()
}

async fn run(db: &Database, first: usize) {
    let mut fresh: Vec<_> = (1..=101).map(Hybrid::new).collect();
    fresh.sort_unstable_by(|a, b| a.full.cmp(&b.full));
    let stored = fresh.pop().unwrap();
    // The full v2 index is not unique. The least stored primary wins even if requested last.
    let low = usize::from(stored.key(0) > stored.key(1));
    let high = 1 - low;
    let last = stored.key(low);
    let other = stored.key(high);
    sqlx::query(
        "INSERT INTO torrents (info_hash, info_hash_v1, info_hash_v2, meta_version, name, size, \
            private, files_status, created_at, updated_at) \
         SELECT decode(k, 'hex'), decode($2, 'hex'), decode($3, 'hex'), 2, 'old', $4, \
            false, 'no_info', now(), now() FROM unnest($1::text[]) AS keys(k)",
    )
    .bind([last.clone(), other.clone()].as_slice())
    .bind(stored.key(0))
    .bind(&stored.full)
    .bind(4608 + i64::from(stored.n))
    .execute(&db.pool)
    .await
    .unwrap();
    assert!(worker::request(db, std::slice::from_ref(&last)).await);
    let old = db.jobs().await.remove(0);
    let running = worker::claim(db, &old.id).await.unwrap();
    assert_eq!(running.read, BTreeMap::from([(last.clone(), 1)]));

    if first == 1 {
        fresh.reverse();
    }
    let names: Vec<_> = fresh.iter().map(|item| item.key(first)).collect();
    let mut batch = vec![stored.names[high].clone()];
    batch.extend(fresh.iter().map(|item| item.names[first].clone()));
    batch.push(fresh[0].names[1 - first].clone());
    batch.push(fresh[0].names[first].clone());
    batch.push(stored.names[low].clone());
    for (request, n) in batch.iter_mut().zip(1..) {
        request.source_node_addr = node(n);
    }
    let sent = save(db, batch).await;
    running.end(JobVerdict::Complete).await;

    let read = db.reconnected().await;
    let mut rows = observe(&read).await;
    assert_eq!(rows.len(), 102);
    assert_eq!(
        rows.remove(&other),
        Some(json!([
            stored.key(0),
            stored.full,
            "old",
            4608 + u64::from(stored.n),
            1,
            null,
            null,
            null,
            null
        ])),
        "leave the larger stored name untouched"
    );
    assert_eq!(rows.remove(&last), Some(stored.written(2)));
    for (name, item) in names.iter().zip(&fresh) {
        assert_eq!(
            rows.remove(name),
            Some(item.written(1)),
            "the files and pieces belong to {name}"
        );
    }
    assert!(rows.is_empty());
    // Node 1 supplied the larger stored name. Nodes 102 and 103 both named the first fresh torrent again.
    let nodes = (2..=101).chain([104]).map(node);
    let expected: Vec<_> = names.iter().chain([&last]).cloned().zip(nodes).collect();
    assert_eq!(
        sent, expected,
        "each scrape keeps the node of the selected request"
    );

    let jobs = read.jobs().await;
    assert_eq!(jobs.len(), 3);
    for (group, version) in [(names.as_slice(), 1), (std::slice::from_ref(&last), 2)] {
        let job = jobs
            .iter()
            .find(|job| job.id != old.id && job.row["payload"] == json!({"InfoHashes": group}))
            .expect("one classifier job for each canonical chunk");
        assert_eq!(job.queue, "process_torrent");
        assert_eq!(job.status, "pending");
        let next = worker::claim(&read, &job.id).await.unwrap();
        assert_eq!(
            next.read,
            group
                .iter()
                .map(|key| (key.clone(), version))
                .collect::<worker::Read>()
        );
        // Read the exact claimed payload through the classifier's snapshot loader.
        // Another name for a hybrid may select no row, or even a different stored row.
        let params: bitmagnet_queue::ProcessTorrentParams =
            serde_json::from_str(&next.payload).expect("the claimed payload");
        let loaded = bitmagnet_processor::load_writer_torrents(&read.pool, &params)
            .await
            .expect("load the job as the classifier does");
        let mut keys: Vec<_> = loaded
            .into_iter()
            .map(|row| {
                assert_eq!(row.loaded.classifier_input.id, row.loaded.info_hash);
                assert_ne!(
                    row.loaded.classifier_input.name, "old",
                    "the classifier must load the updated canonical row"
                );
                row.loaded.info_hash
            })
            .collect();
        keys.sort_unstable();
        let mut expected = group.to_vec();
        expected.sort_unstable();
        assert_eq!(
            keys, expected,
            "the classifier must load each saved key once"
        );
        next.end(JobVerdict::Complete).await;
    }
    // Negative checks: a sibling hash does not select the saved canonical row.
    let unsaved_sibling = bitmagnet_queue::ProcessTorrentParams {
        info_hashes: [
            bitmagnet_queue::ProtocolId::from_hex(&fresh[0].key(1 - first)).expect("sibling key"),
        ]
        .into_iter()
        .collect(),
        ..bitmagnet_queue::ProcessTorrentParams::default()
    };
    let missing = bitmagnet_processor::load_writer_torrents(&read.pool, &unsaved_sibling)
        .await
        .expect("load unsaved sibling key");
    assert!(
        missing.is_empty(),
        "an unsaved hybrid sibling key must not match the saved row"
    );
    let wrong_stored = bitmagnet_queue::ProcessTorrentParams {
        info_hashes: [bitmagnet_queue::ProtocolId::from_hex(&other).expect("other key")]
            .into_iter()
            .collect(),
        ..bitmagnet_queue::ProcessTorrentParams::default()
    };
    let untouched = bitmagnet_processor::load_writer_torrents(&read.pool, &wrong_stored)
        .await
        .expect("load untouched stored sibling key");
    assert_eq!(untouched.len(), 1);
    assert_eq!(untouched[0].loaded.info_hash, other);
    assert_eq!(
        untouched[0].loaded.classifier_input.name, "old",
        "the untouched sibling key selects the old row, not the updated canonical row"
    );
    let done = read.jobs().await;
    assert_eq!(done.len(), 3);
    assert!(done.iter().all(|job| job.status == "processed"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL"]
async fn both_orders_keep_the_rows_and_jobs_of_each_canonical_name() {
    for first in [0, 1] {
        let db = Database::copy("canonical").await;
        let saved = AssertUnwindSafe(async {
            tokio::time::timeout(Duration::from_secs(60), run(&db, first))
                .await
                .expect("finish both chunks");
        })
        .catch_unwind()
        .await;
        let dropped = AssertUnwindSafe(db.drop()).catch_unwind().await;
        saved.unwrap_or_else(|panic| resume_unwind(panic));
        dropped.unwrap_or_else(|panic| resume_unwind(panic));
    }
}
