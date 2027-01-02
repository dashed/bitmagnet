//! Live PostgreSQL durability tests for dual-write vs blob-only crawler writes (#800).
//!
//! Exercises fresh and replacement blob encoder failures, JSONB vs fallback reader agreement,
//! unaffected batch member isolation, prior-state preservation, rollback/lost-reply/retry/stop,
//! concurrent replacement, threshold changes, duplicate paths, old-binary startup rejection,
//! and end-to-end save + classify + search + open when `public.torrent_files` is absent.

use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use bitmagnet_db::{check_rights, SaveError};
use bitmagnet_dht::{dht_scrape_channel, InfoHash};
use bitmagnet_dht_crawler::{
    dht_persist_torrent_channel, BlobEncoderHook, DhtBatchWriter, DhtPersistTorrentRequest,
    DhtPersistTorrentWorker, DhtPersistTorrentWorkerConfig, DhtPersistTorrentWorkerExit,
    DhtTorrentPlanConfig, DhtTorrentWrite, FileListWriteMode, PgDhtTorrentBatchWriter,
    PgDhtTorrentV2Lookup, PgSaveLimits,
};
use bitmagnet_model::{deserialize_files, serialize_files, BlobFile};
use bitmagnet_queue::JobVerdict;
use serde_json::Value;
use sqlx::{AssertSqlSafe, Row as _};
use tokio::sync::oneshot;

use super::commit_proxy::{CommitProxy, Fate};
use super::crawler::{hashes, hybrid_info, pool_through, request, server};
use super::database::{in_copy, Database};
use super::worker;

const DUAL_WRITE_ROLE: &str = include_str!("../../../../../testdata/roles/dht_crawler.sql");
const BLOB_ONLY_ROLE: &str =
    include_str!("../../../../../testdata/roles/dht_crawler_blob_only.sql");
const TIMEOUT: Duration = Duration::from_secs(60);

fn append_bytes(output: &mut Vec<u8>, value: &[u8]) {
    output.extend_from_slice(value.len().to_string().as_bytes());
    output.push(b':');
    output.extend_from_slice(value);
}

fn multi_file_request(name: &str, files: &[(&str, u64)], piece: u8) -> DhtPersistTorrentRequest {
    let mut raw = b"d5:filesl".to_vec();
    for (path, size) in files {
        raw.extend_from_slice(b"d6:lengthi");
        raw.extend_from_slice(size.to_string().as_bytes());
        raw.extend_from_slice(b"e4:pathl");
        for part in path.split('/') {
            append_bytes(&mut raw, part.as_bytes());
        }
        raw.extend_from_slice(b"ee");
    }
    raw.extend_from_slice(b"e4:name");
    append_bytes(&mut raw, name.as_bytes());
    raw.extend_from_slice(b"12:piece lengthi16384e6:pieces20:");
    raw.extend_from_slice(&[piece; 20]);
    raw.push(b'e');
    request(&raw)
}

async fn run_worker_batch(
    database: &Database,
    batch: &[DhtPersistTorrentRequest],
    plan_config: DhtTorrentPlanConfig,
    writer: Arc<bitmagnet_dht_crawler::DhtTorrentBatchWriter>,
    encoder: Option<BlobEncoderHook>,
) -> (
    bitmagnet_dht_crawler::DhtPersistTorrentWorkerStats,
    Vec<InfoHash>,
) {
    let (input, requests) = dht_persist_torrent_channel();
    let (scrape, mut scrapes) = dht_scrape_channel();
    let (mut worker, stats) = DhtPersistTorrentWorker::with_config(
        requests,
        scrape,
        database.other_names(),
        Arc::new(PgDhtTorrentV2Lookup::new(database.crawler_pool.clone())),
        writer,
        DhtPersistTorrentWorkerConfig {
            batch_limit: NonZeroUsize::new(batch.len().max(1)).expect("nonzero"),
            batch_interval: Duration::from_secs(3_600),
            pause: Duration::from_millis(1),
            plan_config,
            ..DhtPersistTorrentWorkerConfig::default()
        },
    );
    if let Some(encoder) = encoder {
        worker = worker.with_blob_encoder(encoder);
    }
    for req in batch {
        input.send(req.clone()).await.expect("send request");
    }
    drop(input);
    let exit = tokio::time::timeout(
        TIMEOUT,
        worker.run(bitmagnet_dht_crawler::test_stage_stop(
            std::future::pending(),
        )),
    )
    .await
    .expect("worker finishes");
    assert_eq!(exit, DhtPersistTorrentWorkerExit::InputClosed);
    let mut scraped = Vec::new();
    while let Ok(item) = scrapes.try_recv() {
        scraped.push(item.info_hash);
    }
    (stats.snapshot(), scraped)
}

/// DualWrite encoder failure on a fresh multi-file torrent and on a replacement:
/// - Fresh torrent: legacy `torrent_files` rows, `torrent_file_summary` (`compressed_bytes IS NULL`),
///   consistent `torrents.file_extensions` JSONB projection (JSONB and fallback readers agree 100%),
///   and same-transaction `process_torrent` job.
/// - Replacement torrent: existing durable blob + `compressed_bytes` preserved, matching JSONB
///   `file_extensions`, and same-transaction `process_torrent` job.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL"]
async fn dual_write_encoder_failure_preserves_legacy_rows_jsonb_and_replacement_blob() {
    in_copy("dual_blob_fail", async |db| {
        let files = [("dir/video.mkv", 4_096), ("dir/subs.srt", 512)];
        let fresh = multi_file_request("Synthetic Fresh Dual", &files, 1);
        let replace = multi_file_request("Synthetic Replace Dual", &files, 2);
        let fresh_hex = hashes(std::slice::from_ref(&fresh))[0].clone();
        let replace_hex = hashes(std::slice::from_ref(&replace))[0].clone();

        let plan_config = DhtTorrentPlanConfig {
            save_pieces: true,
            save_files_threshold: 100,
            file_list_write_mode: FileListWriteMode::DualWrite,
        };
        let writer = Arc::new(
            PgDhtTorrentBatchWriter::new(db.crawler_pool.clone())
                .with_file_list_write_mode(FileListWriteMode::DualWrite),
        );

        // Seed replacement torrent with a complete durable blob first.
        let (seed_stats, _) = run_worker_batch(
            db,
            std::slice::from_ref(&replace),
            plan_config,
            writer.clone(),
            None,
        )
        .await;
        assert_eq!(seed_stats.projected_persisted, 1);

        let before_blob: Vec<u8> = sqlx::query_scalar(
            "SELECT files_data FROM torrents WHERE info_hash = decode($1, 'hex')",
        )
        .bind(&replace_hex)
        .fetch_one(&db.pool)
        .await
        .expect("seeded blob");
        assert!(!before_blob.is_empty());

        // Now fail blob encoding for both fresh and replacement in DualWrite mode.
        let fail_encoder: BlobEncoderHook =
            Arc::new(|_files: &[BlobFile]| Err("scripted dual-write encoder failure".to_owned()));
        let (stats, scraped) = run_worker_batch(
            db,
            &[fresh.clone(), replace.clone()],
            plan_config,
            writer,
            Some(fail_encoder),
        )
        .await;
        assert_eq!(stats.projected_persisted, 2);
        assert_eq!(stats.planner_blob_diagnostics, 2);
        assert_eq!(scraped, [fresh.info_hash, replace.info_hash]);

        // Verify fresh torrent: NULL blob, consistent JSONB file_extensions, legacy rows,
        // summary with NULL compressed_bytes, and JSONB/fallback reader agreement.
        let row = sqlx::query(
            "SELECT files_status::text AS status, files_count, files_data, file_extensions, \
                    xmin::text AS tx \
             FROM torrents WHERE info_hash = decode($1, 'hex')",
        )
        .bind(&fresh_hex)
        .fetch_one(&db.pool)
        .await
        .expect("fresh torrent");
        assert_eq!(row.get::<String, _>("status"), "multi");
        assert_eq!(row.get::<Option<i32>, _>("files_count"), Some(2));
        assert!(row.get::<Option<Vec<u8>>, _>("files_data").is_none());
        assert_eq!(
            row.get::<Value, _>("file_extensions"),
            serde_json::json!(["mkv", "srt"])
        );
        let fresh_tx: String = row.get("tx");

        let jsonb_hits: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM torrents \
             WHERE info_hash = decode($1, 'hex') AND file_extensions @> '[\"mkv\"]'::jsonb",
        )
        .bind(&fresh_hex)
        .fetch_one(&db.pool)
        .await
        .expect("jsonb reader");
        let legacy_hits: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM torrents t \
             WHERE t.info_hash = decode($1, 'hex') \
               AND EXISTS (SELECT 1 FROM torrent_files f \
                           WHERE f.info_hash = t.info_hash AND f.extension = 'mkv')",
        )
        .bind(&fresh_hex)
        .fetch_one(&db.pool)
        .await
        .expect("fallback reader");
        assert_eq!(jsonb_hits, 1, "JSONB reader must match");
        assert_eq!(legacy_hits, 1, "fallback reader must match");

        let fresh_summary = sqlx::query(
            "SELECT file_count, extensions, compressed_bytes \
             FROM torrent_file_summary WHERE info_hash = decode($1, 'hex')",
        )
        .bind(&fresh_hex)
        .fetch_one(&db.pool)
        .await
        .expect("fresh summary");
        assert_eq!(fresh_summary.get::<i32, _>("file_count"), 2);
        assert_eq!(
            fresh_summary.get::<Value, _>("extensions"),
            serde_json::json!(["mkv", "srt"])
        );
        assert!(fresh_summary
            .get::<Option<i64>, _>("compressed_bytes")
            .is_none());

        // Same-transaction process_torrent job covers both torrents.
        let batch_job_tx: String = sqlx::query_scalar(
            "SELECT xmin::text FROM queue_jobs \
             WHERE queue = 'process_torrent' AND payload = $1::jsonb",
        )
        .bind(serde_json::json!({"InfoHashes": [&fresh_hex, &replace_hex]}))
        .fetch_one(&db.pool)
        .await
        .expect("same-tx classification job");
        assert_eq!(batch_job_tx, fresh_tx);

        // Verify replacement torrent preserved its durable blob and compressed_bytes!
        let after_blob: Option<Vec<u8>> = sqlx::query_scalar(
            "SELECT files_data FROM torrents WHERE info_hash = decode($1, 'hex')",
        )
        .bind(&replace_hex)
        .fetch_one(&db.pool)
        .await
        .expect("replacement blob");
        assert_eq!(after_blob.as_deref(), Some(before_blob.as_slice()));

        let after_bytes: Option<i64> = sqlx::query_scalar(
            "SELECT compressed_bytes FROM torrent_file_summary \
             WHERE info_hash = decode($1, 'hex')",
        )
        .bind(&replace_hex)
        .fetch_one(&db.pool)
        .await
        .expect("replacement compressed_bytes");
        assert_eq!(after_bytes, Some(before_blob.len() as i64));
    })
    .await;
}

/// Spoofed writer wrapper that strips `files_data` from one torrent to verify
/// `PgDhtTorrentBatchWriter` refuses unrepresentable saves in `BlobOnly` mode even
/// when bypassing the planner, preserving unaffected batch siblings via batch halving.
struct StripBlobForOne {
    writer: PgDhtTorrentBatchWriter,
    target: InfoHash,
}

#[async_trait]
impl DhtBatchWriter<DhtTorrentWrite> for StripBlobForOne {
    async fn write_batch(&self, torrents: &[DhtTorrentWrite]) -> Result<Vec<InfoHash>, SaveError> {
        let mut altered = torrents.to_vec();
        for row in &mut altered {
            if row.info_hash == self.target {
                row.files_data = None;
                if let Some(summary) = row.summary.as_mut() {
                    summary.compressed_bytes = None;
                }
            }
        }
        self.writer.write_batch(&altered).await
    }

    async fn can_save(&self) -> bool {
        self.writer.can_save().await
    }
}

/// BlobOnly encoder failure on fresh and replacement torrents:
/// - Unrepresentable saves are refused atomically (no row inserted, prior replacement state untouched).
/// - Unaffected batch members commit atomically with blobs, summaries, jobs, and ZERO `torrent_files` rows.
/// - Direct writer boundary also refuses a blob-less `Multi` torrent and saves its healthy sibling.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL"]
async fn blob_only_encoder_failure_refuses_atomically_preserving_prior_and_siblings() {
    in_copy("blob_only_fail", async |db| {
        let replace = multi_file_request(
            "Synthetic Seeded BlobOnly",
            &[("dir/keep.mkv", 2_048), ("dir/keep.srt", 128)],
            11,
        );
        let fresh_fail = multi_file_request(
            "Synthetic Fresh Fail BlobOnly",
            &[("dir/broken.mkv", 1_024)],
            12,
        );
        let sibling = multi_file_request(
            "Synthetic Healthy Sibling",
            &[("dir/healthy.flac", 4_096)],
            13,
        );
        let plan_config = DhtTorrentPlanConfig {
            save_pieces: true,
            save_files_threshold: 100,
            file_list_write_mode: FileListWriteMode::BlobOnly,
        };
        let writer = Arc::new(
            PgDhtTorrentBatchWriter::new(db.crawler_pool.clone())
                .with_file_list_write_mode(FileListWriteMode::BlobOnly),
        );

        // 1. Seed `replace` successfully in BlobOnly mode.
        let (seed_stats, _) = run_worker_batch(
            db,
            std::slice::from_ref(&replace),
            plan_config,
            writer.clone(),
            None,
        )
        .await;
        assert_eq!(seed_stats.projected_persisted, 1);
        let replace_hex = hashes(std::slice::from_ref(&replace))[0].clone();
        let before = db.torrents().await;
        assert_eq!(before[&replace_hex].version, 1);
        assert_eq!(before[&replace_hex].parts[0], 0, "no torrent_files rows");

        // 2. Fail encoder on both `fresh_fail` and `replace`, while `sibling` succeeds.
        let selective_fail: BlobEncoderHook = Arc::new(|files: &[BlobFile]| {
            if files
                .iter()
                .any(|f| f.path.contains("broken") || f.path.contains("keep"))
            {
                Err("scripted blob-only failure".to_owned())
            } else {
                serialize_files(files).map_err(|e| e.to_string())
            }
        });
        let (stats, scraped) = run_worker_batch(
            db,
            &[fresh_fail.clone(), replace.clone(), sibling.clone()],
            plan_config,
            writer.clone(),
            Some(selective_fail),
        )
        .await;
        assert_eq!(stats.projected_persisted, 1);
        assert_eq!(stats.planner_projection_failed, 2);
        assert_eq!(stats.planner_blob_diagnostics, 2);
        assert_eq!(scraped, [sibling.info_hash]);

        let after = db.torrents().await;
        let fresh_fail_hex = hashes(std::slice::from_ref(&fresh_fail))[0].clone();
        let sibling_hex = hashes(std::slice::from_ref(&sibling))[0].clone();
        assert!(
            !after.contains_key(&fresh_fail_hex),
            "fresh failed torrent must not exist"
        );
        assert_eq!(
            after[&replace_hex].version, 1,
            "refused replacement must not rewrite prior committed row"
        );
        assert_eq!(after[&sibling_hex].version, 1);
        assert_eq!(after[&sibling_hex].parts, [0, 1, 1, 1]);

        // 3. Direct writer boundary check: spoofed blob-less Multi torrent is rejected while sibling commits.
        let spoofed = multi_file_request("Synthetic Spoofed", &[("dir/spoof.mkv", 2_048)], 14);
        let sibling2 = multi_file_request("Synthetic Sibling 2", &[("dir/ok.mkv", 2_048)], 15);
        let strip_writer = Arc::new(StripBlobForOne {
            writer: PgDhtTorrentBatchWriter::new(db.crawler_pool.clone())
                .with_file_list_write_mode(FileListWriteMode::BlobOnly),
            target: spoofed.info_hash,
        });
        let (strip_stats, strip_scraped) = run_worker_batch(
            db,
            &[spoofed.clone(), sibling2.clone()],
            plan_config,
            strip_writer,
            None,
        )
        .await;
        assert_eq!(strip_stats.projected_persisted, 1);
        assert_eq!(strip_stats.writer_rejected_projected, 1);
        assert_eq!(strip_scraped, [sibling2.info_hash]);
        let final_rows = db.torrents().await;
        let spoofed_hex = hashes(std::slice::from_ref(&spoofed))[0].clone();
        let sibling2_hex = hashes(std::slice::from_ref(&sibling2))[0].clone();
        assert!(!final_rows.contains_key(&spoofed_hex));
        assert_eq!(final_rows[&sibling2_hex].parts, [0, 1, 1, 1]);
    })
    .await;
}

/// BlobOnly writes under rollback, lost reply, retry, cancellation, and concurrent replacement.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL"]
async fn blob_only_handles_rollback_lost_reply_cancellation_and_concurrent_replacement() {
    in_copy("blob_only_lifecycle", async |db| {
        let plan_config = DhtTorrentPlanConfig {
            save_pieces: true,
            save_files_threshold: 100,
            file_list_write_mode: FileListWriteMode::BlobOnly,
        };

        let start_blob_crawler = async |name: &str, batch_limit: usize| {
            let proxy = CommitProxy::before_transactions(server(db).await).await;
            let app_name = format!("crawler {name}");
            let pool = pool_through(&proxy, db, &app_name);
            let writer = PgDhtTorrentBatchWriter::new(pool)
                .with_file_list_write_mode(FileListWriteMode::BlobOnly)
                .with_limits(PgSaveLimits {
                    work: 10 * TIMEOUT,
                    lock: 10 * TIMEOUT,
                    answer: 10 * TIMEOUT,
                });
            let (input, requests) = dht_persist_torrent_channel();
            let (scrape, _scrapes) = dht_scrape_channel();
            let (worker, stats) = DhtPersistTorrentWorker::with_config(
                requests,
                scrape,
                db.other_names(),
                Arc::new(PgDhtTorrentV2Lookup::new(db.crawler_pool.clone())),
                Arc::new(writer),
                DhtPersistTorrentWorkerConfig {
                    batch_limit: NonZeroUsize::new(batch_limit).unwrap(),
                    batch_interval: Duration::from_secs(3_600),
                    pause: Duration::from_millis(1),
                    plan_config,
                    ..DhtPersistTorrentWorkerConfig::default()
                },
            );
            let (stop_tx, stop_rx) = oneshot::channel::<()>();
            let task = tokio::spawn(worker.run(bitmagnet_dht_crawler::test_stage_stop(
                async move {
                    let _ = stop_rx.await;
                },
            )));
            (app_name, proxy, input, stats, stop_tx, task)
        };

        // 1. Rollback -> Retry -> Lost Reply -> Retry -> Acknowledged.
        let item = request(&hybrid_info(
            "Synthetic BlobOnly Lifecycle",
            [("clip.mkv", 4_096), ("clip.srt", 256)],
            21,
        ));
        let item_hex = hashes(std::slice::from_ref(&item))[0].clone();
        let (name, mut proxy, input, stats, stop_tx, task) =
            start_blob_crawler("lifecycle", 1).await;
        input.send(item.clone()).await.expect("send");
        // Attempt 1: RolledBack -> zero committed rows, zero jobs.
        proxy.begin().expect("begin 1").go();
        let held = tokio::time::timeout(TIMEOUT, proxy.held())
            .await
            .expect("commit 1");
        held.end(Fate::RolledBack).await;
        db.no_transaction_of(&name).await;
        assert!(db.torrents().await.is_empty());
        assert!(db.jobs().await.is_empty());

        // Attempt 2: ReplyLost -> committed with blob + summary + job (version 1).
        loop {
            if let Some(b) = proxy.begin() {
                b.go();
                break;
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        let held = tokio::time::timeout(TIMEOUT, proxy.held())
            .await
            .expect("commit 2");
        held.end(Fate::ReplyLost).await;
        db.no_transaction_of(&name).await;
        assert_eq!(db.torrents().await[&item_hex].version, 1);
        assert_eq!(db.torrents().await[&item_hex].parts, [0, 1, 1, 1]);
        assert_eq!(db.jobs().await.len(), 1);

        // Attempt 3: Acknowledged -> version 2, still 1 waiting job, 0 torrent_files rows.
        loop {
            if let Some(b) = proxy.begin() {
                b.go();
                break;
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        let held = tokio::time::timeout(TIMEOUT, proxy.held())
            .await
            .expect("commit 3");
        held.end(Fate::Acknowledged).await;
        db.no_transaction_of(&name).await;
        let deadline = tokio::time::Instant::now() + TIMEOUT;
        while stats.snapshot().projected_persisted < 1 {
            assert!(tokio::time::Instant::now() < deadline);
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        assert_eq!(db.torrents().await[&item_hex].version, 2);
        assert_eq!(db.torrents().await[&item_hex].parts, [0, 1, 1, 1]);
        assert_eq!(db.jobs().await.len(), 1);

        // 2. Cancellation during held commit leaves clean rolled-back state for a new torrent.
        let canceled = multi_file_request("Synthetic Canceled", &[("dir/c.mkv", 2_048)], 22);
        let canceled_hex = hashes(std::slice::from_ref(&canceled))[0].clone();
        input.send(canceled).await.expect("send canceled");
        loop {
            if let Some(b) = proxy.begin() {
                b.go();
                break;
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        let held = tokio::time::timeout(TIMEOUT, proxy.held())
            .await
            .expect("commit canceled");
        let _ = stop_tx.send(());
        let exit = tokio::time::timeout(TIMEOUT, task)
            .await
            .expect("stops")
            .expect("no panic");
        assert!(matches!(
            exit,
            DhtPersistTorrentWorkerExit::Shutdown {
                write_abandoned: 1,
                ..
            }
        ));
        held.end(Fate::RolledBack).await;
        db.no_transaction_of(&name).await;
        assert!(!db.torrents().await.contains_key(&canceled_hex));
        proxy.cut().await;

        // 3. Concurrent replacement of the same torrent by two BlobOnly crawlers without deadlock.
        let (n1, mut p1, i1, s1, st1, t1) = start_blob_crawler("conc1", 1).await;
        let (n2, mut p2, i2, s2, st2, t2) = start_blob_crawler("conc2", 1).await;
        i1.send(item.clone()).await.expect("send c1");
        i2.send(item.clone()).await.expect("send c2");
        loop {
            if let Some(b) = p1.begin() {
                b.go();
                break;
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        let h1 = tokio::time::timeout(TIMEOUT, p1.held())
            .await
            .expect("c1 holds commit");
        loop {
            if let Some(b) = p2.begin() {
                b.go();
                break;
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        // Let c1 commit while c2 waits on row lock, then commit c2.
        h1.end(Fate::Acknowledged).await;
        db.no_transaction_of(&n1).await;
        let h2 = tokio::time::timeout(TIMEOUT, p2.held())
            .await
            .expect("c2 reaches commit");
        h2.end(Fate::Acknowledged).await;
        db.no_transaction_of(&n2).await;
        let deadline = tokio::time::Instant::now() + TIMEOUT;
        while s1.snapshot().projected_persisted < 1 || s2.snapshot().projected_persisted < 1 {
            assert!(tokio::time::Instant::now() < deadline);
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        assert_eq!(db.torrents().await[&item_hex].version, 4);
        assert_eq!(db.torrents().await[&item_hex].parts, [0, 1, 1, 1]);
        let _ = st1.send(());
        let _ = st2.send(());
        let _ = t1.await;
        let _ = t2.await;
        p1.cut().await;
        p2.cut().await;
    })
    .await;
}

/// On a disposable PostgreSQL schema with `public.torrent_files` ABSENT (dropped):
/// - Old-binary / DualWrite startup (`check_rights` with `dht_crawler.sql`) FAILS fast.
/// - BlobOnly startup (`check_rights` with `dht_crawler_blob_only.sql`) SUCCEEDS.
/// - Saving a real multi-file torrent (including duplicate paths and multiple extensions)
///   commits its durable blob, `file_extensions`, summary, and same-tx `process_torrent` job.
/// - The classifier job claims and reads the torrent, JSONB search finds it, and opening its
///   file list via `deserialize_files` yields every exact file.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL"]
async fn blob_only_on_schema_without_torrent_files_saves_classifies_searches_and_opens() {
    in_copy("no_torrent_files_table", async |db| {
        // Drop the legacy table completely on this disposable schema copy!
        sqlx::raw_sql("DROP TABLE public.torrent_files CASCADE")
            .execute(&db.pool)
            .await
            .expect("drop torrent_files");

        // 1. Old-binary / DualWrite startup must fail fast because public.torrent_files is absent.
        let dual_check = check_rights(&db.crawler_pool, DUAL_WRITE_ROLE).await;
        assert!(
            dual_check.is_err(),
            "old-binary / dual-write role check must fail when torrent_files is absent"
        );

        // 2. BlobOnly startup role check succeeds cleanly without public.torrent_files.
        check_rights(&db.crawler_pool, BLOB_ONLY_ROLE)
            .await
            .expect("blob-only role check must succeed when torrent_files is absent");

        // 3. Save a real multi-file torrent (with duplicate paths + video/subtitles) in BlobOnly mode.
        let req = multi_file_request(
            "Synthetic BlobOnly Absent Table",
            &[
                ("Season 01/episode.mkv", 4_096),
                ("Season 01/episode.mkv", 8_192),
                ("Season 01/episode.srt", 256),
            ],
            31,
        );
        let req_hex = hashes(std::slice::from_ref(&req))[0].clone();
        let plan_config = DhtTorrentPlanConfig {
            save_pieces: true,
            save_files_threshold: 100,
            file_list_write_mode: FileListWriteMode::BlobOnly,
        };
        let writer = Arc::new(
            PgDhtTorrentBatchWriter::new(db.crawler_pool.clone())
                .with_file_list_write_mode(FileListWriteMode::BlobOnly),
        );
        let (stats, scraped) =
            run_worker_batch(db, std::slice::from_ref(&req), plan_config, writer, None).await;
        assert_eq!(stats.projected_persisted, 1);
        assert_eq!(scraped, [req.info_hash]);

        // 4. Claim and complete the real process_torrent job.
        let jobs = db.jobs().await;
        assert_eq!(jobs.len(), 1);
        assert_eq!(jobs[0].queue, "process_torrent");
        assert_eq!(
            jobs[0].row["payload"],
            serde_json::json!({"InfoHashes": [&req_hex]})
        );
        let running = worker::claim(db, &jobs[0].id)
            .await
            .expect("claim classification job");
        assert_eq!(running.read[&req_hex], 1);
        running.end(JobVerdict::Complete).await;

        // 5. Search via JSONB extension containment (`file_extensions @> '["mkv"]'`)
        //    and open the file list from `torrents.files_data` (no torrent_files table!).
        let search_row = sqlx::query(
            "SELECT t.files_status::text AS status, t.files_count, t.files_data, \
                    t.file_extensions, s.file_count, s.extensions AS summary_exts, \
                    s.compressed_bytes, octet_length(t.files_data)::bigint AS real_bytes \
             FROM torrents t \
             JOIN torrent_file_summary s ON s.info_hash = t.info_hash \
             WHERE t.file_extensions @> '[\"mkv\"]'::jsonb \
               AND t.info_hash = decode($1, 'hex')",
        )
        .bind(&req_hex)
        .fetch_one(&db.pool)
        .await
        .expect("search finds multi-file torrent by JSONB extension");

        assert_eq!(search_row.get::<String, _>("status"), "multi");
        assert_eq!(search_row.get::<Option<i32>, _>("files_count"), Some(3));
        assert_eq!(search_row.get::<i32, _>("file_count"), 3);
        assert_eq!(
            search_row.get::<Value, _>("file_extensions"),
            serde_json::json!(["mkv", "srt"])
        );
        assert_eq!(
            search_row.get::<Value, _>("summary_exts"),
            serde_json::json!(["mkv", "srt"])
        );
        let blob: Vec<u8> = search_row.get("files_data");
        assert_eq!(
            search_row.get::<Option<i64>, _>("compressed_bytes"),
            Some(search_row.get::<i64, _>("real_bytes"))
        );

        let opened = deserialize_files(&blob).expect("open file list from blob");
        assert_eq!(opened.len(), 3);
        assert_eq!(opened[0].index, 0);
        assert_eq!(opened[0].path, "Season 01/episode.mkv");
        assert_eq!(opened[0].extension, "mkv");
        assert_eq!(opened[0].size, 4_096);
        assert_eq!(opened[1].index, 1);
        assert_eq!(opened[1].path, "Season 01/episode.mkv");
        assert_eq!(opened[1].size, 8_192);
        assert_eq!(opened[2].index, 2);
        assert_eq!(opened[2].path, "Season 01/episode.srt");
        assert_eq!(opened[2].extension, "srt");
        assert_eq!(opened[2].size, 256);

        // Sanity: `public.torrent_files` is still absent.
        let exists: bool =
            sqlx::query_scalar("SELECT to_regclass('public.torrent_files') IS NOT NULL")
                .fetch_one(&db.pool)
                .await
                .expect("check table absence");
        assert!(!exists);
    })
    .await;
}

/// Threshold changes and duplicate paths in BlobOnly mode preserve known lists,
/// actual count vs retained count, compressed_bytes, and matching extension summaries.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL"]
async fn threshold_changes_and_duplicate_paths_preserve_counts_and_summaries() {
    in_copy("threshold_dup_blob_only", async |db| {
        let files = [
            ("dup/track.flac", 1_000),
            ("dup/track.flac", 2_000),
            ("dup/cover.jpg", 500),
            ("dup/notes.txt", 100),
        ];
        let known = multi_file_request("Synthetic Threshold Known", &files, 41);
        let over = multi_file_request("Synthetic Threshold Over", &files, 42);
        let known_hex = hashes(std::slice::from_ref(&known))[0].clone();
        let over_hex = hashes(std::slice::from_ref(&over))[0].clone();
        let writer = Arc::new(
            PgDhtTorrentBatchWriter::new(db.crawler_pool.clone())
                .with_file_list_write_mode(FileListWriteMode::BlobOnly),
        );

        // Save `known` under threshold = 5 (retained count = 4, actual count = 4).
        let high = DhtTorrentPlanConfig {
            save_pieces: false,
            save_files_threshold: 5,
            file_list_write_mode: FileListWriteMode::BlobOnly,
        };
        let (s1, _) =
            run_worker_batch(db, std::slice::from_ref(&known), high, writer.clone(), None).await;
        assert_eq!(s1.projected_persisted, 1);

        // Clear files_count to simulate pre-count legacy row, then re-crawl both under threshold = 2.
        sqlx::query(AssertSqlSafe(
            "UPDATE torrents SET files_count = NULL WHERE info_hash = decode($1, 'hex')",
        ))
        .bind(&known_hex)
        .execute(&db.pool)
        .await
        .expect("clear files_count");

        let low = DhtTorrentPlanConfig {
            save_pieces: false,
            save_files_threshold: 2,
            file_list_write_mode: FileListWriteMode::BlobOnly,
        };
        let (s2, _) = run_worker_batch(
            db,
            &[known.clone(), over.clone()],
            low,
            writer.clone(),
            None,
        )
        .await;
        assert_eq!(s2.projected_persisted, 2);

        // `known` must preserve its list (`multi`, blob, extensions) and fill actual count = 4.
        let known_row = sqlx::query(
            "SELECT files_status::text AS status, files_count, files_data, file_extensions \
             FROM torrents WHERE info_hash = decode($1, 'hex')",
        )
        .bind(&known_hex)
        .fetch_one(&db.pool)
        .await
        .expect("known row");
        assert_eq!(known_row.get::<String, _>("status"), "multi");
        assert_eq!(known_row.get::<Option<i32>, _>("files_count"), Some(4));
        let known_blob: Vec<u8> = known_row.get("files_data");
        assert_eq!(deserialize_files(&known_blob).unwrap().len(), 4);
        assert_eq!(
            known_row.get::<Value, _>("file_extensions"),
            serde_json::json!(["flac", "jpg", "txt"])
        );

        // `over` must record actual count = 4 with retained list = NULL (`over_threshold`).
        let over_row = sqlx::query(
            "SELECT files_status::text AS status, files_count, files_data, file_extensions \
             FROM torrents WHERE info_hash = decode($1, 'hex')",
        )
        .bind(&over_hex)
        .fetch_one(&db.pool)
        .await
        .expect("over row");
        assert_eq!(over_row.get::<String, _>("status"), "over_threshold");
        assert_eq!(over_row.get::<Option<i32>, _>("files_count"), Some(4));
        assert!(over_row.get::<Option<Vec<u8>>, _>("files_data").is_none());
        assert_eq!(
            over_row.get::<Value, _>("file_extensions"),
            serde_json::json!([])
        );

        // Raise threshold back to 5 and re-crawl `over`: upgrades cleanly to `multi` with blob + summary.
        let (s3, _) = run_worker_batch(db, &[over], high, writer, None).await;
        assert_eq!(s3.projected_persisted, 1);
        let upgraded = sqlx::query(
            "SELECT t.files_status::text AS status, t.files_count, octet_length(t.files_data)::bigint AS real_bytes, \
                    t.file_extensions, s.file_count, s.extensions, s.compressed_bytes \
             FROM torrents t JOIN torrent_file_summary s ON s.info_hash = t.info_hash \
             WHERE t.info_hash = decode($1, 'hex')",
        )
        .bind(&over_hex)
        .fetch_one(&db.pool)
        .await
        .expect("upgraded over row");
        assert_eq!(upgraded.get::<String, _>("status"), "multi");
        assert_eq!(upgraded.get::<Option<i32>, _>("files_count"), Some(4));
        assert_eq!(upgraded.get::<i32, _>("file_count"), 4);
        assert_eq!(
            upgraded.get::<Value, _>("file_extensions"),
            serde_json::json!(["flac", "jpg", "txt"])
        );
        assert_eq!(
            upgraded.get::<Value, _>("extensions"),
            serde_json::json!(["flac", "jpg", "txt"])
        );
        assert_eq!(
            upgraded.get::<Option<i64>, _>("compressed_bytes"),
            Some(upgraded.get::<i64, _>("real_bytes"))
        );
    })
    .await;
}
