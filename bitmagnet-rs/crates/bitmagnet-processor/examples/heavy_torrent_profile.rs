//! Time `process_torrent` on synthetic torrents with many files.
//!
//! `cpu --files N` times the processor's CPU stages with no database: the
//! classification (`Materializer::materialize`) and the writer's `tsv`
//! projection. `db --dsn URL --files N` seeds one torrent into a disposable,
//! migrated database (its name must be `bitmagnet_heavy_torrent`) and times
//! the worker's path (writer load, compose, persist) and the write-set replay
//! harness's path (load, materialize, live read, compare) for that one job.
//! `cpu` also prints a digest of the write set and the projected row, so two
//! builds can be compared on the same torrents.
//!
//! The file trees are generated, deterministic, and contain no production
//! data: nested directories of video, subtitle, image, nfo and other files,
//! about 125 GB at 38,000 files, with a few non-ASCII names.

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use bitmagnet_classifier::{ClassifierInput, InputFile};
use bitmagnet_model::{serialize_files, BlobFile};
use bitmagnet_processor::load::HintAdmission;
use bitmagnet_processor::{
    compare_write_set, compose_writer_plan, load_torrents, load_writer_torrents,
    persist_writer_plan, project_unattached_persistence, read_live_snapshot, BlockingManager,
    BoxError, DeleteTarget, LoadedTorrent, Materializer, RetryPublishReceipt, RetryPublisher,
    TorrentSnapshot,
};
use bitmagnet_queue::{ProcessTorrentParams, ProtocolId, QueueJob};
use futures::future::BoxFuture;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use sqlx::postgres::PgPoolOptions;
use sqlx::PgPool;

const DATABASE_NAME: &str = "bitmagnet_heavy_torrent";
const TORRENT_NAME: &str = "World.Nature.Documentary.Archive.Complete.1080p.BluRay.x264-GROUP";

fn main() -> anyhow::Result<()> {
    let args = std::env::args().skip(1).collect::<Vec<_>>();
    let flag = |name: &str| {
        args.iter()
            .position(|arg| arg == name)
            .and_then(|index| args.get(index + 1))
            .cloned()
    };
    let files = flag("--files").map_or(Ok(1_000), |value| value.parse())?;
    let reps = flag("--reps").map_or(Ok(1), |value| value.parse())?;
    let seed = flag("--seed").map_or(Ok(1), |value| value.parse())?;
    match args.first().map(String::as_str) {
        Some("cpu") => cpu(files, reps, seed),
        Some("db") => {
            let dsn = flag("--dsn").ok_or_else(|| anyhow::anyhow!("db needs --dsn"))?;
            tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()?
                .block_on(db(&dsn, files, seed))
        }
        _ => anyhow::bail!(
            "usage: heavy_torrent_profile cpu|db --files N [--reps R] [--seed S] [--dsn URL]"
        ),
    }
}

/// A deterministic tree of `count` files.
fn synth_files(count: usize, seed: u64) -> Vec<BlobFile> {
    const SHOWS: [&str; 6] = [
        "Planet.Oceans",
        "Wild.Mountains",
        "Desert.Life",
        "Rainforest.Secrets",
        "Arctic.Frontier",
        "Rivers.of.the.World",
    ];
    const OTHER: [(&str, u64); 6] = [
        ("txt", 4_000),
        ("html", 30_000),
        ("pdf", 900_000),
        ("dat", 1_500_000),
        ("xml", 12_000),
        ("", 200_000),
    ];
    const NON_ASCII: [&str; 4] = [
        "Café Société",
        "Ñandú über Straße",
        "日本の自然",
        "Ελληνικά νησιά",
    ];
    let mut rng = fastrand::Rng::with_seed(seed);
    let mut files = Vec::with_capacity(count);
    for index in 0..count {
        let show = SHOWS[index % SHOWS.len()];
        let season = 1 + (index / 600) % 12;
        let episode = 1 + (index / 6) % 99;
        let roll = rng.u32(..1000);
        let (dir, stem, extension, size) = match roll {
            // ~1% video, ~250 MB each: most of the bytes.
            0..=9 => (
                format!("{show}/Season {season:02}"),
                format!("{show}.S{season:02}E{episode:02}.1080p.BluRay.x264-GROUP"),
                ["mkv", "mp4", "avi"][rng.usize(..3)],
                rng.u64(150_000_000..350_000_000),
            ),
            // ~20% subtitles.
            10..=209 => (
                format!("{show}/Season {season:02}/Subs/S{season:02}E{episode:02}"),
                ["English", "French", "German", "Spanish", "Portuguese"][rng.usize(..5)].to_owned(),
                ["srt", "sub", "idx"][rng.usize(..3)],
                rng.u64(20_000..90_000),
            ),
            // ~30% images, ~2 MB each.
            210..=509 => (
                format!(
                    "{show}/Photos/{}/{:02}",
                    2010 + rng.u32(..15),
                    1 + rng.u32(..12)
                ),
                format!("IMG_{:08}_{:06}", 20_100_000 + index, rng.u32(..240_000)),
                ["jpg", "png", "jpeg"][rng.usize(..3)],
                rng.u64(800_000..3_200_000),
            ),
            // ~10% nfo.
            510..=609 => (
                format!("{show}/Season {season:02}/Info"),
                format!("{show}.S{season:02}E{episode:02}"),
                "nfo",
                rng.u64(1_000..6_000),
            ),
            // ~3% non-ASCII names.
            610..=639 => (
                format!("Extras/{}/{}", NON_ASCII[rng.usize(..4)], 1 + rng.u32(..40)),
                format!("{} {index}", NON_ASCII[rng.usize(..4)]),
                "jpg",
                rng.u64(800_000..3_200_000),
            ),
            // The rest: other small files.
            _ => {
                let (extension, size) = OTHER[rng.usize(..OTHER.len())];
                (
                    format!("{show}/Extras/Disc {:02}/data", 1 + rng.u32(..20)),
                    format!("track_{index:06}"),
                    extension,
                    size + rng.u64(..size.max(1)),
                )
            }
        };
        let path = if extension.is_empty() {
            format!("{dir}/{stem}")
        } else {
            format!("{dir}/{stem}.{extension}")
        };
        files.push(BlobFile {
            index: u32::try_from(index).expect("file index fits u32"),
            path,
            extension: extension.to_owned(),
            size,
        });
    }
    files
}

fn info_hash(files: usize) -> String {
    format!("{files:040x}")
}

fn params(info_hash: &str) -> anyhow::Result<ProcessTorrentParams> {
    Ok(ProcessTorrentParams {
        classifier_workflow: "default".to_owned(),
        classifier_flags: Some(BTreeMap::from([
            ("apis_enabled".to_owned(), Value::Bool(false)),
            ("local_search_enabled".to_owned(), Value::Bool(false)),
            ("tmdb_enabled".to_owned(), Value::Bool(false)),
        ])),
        info_hashes: vec![ProtocolId::from_hex(info_hash)?],
        ..ProcessTorrentParams::default()
    })
}

/// The classifier image the loader would build: files sorted by path.
fn classifier_input(info_hash: &str, files: &[BlobFile]) -> ClassifierInput {
    let mut files = files.to_vec();
    files.sort_by(|left, right| left.path.cmp(&right.path));
    ClassifierInput {
        id: info_hash.to_owned(),
        name: TORRENT_NAME.to_owned(),
        size: files.iter().map(|file| file.size).sum(),
        files_status: "multi".to_owned(),
        extension: None,
        files_count: Some(u32::try_from(files.len()).expect("file count fits u32")),
        files: files
            .into_iter()
            .map(|file| InputFile {
                index: file.index,
                path: file.path,
                extension: file.extension,
                size: file.size,
            })
            .collect(),
        hint: None,
        contents: Vec::new(),
    }
}

fn loaded(input: ClassifierInput) -> LoadedTorrent {
    LoadedTorrent {
        info_hash: input.id.clone(),
        classifier_input: input,
        existing_content_ids: Vec::new(),
        hint_admission: HintAdmission::Supported,
        content_ambiguity: None,
        source_backed_content_present: false,
    }
}

fn secs(duration: Duration) -> f64 {
    duration.as_secs_f64()
}

fn cpu(count: usize, reps: usize, seed: u64) -> anyhow::Result<()> {
    let files = synth_files(count, seed);
    let hash = info_hash(count);
    let params = params(&hash)?;
    let input = classifier_input(&hash, &files);
    let materializer = Materializer::from_core()?;
    // Warm the regex cache and allocator on a small torrent first.
    let warm = classifier_input(&info_hash(1), &synth_files(50, seed));
    materializer.materialize(&self::params(&info_hash(1))?, vec![loaded(warm)])?;
    for rep in 0..reps {
        let start = Instant::now();
        let write_set = materializer.materialize(&params, vec![loaded(input.clone())])?;
        let classify = start.elapsed();
        let row = write_set
            .torrent_contents
            .first()
            .ok_or_else(|| anyhow::anyhow!("no torrent_contents row: {write_set:?}"))?;
        let start = Instant::now();
        let persistence = project_unattached_persistence(
            row,
            &input,
            TorrentSnapshot {
                created_at_micros: 1_704_164_645_123_456,
            },
            &[],
        )?;
        let project = start.elapsed();
        println!(
            "{}",
            json!({
                "mode": "cpu",
                "files": count,
                "rep": rep,
                "classify_s": secs(classify),
                "project_s": secs(project),
                "content_type": row.content_type,
                "tsv_bytes": persistence.tsv.len(),
                "output_sha256": hex::encode(Sha256::digest(format!("{write_set:?}\n{persistence:?}"))),
            })
        );
    }
    Ok(())
}

/// The no-op side effects a single classified, non-deleted torrent never uses.
struct Unused;

impl RetryPublisher for Unused {
    fn publish_retry<'a>(
        &'a self,
        _job: &'a QueueJob,
    ) -> BoxFuture<'a, Result<RetryPublishReceipt, BoxError>> {
        Box::pin(async { Err("the profile publishes no retry".into()) })
    }
}

impl BlockingManager for Unused {
    fn block<'a>(&'a self, _targets: &'a [DeleteTarget]) -> BoxFuture<'a, Result<(), BoxError>> {
        Box::pin(async { Err("the profile blocks nothing".into()) })
    }
}

async fn db(dsn: &str, count: usize, seed: u64) -> anyhow::Result<()> {
    let pool = PgPoolOptions::new().max_connections(2).connect(dsn).await?;
    let database: String = sqlx::query_scalar("SELECT current_database()")
        .fetch_one(&pool)
        .await?;
    anyhow::ensure!(
        database == DATABASE_NAME,
        "refusing database {database:?}: the profile truncates tables, so it needs {DATABASE_NAME:?}"
    );
    let files = synth_files(count, seed);
    let hash = info_hash(count);
    let params = params(&hash)?;
    let blob_bytes = seed_torrent(&pool, &hash, &files).await?;
    let materializer = Materializer::from_core()?;

    // The worker's path (flags-off; the classification work is the same).
    let start = Instant::now();
    let loaded = load_writer_torrents(&pool, &params).await?;
    let worker_load = start.elapsed();
    let start = Instant::now();
    let plan = compose_writer_plan(&materializer, &params, &loaded)?;
    let worker_compose = start.elapsed();
    let start = Instant::now();
    let receipt = persist_writer_plan(&pool, &params, &plan, &Unused, &Unused).await?;
    let worker_persist = start.elapsed();
    anyhow::ensure!(receipt.persisted, "the profile torrent was not persisted");
    // The compose step's classification alone, on the same input.
    let input = loaded
        .first()
        .ok_or_else(|| anyhow::anyhow!("torrent not loaded"))?
        .loaded
        .classifier_input
        .clone();
    let start = Instant::now();
    materializer.materialize(&params, vec![self::loaded(input)])?;
    let worker_classify = start.elapsed();

    // The write-set replay harness's path for the same job, over the row the
    // worker just wrote.
    let start = Instant::now();
    let harness_loaded = load_torrents(&pool, &params).await?;
    let harness_load = start.elapsed();
    let start = Instant::now();
    let write_set = materializer.materialize(&params, harness_loaded)?;
    let harness_materialize = start.elapsed();
    let start = Instant::now();
    let live = read_live_snapshot(&pool, std::slice::from_ref(&hash)).await?;
    let harness_live = start.elapsed();
    let start = Instant::now();
    let comparison = compare_write_set(&write_set, &live)?;
    let harness_compare = start.elapsed();
    let verdicts = comparison
        .torrents
        .iter()
        .map(|torrent| format!("{:?}", torrent.verdict))
        .collect::<Vec<_>>();

    println!(
        "{}",
        json!({
            "mode": "db",
            "files": count,
            "blob_bytes": blob_bytes,
            "worker_load_s": secs(worker_load),
            "worker_compose_s": secs(worker_compose),
            "worker_compose_classify_s": secs(worker_classify),
            "worker_persist_s": secs(worker_persist),
            "harness_load_s": secs(harness_load),
            "harness_materialize_s": secs(harness_materialize),
            "harness_live_read_s": secs(harness_live),
            "harness_compare_s": secs(harness_compare),
            "verdicts": verdicts,
        })
    );
    Ok(())
}

async fn seed_torrent(pool: &PgPool, hash: &str, files: &[BlobFile]) -> anyhow::Result<usize> {
    sqlx::query(
        "TRUNCATE queue_jobs, torrent_tags, torrent_contents, torrents, content, \
         content_collections, bloom_filters CASCADE",
    )
    .execute(pool)
    .await?;
    let blob = serialize_files(files)?;
    let size = i64::try_from(files.iter().map(|file| file.size).sum::<u64>())?;
    sqlx::query(
        "INSERT INTO torrents \
         (info_hash, name, size, private, files_status, files_count, files_data, \
          created_at, updated_at) \
         VALUES (decode($1, 'hex'), $2, $3, false, 'multi', $4, $5, \
                 '2024-01-02 03:04:05.123456+00', '2024-01-02 03:04:05.123456+00')",
    )
    .bind(hash)
    .bind(TORRENT_NAME)
    .bind(size)
    .bind(i32::try_from(files.len())?)
    .bind(&blob)
    .execute(pool)
    .await?;
    sqlx::query(
        "INSERT INTO torrents_torrent_sources \
         (source, info_hash, seeders, leechers, published_at, created_at, updated_at) \
         VALUES ('dht', decode($1, 'hex'), 7, 3, NULL, \
                 '2024-01-02 03:04:05.123456+00', '2024-01-02 03:04:05.123456+00')",
    )
    .bind(hash)
    .execute(pool)
    .await?;
    Ok(blob.len())
}
