//! Build or refresh the L3 pathsearch index from production `files_data` blobs.

use std::path::PathBuf;

use anyhow::Context;
use bitmagnet_db::{connect, stream_torrents_with_files, DbConfig};
use bitmagnet_model::InfoHash;
use bitmagnet_search::follow::seed_watermark;
use bitmagnet_search::index::is_empty;
use bitmagnet_search::pathsearch::document::PathDocument;
use bitmagnet_search::pathsearch::index::{open_or_create, writer, DEFAULT_WRITER_HEAP_BYTES};
use bitmagnet_search::pathsearch::indexer::{delete, upsert};
use bitmagnet_search::pathsearch::schema::Fields;
use bitmagnet_search::pathsearch::watermark::current_epoch;
use bitmagnet_search::pathsearch::{PrefixIndexBuilder, PrefixIndexConfig, PREFIX_INDEX_FILENAME};
use bitmagnet_search::writer::commit;
use clap::Parser;
use tracing::{info, warn};

/// `bitmagnet-pathsearch-backfill` — build the L3 path-bag index from blobs.
#[derive(Debug, Parser)]
#[command(
    name = "bitmagnet-pathsearch-backfill",
    about = "Backfill the L3 pathsearch Tantivy index from PostgreSQL blobs"
)]
struct Args {
    /// Directory holding the pathsearch Tantivy index.
    #[arg(
        long,
        env = "BITMAGNET_PATHSEARCH_INDEX",
        default_value = "/var/lib/bitmagnet/pathsearch"
    )]
    index_path: PathBuf,

    /// PostgreSQL DSN. When empty, BITMAGNET_POSTGRES_* env vars are used.
    #[arg(long, default_value = "")]
    postgres_dsn: String,

    /// Number of torrent rows fetched per keyset page.
    #[arg(long, default_value_t = 1000)]
    batch_size: i64,

    /// Stop after indexing this many path-bag documents.
    #[arg(long)]
    limit: Option<u64>,

    /// Commit every N indexed/deleted documents.
    #[arg(long, default_value_t = 10_000)]
    commit_interval: u64,

    /// Resume after this info hash (40-char hex).
    #[arg(long)]
    after_info_hash: Option<InfoHash>,

    /// Total writer heap in MiB.
    #[arg(long, default_value_t = DEFAULT_WRITER_HEAP_BYTES / 1024 / 1024)]
    writer_heap_mb: usize,

    /// Tantivy writer threads. Keep 1 for ngram backfills unless re-tested.
    #[arg(long, default_value_t = 1)]
    writer_threads: usize,

    /// Follow-loop watermark file. A full backfill into an empty index writes it, so
    /// that the server goes on from where this backfill began. MUST match the
    /// server's BITMAGNET_PATHSEARCH_WATERMARK_FILE.
    #[arg(
        long,
        env = "BITMAGNET_PATHSEARCH_WATERMARK_FILE",
        default_value = "/var/lib/bitmagnet/pathsearch/watermark"
    )]
    watermark_file: PathBuf,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    bitmagnet_common::init_tracing();
    run(Args::parse()).await
}

async fn run(args: Args) -> anyhow::Result<()> {
    anyhow::ensure!(args.batch_size > 0, "--batch-size must be positive");
    anyhow::ensure!(
        args.commit_interval > 0,
        "--commit-interval must be positive"
    );

    // Before the first read: the server applies again what changes from here on.
    let started_at = current_epoch();

    let mut cfg = DbConfig::from_env().context("reading postgres config from env")?;
    if !args.postgres_dsn.is_empty() {
        cfg.dsn = args.postgres_dsn.clone();
    }
    let pool = connect(&cfg).await.context("connecting to postgres")?;

    let index = open_or_create(&args.index_path)?;
    let from_nothing = is_empty(&index)?;
    let fields = Fields::from_schema(&index.schema()).context("resolving pathsearch fields")?;
    let heap = args.writer_heap_mb * 1024 * 1024;
    let mut index_writer =
        writer(&index, heap, args.writer_threads).context("allocating pathsearch writer")?;
    let suggest_path = args.index_path.join(PREFIX_INDEX_FILENAME);
    let prefix_cfg = prefix_config_from_env();
    let mut prefix_builder = PrefixIndexBuilder::new(prefix_cfg);

    let mut cursor = args.after_info_hash;
    let mut indexed = 0_u64;
    let mut skipped = 0_u64;
    let mut blob_errors = 0_u64;
    let mut since_commit = 0_u64;
    // Whether the scan read every row, and did not begin late or stop early.
    let mut read_every_row = false;

    info!(
        index_path = %args.index_path.display(),
        batch_size = args.batch_size,
        limit = ?args.limit,
        start_after = ?cursor,
        suggest_path = %suggest_path.display(),
        suggest_max_tracked = prefix_cfg.max_tracked,
        suggest_min_freq = prefix_cfg.min_freq,
        suggest_max_entries = prefix_cfg.max_entries,
        "pathsearch backfill starting"
    );

    'pages: loop {
        let page = stream_torrents_with_files(&pool, cursor.as_ref(), args.batch_size)
            .await
            .context("reading torrents page")?;
        if page.is_empty() {
            read_every_row = args.after_info_hash.is_none();
            break;
        }

        for row in &page {
            cursor = Some(row.info_hash);
            match PathDocument::from_torrent(row) {
                Ok(Some(doc)) => {
                    upsert(&index_writer, &fields, &doc).context("indexing path-bag")?;
                    prefix_builder.add_paths(&doc.paths);
                    indexed += 1;
                    since_commit += 1;
                }
                Ok(None) => {
                    // Keep reruns/supersessions correct: no path text means no
                    // candidate document should remain for this torrent.
                    delete(&index_writer, &fields, row.info_hash.as_slice());
                    skipped += 1;
                    since_commit += 1;
                }
                Err(error) => {
                    // A corrupt blob must not leave a stale candidate document.
                    delete(&index_writer, &fields, row.info_hash.as_slice());
                    blob_errors += 1;
                    since_commit += 1;
                    warn!(info_hash = %row.info_hash, %error, "skipping undecodable path blob");
                }
            }

            if since_commit >= args.commit_interval {
                commit(&mut index_writer).context("committing index")?;
                since_commit = 0;
                info!(indexed, skipped, blob_errors, last_info_hash = ?cursor, "committed");
            }

            if args.limit.is_some_and(|limit| indexed >= limit) {
                info!(limit = indexed, "path document limit reached");
                break 'pages;
            }
        }
    }

    let last_commit = commit(&mut index_writer).context("final index commit")?;
    // Clean shutdown: drain in-flight auto-merges so the on-disk index (meta.json,
    // .managed.json, segment files) is fully consistent and merged before this
    // backfill process exits. `IndexWriter::drop` only `kill()`s its merge threads;
    // `wait_merging_threads` joins them, so the serving pod opens a tidy,
    // fully-committed index. (A bare `commit()` + drop is already crash-consistent
    // and durable across a separate-process reopen — proven by
    // tests/pathsearch_durability.rs — so this is defense-in-depth and a cleaner
    // hand-off, not the fix for an observed Rust-side data loss.)
    index_writer
        .wait_merging_threads()
        .context("draining pathsearch index merge threads")?;

    match prefix_builder.finalize(&suggest_path) {
        Ok(stats) => info!(
            suggest_entries = stats.entries,
            suggest_path = %stats.out_path.display(),
            "pathsearch prefix index built"
        ),
        Err(error) => warn!(
            %error,
            suggest_path = %suggest_path.display(),
            "pathsearch prefix index build failed; Suggest disabled"
        ),
    }

    let watermark_seeded = seed_watermark(
        &args.watermark_file,
        started_at,
        from_nothing,
        read_every_row,
        &last_commit,
    )?;
    info!(
        indexed,
        skipped,
        blob_errors,
        last_info_hash = ?cursor,
        from_nothing,
        read_every_row,
        watermark_seeded,
        "pathsearch backfill complete"
    );
    Ok(())
}

fn prefix_config_from_env() -> PrefixIndexConfig {
    let defaults = PrefixIndexConfig::default();
    PrefixIndexConfig {
        max_tracked: env_parse_or_default("PATHSEARCH_SUGGEST_MAX_TRACKED", defaults.max_tracked),
        min_freq: env_parse_or_default("PATHSEARCH_SUGGEST_MIN_FREQ", defaults.min_freq),
        max_entries: env_parse_or_default("PATHSEARCH_SUGGEST_MAX_ENTRIES", defaults.max_entries),
        ..defaults
    }
}

fn env_parse_or_default<T>(name: &str, default: T) -> T
where
    T: std::str::FromStr,
{
    std::env::var(name)
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(default)
}

#[cfg(test)]
mod tests {
    use std::path::{Path, PathBuf};

    use super::{run, Args};
    use bitmagnet_search::pathsearch::index::{open_or_create, reader};

    fn new_dir(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "bitmagnet-pathsearch-backfill-{name}-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        dir
    }

    /// Runs the real backfill on the database that `BITMAGNET_POSTGRES_DSN` names. Returns how many
    /// documents the index then has, and whether the server may follow from there.
    async fn backfill(dir: &Path, limit: Option<u64>) -> (u64, bool) {
        let watermark_file = dir.join("watermark");
        run(Args {
            index_path: dir.to_owned(),
            postgres_dsn: String::new(),
            batch_size: 100,
            limit,
            commit_interval: 100,
            after_info_hash: None,
            writer_heap_mb: 256,
            writer_threads: 1,
            watermark_file: watermark_file.clone(),
        })
        .await
        .expect("backfill");
        let index = open_or_create(dir).expect("reopen the index");
        let documents = reader(&index).expect("reader").searcher().num_docs();
        (documents, watermark_file.exists())
    }

    /// The limit is one below what is there, so it holds for a database of any size.
    #[tokio::test]
    #[ignore = "requires PostgreSQL with at least two torrents that have files (set BITMAGNET_POSTGRES_DSN)"]
    async fn a_server_follows_only_from_a_whole_backfill() {
        let whole = new_dir("whole");
        let (all, follows) = backfill(&whole, None).await;
        assert!(all >= 2, "the database has only {all} torrents with paths");
        assert!(follows, "nothing is missing, so the server can go on");

        // A second run of the same part replaces its documents and adds none.
        let part = new_dir("part");
        for _ in 0..2 {
            assert_eq!(backfill(&part, Some(all - 1)).await, (all - 1, false));
        }
        for dir in [whole, part] {
            let _ = std::fs::remove_dir_all(dir);
        }
    }
}
