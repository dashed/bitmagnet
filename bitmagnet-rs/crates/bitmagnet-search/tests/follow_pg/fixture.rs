//! A disposable PostgreSQL database, and an index on disk that the real follow
//! loop keeps up to date with it.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bitmagnet_search::follow::{FollowConfig, Follower};
use bitmagnet_search::pathsearch::watermark::{read_watermark, write_watermark};
use bitmagnet_search::proto::search_service_server::SearchService;
use bitmagnet_search::proto::{Pagination, SearchRequest, TorrentDocument};
use bitmagnet_search::SearchServer;
use sqlx::postgres::PgPoolOptions;
use sqlx::{PgPool, Row};
use tokio::task::JoinHandle;
use tonic::Request;
use tracing_subscriber::layer::{Context, Layer};

const DATABASE_URL: &str = "BITMAGNET_SEARCH_TEST_DATABASE_URL";
const DATABASE_NAME: &str = "bitmagnet_search_follow_test";

/// Every torrent's name has this word, so one query lists the whole index.
pub(crate) const EVERY_NAME: &str = "probe";

pub(crate) fn database_url() -> String {
    std::env::var(DATABASE_URL).unwrap_or_else(|_| panic!("{DATABASE_URL} must be set"))
}

/// Connect to the disposable database, and empty it.
pub(crate) async fn empty_database() -> PgPool {
    let pool = PgPoolOptions::new()
        .max_connections(4)
        .connect(&database_url())
        .await
        .expect("connect to the disposable database");
    let name: String = sqlx::query_scalar("SELECT current_database()")
        .fetch_one(&pool)
        .await
        .expect("read the database name");
    assert_eq!(name, DATABASE_NAME, "refusing to empty any other database");
    sqlx::query("TRUNCATE torrents, torrent_contents, deleted_torrents, deleted_torrents_pruned, content CASCADE")
        .execute(&pool)
        .await
        .expect("empty the tables");
    pool
}

pub(crate) fn hash(number: u32) -> Vec<u8> {
    let mut hash = vec![0xab; 20];
    hash[16..].copy_from_slice(&number.to_be_bytes());
    hash
}

/// Add a torrent, or change one, at `at` (epoch seconds). It gets no content row.
pub(crate) async fn put_torrent(pool: &PgPool, number: u32, name: &str, at: i64) {
    sqlx::query(
        "INSERT INTO torrents (info_hash, name, size, private, created_at, updated_at) \
         VALUES ($1, $2, 1, false, to_timestamp($3), to_timestamp($3)) \
         ON CONFLICT (info_hash) DO UPDATE \
         SET name = excluded.name, updated_at = excluded.updated_at",
    )
    .bind(hash(number))
    .bind(format!("{EVERY_NAME} {name}"))
    .bind(at)
    .execute(pool)
    .await
    .expect("put a torrent");
}

/// Classify a torrent at `at`, as the processor does: its earlier rows go.
pub(crate) async fn set_content_type(
    pool: &PgPool,
    number: u32,
    content_type: Option<&str>,
    at: i64,
) {
    let mut tx = pool.begin().await.expect("begin");
    sqlx::query("DELETE FROM torrent_contents WHERE info_hash = $1")
        .bind(hash(number))
        .execute(&mut *tx)
        .await
        .expect("drop the earlier rows");
    sqlx::query(
        "INSERT INTO torrent_contents \
         (info_hash, content_type, languages, created_at, updated_at) \
         VALUES ($1, $2, '[]', to_timestamp($3), to_timestamp($3))",
    )
    .bind(hash(number))
    .bind(content_type)
    .bind(at)
    .execute(&mut *tx)
    .await
    .expect("classify a torrent");
    tx.commit().await.expect("commit");
}

/// Delete torrents in one transaction, whose trigger records one time for all.
pub(crate) async fn delete(pool: &PgPool, numbers: &[u32], at: i64) {
    let hashes: Vec<Vec<u8>> = numbers.iter().copied().map(hash).collect();
    let mut tx = pool.begin().await.expect("begin");
    sqlx::query("DELETE FROM torrents WHERE info_hash = ANY($1)")
        .bind(&hashes)
        .execute(&mut *tx)
        .await
        .expect("delete torrents");
    sqlx::query(
        "UPDATE deleted_torrents SET deleted_at = to_timestamp($2) WHERE info_hash = ANY($1)",
    )
    .bind(&hashes)
    .bind(at)
    .execute(&mut *tx)
    .await
    .expect("set the time of the deletions");
    tx.commit().await.expect("commit");
}

/// What a search should find, read from PostgreSQL: a name and a type per row.
pub(crate) async fn expected(pool: &PgPool) -> BTreeMap<Vec<u8>, Vec<String>> {
    let rows = sqlx::query(
        "SELECT t.info_hash, t.name, coalesce(tc.content_type, '') AS content_type \
         FROM torrents t JOIN torrent_contents tc USING (info_hash) ORDER BY 1, 3",
    )
    .fetch_all(pool)
    .await
    .expect("read the torrents");
    let mut found: BTreeMap<Vec<u8>, Vec<String>> = BTreeMap::new();
    for row in rows {
        let (name, kind): (String, String) = (row.get("name"), row.get("content_type"));
        found
            .entry(row.get("info_hash"))
            .or_default()
            .push(format!("{name} [{kind}]"));
    }
    found
}

/// Every document that a search of the index returns.
pub(crate) async fn documents(server: &SearchServer) -> Vec<TorrentDocument> {
    let response = server
        .search(Request::new(SearchRequest {
            query: EVERY_NAME.to_owned(),
            filters: None,
            pagination: Some(Pagination {
                offset: 0,
                limit: 1000,
            }),
            sort: Vec::new(),
        }))
        .await
        .expect("search")
        .into_inner();
    let mut found: Vec<TorrentDocument> = response
        .hits
        .into_iter()
        .filter_map(|hit| hit.document)
        .collect();
    assert_eq!(
        response.total_hits,
        found.len() as u64,
        "one page has it all"
    );
    found.sort_by(|a, b| {
        (&a.info_hash, a.content_type, &a.content_id).cmp(&(
            &b.info_hash,
            b.content_type,
            &b.content_id,
        ))
    });
    found
}

/// What a search does find, in the form of [`expected`].
pub(crate) async fn found(server: &SearchServer) -> BTreeMap<Vec<u8>, Vec<String>> {
    let mut found: BTreeMap<Vec<u8>, Vec<String>> = BTreeMap::new();
    for document in documents(server).await {
        let kind = bitmagnet_model::ContentType::from_proto_value(document.content_type)
            .map_or(String::new(), |kind| kind.as_str().to_owned());
        found
            .entry(document.info_hash)
            .or_default()
            .push(format!("{} [{kind}]", document.torrent_name));
    }
    for names in found.values_mut() {
        names.sort();
    }
    found
}

/// Counts the loop's own log lines: how its ticks ended.
#[derive(Clone, Default)]
pub(crate) struct Ticks(Arc<Mutex<(u32, u32)>>);

impl Ticks {
    pub(crate) fn complete(&self) -> u32 {
        self.0.lock().expect("ticks").0
    }

    pub(crate) fn failed(&self) -> u32 {
        self.0.lock().expect("ticks").1
    }
}

impl<S: tracing::Subscriber> Layer<S> for Ticks {
    fn on_event(&self, event: &tracing::Event<'_>, _: Context<'_, S>) {
        struct Message(String);
        impl tracing::field::Visit for Message {
            fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                if field.name() == "message" {
                    self.0 = format!("{value:?}");
                }
            }
        }
        let mut message = Message(String::new());
        event.record(&mut message);
        let mut ticks = self.0.lock().expect("ticks");
        if message.0.contains("follow tick complete") {
            ticks.0 += 1;
        } else if message.0.contains("follow tick failed") {
            ticks.1 += 1;
        }
    }
}

/// The real loop over an index on disk. Dropping it is a stop without warning.
pub(crate) struct Running {
    pub(crate) server: SearchServer,
    task: JoinHandle<()>,
}

impl Drop for Running {
    fn drop(&mut self) {
        self.task.abort();
    }
}

pub(crate) fn watermark(dir: &Path) -> Option<i64> {
    read_watermark(&dir.join("watermark")).expect("read the watermark")
}

pub(crate) fn set_watermark(dir: &Path, epoch: i64) {
    write_watermark(&dir.join("watermark"), epoch).expect("write the watermark");
}

/// Start the loop on the index in `dir`, with `cap` as every read limit.
pub(crate) async fn start(dir: &Path, cap: usize) -> Running {
    let server = SearchServer::open(&dir.join("index")).expect("open the index");
    let config = FollowConfig {
        postgres_dsn: database_url(),
        interval_secs: 1,
        carve_lag_secs: 1,
        batch_size: cap,
        key_page_size: cap as i64,
        watermark_file: dir.join("watermark"),
        ..FollowConfig::default()
    };
    let follower = Follower::connect(config, server.clone())
        .await
        .expect("start the follow loop");
    let task = tokio::spawn(follower.run());
    Running { server, task }
}

/// Stop the loop, and wait until the index can be opened again.
pub(crate) async fn stop(running: Running) {
    let Running { server, task } = &running;
    let _ = server;
    task.abort();
    while !task.is_finished() {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    drop(running);
}

/// Wait until `done`, for at most `seconds`. Says whether it came to that.
pub(crate) async fn within(seconds: u64, mut done: impl FnMut() -> bool) -> bool {
    let end = Instant::now() + Duration::from_secs(seconds);
    while Instant::now() < end {
        if done() {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    done()
}

pub(crate) fn block_on<T>(work: impl std::future::Future<Output = T>) -> T {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime")
        .block_on(work)
}
