//! Disposable-PostgreSQL verification of exact daily torrent counts (#335).
//!
//! Run against a migrated disposable database:
//!
//! ```sh
//! BITMAGNET_SEARCH_TEST_DATABASE_URL=postgres://... \
//!     cargo test -p bitmagnet-service --test daily_counts_pg -- --ignored
//! ```

use std::collections::BTreeMap;
use std::ops::ControlFlow;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use bitmagnet_campaign::prelude::*;
use bitmagnet_campaign::{assert_seen, run, Refusal, Seen};
use bitmagnet_service::catalog::{BucketLength, Catalog, Span, TorrentBucket, TorrentMetricsQuery};
use bitmagnet_service::Error;
use chrono::{DateTime, TimeDelta, Utc};
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use sqlx::{Connection as _, FromRow, PgConnection, PgPool};
use tokio::runtime::Runtime;
use tokio::sync::{Barrier, Mutex};

const TEMPLATE_URL: &str = "BITMAGNET_SEARCH_TEST_DATABASE_URL";
const SOURCES: &[(&str, &str)] = &[("dht", "DHT"), ("rarbg", "RARBG"), ("extra", "Extra")];

/// Serialize `CREATE DATABASE ... TEMPLATE` calls on the same template database.
static TEMPLATE_LOCK: Mutex<()> = Mutex::const_new(());
static NEXT_DB_ID: AtomicU64 = AtomicU64::new(1);

#[rustfmt::skip]
const MOMENTS: &[&str] = &[
    "2023-01-10T00:00:00Z",
    "2023-06-15T12:00:00Z",
    "2024-01-31T22:59:59.999999Z",
    "2024-01-31T23:00:00Z",
    "2024-01-31T23:59:59.999999Z",
    "2024-02-01T00:00:00Z",
    "2024-02-01T00:00:00.000001Z",
    "2024-02-01T01:00:00Z",
    "2024-02-01T01:00:00.000001Z",
    "2024-02-03T12:30:30.5Z",
];

struct CopyDb {
    template: PgConnectOptions,
    name: String,
    pool: PgPool,
}

impl CopyDb {
    async fn create(tag: &str) -> Self {
        let url = std::env::var(TEMPLATE_URL).unwrap_or_else(|_| panic!("set {TEMPLATE_URL}"));
        let template: PgConnectOptions = url.parse().expect("valid PostgreSQL URL");
        let from = template.get_database().expect("template database name");
        let seq = NEXT_DB_ID.fetch_add(1, Ordering::Relaxed);
        let name = format!("bitmagnet_daily_counts_{tag}_{}_{seq}", std::process::id());
        let create_sql = format!(r#"CREATE DATABASE "{name}" TEMPLATE "{from}""#);
        {
            let _guard = TEMPLATE_LOCK.lock().await;
            let mut admin = PgConnection::connect_with(&template.clone().database("postgres"))
                .await
                .expect("connect to postgres admin db");
            sqlx::raw_sql(sqlx::AssertSqlSafe(create_sql))
                .execute(&mut admin)
                .await
                .expect("create disposable copy database");
            admin.close().await.expect("close admin connection");
        }
        let pool = PgPoolOptions::new()
            .max_connections(12)
            .connect_with(template.clone().database(&name))
            .await
            .expect("connect to copy database");
        Self {
            template,
            name,
            pool,
        }
    }

    async fn connect_one(&self) -> PgConnection {
        PgConnection::connect_with(&self.template.clone().database(&self.name))
            .await
            .expect("connect dedicated session to copy database")
    }

    async fn drop_now(self) {
        self.pool.close().await;
        let drop_sql = format!(r#"DROP DATABASE IF EXISTS "{}" WITH (FORCE)"#, self.name);
        if let Ok(mut admin) =
            PgConnection::connect_with(&self.template.clone().database("postgres")).await
        {
            let _ = sqlx::raw_sql(sqlx::AssertSqlSafe(drop_sql))
                .execute(&mut admin)
                .await;
            let _ = admin.close().await;
        }
    }
}

/// Ground-truth row-by-row daily count directly from `torrents_torrent_sources`.
async fn ground_truth_daily(
    pool: &PgPool,
    span: Span,
    sources: Option<&[String]>,
) -> Vec<TorrentBucket> {
    let rows = sqlx::query(
        "SELECT source,
                updated_at > created_at + interval '1 hour' AS updated,
                date_trunc('day', updated_at, 'UTC') AS at,
                count(*)::bigint AS count
         FROM torrents_torrent_sources
         WHERE ($1::timestamptz IS NULL OR updated_at >= $1)
           AND ($2::timestamptz IS NULL OR updated_at <= $2)
           AND ($3::text[] IS NULL OR source = ANY($3))
         GROUP BY source, at, updated
         ORDER BY source, at, updated",
    )
    .bind(span.from)
    .bind(span.until)
    .bind(sources)
    .fetch_all(pool)
    .await
    .expect("ground truth query");
    rows.iter()
        .map(|row| TorrentBucket::from_row(row).expect("decode ground truth bucket"))
        .collect()
}

fn info_hash(id: u8) -> Vec<u8> {
    let mut bytes = vec![0u8; 20];
    bytes[0] = id;
    bytes[19] = id;
    bytes
}

fn moment(idx: usize) -> DateTime<Utc> {
    MOMENTS[idx].parse().expect("valid moment")
}

async fn reset_sources(pool: &PgPool) {
    sqlx::raw_sql("DELETE FROM torrents; DELETE FROM torrent_sources;")
        .execute(pool)
        .await
        .expect("clean tables");
    for &(key, name) in SOURCES {
        sqlx::query("INSERT INTO torrent_sources (key, name, created_at, updated_at) VALUES ($1, $2, now(), now())")
            .bind(key)
            .bind(name)
            .execute(pool)
            .await
            .expect("seed torrent_sources");
    }
}

#[derive(Debug, Clone, PartialEq)]
enum Step {
    Insert {
        torrent: u8,
        source: usize,
        created: usize,
        updated: usize,
    },
    UpsertMove {
        torrent: u8,
        source: usize,
        new_updated: usize,
    },
    UpdateCreated {
        torrent: u8,
        source: usize,
        new_created: usize,
    },
    DeleteTorrent {
        torrent: u8,
    },
    DeleteSourceLink {
        torrent: u8,
        source: usize,
    },
    DeleteAndRestoreExtraSource,
    TruncateSources,
}

#[derive(Debug, Clone, PartialEq)]
struct History {
    steps: Vec<Step>,
    query_from: Option<usize>,
    query_until: Option<usize>,
    filter_source: Option<usize>,
}

fn gen_history(g: &mut Source) -> History {
    let n = g.int(1..=14);
    let mut steps = Vec::with_capacity(n);
    for _ in 0..n {
        let pick = g.int(0..=11);
        let step = match pick {
            0..=3 => {
                let a = g.int(0..=MOMENTS.len() - 1);
                let b = g.int(0..=MOMENTS.len() - 1);
                Step::Insert {
                    torrent: g.int(0..=3),
                    source: g.int(0..=SOURCES.len() - 1),
                    created: a.min(b),
                    updated: a.max(b),
                }
            }
            4..=6 => Step::UpsertMove {
                torrent: g.int(0..=3),
                source: g.int(0..=SOURCES.len() - 1),
                new_updated: g.int(0..=MOMENTS.len() - 1),
            },
            7 => Step::UpdateCreated {
                torrent: g.int(0..=3),
                source: g.int(0..=SOURCES.len() - 1),
                new_created: g.int(0..=MOMENTS.len() - 1),
            },
            8 => Step::DeleteTorrent {
                torrent: g.int(0..=3),
            },
            9 => Step::DeleteSourceLink {
                torrent: g.int(0..=3),
                source: g.int(0..=SOURCES.len() - 1),
            },
            10 => Step::DeleteAndRestoreExtraSource,
            _ => Step::TruncateSources,
        };
        steps.push(step);
    }
    let a = g.int(0..=MOMENTS.len() - 1);
    let b = g.int(0..=MOMENTS.len() - 1);
    History {
        steps,
        query_from: g.bool_with(0.6).then_some(a.min(b)),
        query_until: g.bool_with(0.5).then_some(a.max(b)),
        filter_source: g.bool_with(0.3).then(|| g.int(0..=SOURCES.len() - 1)),
    }
}

fn shrink_history(
    history: &History,
    visit: &mut dyn FnMut(History) -> ControlFlow<()>,
) -> ControlFlow<()> {
    for idx in 0..history.steps.len() {
        let mut smaller = history.clone();
        smaller.steps.remove(idx);
        visit(smaller)?;
    }
    if history.query_from.is_some() {
        let mut smaller = history.clone();
        smaller.query_from = None;
        visit(smaller)?;
    }
    if history.query_until.is_some() {
        let mut smaller = history.clone();
        smaller.query_until = None;
        visit(smaller)?;
    }
    ControlFlow::Continue(())
}

async fn apply_history(
    pool: &PgPool,
    catalog: &Catalog,
    history: &History,
) -> Result<Seen, Refusal> {
    reset_sources(pool).await;
    let mut seen = Seen::nothing();
    let mut live_rows: BTreeMap<(u8, usize), (DateTime<Utc>, DateTime<Utc>)> = BTreeMap::new();

    for step in &history.steps {
        match *step {
            Step::Insert {
                torrent,
                source,
                created,
                updated,
            } => {
                let hash = info_hash(torrent);
                let src = SOURCES[source].0;
                let c = moment(created);
                let u = moment(updated);
                sqlx::query(
                    "INSERT INTO torrents (info_hash, name, size, private, created_at, updated_at, files_status)
                     VALUES ($1, 't', 1, false, now(), now(), 'no_info')
                     ON CONFLICT (info_hash) DO NOTHING",
                )
                .bind(&hash)
                .execute(pool)
                .await
                .expect("upsert torrent");
                let inserted = sqlx::query(
                    "INSERT INTO torrents_torrent_sources (source, info_hash, created_at, updated_at)
                     VALUES ($1, $2, $3, $4)
                     ON CONFLICT (source, info_hash) DO NOTHING",
                )
                .bind(src)
                .bind(&hash)
                .bind(c)
                .bind(u)
                .execute(pool)
                .await
                .expect("insert source link")
                .rows_affected();
                if inserted == 1 {
                    live_rows.insert((torrent, source), (c, u));
                    seen.mark(true, "inserted");
                }
            }
            Step::UpsertMove {
                torrent,
                source,
                new_updated,
            } => {
                let hash = info_hash(torrent);
                let src = SOURCES[source].0;
                let u = moment(new_updated);
                sqlx::query(
                    "INSERT INTO torrents (info_hash, name, size, private, created_at, updated_at, files_status)
                     VALUES ($1, 't', 1, false, now(), now(), 'no_info')
                     ON CONFLICT (info_hash) DO NOTHING",
                )
                .bind(&hash)
                .execute(pool)
                .await
                .expect("ensure torrent");
                sqlx::query(
                    "INSERT INTO torrents_torrent_sources (source, info_hash, created_at, updated_at)
                     VALUES ($1, $2, $3, $3)
                     ON CONFLICT (source, info_hash) DO UPDATE
                       SET updated_at = EXCLUDED.updated_at",
                )
                .bind(src)
                .bind(&hash)
                .bind(u)
                .execute(pool)
                .await
                .expect("upsert move");
                if let Some((old_c, old_u)) = live_rows.get(&(torrent, source)).copied() {
                    seen.mark(old_u.date_naive() != u.date_naive(), "moved across days");
                    seen.mark(old_u.date_naive() == u.date_naive(), "updated same day");
                    live_rows.insert((torrent, source), (old_c, u));
                } else {
                    live_rows.insert((torrent, source), (u, u));
                }
            }
            Step::UpdateCreated {
                torrent,
                source,
                new_created,
            } => {
                let hash = info_hash(torrent);
                let src = SOURCES[source].0;
                let c = moment(new_created);
                let changed = sqlx::query(
                    "UPDATE torrents_torrent_sources SET created_at = $3
                     WHERE source = $1 AND info_hash = $2",
                )
                .bind(src)
                .bind(&hash)
                .bind(c)
                .execute(pool)
                .await
                .expect("update created_at")
                .rows_affected();
                if changed == 1 {
                    if let Some((_, u)) = live_rows.get(&(torrent, source)).copied() {
                        live_rows.insert((torrent, source), (c, u));
                        seen.mark(true, "updated created_at");
                    }
                }
            }
            Step::DeleteTorrent { torrent } => {
                let hash = info_hash(torrent);
                let had_links = live_rows.keys().any(|&(t, _)| t == torrent);
                sqlx::query("DELETE FROM torrents WHERE info_hash = $1")
                    .bind(&hash)
                    .execute(pool)
                    .await
                    .expect("delete torrent");
                live_rows.retain(|&(t, _), _| t != torrent);
                seen.mark(had_links, "deleted via torrent cascade");
            }
            Step::DeleteSourceLink { torrent, source } => {
                let hash = info_hash(torrent);
                let src = SOURCES[source].0;
                let removed = sqlx::query(
                    "DELETE FROM torrents_torrent_sources WHERE source = $1 AND info_hash = $2",
                )
                .bind(src)
                .bind(&hash)
                .execute(pool)
                .await
                .expect("delete source link")
                .rows_affected();
                live_rows.remove(&(torrent, source));
                seen.mark(removed == 1, "deleted source link");
            }
            Step::DeleteAndRestoreExtraSource => {
                let had_extra = live_rows.keys().any(|&(_, s)| s == 2);
                sqlx::query("DELETE FROM torrent_sources WHERE key = 'extra'")
                    .execute(pool)
                    .await
                    .expect("cascade delete source");
                sqlx::query(
                    "INSERT INTO torrent_sources (key, name, created_at, updated_at)
                     VALUES ('extra', 'Extra', now(), now())",
                )
                .execute(pool)
                .await
                .expect("restore extra source");
                live_rows.retain(|&(_, s), _| s != 2);
                seen.mark(had_extra, "deleted via source cascade");
            }
            Step::TruncateSources => {
                let had_any = !live_rows.is_empty();
                sqlx::raw_sql("TRUNCATE torrents_torrent_sources")
                    .execute(pool)
                    .await
                    .expect("truncate torrents_torrent_sources");
                live_rows.clear();
                seen.mark(had_any, "truncated");
            }
        }
    }

    // 1. Always check "All" (from = None, until = None) — pure daily rollup read!
    let all_span = Span {
        from: None,
        until: None,
    };
    let all_query =
        TorrentMetricsQuery::new(BucketLength::Day, all_span, None).expect("daily All accepted");
    let actual_all = catalog
        .torrent_metrics(all_query)
        .await
        .expect("query daily All");
    let expected_all = ground_truth_daily(pool, all_span, None).await;
    if actual_all != expected_all {
        return Err(Refusal::new(
            "daily All mismatch",
            format!("actual={actual_all:?}\nexpected={expected_all:?}"),
        ));
    }

    // 2. Also check the generated span (may be bounded, mid-day edges, or filtered by source).
    let span = Span {
        from: history.query_from.map(moment),
        until: history.query_until.map(moment),
    };
    let sources = history
        .filter_source
        .map(|idx| vec![SOURCES[idx].0.to_owned()]);
    let query =
        TorrentMetricsQuery::new(BucketLength::Day, span, sources.clone()).expect("daily accepted");
    let actual = catalog.torrent_metrics(query).await.expect("query daily");
    let expected = ground_truth_daily(pool, span, sources.as_deref()).await;
    if actual != expected {
        return Err(Refusal::new(
            "daily span mismatch",
            format!("span={span:?} sources={sources:?}\nactual={actual:?}\nexpected={expected:?}"),
        ));
    }

    seen.mark(!actual_all.is_empty(), "non-empty All");
    seen.mark(
        span.from.is_some() || span.until.is_some(),
        "bounded daily query",
    );
    Ok(seen)
}

#[test]
#[ignore = "requires a live PostgreSQL (set BITMAGNET_SEARCH_TEST_DATABASE_URL)"]
fn daily_counts_match_row_scan_for_generated_histories() {
    let runtime = Runtime::new().expect("tokio runtime");
    let db = runtime.block_on(CopyDb::create("histories"));
    let catalog = Catalog::new(db.pool.clone(), Duration::from_secs(10));

    let config = Config::default()
        .name("daily_counts_histories")
        .seed(20_270_103)
        .tests(120)
        .no_regressions();
    let report = run(
        &config,
        gen_history.with_shrink(shrink_history),
        |history: History| runtime.block_on(apply_history(&db.pool, &catalog, &history)),
    );
    runtime.block_on(db.drop_now());

    assert_seen(
        &report,
        [
            ("inserted", 80),
            ("moved across days", 25),
            ("updated same day", 10),
            ("updated created_at", 10),
            ("deleted via torrent cascade", 20),
            ("deleted source link", 15),
            ("deleted via source cascade", 10),
            ("truncated", 15),
            ("non-empty All", 50),
            ("bounded daily query", 50),
        ],
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires a live PostgreSQL (set BITMAGNET_SEARCH_TEST_DATABASE_URL)"]
async fn concurrent_saves_neither_lose_a_count_nor_block_each_other() {
    let db = CopyDb::create("concurrent").await;
    reset_sources(&db.pool).await;
    let catalog = Catalog::new(db.pool.clone(), Duration::from_secs(10));

    // Part 1: Verify two concurrent saves on the same (source, day, updated) on distinct
    // shards do not block each other while one transaction stays uncommitted.
    let mut conn_a = db.connect_one().await;
    let pid_a: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut conn_a)
        .await
        .expect("pid a");
    let shard_a = pid_a & 15;
    let mut held = Vec::new();
    let mut conn_b = loop {
        let mut candidate = db.connect_one().await;
        let pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut candidate)
            .await
            .expect("pid candidate");
        if (pid & 15) != shard_a {
            break candidate;
        }
        held.push(candidate);
        assert!(held.len() < 32, "expected distinct backend PID shard");
    };
    drop(held);

    let day_one: DateTime<Utc> = "2024-05-01T10:00:00Z".parse().expect("ts");
    let day_two: DateTime<Utc> = "2024-05-02T10:00:00Z".parse().expect("ts");

    let mut tx_a = conn_a.begin().await.expect("begin tx_a");
    let hash_a = info_hash(201);
    sqlx::query(
        "INSERT INTO torrents (info_hash, name, size, private, created_at, updated_at, files_status)
         VALUES ($1, 'a', 1, false, now(), now(), 'no_info')",
    )
    .bind(&hash_a)
    .execute(&mut *tx_a)
    .await
    .expect("insert torrent a");
    sqlx::query(
        "INSERT INTO torrents_torrent_sources (source, info_hash, created_at, updated_at)
         VALUES ('dht', $1, $2, $2)",
    )
    .bind(&hash_a)
    .bind(day_one)
    .execute(&mut *tx_a)
    .await
    .expect("insert source a");

    // While tx_a holds its lock uncommitted, tx_b saves on the EXACT same (source, day, updated)
    // with a tight lock_timeout: sharding means tx_b does not wait on tx_a.
    let mut tx_b = conn_b.begin().await.expect("begin tx_b");
    sqlx::query("SET LOCAL lock_timeout = '500ms'")
        .execute(&mut *tx_b)
        .await
        .expect("set lock_timeout");
    let hash_b = info_hash(202);
    sqlx::query(
        "INSERT INTO torrents (info_hash, name, size, private, created_at, updated_at, files_status)
         VALUES ($1, 'b', 1, false, now(), now(), 'no_info')",
    )
    .bind(&hash_b)
    .execute(&mut *tx_b)
    .await
    .expect("insert torrent b");
    sqlx::query(
        "INSERT INTO torrents_torrent_sources (source, info_hash, created_at, updated_at)
         VALUES ('dht', $1, $2, $2)",
    )
    .bind(&hash_b)
    .bind(day_one)
    .execute(&mut *tx_b)
    .await
    .expect("tx_b must not block on tx_a's shard");
    tx_b.commit().await.expect("commit tx_b");
    tx_a.commit().await.expect("commit tx_a");

    let all_span = Span {
        from: None,
        until: None,
    };
    let actual = catalog
        .torrent_metrics(TorrentMetricsQuery::new(BucketLength::Day, all_span, None).unwrap())
        .await
        .expect("daily all after non-blocking pair");
    let expected = ground_truth_daily(&db.pool, all_span, None).await;
    assert_eq!(actual, expected);
    assert_eq!(actual.len(), 1);
    assert_eq!(actual[0].count, 2);

    // Part 2: 8 concurrent workers inserting, moving across days, and deleting torrents simultaneously.
    let workers = 8usize;
    let barrier = Arc::new(Barrier::new(workers));
    let mut handles = Vec::with_capacity(workers);
    for worker in 0..workers {
        let pool = db.pool.clone();
        let barrier = Arc::clone(&barrier);
        handles.push(tokio::spawn(async move {
            barrier.wait().await;
            for i in 0..25u8 {
                let id = u8::try_from(worker * 25 + usize::from(i)).expect("id");
                let hash = info_hash(id);
                sqlx::query(
                    "INSERT INTO torrents (info_hash, name, size, private, created_at, updated_at, files_status)
                     VALUES ($1, 'w', 1, false, now(), now(), 'no_info')
                     ON CONFLICT (info_hash) DO NOTHING",
                )
                .bind(&hash)
                .execute(&pool)
                .await
                .expect("insert torrent");
                sqlx::query(
                    "INSERT INTO torrents_torrent_sources (source, info_hash, created_at, updated_at)
                     VALUES ('dht', $1, $2, $2)",
                )
                .bind(&hash)
                .bind(day_one)
                .execute(&pool)
                .await
                .expect("insert source");

                // Move half of them to day_two (updated = true).
                if i % 2 == 0 {
                    sqlx::query(
                        "UPDATE torrents_torrent_sources
                         SET updated_at = $2
                         WHERE source = 'dht' AND info_hash = $1",
                    )
                    .bind(&hash)
                    .bind(day_two)
                    .execute(&pool)
                    .await
                    .expect("move to day_two");
                }
                // Delete a quarter of them via torrents cascade.
                if i % 4 == 0 {
                    sqlx::query("DELETE FROM torrents WHERE info_hash = $1")
                        .bind(&hash)
                        .execute(&pool)
                        .await
                        .expect("delete torrent");
                }
            }
        }));
    }
    for handle in handles {
        handle.await.expect("worker task finished");
    }

    let actual = catalog
        .torrent_metrics(TorrentMetricsQuery::new(BucketLength::Day, all_span, None).unwrap())
        .await
        .expect("daily all after concurrent stress");
    let expected = ground_truth_daily(&db.pool, all_span, None).await;
    assert_eq!(actual, expected, "concurrent saves lost or gained counts");

    let shards_used: i64 =
        sqlx::query_scalar("SELECT count(DISTINCT shard) FROM torrent_source_daily_counts")
            .fetch_one(&db.pool)
            .await
            .expect("count shards");
    assert!(
        shards_used >= 2,
        "expected concurrent sessions to spread across multiple shards, got {shards_used}"
    );

    conn_a.close().await.expect("close conn_a");
    conn_b.close().await.expect("close conn_b");
    db.drop_now().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires a live PostgreSQL (set BITMAGNET_SEARCH_TEST_DATABASE_URL)"]
async fn online_backfill_is_exact_under_concurrent_writes() {
    let db = CopyDb::create("backfill").await;
    reset_sources(&db.pool).await;
    let catalog = Catalog::new(db.pool.clone(), Duration::from_secs(10));

    // Simulate a live populated database right after migration 49: ready = false,
    // daily counts table empty, pre-existing rows already in torrents_torrent_sources.
    sqlx::raw_sql(
        "UPDATE torrent_source_daily_counts_state SET ready = false WHERE one_row;
         DELETE FROM torrent_source_daily_counts;
         DELETE FROM torrent_source_daily_counts_deltas;",
    )
    .execute(&db.pool)
    .await
    .expect("enter pre-backfill state");

    let now = Utc::now();
    let old_day = now - TimeDelta::days(400);
    let recent_day = now - TimeDelta::days(2);
    for i in 0..80u8 {
        let hash = info_hash(i);
        let ts = if i < 60 {
            old_day + TimeDelta::days(i64::from(i % 30))
        } else {
            recent_day
        };
        let src = if i % 3 == 0 { "rarbg" } else { "dht" };
        sqlx::query(
            "INSERT INTO torrents (info_hash, name, size, private, created_at, updated_at, files_status)
             VALUES ($1, 'pre', 1, false, now(), now(), 'no_info')",
        )
        .bind(&hash)
        .execute(&db.pool)
        .await
        .expect("seed pre-existing torrent");
        sqlx::query(
            "INSERT INTO torrents_torrent_sources (source, info_hash, created_at, updated_at)
             VALUES ($1, $2, $3, $3)",
        )
        .bind(src)
        .bind(&hash)
        .bind(ts)
        .execute(&db.pool)
        .await
        .expect("seed pre-existing source");
    }
    // Clear deltas created by seeding above to mirror rows that existed BEFORE migration 49.
    sqlx::query("DELETE FROM torrent_source_daily_counts_deltas")
        .execute(&db.pool)
        .await
        .expect("clear pre-migration deltas");

    // Before backfill completes: unbounded All is cleanly refused, while <= 8 days falls back.
    let all_span = Span {
        from: None,
        until: None,
    };
    let refused = catalog
        .torrent_metrics(TorrentMetricsQuery::new(BucketLength::Day, all_span, None).unwrap())
        .await;
    assert!(
        matches!(refused, Err(Error::Refused(ref msg)) if msg.contains("first fill")),
        "expected first-fill refusal before backfill, got {refused:?}"
    );
    let short_span = Span {
        from: Some(now - TimeDelta::days(5)),
        until: None,
    };
    let fallback_buckets = catalog
        .torrent_metrics(TorrentMetricsQuery::new(BucketLength::Day, short_span, None).unwrap())
        .await
        .expect("<= 8 days falls back cleanly before backfill");
    assert_eq!(
        fallback_buckets,
        ground_truth_daily(&db.pool, short_span, None).await
    );

    // Start an uncommitted transaction BEFORE backfill (its xid is active in backfill's snapshot)
    // and commit it only AFTER backfill starts, PLUS an aborted transaction.
    let mut inflight_conn = db.connect_one().await;
    let mut inflight_tx = inflight_conn.begin().await.expect("begin inflight");
    let inflight_hash = info_hash(250);
    sqlx::query(
        "INSERT INTO torrents (info_hash, name, size, private, created_at, updated_at, files_status)
         VALUES ($1, 'inflight', 1, false, now(), now(), 'no_info')",
    )
    .bind(&inflight_hash)
    .execute(&mut *inflight_tx)
    .await
    .expect("inflight torrent");
    sqlx::query(
        "INSERT INTO torrents_torrent_sources (source, info_hash, created_at, updated_at)
         VALUES ('dht', $1, $2, $2)",
    )
    .bind(&inflight_hash)
    .bind(recent_day)
    .execute(&mut *inflight_tx)
    .await
    .expect("inflight source");

    let mut aborted_conn = db.connect_one().await;
    let mut aborted_tx = aborted_conn.begin().await.expect("begin aborted");
    let aborted_hash = info_hash(251);
    sqlx::query(
        "INSERT INTO torrents (info_hash, name, size, private, created_at, updated_at, files_status)
         VALUES ($1, 'aborted', 1, false, now(), now(), 'no_info')",
    )
    .bind(&aborted_hash)
    .execute(&mut *aborted_tx)
    .await
    .expect("aborted torrent");
    sqlx::query(
        "INSERT INTO torrents_torrent_sources (source, info_hash, created_at, updated_at)
         VALUES ('dht', $1, $2, $2)",
    )
    .bind(&aborted_hash)
    .bind(recent_day)
    .execute(&mut *aborted_tx)
    .await
    .expect("aborted source");

    // Run online backfill concurrently with live inserts, moves, and deletes,
    // plus committing inflight_tx and rolling back aborted_tx.
    let mut backfill_conn = db.connect_one().await;
    let backfill_task = tokio::spawn(async move {
        sqlx::query("CALL public.backfill_torrent_source_daily_counts()")
            .execute(&mut backfill_conn)
            .await
            .expect("online backfill procedure");
        // Calling a second time is an idempotent no-op.
        sqlx::query("CALL public.backfill_torrent_source_daily_counts()")
            .execute(&mut backfill_conn)
            .await
            .expect("idempotent second backfill call");
        backfill_conn.close().await.expect("close backfill conn");
    });

    let writer_pool = db.pool.clone();
    let writer_task = tokio::spawn(async move {
        for i in 100..140u8 {
            let hash = info_hash(i);
            sqlx::query(
                "INSERT INTO torrents (info_hash, name, size, private, created_at, updated_at, files_status)
                 VALUES ($1, 'live', 1, false, now(), now(), 'no_info')",
            )
            .bind(&hash)
            .execute(&writer_pool)
            .await
            .expect("live insert torrent");
            sqlx::query(
                "INSERT INTO torrents_torrent_sources (source, info_hash, created_at, updated_at)
                 VALUES ('dht', $1, $2, $2)",
            )
            .bind(&hash)
            .bind(recent_day)
            .execute(&writer_pool)
            .await
            .expect("live insert source");
        }
        // Move some pre-existing torrents to a new day and delete others concurrently.
        for i in 0..10u8 {
            sqlx::query("UPDATE torrents_torrent_sources SET updated_at = $2 WHERE info_hash = $1")
                .bind(info_hash(i))
                .bind(now)
                .execute(&writer_pool)
                .await
                .expect("live move");
        }
        for i in 10..20u8 {
            sqlx::query("DELETE FROM torrents WHERE info_hash = $1")
                .bind(info_hash(i))
                .execute(&writer_pool)
                .await
                .expect("live delete");
        }
    });

    tokio::time::sleep(Duration::from_millis(20)).await;
    inflight_tx.commit().await.expect("commit inflight tx");
    aborted_tx.rollback().await.expect("rollback aborted tx");
    inflight_conn.close().await.expect("close inflight conn");
    aborted_conn.close().await.expect("close aborted conn");

    writer_task.await.expect("writer task");
    backfill_task.await.expect("backfill task");

    let ready: bool =
        sqlx::query_scalar("SELECT ready FROM torrent_source_daily_counts_state WHERE one_row")
            .fetch_one(&db.pool)
            .await
            .expect("read ready");
    assert!(ready, "backfill must mark state ready");

    let leftover_deltas: i64 =
        sqlx::query_scalar("SELECT count(*) FROM torrent_source_daily_counts_deltas")
            .fetch_one(&db.pool)
            .await
            .expect("count deltas");
    assert_eq!(leftover_deltas, 0, "staging deltas must be drained");

    let actual_all = catalog
        .torrent_metrics(TorrentMetricsQuery::new(BucketLength::Day, all_span, None).unwrap())
        .await
        .expect("daily All after backfill");
    let expected_all = ground_truth_daily(&db.pool, all_span, None).await;
    assert_eq!(
        actual_all, expected_all,
        "online backfill diverged from ground truth"
    );
    assert!(
        actual_all
            .iter()
            .any(|b| b.at.date_naive() == old_day.date_naive()),
        "All query must include >1-year-old buckets"
    );

    db.drop_now().await;
}
