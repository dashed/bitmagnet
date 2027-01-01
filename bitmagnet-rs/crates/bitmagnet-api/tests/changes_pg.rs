//! What the changes of the web app do in PostgreSQL, from the request to the answer. The server has the
//! role of `testdata/roles/api_changes.sql`, so a right that it lacks fails here. Needs a migrated
//! database that nothing uses at the moment, as each test works in a copy of it:
//!
//! ```sh
//! BITMAGNET_PROCESSOR_TEST_DATABASE_URL=postgres://... \
//!     cargo test -p bitmagnet-api --test changes_pg -- --ignored
//! ```
//!
//! `user_changes.spock` has the same requests beside a worker.

// The overlapping import keeps the complete worker poll in a timed join.
// Its layout needs more than the default 128 nested compiler queries.
#![recursion_limit = "256"]

#[path = "../../bitmagnet-queue/tests/consume/batch.rs"]
mod batch_worker;
#[path = "../../bitmagnet-processor/tests/worker_pg/commit_proxy.rs"]
#[allow(dead_code, reason = "only the commit gate is needed here")]
mod commit_proxy;
#[path = "../../bitmagnet-queue/tests/consume/mod.rs"]
mod consume;
#[path = "../../bitmagnet-processor/tests/drive/mod.rs"]
#[allow(dead_code, reason = "only a program that spock starts needs all of it")]
mod drive;
#[path = "../../bitmagnet-queue/tests/reprocess/mod.rs"]
mod reprocess;

use std::panic::{resume_unwind, AssertUnwindSafe};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::Result;
use axum::body::Body;
use axum::http::{header, Request, StatusCode};
use axum::Router;
use bitmagnet_api::{Api, Server};
use bitmagnet_db::Reader;
use bitmagnet_queue::{
    AdmittedConsumeOutcome, BatchPlanner, QueueStore, PROCESS_TORRENT, PROCESS_TORRENT_BATCH,
};
use bitmagnet_service::catalog::Catalog;
use bitmagnet_service::health::{Health, HealthConfig};
use bitmagnet_service::{Changes, Search};
use commit_proxy::{CommitProxy, Fate};
use drive::Database;
use futures::FutureExt as _;
use reqwest::Url;
use serde_json::{json, Value};
use sqlx::{PgConnection, PgPool};
use tower::ServiceExt as _;

const TEMPLATE_URL: &str = "BITMAGNET_PROCESSOR_TEST_DATABASE_URL";
/// Longer than PostgreSQL takes to find a deadlock.
const TIME_LIMIT: Duration = Duration::from_secs(4);
/// A hash with this at its end is of no torrent.
const GONE: u32 = 999;
const BATCH_ROWS: &str = "SELECT to_jsonb(job)::text FROM queue_jobs AS job ORDER BY id";

/// Only changes are sent.
struct NoSearch;

impl Search for NoSearch {}

struct World {
    api: Router,
    /// The way of a superuser.
    admin: PgPool,
}

impl World {
    async fn open(role: &str, admin: PgPool) -> Result<Self> {
        Ok(Self {
            api: Api::new().serve(Server {
                search: Arc::new(NoSearch),
                catalog: Catalog::new(PgPool::connect_lazy(role)?, TIME_LIMIT),
                changes: Some(Changes::new(PgPool::connect(role).await?, TIME_LIMIT)),
                // Nobody asks for it here, so it gets no connection to this database.
                health: Health::start(
                    PgPool::connect_lazy("postgres://127.0.0.1:1/nobody")?,
                    HealthConfig::default(),
                ),
                version: String::new(),
                time_limit: 2 * TIME_LIMIT,
            }),
            admin,
        })
    }

    async fn ask(&self, path: &str, body: &Value) -> (StatusCode, Value) {
        let request = Request::post(path)
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(body.to_string()))
            .expect("a request");
        let answer = self.api.clone().oneshot(request).await.expect("an answer");
        let status = answer.status();
        let body = axum::body::to_bytes(answer.into_body(), usize::MAX).await;
        let body = serde_json::from_slice(&body.expect("a body")).expect("JSON");
        (status, body)
    }

    /// The answer to a request that has to work.
    async fn done(&self, path: &str, body: &Value) -> Value {
        let (status, answer) = self.ask(path, body).await;
        assert_eq!(status, StatusCode::OK, "{path} {body}: {answer}");
        answer
    }

    async fn sql(&self, sql: &'static str) {
        let done = sqlx::raw_sql(sql).execute(&self.admin).await;
        done.unwrap_or_else(|error| panic!("{sql}: {error}"));
    }

    /// One text for each row.
    async fn rows(&self, sql: &'static str) -> Vec<String> {
        let rows = sqlx::query_scalar(sql).fetch_all(&self.admin).await;
        rows.unwrap_or_else(|error| panic!("{sql}: {error}"))
    }

    /// Returns once this many statements wait for a lock.
    async fn waits(&self, wanted: i64) {
        let waits = "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() \
                     AND wait_event_type = 'Lock'";
        let since = Instant::now();
        loop {
            let count = sqlx::query_scalar(waits).fetch_one(&self.admin).await;
            let count: i64 = count.expect("pg_stat_activity");
            if count >= wanted {
                break;
            }
            // A request that does not wait has ended by then.
            assert!(
                since.elapsed() < 2 * TIME_LIMIT,
                "{count} wait, not {wanted}"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    async fn tags(&self) -> Vec<String> {
        let tags = "SELECT right(encode(info_hash, 'hex'), 1) || ' ' || name \
                    FROM torrent_tags ORDER BY 1";
        self.rows(tags).await
    }
}

fn hash(number: u32) -> String {
    format!("{number:040}")
}

fn hashes(numbers: &[u32]) -> Vec<String> {
    numbers.iter().copied().map(hash).collect()
}

/// Runs `test` in a database with the torrents 1 to 3, no tag and no job.
async fn with_a_database(name: &str, test: impl AsyncFnOnce(&World)) -> Result<()> {
    with_a_database_set_up(name, "SELECT 1", test).await
}

/// As [`with_a_database`]. `set_up` runs before the server connects.
async fn with_a_database_set_up(
    name: &str,
    set_up: &'static str,
    test: impl AsyncFnOnce(&World),
) -> Result<()> {
    with_a_copy(name, async |role, admin| {
        sqlx::raw_sql(set_up).execute(&admin).await?;
        let world = World::open(role, admin).await?;
        world
            .sql(
                "TRUNCATE queue_jobs, reprocess_batch_requests, torrents CASCADE; \
                 INSERT INTO torrents (info_hash, name, size, private, created_at, updated_at) \
                 SELECT decode(lpad(n::text, 40, '0'), 'hex'), 'torrent ' || n, 1, false, now(), now() \
                 FROM generate_series(1, 3) AS n",
            )
            .await;
        test(&world).await;
        Ok(())
    })
    .await
}

async fn with_a_copy(
    name: &str,
    check: impl AsyncFnOnce(&str, PgPool) -> Result<()>,
) -> Result<()> {
    let mut database = Database::copy(TEMPLATE_URL, name).await?;
    let ended = AssertUnwindSafe(async {
        let role = database.roles("api_changes.sql").await?;
        let admin = PgPool::connect(&database.url).await?;
        check(&role, admin).await
    })
    .catch_unwind()
    .await;
    database.drop().await?;
    ended.unwrap_or_else(|panic| resume_unwind(panic))
}

/// Only the connection of the writer goes this way. The observer goes directly.
async fn holding_commits(mut url: Url) -> (Url, CommitProxy) {
    let host = (url.host_str().unwrap(), url.port().unwrap_or(5432));
    let postgres = tokio::net::lookup_host(host).await.unwrap().next().unwrap();
    let proxy = CommitProxy::before(postgres).await;
    url.set_ip_host(proxy.address.ip()).unwrap();
    url.set_port(Some(proxy.address.port())).unwrap();
    url.set_query(Some("sslmode=disable"));
    url.query_pairs_mut()
        .append_pair("application_name", &proxy.address.to_string());
    (url, proxy)
}

#[tokio::test]
#[ignore = "requires a live PostgreSQL (set BITMAGNET_PROCESSOR_TEST_DATABASE_URL)"]
async fn tags_change_on_all_torrents_or_on_none() -> Result<()> {
    with_a_database("api_tags", async |world| {
        let change = async |torrents: &[u32], change: Value| {
            let body = json!({ "infoHashes": hashes(torrents), "change": change });
            world.ask("/api/torrents/tags", &body).await
        };
        let changed = async |torrents: &[u32], what: Value| {
            let (status, answer) = change(torrents, what).await;
            assert_eq!(status, StatusCode::OK, "{answer}");
            answer["changed"].as_u64().expect("a number")
        };

        // The first number is how many torrents changed. The same request again changes none.
        let add = json!({ "add": ["seen", "good"] });
        assert_eq!(changed(&[2, 1], add.clone()).await, 2);
        assert_eq!(changed(&[2, 1], add.clone()).await, 0);
        assert_eq!(world.tags().await, ["1 good", "1 seen", "2 good", "2 seen"]);
        assert_eq!(changed(&[1, 2, 3], json!({ "add": ["good"] })).await, 1);

        assert_eq!(changed(&[1, 3], json!({ "set": ["good", "new"] })).await, 2);
        assert_eq!(changed(&[1, 3], json!({ "set": ["good", "new"] })).await, 0);
        let all = ["1 good", "1 new", "2 good", "2 seen", "3 good", "3 new"];
        assert_eq!(world.tags().await, all);

        // One of them is not there.
        for what in [json!({ "add": ["other"] }), json!({ "set": [] })] {
            let (status, answer) = change(&[1, GONE, 2], what).await;
            assert_eq!(status, StatusCode::NOT_FOUND);
            assert_eq!(answer["error"]["code"], "torrents_not_found");
            assert_eq!(answer["error"]["infoHashes"], json!([hash(GONE)]));
            assert_eq!(world.tags().await, all);
        }

        assert_eq!(
            changed(&[1, GONE, 2], json!({ "remove": ["good"] })).await,
            2
        );
        assert_eq!(world.tags().await, ["1 new", "2 seen", "3 good", "3 new"]);
        assert_eq!(changed(&[1, 2, 3], json!({ "set": [] })).await, 3);
        assert!(world.tags().await.is_empty());
    })
    .await
}

/// Each of the two sees none of the other's tags in its own snapshot, and would leave both.
#[tokio::test]
#[ignore = "requires a live PostgreSQL (set BITMAGNET_PROCESSOR_TEST_DATABASE_URL)"]
async fn two_that_set_the_tags_leave_those_of_one() -> Result<()> {
    with_a_database("api_two_sets", async |world| {
        let set = |tag: &str| json!({ "infoHashes": [hash(1)], "change": { "set": [tag] } });
        for _ in 0..10 {
            world.sql("TRUNCATE torrent_tags").await;
            // Both come as far as they can without a tag, and go on together.
            let mut holds = world.admin.begin().await.expect("begin");
            sqlx::raw_sql("LOCK TABLE torrent_tags IN SHARE MODE")
                .execute(&mut *holds)
                .await
                .expect("lock");
            let let_go = async {
                tokio::time::sleep(Duration::from_millis(100)).await;
                holds.rollback().await.expect("let go");
            };
            let (a, b) = (set("a"), set("b"));
            tokio::join!(
                world.done("/api/torrents/tags", &a),
                world.done("/api/torrents/tags", &b),
                let_go,
            );
            let tags = world.tags().await;
            assert!(tags == ["1 a"] || tags == ["1 b"], "{tags:?}");
        }
    })
    .await
}

const JOBS: &str = "SELECT concat_ws(' ', queue, status, priority, retries, \
        CASE WHEN run_after <= now() THEN 'due' ELSE 'later' END, payload) \
    FROM queue_jobs ORDER BY run_after, id";

/// The job of a crawler for this torrent, due now. As in Go, it leaves out what is as usual.
fn job(torrent: u32) -> String {
    let hash = hash(torrent);
    format!(r#"process_torrent pending 0 0 due {{"InfoHashes": ["{hash}"]}}"#)
}

#[tokio::test]
#[ignore = "requires a live PostgreSQL (set BITMAGNET_PROCESSOR_TEST_DATABASE_URL)"]
async fn a_reprocess_leaves_a_job_that_is_due_for_each_torrent() -> Result<()> {
    with_a_database("api_reprocess", async |world| {
        let path = "/api/torrents/reprocess";
        let request =
            |torrents: &[u32]| json!({ "infoHashes": hashes(torrents), "search": "apis" });

        let (status, answer) = world.ask(path, &request(&[1, GONE])).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert_eq!(answer["error"]["infoHashes"], json!([hash(GONE)]));
        assert!(world.rows(JOBS).await.is_empty());

        // In the order of the request. Sent again, it finds its jobs.
        for _ in 0..2 {
            let answer = world.done(path, &request(&[3, 1, 2])).await;
            assert_eq!(answer, json!({ "queued": 3 }));
            assert_eq!(world.rows(JOBS).await, [job(3), job(1), job(2)]);
        }

        // One that failed waits for its next try, behind the jobs of the crawler.
        world
            .sql(
                "UPDATE queue_jobs SET status = 'retry', retries = 2, priority = 10, \
                 run_after = now() + interval '1 day' WHERE payload::text LIKE '%01\"%'",
            )
            .await;
        world.done(path, &request(&[1])).await;
        assert_eq!(world.rows(JOBS).await, [job(3), job(2), job(1)]);

        // A worker has this one, and has read the torrent already.
        let mut worker = world.admin.begin().await.expect("begin");
        sqlx::query("SELECT FROM queue_jobs WHERE payload::text LIKE '%01\"%' FOR UPDATE")
            .execute(&mut *worker)
            .await
            .expect("claim");
        world.done(path, &request(&[1])).await;
        worker.rollback().await.expect("the worker is gone");
        assert_eq!(world.rows(JOBS).await, [job(3), job(2), job(1), job(1)]);
    })
    .await
}

#[tokio::test]
#[ignore = "requires a live PostgreSQL (set BITMAGNET_PROCESSOR_TEST_DATABASE_URL)"]
async fn a_job_says_where_to_look() -> Result<()> {
    with_a_database("api_reprocess_how", async |world| {
        let cases = [
            (
                json!({ "search": "none" }),
                json!({ "ClassifierFlags":
                        { "apis_enabled": false, "local_search_enabled": false } }),
            ),
            (
                json!({ "search": "local", "rematch": false }),
                json!({ "ClassifierFlags": { "apis_enabled": false } }),
            ),
            (
                json!({ "search": "apis", "rematch": true }),
                json!({ "ClassifyMode": 1 }),
            ),
        ];
        for (how, mut expected) in cases {
            world.sql("TRUNCATE queue_jobs").await;
            let mut request = how;
            request["infoHashes"] = json!(hashes(&[2]));
            world.done("/api/torrents/reprocess", &request).await;
            expected["InfoHashes"] = json!(hashes(&[2]));
            let payloads = world.rows("SELECT payload::text FROM queue_jobs").await;
            let [payload] = &payloads[..] else {
                panic!("{payloads:?}");
            };
            let payload: Value = serde_json::from_str(payload).expect("JSON");
            assert_eq!(payload, expected, "{request}");
        }
    })
    .await
}

#[tokio::test]
#[ignore = "requires a live PostgreSQL (set BITMAGNET_PROCESSOR_TEST_DATABASE_URL)"]
async fn a_repeated_request_queues_one_batch() -> Result<()> {
    with_a_database("api_reprocess_many", async |world| {
        let path = "/api/queue/reprocess";
        let id = |number: u32| format!("00000000-0000-4000-8000-{number:012}");
        let payload = async |number: u32, torrents: Value| {
            let request = json!({
                "requestId": id(number), "torrents": torrents, "search": "local", "rematch": true,
            });
            // The second one can come before the first has ended.
            let (a, b) = tokio::join!(world.ask(path, &request), world.ask(path, &request));
            let mut queued = [a.1["queued"] == true, b.1["queued"] == true];
            queued.sort_unstable();
            assert_eq!(queued, [false, true], "{a:?} {b:?}");
            // Also after the job is done.
            world
                .sql("UPDATE queue_jobs SET status = 'processed'")
                .await;
            assert_eq!(world.done(path, &request).await, json!({ "queued": false }));

            let sql = "SELECT concat_ws(' ', id, queue, priority) || payload::text \
                       FROM queue_jobs ORDER BY id DESC";
            let rows = world.rows(sql).await;
            assert_eq!(rows.len(), number as usize);
            let named = format!("{} process_torrent_batch 0", id(number));
            let payload = rows[0].strip_prefix(&named).expect(&rows[0]);
            let mut payload: Value = serde_json::from_str(payload).expect("JSON");
            let before = payload["UpdatedBefore"].take();
            assert!(
                before.as_str().is_some_and(|time| time.ends_with('Z')),
                "{before}"
            );
            payload
                .as_object_mut()
                .expect("an object")
                .remove("UpdatedBefore");
            payload
        };
        let expected = |more: Value| {
            let mut all = json!({
                "InfoHashGreaterThan": hash(0),
                "ClassifyMode": 1,
                "ClassifierFlags": { "apis_enabled": false },
                "ChunkSize": 10_000,
                "BatchSize": 100,
            });
            let (all_of, more) = (all.as_object_mut().expect("an object"), more);
            all_of.extend(more.as_object().expect("an object").clone());
            all
        };
        assert_eq!(payload(1, json!("all")).await, expected(json!({})));
        let orphans = json!({ "Orphans": true });
        assert_eq!(payload(2, json!("orphans")).await, expected(orphans));
        let types = json!({ "ContentTypes": ["tv_show", null] });
        let asked = json!({ "contentTypes": ["tv_show", null] });
        assert_eq!(payload(3, asked).await, expected(types));
    })
    .await
}

#[tokio::test]
#[ignore = "requires a live PostgreSQL (set BITMAGNET_PROCESSOR_TEST_DATABASE_URL)"]
async fn a_lost_batch_reply_can_be_retried() -> Result<()> {
    with_a_copy("api_batch_reply", async |role, admin| {
        let direct = World::open(role, admin.clone()).await?;
        let (url, mut proxy) = holding_commits(Url::parse(role)?).await;
        let held = World::open(url.as_str(), admin).await?;
        let path = "/api/queue/reprocess";
        let (_, _, batch) = requests_of_the_web_app()
            .into_iter()
            .find(|(_, route, _)| route == path)
            .expect("a recorded batch");
        let replies: Value = serde_json::from_str(&recorded("batchReplies.json"))?;
        let id = "00000000-0000-4000-8000-000000000001";
        let minimal = json!({ "requestId": id, "torrents": "all", "search": "local" });
        let pending = "SELECT concat_ws(' ', id, queue, status) FROM queue_jobs";

        let refusal =
            "CREATE OR REPLACE FUNCTION refuse_batch() RETURNS trigger LANGUAGE plpgsql AS $$ \
             BEGIN RAISE EXCEPTION 'batch refused'; END $$; \
             CREATE CONSTRAINT TRIGGER refuse_batch AFTER INSERT ON queue_jobs \
             DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION refuse_batch()";

        // The browser sends rematch explicitly. Other callers can leave it out.
        let outcomes = [None, Some(Fate::RolledBack), Some(Fate::ReplyLost)];
        for (request, lost) in [&minimal, &batch]
            .into_iter()
            .flat_map(|request| outcomes.map(|lost| (request, lost)))
        {
            let id = request["requestId"].as_str().expect("a batch ID");
            direct
                .sql("TRUNCATE queue_jobs, reprocess_batch_requests")
                .await;
            let (status, answer) = if let Some(fate) = lost {
                // Both breaks look the same to the API. Only the observer knows which committed.
                tokio::time::timeout(2 * TIME_LIMIT, async {
                    let response = held.ask(path, request);
                    tokio::pin!(response);
                    let commit = tokio::select! {
                        _ = &mut response => panic!("a reply before the commit"),
                        commit = proxy.held() => commit,
                    };
                    assert!(direct.rows(BATCH_ROWS).await.is_empty());
                    commit.end(fate).await;
                    tokio::select! {
                        _ = proxy.held() => panic!("the server repeated the batch on its own"),
                        answer = response => answer,
                    }
                })
                .await
                .expect("one commit and one reply")
            } else {
                // A definite refusal at COMMIT, after the INSERT succeeded.
                direct.sql(refusal).await;
                let reply = direct.ask(path, request).await;
                direct.sql("DROP TRIGGER refuse_batch ON queue_jobs").await;
                reply
            };

            let error = &answer["error"];
            let message = error["message"].as_str().expect("a message");
            if lost.is_some() {
                assert_eq!(status, StatusCode::GATEWAY_TIMEOUT);
                assert_eq!(error["code"], "outcome_unknown");
                assert!(message.contains("same request"));
            } else {
                assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
                assert_eq!(error["code"], "unavailable");
            }
            assert_eq!(error["temporary"], true);
            assert_eq!(message.contains("nothing has changed"), lost.is_none());
            assert!(answer.get("queued").is_none());
            assert_eq!(
                answer,
                replies[status.as_str()],
                "what the queue controls see"
            );

            let committed = lost == Some(Fate::ReplyLost);
            let before = direct.rows(BATCH_ROWS).await;
            let before_receipts = direct
                .rows("SELECT request_id || ' ' || updated_before::text FROM reprocess_batch_requests ORDER BY request_id")
                .await;
            assert_eq!(before.len(), usize::from(committed));
            assert_eq!(before_receipts.len(), usize::from(committed));
            let retry = direct.done(path, request).await;
            assert_eq!(retry, json!({ "queued": !committed }));
            assert_eq!(
                direct.rows(pending).await,
                [format!("{id} process_torrent_batch pending")]
            );
            let receipts = direct
                .rows("SELECT request_id || ' ' || updated_before::text FROM reprocess_batch_requests ORDER BY request_id")
                .await;
            assert_eq!(receipts.len(), 1);
            let matches_cutoff: bool = sqlx::query_scalar(
                "SELECT r.updated_before = (j.payload->>'UpdatedBefore')::timestamptz \
                 FROM reprocess_batch_requests AS r \
                 JOIN queue_jobs AS j ON j.id = r.request_id \
                 WHERE r.request_id = $1",
            )
            .bind(id)
            .fetch_one(&direct.admin)
            .await?;
            assert!(matches_cutoff, "receipt updated_before must match batch payload");
            if committed {
                assert!(
                    direct.rows(BATCH_ROWS).await == before,
                    "retry changed the committed batch"
                );
                assert_eq!(receipts, before_receipts, "retry changed the durable receipt");
            }
        }
        Ok(())
    })
    .await
}

/// A bulk reprocess request's durable receipt survives overdue job cleanup (`queue_delete_overdue_jobs`)
/// and operator purge (`POST /api/queue/purge`), preserving its original `updated_before` cutoff so
/// replaying the same `requestId` never enqueues a second batch job or captures newer torrents.
#[tokio::test]
#[ignore = "requires a live PostgreSQL (set BITMAGNET_PROCESSOR_TEST_DATABASE_URL)"]
async fn a_repeated_batch_request_stays_deduplicated_after_cleanup_and_purge() -> Result<()> {
    with_a_database("api_reprocess_durable_receipt", async |world| {
        let reprocess_path = "/api/queue/reprocess";
        let purge_path = "/api/queue/purge";
        let id = |number: u32| format!("00000000-0000-4000-8000-{number:012}");
        let req = |number: u32| {
            json!({
                "requestId": id(number),
                "torrents": "all",
                "search": "local",
                "rematch": true,
            })
        };

        // 0. Minimal rights check on `api_changes` role: SELECT + INSERT only (NO UPDATE, NO DELETE).
        let (can_select, can_insert, can_update, can_delete): (bool, bool, bool, bool) =
            sqlx::query_as(
                "SELECT \
                   has_table_privilege(current_database() || '_runtime', 'public.reprocess_batch_requests', 'SELECT'), \
                   has_table_privilege(current_database() || '_runtime', 'public.reprocess_batch_requests', 'INSERT'), \
                   has_table_privilege(current_database() || '_runtime', 'public.reprocess_batch_requests', 'UPDATE'), \
                   has_table_privilege(current_database() || '_runtime', 'public.reprocess_batch_requests', 'DELETE')",
            )
            .fetch_one(&world.admin)
            .await
            .expect("check runtime table privileges");
        assert!(can_select, "api_changes role needs SELECT on reprocess_batch_requests");
        assert!(can_insert, "api_changes role needs INSERT on reprocess_batch_requests");
        assert!(!can_update, "api_changes role must NOT have UPDATE on reprocess_batch_requests");
        assert!(!can_delete, "api_changes role must NOT have DELETE on reprocess_batch_requests");

        // Ensure original torrents 1..=3 have updated_at strictly in the past before request 1.
        world
            .sql("UPDATE torrents SET created_at = now() - interval '1 hour', updated_at = now() - interval '1 hour'")
            .await;

        // 1. Fresh requestId: inserts 1 durable receipt + 1 queue_jobs row with matching updated_before.
        let r1 = req(1);
        assert_eq!(world.done(reprocess_path, &r1).await, json!({ "queued": true }));
        let (cutoff_1, job_cutoff_1): (String, String) = sqlx::query_as(
            "SELECT r.updated_before::text, (j.payload->>'UpdatedBefore')::timestamptz::text \
             FROM reprocess_batch_requests AS r \
             JOIN queue_jobs AS j ON j.id = r.request_id \
             WHERE r.request_id = $1",
        )
        .bind(id(1))
        .fetch_one(&world.admin)
        .await
        .expect("fresh receipt and job");
        assert_eq!(cutoff_1, job_cutoff_1);
        assert_eq!(world.rows(BATCH_ROWS).await.len(), 1);

        // 2. Immediate replay with same requestId: 0 new jobs, preserves original updated_before.
        let before_immediate_replay = world.rows(BATCH_ROWS).await;
        assert_eq!(world.done(reprocess_path, &r1).await, json!({ "queued": false }));
        assert_eq!(world.rows(BATCH_ROWS).await, before_immediate_replay);
        let receipt_cutoff_1: String = sqlx::query_scalar(
            "SELECT updated_before::text FROM reprocess_batch_requests WHERE request_id = $1",
        )
        .bind(id(1))
        .fetch_one(&world.admin)
        .await
        .expect("receipt persists");
        assert_eq!(receipt_cutoff_1, cutoff_1);

        // 3. Settle batch job, run overdue cleanup (`queue_delete_overdue_jobs`), insert a NEW
        //    torrent strictly after cutoff_1, then replay requestId 1.
        let store = QueueStore::new(world.admin.clone());
        let outcome = batch_worker::run_batch(&store, chrono::Utc::now)
            .await
            .expect("settle batch 1");
        assert!(matches!(outcome, AdmittedConsumeOutcome::Enqueued { .. }));
        world
            .sql("UPDATE queue_jobs SET ran_at = now() - interval '8 days' WHERE queue = 'process_torrent_batch'")
            .await;
        let (deleted_overdue, _more, _oldest): (i64, bool, f64) =
            sqlx::query_as("SELECT deleted, more, oldest_overdue_seconds FROM public.queue_delete_overdue_jobs()")
                .fetch_one(&world.admin)
                .await
                .expect("run overdue cleanup");
        assert_eq!(deleted_overdue, 1, "overdue cleanup should remove settled batch job");
        let batch_count_after_cleanup: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM queue_jobs WHERE queue = 'process_torrent_batch'",
        )
        .fetch_one(&world.admin)
        .await
        .expect("count batch jobs");
        assert_eq!(batch_count_after_cleanup, 0);

        // Insert a new torrent strictly AFTER cutoff_1.
        world
            .sql(
                "INSERT INTO torrents (info_hash, name, size, private, created_at, updated_at) \
                 VALUES (decode(lpad('4', 40, '0'), 'hex'), 'torrent 4', 1, false, \
                         now() + interval '1 second', now() + interval '1 second')",
            )
            .await;
        let jobs_before_cleanup_replay = world.rows(BATCH_ROWS).await;

        // Replay requestId 1 AFTER overdue cleanup: MUST NOT enqueue a second job or capture torrent 4!
        assert_eq!(
            world.done(reprocess_path, &r1).await,
            json!({ "queued": false }),
            "replay after queue_delete_overdue_jobs must stay deduplicated"
        );
        assert_eq!(
            world.rows(BATCH_ROWS).await,
            jobs_before_cleanup_replay,
            "replay after cleanup must insert 0 new jobs"
        );
        let receipt_after_cleanup: String = sqlx::query_scalar(
            "SELECT updated_before::text FROM reprocess_batch_requests WHERE request_id = $1",
        )
        .bind(id(1))
        .fetch_one(&world.admin)
        .await
        .expect("receipt survives overdue cleanup");
        assert_eq!(receipt_after_cleanup, cutoff_1);

        // 4. Replay AFTER operator purge (`POST /api/queue/purge`).
        let r2 = req(2);
        assert_eq!(world.done(reprocess_path, &r2).await, json!({ "queued": true }));
        let cutoff_2: String = sqlx::query_scalar(
            "SELECT updated_before::text FROM reprocess_batch_requests WHERE request_id = $1",
        )
        .bind(id(2))
        .fetch_one(&world.admin)
        .await
        .expect("receipt 2 recorded");
        let purged = world
            .done(
                purge_path,
                &json!({ "queues": ["process_torrent_batch"], "statuses": null }),
            )
            .await;
        assert_eq!(purged, json!({ "deleted": 1, "left": 0, "done": true }));
        let jobs_before_purge_replay = world.rows(BATCH_ROWS).await;

        // Replay requestId 2 AFTER operator purge: MUST NOT enqueue a second job!
        assert_eq!(
            world.done(reprocess_path, &r2).await,
            json!({ "queued": false }),
            "replay after operator purge must stay deduplicated"
        );
        assert_eq!(
            world.rows(BATCH_ROWS).await,
            jobs_before_purge_replay,
            "replay after operator purge must insert 0 new jobs"
        );
        let receipt_after_purge: String = sqlx::query_scalar(
            "SELECT updated_before::text FROM reprocess_batch_requests WHERE request_id = $1",
        )
        .bind(id(2))
        .fetch_one(&world.admin)
        .await
        .expect("receipt survives operator purge");
        assert_eq!(receipt_after_purge, cutoff_2);

        // 5. Different fresh requestId after cleanup & purge: enqueues normally with new cutoff!
        let r3 = req(3);
        assert_eq!(world.done(reprocess_path, &r3).await, json!({ "queued": true }));
        let (cutoff_3, job_cutoff_3): (String, String) = sqlx::query_as(
            "SELECT r.updated_before::text, (j.payload->>'UpdatedBefore')::timestamptz::text \
             FROM reprocess_batch_requests AS r \
             JOIN queue_jobs AS j ON j.id = r.request_id \
             WHERE r.request_id = $1",
        )
        .bind(id(3))
        .fetch_one(&world.admin)
        .await
        .expect("fresh request 3 after cleanup and purge");
        assert_eq!(cutoff_3, job_cutoff_3);

        // 6. Pre-migration compatibility: an existing queue_jobs row with no receipt yet
        //    conflicts safely via insert_job_once without duplicating and backfills its receipt.
        sqlx::query(
            "INSERT INTO queue_jobs (id, fingerprint, queue, status, payload, run_after, archival_duration, created_at) \
             VALUES ($1, 'pre-migration-fp', 'process_torrent_batch', 'pending', '{}'::jsonb, now(), '7 days', now())",
        )
        .bind(id(4))
        .execute(&world.admin)
        .await
        .expect("seed pre-migration batch job");
        let r4 = req(4);
        assert_eq!(
            world.done(reprocess_path, &r4).await,
            json!({ "queued": false }),
            "pre-migration batch job in queue_jobs must not be duplicated"
        );
        let pre_migration_jobs: i64 =
            sqlx::query_scalar("SELECT count(*) FROM queue_jobs WHERE id = $1")
                .bind(id(4))
                .fetch_one(&world.admin)
                .await
                .expect("count pre-migration job");
        assert_eq!(pre_migration_jobs, 1);
    })
    .await
}

#[tokio::test]
#[ignore = "requires a live PostgreSQL (set BITMAGNET_PROCESSOR_TEST_DATABASE_URL)"]
async fn a_purge_deletes_what_matches_and_nobody_has() -> Result<()> {
    with_a_database("api_purge", async |world| {
        let path = "/api/queue/purge";
        let left = async || {
            let left = "SELECT concat_ws(' ', queue, status, count(*)) FROM queue_jobs \
                        GROUP BY queue, status ORDER BY 1";
            world.rows(left).await
        };
        // One more than a request deletes, and three others.
        world
            .sql(
                "INSERT INTO queue_jobs (fingerprint, queue, status, payload, run_after, \
                   archival_duration, created_at) \
                 SELECT fingerprint, queue, status::queue_job_status, '{}', now(), '7 days', now() \
                 FROM (SELECT n::text, 'a', 'processed' FROM generate_series(1, 10001) AS n \
                   UNION ALL VALUES ('x', 'a', 'failed'), ('y', 'b', 'processed'), \
                     ('z', 'b', 'pending')) AS jobs(fingerprint, queue, status)",
            )
            .await;
        let ended = json!({ "queues": ["a", "c"], "statuses": ["processed", "retry"] });
        let answer = world.done(path, &ended).await;
        let some = json!({ "deleted": 10_000, "left": 1, "done": false });
        assert_eq!(answer, some);
        let answer = world.done(path, &ended).await;
        assert_eq!(answer, json!({ "deleted": 1, "left": 0, "done": true }));
        let answer = world.done(path, &ended).await;
        assert_eq!(answer, json!({ "deleted": 0, "left": 0, "done": true }));
        assert_eq!(left().await, ["a failed 1", "b pending 1", "b processed 1"]);

        // A worker has one.
        let mut worker = world.admin.begin().await.expect("begin");
        sqlx::query("SELECT FROM queue_jobs WHERE status = 'pending' FOR UPDATE")
            .execute(&mut *worker)
            .await
            .expect("claim");
        let all = json!({ "queues": null, "statuses": null });
        let answer = world.done(path, &all).await;
        assert_eq!(answer, json!({ "deleted": 2, "left": 1, "done": true }));
        worker.rollback().await.expect("the worker is gone");
        assert_eq!(left().await, ["b pending 1"]);
        let answer = world.done(path, &all).await;
        assert_eq!(answer, json!({ "deleted": 1, "left": 0, "done": true }));
    })
    .await
}

#[tokio::test]
#[ignore = "requires a live PostgreSQL (set BITMAGNET_PROCESSOR_TEST_DATABASE_URL)"]
async fn a_change_that_has_to_wait_too_long_changes_nothing() -> Result<()> {
    with_a_database("api_too_late", async |world| {
        let mut holds = world.admin.begin().await.expect("begin");
        sqlx::raw_sql("LOCK TABLE queue_jobs IN ACCESS EXCLUSIVE MODE")
            .execute(&mut *holds)
            .await
            .expect("lock");
        let since = Instant::now();
        let request = json!({ "infoHashes": [hash(1)], "search": "apis" });
        let (status, answer) = world.ask("/api/torrents/reprocess", &request).await;
        let took = since.elapsed();
        assert_eq!(status, StatusCode::GATEWAY_TIMEOUT);
        assert_eq!(answer["error"]["code"], "timed_out");
        assert_eq!(answer["error"]["temporary"], true);
        assert!(took >= TIME_LIMIT && took < 2 * TIME_LIMIT, "{took:?}");
        holds.rollback().await.expect("let go");
        assert!(world.rows(JOBS).await.is_empty());
    })
    .await
}

#[tokio::test]
#[ignore = "requires a live PostgreSQL (set BITMAGNET_PROCESSOR_TEST_DATABASE_URL)"]
async fn a_change_that_loses_a_deadlock_starts_again() -> Result<()> {
    with_a_database("api_deadlock", async |world| {
        // Somebody has added the job, and wants the torrent afterwards. The change has the torrent, and
        // wants the job. PostgreSQL ends whoever looks first, and this one never looks.
        let mut other = world.admin.begin().await.expect("begin");
        sqlx::raw_sql("SET LOCAL deadlock_timeout = '1min'")
            .execute(&mut *other)
            .await
            .expect("a superuser");
        sqlx::query(
            "SELECT ensure_process_torrent_jobs( \
               ARRAY[$1::text], ARRAY[now()], ARRAY[10], ARRAY[2], now())",
        )
        .bind(format!(r#"{{"InfoHashes":["{}"]}}"#, hash(1)))
        .execute(&mut *other)
        .await
        .expect("a job");
        let waits = async {
            world.waits(1).await;
            sqlx::raw_sql("DELETE FROM torrents WHERE name = 'torrent 2'")
                .execute(&mut *other)
                .await
                .expect("it is not the one that PostgreSQL ends");
            other.commit().await.expect("commit");
        };
        let request = json!({ "infoHashes": [hash(1), hash(2)], "search": "apis" });
        let (answer, ()) = tokio::join!(world.ask("/api/torrents/reprocess", &request), waits);
        // It started again, as it sees what the other one has done.
        assert_eq!(answer.0, StatusCode::NOT_FOUND, "{}", answer.1);
        assert_eq!(answer.1["error"]["infoHashes"], json!([hash(2)]));
        assert_eq!(world.rows(JOBS).await.len(), 1);
    })
    .await
}

#[tokio::test]
#[ignore = "requires a live PostgreSQL (set BITMAGNET_PROCESSOR_TEST_DATABASE_URL)"]
async fn a_tag_is_taken_away_beside_a_deletion() -> Result<()> {
    with_a_database("api_untag_and_delete", async |world| {
        // A deletion holds two torrents. Give the tags the reverse order so a remove that
        // starts with tags may also block the deletion, depending on the scan plan.
        world
            .sql(
                "INSERT INTO torrent_tags (info_hash, name, created_at, updated_at) \
                 SELECT info_hash, 'old', now(), now() FROM torrents ORDER BY info_hash DESC",
            )
            .await;
        let mut deletion = world.admin.begin().await.expect("begin");
        sqlx::raw_sql(
            "SET LOCAL deadlock_timeout = '10ms'; \
             SELECT FROM torrents WHERE name IN ('torrent 1', 'torrent 2') \
               ORDER BY info_hash FOR UPDATE; \
             DELETE FROM torrents WHERE name = 'torrent 1'",
        )
        .execute(&mut *deletion)
        .await
        .expect("a deletion");
        let deletes = async {
            world.waits(1).await;
            // Look at the waiting request before unblocking it. Even an index scan that
            // encounters torrent 1 first must take the torrent locks before writing tags.
            let tables = world
                .rows(
                    "SELECT c.relname::text FROM pg_stat_activity AS a \
                     JOIN pg_locks AS l USING (pid) JOIN pg_class AS c ON c.oid = l.relation \
                     WHERE a.datname = current_database() AND a.wait_event_type = 'Lock' \
                       AND l.granted AND c.relname IN ('torrents', 'torrent_tags') \
                       AND l.mode IN ('RowShareLock', 'RowExclusiveLock') ORDER BY c.relname",
                )
                .await;
            assert_eq!(tables, ["torrents"]);
            let second = sqlx::raw_sql("DELETE FROM torrents WHERE name = 'torrent 2'")
                .execute(&mut *deletion)
                .await;
            assert!(second.is_ok(), "the deletion was ended: {second:?}");
            deletion.commit().await.expect("commit");
        };
        let request = json!({ "infoHashes": hashes(&[1, 2, 3]), "change": { "remove": ["old"] } });
        let (answer, ()) = tokio::join!(world.done("/api/torrents/tags", &request), deletes);
        // Those of the two went with their torrents.
        assert_eq!(answer, json!({ "changed": 1 }));
        assert!(world.tags().await.is_empty());
    })
    .await
}

/// PostgreSQL ends no circle while a request has time, so one shows as a request that takes too long.
const CIRCLES_STAY: &str = "DO $$ BEGIN \
        EXECUTE format('ALTER DATABASE %I SET deadlock_timeout = ''1min''', current_database()); \
    END $$";

#[tokio::test]
#[ignore = "requires a live PostgreSQL (set BITMAGNET_PROCESSOR_TEST_DATABASE_URL)"]
async fn tags_are_added_beside_a_request_that_sets_them() -> Result<()> {
    with_a_database_set_up("api_add_and_set", CIRCLES_STAY, async |world| {
        world
            .sql(
                "INSERT INTO torrent_tags (info_hash, name, created_at, updated_at) \
                 SELECT info_hash, 'm', now(), now() FROM torrents WHERE name = 'torrent 2'",
            )
            .await;
        // The first request adds `b` to torrent 1, and has to wait before it adds `m`.
        let mut holds = world.admin.begin().await.expect("begin");
        sqlx::raw_sql(
            "INSERT INTO torrent_tags (info_hash, name, created_at, updated_at) \
             SELECT info_hash, 'm', now(), now() FROM torrents WHERE name = 'torrent 1'",
        )
        .execute(&mut *holds)
        .await
        .expect("a tag");
        let change = |change: Value| json!({ "infoHashes": hashes(&[1, 2]), "change": change });
        let add = change(json!({ "add": ["b", "m"] }));
        // The second one takes `m` from torrent 2, which the first will want, and wants `b` on torrent 1.
        let set = change(json!({ "set": ["b"] }));
        let sets = async {
            world.waits(1).await;
            let let_go = async {
                world.waits(2).await;
                holds.rollback().await.expect("let go");
            };
            tokio::join!(world.done("/api/torrents/tags", &set), let_go).0
        };
        let (added, set) = tokio::join!(world.done("/api/torrents/tags", &add), sets);
        assert_eq!(added, json!({ "changed": 2 }));
        assert_eq!(set, json!({ "changed": 2 }));
        assert_eq!(world.tags().await, ["1 b", "2 b"]);
    })
    .await
}

/// Which of the torrents are blocked, by the last digit of their hash.
async fn blocked(world: &World) -> Vec<u32> {
    let soon = tokio::time::Instant::now() + Duration::from_secs(60);
    let reader = Reader::until(&world.admin, soon);
    let all: Vec<_> = (1..=3).map(|n| hash(n).parse().expect("a hash")).collect();
    let blocked = bitmagnet_blocking::blocked(reader, &all).await;
    let blocked = blocked.expect("the filter");
    (1..=3)
        .filter(|&n| blocked.contains(&all[n as usize - 1]))
        .collect()
}

/// A crawler writes the seeders of several torrents in the order in which they arrived, and has no lock
/// on the torrents.
#[tokio::test]
#[ignore = "requires a live PostgreSQL (set BITMAGNET_PROCESSOR_TEST_DATABASE_URL)"]
async fn a_deletion_and_a_scrape_never_wait_for_each_other() -> Result<()> {
    with_a_database_set_up("api_delete_and_scrape", CIRCLES_STAY, async |world| {
        const SCRAPE: &str = "UPDATE torrents_torrent_sources SET seeders = 7, updated_at = now() \
             WHERE source = 'dht' \
               AND info_hash = (SELECT info_hash FROM torrents WHERE name = $1)";
        for order in [["torrent 1", "torrent 2"], ["torrent 2", "torrent 1"]] {
            world
                .sql(
                    "INSERT INTO torrents (info_hash, name, size, private, created_at, updated_at) \
                     SELECT decode(lpad(n::text, 40, '0'), 'hex'), 'torrent ' || n, 1, false, now(), \
                       now() FROM generate_series(1, 2) AS n ON CONFLICT DO NOTHING; \
                     INSERT INTO torrent_sources (key, name, created_at, updated_at) \
                     VALUES ('dht', 'DHT', now(), now()) ON CONFLICT DO NOTHING; \
                     INSERT INTO torrents_torrent_sources (source, info_hash, created_at, updated_at) \
                     SELECT 'dht', info_hash, now(), now() FROM torrents ON CONFLICT DO NOTHING",
                )
                .await;
            let created = world.rows(CREATED).await;
            let seen = [1, 2].map(|n: u32| {
                json!({ "infoHash": hash(n), "createdAt": created[n as usize - 1] })
            });
            let seen = json!({ "torrents": seen });
            let mut crawler = world.admin.begin().await.expect("begin");
            let first = sqlx::query(SCRAPE).bind(order[0]);
            first.execute(&mut *crawler).await.expect("a scrape");
            let scrapes = async {
                // Long enough for a deletion to get to the sources, and to wait for this one if it does.
                tokio::time::sleep(Duration::from_millis(300)).await;
                let second = sqlx::query(SCRAPE).bind(order[1]);
                second.execute(&mut *crawler).await.expect("a scrape");
                crawler.commit().await.expect("commit");
            };
            let (deleted, ()) = tokio::join!(world.done("/api/torrents/delete", &seen), scrapes);
            // It started again until the scrape was over.
            assert_eq!(deleted, json!({ "deleted": 2 }), "{order:?}");
            assert_eq!(world.rows(NAMES).await, ["torrent 3"]);
        }
    })
    .await
}

/// As Go's importer writes them: it has no lock on the torrents, but the first hint of one shares it, by
/// the foreign key.
const HINT: &str = "\
    INSERT INTO torrent_hints (info_hash, content_type, created_at, updated_at) \
    SELECT info_hash, 'movie', now(), now() FROM torrents WHERE name = $1 \
    ON CONFLICT (info_hash) DO UPDATE SET updated_at = now()";

async fn write_hint(connection: &mut PgConnection, torrent: &str) {
    let written = sqlx::query(HINT).bind(torrent).execute(connection).await;
    written.expect("PostgreSQL does not end the importer");
}

/// A request to delete the first two torrents. The second one has a hint.
async fn first_two(world: &World) -> Value {
    let mut admin = world.admin.acquire().await.expect("a connection");
    write_hint(&mut admin, "torrent 2").await;
    let created = world.rows(CREATED).await;
    let seen = [1, 2].map(|n| json!({ "infoHash": hash(n), "createdAt": created[n as usize - 1] }));
    json!({ "torrents": seen })
}

/// `bug_the_hints_before_the_torrents_beside_go` in `deletion_locks.spock`.
#[tokio::test]
#[ignore = "requires a live PostgreSQL (set BITMAGNET_PROCESSOR_TEST_DATABASE_URL)"]
async fn a_deletion_has_no_hint_while_it_waits_for_a_torrent() -> Result<()> {
    with_a_database_set_up("api_delete_and_import", CIRCLES_STAY, async |world| {
        // The role has no right to lock hints. If it ever gets one, the order still has to be right.
        world
            .sql("GRANT SELECT, UPDATE ON torrent_hints TO PUBLIC")
            .await;
        let request = first_two(world).await;
        let mut importer = world.admin.begin().await.expect("begin");
        write_hint(&mut importer, "torrent 1").await;
        let imports = async {
            world.waits(1).await;
            write_hint(&mut importer, "torrent 2").await;
            importer.commit().await.expect("commit");
        };
        let deletes = world.done("/api/torrents/delete", &request);
        let (deleted, ()) = tokio::join!(deletes, imports);
        assert_eq!(deleted, json!({ "deleted": 2 }));
        assert_eq!(world.rows(NAMES).await, ["torrent 3"]);
    })
    .await
}

/// `known_limit_an_importer_of_go` in `deletion_locks.spock`: the same two hints the other way round.
#[tokio::test]
#[ignore = "requires a live PostgreSQL (set BITMAGNET_PROCESSOR_TEST_DATABASE_URL)"]
async fn a_deletion_that_meets_an_importer_of_go_starts_again() -> Result<()> {
    with_a_database("api_delete_and_go", async |world| {
        let request = first_two(world).await;
        let mut importer = world.admin.begin().await.expect("begin");
        // PostgreSQL ends whoever looks first, and this one never looks.
        sqlx::raw_sql("SET LOCAL deadlock_timeout = '1min'")
            .execute(&mut *importer)
            .await
            .expect("a superuser");
        write_hint(&mut importer, "torrent 2").await;
        let imports = async {
            world.waits(1).await;
            write_hint(&mut importer, "torrent 1").await;
            importer.commit().await.expect("commit");
        };
        let deletes = world.done("/api/torrents/delete", &request);
        // Both wait at the same time, and only the end of one of them gets the other one on.
        let (deleted, (), ()) = tokio::join!(deletes, imports, world.waits(2));
        assert_eq!(deleted, json!({ "deleted": 2 }));
        assert_eq!(world.rows(NAMES).await, ["torrent 3"]);
    })
    .await
}

const NAMES: &str = "SELECT name FROM torrents ORDER BY name";
/// As the answers have it.
const CREATED: &str =
    "SELECT to_char(created_at AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"') \
    FROM torrents ORDER BY info_hash";

/// A filter made by another writer needs rights on the object as well as on its table.
#[tokio::test]
#[ignore = "requires a live PostgreSQL (set BITMAGNET_PROCESSOR_TEST_DATABASE_URL)"]
async fn a_deletion_is_rolled_back_if_the_filter_cannot_be_written() -> Result<()> {
    with_a_database("api_delete_rollback", async |world| {
        let path = "/api/torrents/delete";
        world
            .sql(
                "TRUNCATE deleted_torrents; \
                 INSERT INTO torrent_tags (info_hash, name, created_at, updated_at) \
                 SELECT info_hash, 'seen', now(), now() FROM torrents",
            )
            .await;
        let created = world.rows(CREATED).await;
        let seen = |n: u32| {
            json!({ "torrents": [{ "infoHash": hash(n), "createdAt": created[n as usize - 1] }] })
        };
        let one = json!({ "deleted": 1 });
        assert_eq!(world.done(path, &seen(1)).await, one);

        // Only the writer could have made the object. Give it to the administrator of this copy.
        let (oid, writer): (i64, String) = sqlx::query_as(
            "SELECT f.oid::bigint, quote_ident(pg_get_userbyid(m.lomowner)) \
             FROM bloom_filters f JOIN pg_largeobject_metadata m ON m.oid = f.oid \
             WHERE f.key = 'blocked_torrents' AND pg_get_userbyid(m.lomowner) <> current_user",
        )
        .fetch_one(&world.admin)
        .await
        .expect("a filter owned by the separate writer");
        // The object number is an integer and PostgreSQL quoted its owner's name.
        let rights = async |sql: String| {
            sqlx::query(sqlx::AssertSqlSafe(sql))
                .execute(&world.admin)
                .await
                .expect("set the rights on this filter");
        };
        rights(format!("ALTER LARGE OBJECT {oid} OWNER TO CURRENT_USER")).await;
        rights(format!("GRANT SELECT ON LARGE OBJECT {oid} TO {writer}")).await;

        // Only the pages that exist. The filter is sparse.
        let pages = "SELECT to_jsonb(f)::text || to_jsonb(p)::text \
                     FROM bloom_filters f JOIN pg_largeobject p ON p.loid = f.oid \
                     WHERE f.key = 'blocked_torrents' ORDER BY p.pageno";
        let before = world.rows(pages).await;
        assert!(!before.is_empty());
        let request = seen(2);
        let (status, answer) = world.ask(path, &request).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(answer["error"]["code"], "unavailable");
        assert_eq!(answer["error"]["temporary"], true);
        assert!(answer.get("deleted").is_none());

        let audit = "SELECT encode(info_hash, 'hex') FROM deleted_torrents ORDER BY info_hash";
        assert_eq!(world.rows(NAMES).await, ["torrent 2", "torrent 3"]);
        assert_eq!(world.tags().await, ["2 seen", "3 seen"]);
        assert_eq!(world.rows(audit).await, hashes(&[1]));
        assert!(world.rows(pages).await == before, "the filter changed");
        assert_eq!(blocked(world).await, [1]);

        rights(format!("GRANT UPDATE ON LARGE OBJECT {oid} TO {writer}")).await;
        assert_eq!(world.done(path, &request).await, one);
        assert_eq!(world.rows(NAMES).await, ["torrent 3"]);
        assert_eq!(world.tags().await, ["3 seen"]);
        assert_eq!(world.rows(audit).await, hashes(&[1, 2]));
        assert_eq!(blocked(world).await, [1, 2]);
    })
    .await
}

#[tokio::test]
#[ignore = "requires a live PostgreSQL (set BITMAGNET_PROCESSOR_TEST_DATABASE_URL)"]
async fn a_deletion_takes_the_torrents_that_were_seen_and_blocks_them() -> Result<()> {
    with_a_database("api_delete", async |world| {
        let path = "/api/torrents/delete";
        world
            .sql(
                "INSERT INTO torrent_tags (info_hash, name, created_at, updated_at) \
                   SELECT info_hash, 'seen', now(), now() FROM torrents; \
                 INSERT INTO torrent_hints (info_hash, content_type, created_at, updated_at) \
                   SELECT info_hash, 'movie', now(), now() FROM torrents; \
                 INSERT INTO torrent_contents (info_hash, content_type, created_at, updated_at) \
                   SELECT info_hash, 'movie', now(), now() FROM torrents",
            )
            .await;
        let created = world.rows(CREATED).await;
        let seen = |numbers: &[u32]| {
            let torrents = numbers.iter().map(|&n| {
                let created = created.get(n as usize - 1).unwrap_or(&created[0]);
                json!({ "infoHash": hash(n), "createdAt": created })
            });
            json!({ "torrents": torrents.collect::<Vec<_>>() })
        };
        // The first number is how many this request deleted. One that was never there is as good as
        // gone, and nobody asks for it to be blocked.
        assert_eq!(
            world.done(path, &seen(&[2, 1, GONE])).await,
            json!({ "deleted": 2 })
        );
        assert_eq!(
            world.done(path, &seen(&[2, 1])).await,
            json!({ "deleted": 0 })
        );
        assert_eq!(world.rows(NAMES).await, ["torrent 3"]);
        assert_eq!(world.tags().await, ["3 seen"]);
        assert_eq!(blocked(world).await, [1, 2]);

        // Somebody has imported one of them since. The request changes nothing, for the others neither.
        world
            .sql(
                "INSERT INTO torrents (info_hash, name, size, private, created_at, updated_at) \
                 VALUES (decode(lpad('1', 40, '0'), 'hex'), 'an import', 1, false, now(), now())",
            )
            .await;
        let (status, answer) = world.ask(path, &seen(&[3, 1])).await;
        assert_eq!(status, StatusCode::CONFLICT);
        assert_eq!(answer["error"]["code"], "torrents_replaced");
        assert_eq!(answer["error"]["infoHashes"], json!([hash(1)]));
        assert_eq!(world.rows(NAMES).await, ["an import", "torrent 3"]);
        assert_eq!(blocked(world).await, [1, 2]);

        // Whoever has seen that one can delete it.
        let created = world.rows(CREATED).await;
        let request = json!({ "torrents": [{ "infoHash": hash(1), "createdAt": created[0] }] });
        assert_eq!(world.done(path, &request).await, json!({ "deleted": 1 }));
        assert_eq!(world.rows(NAMES).await, ["torrent 3"]);
    })
    .await
}

/// The import commits while the request waits for the torrent.
#[tokio::test]
#[ignore = "requires a live PostgreSQL (set BITMAGNET_PROCESSOR_TEST_DATABASE_URL)"]
async fn a_deletion_looks_after_it_has_waited() -> Result<()> {
    with_a_database("api_delete_waits", async |world| {
        let created = world.rows(CREATED).await;
        let request = json!({ "torrents": [{ "infoHash": hash(1), "createdAt": created[0] }] });
        let mut other = world.admin.begin().await.expect("begin");
        // Nothing does this to a torrent today. It stands in for whoever makes it another one.
        sqlx::raw_sql("UPDATE torrents SET created_at = now() + interval '1 hour'")
            .execute(&mut *other)
            .await
            .expect("another torrent");
        let let_go = async {
            tokio::time::sleep(Duration::from_millis(200)).await;
            other.commit().await.expect("commit");
        };
        let (answer, ()) = tokio::join!(world.ask("/api/torrents/delete", &request), let_go);
        assert_eq!(answer.0, StatusCode::CONFLICT, "{}", answer.1);
        assert_eq!(world.rows(NAMES).await.len(), 3);
        assert!(blocked(world).await.is_empty());
    })
    .await
}

fn recorded(name: &str) -> String {
    let dir = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../../webui-react/src/test/recorded"
    );
    let file = format!("{dir}/{name}");
    std::fs::read_to_string(&file).unwrap_or_else(|error| panic!("{file}: {error}"))
}

/// What the web app sends for each change. Its test `changes.test.ts` writes the file, with the app's own
/// client.
fn requests_of_the_web_app() -> Vec<(String, String, Value)> {
    let text = recorded("changes.json");
    let requests: Vec<Value> = serde_json::from_str(&text).expect("a list");
    let part = |request: &Value, name: &str| request[name].as_str().expect("a text").to_owned();
    let requests = requests.iter().map(|request| {
        let (name, path) = (part(request, "name"), part(request, "path"));
        (name, path, request["body"].clone())
    });
    requests.collect()
}

// Follow the batch that the browser queued up to the job a worker would prepare.
// Every selection in this fixture fits in one page.
async fn batch_child(world: &World, request: &Value) -> (i32, Value) {
    let payload: String = sqlx::query_scalar(
        "SELECT payload::text FROM queue_jobs WHERE queue = 'process_torrent_batch' AND id::text = $1",
    )
    .bind(request["requestId"].as_str().expect("a batch ID"))
    .fetch_one(&world.admin)
    .await
    .expect("the committed batch");

    let mut batch = BatchPlanner::new(serde_json::from_str(&payload).expect("a batch"));
    assert!(batch.should_query());
    let page = QueueStore::new(world.admin.clone())
        .select_process_torrent_batch_page(&batch.selection())
        .await
        .expect("the worker's page");
    batch.add_page(&page).expect("an ordered page");
    assert!(!batch.should_query());
    let plan = batch.finalize().expect("a plan");
    assert!(plan.done);
    let [job] = &plan.jobs[..] else {
        panic!("expected exactly one child");
    };
    assert_eq!(job.queue, PROCESS_TORRENT);
    (
        job.priority,
        serde_json::from_str(&job.payload).expect("a child"),
    )
}

// A caller can repeat the request after a worker has already settled the batch.
// Follow the order of the claims, which need not be the order of the requests.
async fn settle_batches(world: &World, mut waiting: Vec<(Value, reprocess::Child)>) {
    let store = QueueStore::new(world.admin.clone());
    let mut before = world.rows(BATCH_ROWS).await;
    while !waiting.is_empty() {
        let outcome = batch_worker::run_batch(&store, chrono::Utc::now)
            .await
            .expect("run the batch");
        let AdmittedConsumeOutcome::Enqueued {
            job,
            report,
            already_active: 0,
        } = outcome
        else {
            panic!("expected a new page");
        };
        assert!(report.done && !report.continued && report.child_jobs == 1);
        let at = waiting
            .iter()
            .position(|(request, _)| request["requestId"] == job.id)
            .expect("a recorded batch");
        let (request, expected) = waiting.swap_remove(at);

        let after = world.rows(BATCH_ROWS).await;
        assert_eq!(after.len(), before.len() + 1);
        let changed: Vec<Value> = after
            .iter()
            .filter(|row| !before.contains(row))
            .map(|row| serde_json::from_str(row).expect("a job"))
            .collect();
        assert_eq!(changed.len(), 2, "only the batch and its page");
        let parent = changed
            .iter()
            .find(|row| row["id"] == job.id)
            .expect("the batch");
        assert_eq!(parent["queue"], PROCESS_TORRENT_BATCH);
        assert_eq!(parent["status"], "processed");
        assert_eq!(parent["retries"], 0);
        let child = changed
            .iter()
            .find(|row| row["queue"] == PROCESS_TORRENT)
            .expect("the page");
        assert_eq!(child["status"], "pending");
        assert_eq!(child["max_retries"], 2);
        assert_eq!(child["priority"], expected.priority, "{}", expected.name);
        assert_eq!(child["payload"], expected.payload, "{}", expected.name);

        let retry = world.done("/api/queue/reprocess", &request).await;
        assert_eq!(retry, json!({ "queued": false }));
        assert!(
            world.rows(BATCH_ROWS).await == after,
            "retry changed the settled batch or its page"
        );
        before = after;
    }
}

#[tokio::test]
#[ignore = "requires a live PostgreSQL (set BITMAGNET_PROCESSOR_TEST_DATABASE_URL)"]
async fn the_web_app_changes_what_it_means_to() -> Result<()> {
    with_a_database("api_web_app", async |world| {
        world
            .sql("UPDATE torrents SET created_at = '2024-01-31T12:00:00.123456Z'")
            .await;
        let jobs =
            "SELECT concat_ws(' ', queue, count(*)) FROM queue_jobs GROUP BY queue ORDER BY 1";
        let mut requests = requests_of_the_web_app().into_iter();
        let mut next = async |wanted: &str| {
            let (name, path, body) = requests.next().expect("another request");
            assert_eq!(name, wanted);
            let answer = world.done(&path, &body).await;
            (body, answer)
        };

        next("two torrents get two tags").await;
        assert_eq!(world.tags().await, ["1 good", "1 seen", "2 good", "2 seen"]);
        next("both lose one of them").await;
        assert_eq!(world.tags().await, ["1 good", "2 good"]);
        next("one gets another one instead").await;
        assert_eq!(world.tags().await, ["1 good", "2 new"]);

        next("both are classified again").await;
        assert_eq!(world.rows(jobs).await, ["process_torrent 2"]);
        next("all that wait to be classified are forgotten").await;
        assert!(world.rows(jobs).await.is_empty());

        // A torrent with no content row is different from one with a row of unknown type.
        world
            .sql(
                "UPDATE torrents SET updated_at = created_at; \
                 INSERT INTO torrent_contents (info_hash, content_type, created_at, updated_at) \
                 SELECT info_hash, CASE WHEN name = 'torrent 1' THEN 'movie' END, now(), now() \
                 FROM torrents WHERE name IN ('torrent 1', 'torrent 2')",
            )
            .await;
        let mut batches = Vec::new();
        for child in reprocess::children() {
            let (request, answer) = next(&child.name).await;
            assert_eq!(answer, json!({ "queued": true }));
            let (priority, payload) = batch_child(world, &request).await;
            assert_eq!(priority, child.priority, "{}", child.name);
            assert_eq!(payload, child.payload, "{}", child.name);
            batches.push((request, child));
        }
        assert_eq!(world.rows(jobs).await, ["process_torrent_batch 3"]);
        settle_batches(world, batches).await;
        assert_eq!(
            world.rows(jobs).await,
            ["process_torrent 3", "process_torrent_batch 3"]
        );
        next("all jobs are forgotten").await;
        assert!(world.rows(jobs).await.is_empty());

        let (_, deletion) = next("one torrent is deleted").await;
        assert_eq!(deletion, json!({ "deleted": 1 }));
        assert_eq!(world.rows(NAMES).await, ["torrent 2", "torrent 3"]);
        assert_eq!(blocked(world).await, [1]);
        assert!(requests.next().is_none(), "one that this test doesn't know");
    })
    .await
}

#[path = "changes_pg/imports.rs"]
mod imports;
#[path = "changes_pg/tags.rs"]
mod tags;
