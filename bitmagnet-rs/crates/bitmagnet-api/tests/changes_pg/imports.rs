//! The API executable, HTTP connections and a dedicated copy of the migrated test database.
//! Only the import pool goes through the commit proxy. The observer connects directly.

#[path = "../../../bitmagnet-processor/tests/worker_pg/commit_proxy.rs"]
#[allow(dead_code, reason = "only the commit gate is needed here")]
mod commit_proxy;
#[path = "../../../bitmagnet-program/tests/support/refusal.rs"]
mod refusal;
#[path = "../../../bitmagnet-queue/tests/rights/mod.rs"]
#[allow(
    dead_code,
    reason = "only the inventory outside table grants is needed here"
)]
mod rights;
#[path = "../../../bitmagnet-program/tests/support/mod.rs"]
mod support;

use std::net::SocketAddr;
use std::panic::{resume_unwind, AssertUnwindSafe};
use std::time::Duration;

use anyhow::Result;
use bitmagnet_db::NEWEST_MIGRATION;
use bitmagnet_importer::LONGEST_LINE;
use futures::FutureExt as _;
use reqwest::{Client, StatusCode, Url};
use serde_json::{json, Value};
use sqlx::PgPool;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpStream;
use tokio::time::timeout;

use super::{Database, TEMPLATE_URL};
use commit_proxy::{CommitProxy, Fate, Held};
use support::{a_free_address, ask, get, Running};

const WITHIN: Duration = Duration::from_secs(15);
const UNKNOWN: &str = concat!(
    "unknown whether saved: line 1\n",
    "import incomplete: 0 saved, 0 refused, 1 unknown; go on from line 1\n"
);
const IMPORTS: &str = "BITMAGNET_API_IMPORT_POSTGRES_DSN";

struct Access {
    reads: Url,
    imports: Url,
}

impl Access {
    async fn for_test(database: &mut Database, observer: &PgPool) -> Result<Self> {
        let imports = Url::parse(&database.roles("api_import.sql").await?)?;
        let reader = format!("{}_reader", imports.path().trim_start_matches('/'));
        let mut reads = imports.clone();
        reads.set_username(&reader).unwrap();
        let rights =
            include_str!("../../rights.sql").replace("bitmagnet_api;", &format!("{reader};"));
        sqlx::raw_sql(sqlx::AssertSqlSafe(rights))
            .execute(observer)
            .await?;
        Ok(Self { reads, imports })
    }

    async fn check(&self, observer: &PgPool) {
        let role = self.imports.username();
        let names = [self.reads.username(), role];
        let connected: i64 = sqlx::query_scalar(
            "SELECT count(DISTINCT usename) FROM pg_stat_activity \
             WHERE datname = current_database() AND usename = ANY($1)",
        )
        .bind(&names[..])
        .fetch_one(observer)
        .await
        .unwrap();
        assert_eq!(
            connected, 2,
            "the reader and importer have their own logins"
        );

        // Also check the effective rights at the named migration through a fresh login.
        let writer = PgPool::connect(self.imports.as_str()).await.unwrap();
        bitmagnet_db::admit_pg(&writer, NEWEST_MIGRATION)
            .await
            .unwrap();
        bitmagnet_db::check_rights(
            &writer,
            include_str!("../../../../../testdata/roles/api_import.sql"),
        )
        .await
        .unwrap();
        writer.close().await;

        let mut expected = std::collections::BTreeSet::new();
        let mut columns = |on: &str, action: &str, names: &str| {
            expected.extend(
                names
                    .split_whitespace()
                    .map(|name| format!("{action} ({name}) ON {on}")),
            );
        };
        columns("goose_db_version", "SELECT", "id version_id is_applied");
        columns(
            "torrent_sources",
            "INSERT",
            "key name created_at updated_at",
        );
        columns("torrents", "SELECT", "info_hash updated_at");
        columns(
            "torrents",
            "INSERT",
            "info_hash name size private files_status created_at updated_at",
        );
        columns("torrents", "UPDATE", "updated_at");
        let hint = "content_type content_source content_id title release_year languages episodes \
                    video_resolution video_source video_codec video_3d video_modifier release_group updated_at";
        let link = "import_id published_at updated_at";
        for (table, key, values) in [
            ("torrent_hints", "info_hash", hint),
            ("torrents_torrent_sources", "source info_hash", link),
        ] {
            columns(table, "SELECT", &format!("{key} {values}"));
            columns(table, "INSERT", &format!("{key} {values} created_at"));
            columns(table, "UPDATE", values);
        }
        columns("queue_jobs", "SELECT", "fingerprint status run_after");
        columns("queue_jobs", "INSERT", "fingerprint queue status payload retries max_retries run_after \
                                         ran_at error deadline archival_duration created_at priority");
        columns("queue_jobs", "UPDATE", "run_after");

        let grants: Vec<(String, String)> =
            sqlx::query_as(include_str!("../../../../../testdata/roles/rights.sql"))
                .bind(vec![role])
                .bind(None::<&str>)
                .fetch_all(observer)
                .await
                .unwrap();
        for (right, _) in grants {
            assert!(expected.remove(&right), "unexpected import grant {right}");
        }
        assert!(expected.is_empty(), "missing import grants {expected:?}");
        let mut connection = observer.acquire().await.unwrap();
        assert_eq!(
            rights::rights_elsewhere(&mut connection, &[role]).await,
            [format!("{role} has rights on schema public")]
        );
    }
}

async fn isolated(name: &str, check: impl AsyncFnOnce(&Access, &PgPool)) -> Result<()> {
    let mut database = Database::copy(TEMPLATE_URL, name).await?;
    let result = AssertUnwindSafe(async {
        let observer = PgPool::connect(&database.url).await?;
        sqlx::raw_sql("TRUNCATE queue_jobs, torrents, torrent_sources CASCADE")
            .execute(&observer)
            .await?;
        let access = Access::for_test(&mut database, &observer).await?;
        check(&access, &observer).await;
        observer.close().await;
        Ok(())
    })
    .catch_unwind()
    .await;
    database.drop().await?;
    result.unwrap_or_else(|panic| resume_unwind(panic))
}

struct Server {
    api: Running,
    http: SocketAddr,
    metrics: SocketAddr,
}

fn start(reads: &Url, imports: &Url) -> Server {
    let (http, metrics) = (a_free_address(), a_free_address());
    let mut api = Running::start(env!("CARGO_BIN_EXE_bitmagnet-api"), |cmd| {
        cmd.env("BITMAGNET_POSTGRES_DSN", reads.as_str())
            .env_remove("BITMAGNET_API_CHANGES_POSTGRES_DSN")
            .env(
                "BITMAGNET_API_EXPECTED_GOOSE_VERSION",
                NEWEST_MIGRATION.to_string(),
            )
            .env("LISTEN_ADDR", http.to_string())
            .env("BITMAGNET_METRICS_ADDR", metrics.to_string())
            .env(IMPORTS, imports.as_str());
    });
    api.runs_until("the API answers", || get(http, "/api/version").is_some());
    Server { api, http, metrics }
}

async fn held_server(access: &Access) -> (Server, CommitProxy) {
    let mut url = access.imports.clone();
    let host = (url.host_str().unwrap(), url.port().unwrap_or(5432));
    let postgres = tokio::net::lookup_host(host).await.unwrap().next().unwrap();
    let proxy = CommitProxy::before(postgres).await;
    url.set_ip_host(proxy.address.ip()).unwrap();
    url.set_port(Some(proxy.address.port())).unwrap();
    url.set_query(Some("sslmode=disable"));
    url.query_pairs_mut()
        .append_pair("application_name", &proxy.address.to_string());
    (start(&access.reads, &url), proxy)
}

fn line(n: i32) -> String {
    let record = json!({
        "infoHash": format!("{n:040x}"),
        "name": format!("torrent {n}"),
        "size": n,
        "source": "file",
    });
    format!("{record}\n")
}

/// These files have just one changed torrent per group.
async fn effects(pool: &PgPool, expected: &[i32]) {
    let torrents: Vec<i32> =
        sqlx::query_scalar("SELECT get_byte(info_hash, 19) FROM torrents ORDER BY 1")
            .fetch_all(pool)
            .await
            .unwrap();
    let links: Vec<i32> = sqlx::query_scalar(
        "SELECT get_byte(info_hash, 19) FROM torrents_torrent_sources WHERE source = 'file' ORDER BY 1"
    ).fetch_all(pool).await.unwrap();
    let jobs: Vec<i32> = sqlx::query_scalar(
        "SELECT get_byte(decode(hash, 'hex'), 19) FROM queue_jobs, \
         jsonb_array_elements_text(payload -> 'InfoHashes') AS hash \
         WHERE queue = 'process_torrent' AND status = 'pending' ORDER BY 1",
    )
    .fetch_all(pool)
    .await
    .unwrap();
    assert_eq!(torrents, expected, "committed torrents");
    assert_eq!(links, expected, "source links");
    assert_eq!(jobs, expected, "pending jobs");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_PROCESSOR_TEST_DATABASE_URL"]
async fn the_http_import_keeps_line_numbers_and_returns_a_verdict() -> Result<()> {
    isolated("api_upload", async |access, pool| {
        let Server { api, http, metrics } = start(&access.reads, &access.imports);
        // Having a role for uploads does not enable changes from the web app.
        let request = r#"{"queues":["there is none"],"statuses":null}"#;
        let (status, answer) = ask(http, "POST /api/queue/purge", request).expect("an answer");
        assert_eq!(status, 403, "the import role cannot authorize a web change");
        let error: Value = serde_json::from_str(&answer).unwrap();
        assert_eq!(error["error"]["code"], "read_only");

        let endpoint = format!("http://{http}/import");
        let client = Client::builder()
            .no_proxy()
            .timeout(WITHIN)
            .build()
            .unwrap();
        for (header, value, status, code) in [
            ("Origin", "https://other.invalid", 403, "foreign_page"),
            ("X-Import-From-Line", "0", 400, "invalid_request"),
        ] {
            for _ in 0..2 {
                let response = client
                    .post(&endpoint)
                    .header(header, value)
                    .body(line(1))
                    .send()
                    .await
                    .unwrap();
                assert_eq!(response.status().as_u16(), status);
                let error: Value = response.json().await.unwrap();
                assert_eq!(error["error"]["code"], code);
            }
        }
        effects(pool, &[]).await;

        let mut file = line(1) + "{\n";
        // Larger than a JSON request, with the final record ending at EOF.
        file += &(" ".repeat(LONGEST_LINE) + "\n").repeat(5);
        file += line(2).trim_end();
        let response = client
            .post(&endpoint)
            .header("X-Import-From-Line", "2")
            .header("X-Import-Id", "a file")
            .body(file)
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response.headers()["content-type"],
            "text/plain; charset=utf-8"
        );
        assert_eq!(response.headers()["cache-control"], "no-store");
        let text = response.text().await.unwrap();
        assert!(text.starts_with("line 2 refused: "), "{text}");
        assert_eq!(
            text.lines().last(),
            Some("import incomplete: 1 saved, 1 refused, 0 unknown")
        );
        effects(pool, &[2]).await;
        let id: String = sqlx::query_scalar("SELECT import_id FROM torrents_torrent_sources")
            .fetch_one(pool)
            .await
            .unwrap();
        assert_eq!(id, "a file");

        let (_, page) = get(metrics, "/metrics").unwrap();
        for (status, count) in [(200, 1), (400, 2), (403, 2)] {
            let expected =
                format!(r#"_duration_seconds_count{{path="/import",status="{status}"}} {count}"#);
            assert!(
                page.lines().any(|line| line.ends_with(&expected)),
                "{expected}"
            );
        }
        api.terminate();
        let output = api.ends_with(0);
        assert!(!output.contains(access.reads.as_str()));
        assert!(!output.contains(access.imports.as_str()));
    })
    .await
}

/// HTTP/1.0 streams the reply without chunk framing. The open upload still owes one byte.
async fn send(http: SocketAddr, input: &str, open: bool) -> TcpStream {
    let mut client = TcpStream::connect(http).await.unwrap();
    let length = input.len() + usize::from(open);
    let request =
        format!("POST /import HTTP/1.0\r\nHost: {http}\r\nContent-Length: {length}\r\n\r\n{input}");
    client.write_all(request.as_bytes()).await.unwrap();
    client
}

async fn holds_commit(proxy: &mut CommitProxy) -> Held {
    timeout(WITHIN, proxy.held())
        .await
        .expect("the first transaction reached COMMIT")
}

async fn answer(mut client: TcpStream, proxy: &mut CommitProxy) -> String {
    let mut response = String::new();
    tokio::select! {
        _ = proxy.held() => panic!("a second COMMIT for one group"),
        result = timeout(WITHIN, client.read_to_string(&mut response)) => {
            result.expect("the HTTP answer ends").unwrap();
        }
    }
    let (head, text) = response.split_once("\r\n\r\n").expect("an HTTP response");
    assert_eq!(head.split_whitespace().nth(1), Some("200"), "{head}");
    text.to_owned()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_PROCESSOR_TEST_DATABASE_URL"]
async fn the_last_line_waits_for_the_commit_and_preserves_a_missing_reply() -> Result<()> {
    isolated("api_commit", async |access, pool| {
        let (Server { api, http, .. }, mut proxy) = held_server(access).await;
        let mut present = Vec::new();
        for (n, fate) in [
            (1, Fate::ReplyLost),
            (2, Fate::RolledBack),
            (3, Fate::Acknowledged),
        ] {
            let client = send(http, &line(n), false).await;
            let commit = holds_commit(&mut proxy).await;
            effects(pool, &present).await;
            let (status, why) = ask(http, "POST /import", "").expect("a second client");
            assert_eq!(status, 503, "an import is already writing");
            let failure: Value = serde_json::from_str(&why).unwrap();
            assert_eq!(failure["error"]["code"], "busy");

            commit.end(fate).await;
            let text = answer(client, &mut proxy).await;
            if fate == Fate::Acknowledged {
                assert_eq!(text, "import complete\n");
            } else {
                assert_eq!(text, UNKNOWN, "{fate:?}");
            }
            if fate != Fate::RolledBack {
                present.push(n);
            }
            effects(pool, &present).await;
        }
        api.terminate();
        api.ends_with(0);
    })
    .await
}

/// Wait until a pause has sent the first line to PostgreSQL. There is still a valid record
/// without a newline in the importer, and HTTP has received no end of the body.
async fn paused(http: SocketAddr, proxy: &mut CommitProxy) -> (TcpStream, Held) {
    let file = line(1) + line(2).trim_end();
    let client = send(http, &file, true).await;
    (client, holds_commit(proxy).await)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_PROCESSOR_TEST_DATABASE_URL"]
async fn a_stop_finishes_the_group_and_names_the_next_line() -> Result<()> {
    isolated("api_upload_stop", async |access, pool| {
        let (Server { mut api, http, .. }, mut proxy) = held_server(access).await;
        let (client, commit) = paused(http, &mut proxy).await;
        effects(pool, &[]).await;
        api.terminate();
        // Wait for the actual stop. The upload is still open and its transaction is still held.
        refusal::wait_for_refusal(&mut api, http);
        commit.end(Fate::Acknowledged).await;
        let text = answer(client, &mut proxy).await;
        assert_eq!(
            text,
            "import incomplete: 1 saved, 0 refused, 0 unknown; go on from line 2\n"
        );
        api.ends_with(0);
        effects(pool, &[1]).await;

        // Someone corrected the source after the stop. Replaying line 1 would clear its date.
        let updated = sqlx::query(
            "UPDATE torrents_torrent_sources SET published_at = '2026-01-02T03:04:05Z' WHERE source = 'file'",
        )
        .execute(pool)
        .await
        .unwrap();
        assert_eq!(updated.rows_affected(), 1);

        let (_, from) = text.trim_end().rsplit_once(' ').unwrap();
        let Server { api, http, .. } = start(&access.reads, &access.imports);
        let response = Client::builder()
            .no_proxy()
            .timeout(WITHIN)
            .build()
            .unwrap()
            .post(format!("http://{http}/import"))
            .header("X-Import-From-Line", from)
            .body(line(1) + &line(2))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.text().await.unwrap(), "import complete\n");
        api.terminate();
        api.ends_with(0);

        let dated: Vec<i32> = sqlx::query_scalar(
            "SELECT get_byte(info_hash, 19) FROM torrents_torrent_sources \
             WHERE published_at = '2026-01-02T03:04:05Z'",
        )
        .fetch_all(pool)
        .await
        .unwrap();
        assert_eq!(dated, [1], "the resumed upload lost the later date");
        effects(pool, &[1, 2]).await;
    })
    .await
}

#[test]
fn only_a_refusal_proves_that_the_listener_closed() {
    use std::io::ErrorKind;

    let failed = |kind: ErrorKind| refusal::refused(Err(kind.into()));
    assert!(!failed(ErrorKind::ConnectionReset).unwrap());
    assert!(!refusal::refused(Ok(())).unwrap());
    assert!(failed(ErrorKind::ConnectionRefused).unwrap());
    for transient in [
        ErrorKind::ConnectionAborted,
        ErrorKind::Interrupted,
        ErrorKind::TimedOut,
    ] {
        assert!(!failed(transient).unwrap());
    }
    let unexpected = ErrorKind::AddrNotAvailable;
    assert_eq!(failed(unexpected).unwrap_err().kind(), unexpected);
}

/// Another upload may start as soon as the writer and its answer are gone.
fn another_upload(api: &mut Running, http: SocketAddr, file: &str) {
    api.runs_until("another upload can start", || {
        let (status, text) = ask(http, "POST /import", file).expect("the API is still serving");
        if status == 503 {
            let failure: Value = serde_json::from_str(&text).unwrap();
            assert_eq!(failure["error"]["code"], "busy");
            false
        } else {
            assert_eq!((status, text.as_str()), (200, "import complete\n"));
            true
        }
    });
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_PROCESSOR_TEST_DATABASE_URL"]
async fn a_client_leaves_while_postgresql_has_the_group() -> Result<()> {
    isolated("api_upload_gone", async |access, pool| {
        let (Server { mut api, http, .. }, mut proxy) = held_server(access).await;
        let (client, commit) = paused(http, &mut proxy).await;
        drop(client);
        let (status, _) = ask(http, "POST /import", "").expect("a second client");
        assert_eq!(
            status, 503,
            "an outstanding write still occupies the import slot"
        );
        effects(pool, &[]).await;
        commit.end(Fate::Acknowledged).await;
        another_upload(&mut api, http, "");
        effects(pool, &[1]).await;
        api.terminate();
        api.ends_with(0);
    })
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_PROCESSOR_TEST_DATABASE_URL"]
async fn the_client_can_read_progress_before_ending_the_upload() -> Result<()> {
    isolated("api_upload_progress", async |access, pool| {
        let Server { mut api, http, .. } = start(&access.reads, &access.imports);
        // A thousand records, with a single actual change. Wait for the progress line before
        // closing the connection. A server that waits for EOF cannot produce it here.
        let mut client = send(http, &line(1).repeat(1000), true).await;
        let mut received = Vec::new();
        timeout(WITHIN, async {
            while !received.ends_with(b"1000 items imported\n") {
                assert!(received.len() < 4096, "unexpected response");
                received.push(client.read_u8().await.expect("progress before the end"));
            }
        })
        .await
        .expect("progress while the file is still open");
        effects(pool, &[1]).await;

        // PostgreSQL has finished the group, but the client is still sending its file.
        // Never send the second torrent again, so a late save cannot pass as a retry.
        let (status, text) = ask(http, "POST /import", &line(2)).expect("a competing upload");
        assert_eq!(status, 503, "an open upload still owns its place");
        let failure: Value = serde_json::from_str(&text).unwrap();
        assert_eq!(failure["error"]["code"], "busy");
        effects(pool, &[1]).await;

        drop(client);
        another_upload(&mut api, http, &line(3));
        effects(pool, &[1, 3]).await;
        api.terminate();
        api.ends_with(0);
    })
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_PROCESSOR_TEST_DATABASE_URL"]
async fn two_servers_import_the_same_torrent_when_one_commit_reply_is_lost() -> Result<()> {
    fn file(source: &str, size: i64) -> String {
        let row = json!({
            "infoHash": format!("{:040x}", 1),
            "name": source,
            "size": size,
            "source": source,
            "contentType": "movie",
            "title": source,
        });
        format!("{row}\n")
    }

    async fn rows(pool: &PgPool) -> Vec<Value> {
        effects(pool, &[1]).await;
        let priorities: Vec<i32> = sqlx::query_scalar("SELECT priority::integer FROM queue_jobs")
            .fetch_all(pool)
            .await
            .unwrap();
        assert_eq!(priorities, [20], "one waiting job covers both writes");
        sqlx::query_scalar(
            "SELECT jsonb_build_array(t.name, t.size, h.title, s.source) FROM torrents t \
             JOIN torrent_hints h USING (info_hash) \
             JOIN torrents_torrent_sources s USING (info_hash) ORDER BY s.source",
        )
        .fetch_all(pool)
        .await
        .unwrap()
    }

    isolated("api_upload_overlap", async |access, pool| {
        let (one, mut first) = held_server(access).await;
        let (two, mut second) = held_server(access).await;
        let a = send(one.http, &file("file", 1), false).await;
        let held = holds_commit(&mut first).await;
        let b = send(two.http, &file("other", 2), false).await;

        // Different sources. Only the torrent is shared. Prove the wait before letting go.
        timeout(WITHIN, async {
            let waiting = "SELECT EXISTS (SELECT FROM pg_stat_activity waiter \
                JOIN pg_stat_activity holder ON holder.pid = ANY(pg_blocking_pids(waiter.pid)) \
                WHERE waiter.datname = current_database() AND holder.datname = current_database() \
                AND waiter.application_name = $1 AND holder.application_name = $2)";
            while !sqlx::query_scalar::<_, bool>(waiting)
                .bind(second.address.to_string())
                .bind(first.address.to_string())
                .fetch_one(pool)
                .await
                .unwrap()
            {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the second importer waits for the first");
        effects(pool, &[]).await;

        held.end(Fate::ReplyLost).await;
        let next = holds_commit(&mut second).await;
        assert_eq!(rows(pool).await, [json!(["file", 1, "file", "file"])]);
        next.end(Fate::Acknowledged).await;
        assert_eq!(answer(b, &mut second).await, "import complete\n");
        assert_eq!(answer(a, &mut first).await, UNKNOWN);
        one.api.terminate();
        two.api.terminate();
        one.api.ends_with(0);
        two.api.ends_with(0);
        // Keep the first name and size, both links and the later hint, even after both writers drain.
        assert_eq!(
            rows(pool).await,
            [
                json!(["file", 1, "other", "file"]),
                json!(["file", 1, "other", "other"])
            ]
        );
    })
    .await
}

/// A running job may already have read the torrent. The import needs a job after its commit
/// even if the worker might notice the change and put the torrent back itself.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_PROCESSOR_TEST_DATABASE_URL"]
async fn an_import_changes_a_hint_beside_a_running_job() -> Result<()> {
    use std::sync::Arc;

    use bitmagnet_classifier::NullContentResolver;
    use bitmagnet_processor::{Materializer, ProcessTorrentWorker, ProcessTorrentWorkerConfig};
    use bitmagnet_queue::QueueStore;

    async fn waiting(pool: &PgPool, hash: &str) -> Vec<String> {
        sqlx::query_scalar(
            "SELECT id FROM queue_jobs WHERE queue = 'process_torrent' AND status = 'pending' \
             AND priority = 20 AND payload -> 'InfoHashes' = $1 FOR UPDATE SKIP LOCKED",
        )
        .bind(json!([hash]))
        .fetch_all(pool)
        .await
        .unwrap()
    }

    isolated("api_import_worker", async |access, pool| {
        let Server { mut api, http, .. } = start(&access.reads, &access.imports);
        let hash = format!("{:040x}", 1);
        another_upload(&mut api, http, &line(1));
        effects(pool, &[1]).await;
        access.check(pool).await;
        let [first]: [String; 1] = waiting(pool, &hash).await.try_into().unwrap();
        let core = Materializer::from_core_with_resolver(
            Arc::new(NullContentResolver),
            tokio::runtime::Handle::current(),
        )
        .unwrap();
        let worker = ProcessTorrentWorker::new(
            QueueStore::new(pool.clone()),
            core,
            ProcessTorrentWorkerConfig {
                sole: true,
                ..ProcessTorrentWorkerConfig::default()
            },
        );

        let mut hold = pool.begin().await.unwrap();
        sqlx::query("LOCK TABLE torrent_contents IN ACCESS EXCLUSIVE MODE")
            .execute(&mut *hold)
            .await
            .unwrap();
        let change = async {
            // Wait for this worker to reach the table held by this session.
            timeout(WITHIN, async {
                let blocked = "SELECT EXISTS (SELECT FROM pg_locks \
                    WHERE relation = 'torrent_contents'::regclass AND NOT granted \
                    AND pg_backend_pid() = ANY(pg_blocking_pids(pid)))";
                while !sqlx::query_scalar::<_, bool>(blocked)
                    .fetch_one(&mut *hold)
                    .await
                    .unwrap()
                {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await
            .expect("the worker reads the torrent of the claimed job");
            assert!(waiting(pool, &hash).await.is_empty(), "the job is claimed");

            let mut changed: Value = serde_json::from_str(&line(1)).unwrap();
            changed["contentType"] = json!("music");
            another_upload(&mut api, http, &changed.to_string());
            let hint: String = sqlx::query_scalar(
                "SELECT content_type::text FROM torrent_hints WHERE info_hash = decode($1, 'hex')",
            )
            .bind(&hash)
            .fetch_one(pool)
            .await
            .unwrap();
            assert_eq!(hint, "music");
            let mut ready = waiting(pool, &hash).await;
            assert_eq!(ready.len(), 1, "a running job cannot cover the new hint");
            let next = ready.pop().unwrap();
            assert_ne!(first, next);
            hold.rollback().await.unwrap();
            next
        };
        let (ran, next) = tokio::join!(timeout(WITHIN, worker.run_once()), change);
        ran.expect("the first job ends").unwrap();
        timeout(WITHIN, worker.run_once())
            .await
            .expect("the next job ends")
            .unwrap();
        api.terminate();
        api.ends_with(0);
        let jobs: Vec<(String, String)> =
            sqlx::query_as("SELECT id, status::text FROM queue_jobs ORDER BY id = $1 DESC")
                .bind(&first)
                .fetch_all(pool)
                .await
                .unwrap();
        assert_eq!(
            jobs,
            [
                (first, "processed".to_owned()),
                (next, "processed".to_owned())
            ]
        );
        let classified: Vec<String> = sqlx::query_scalar(
            "SELECT content_type::text FROM torrent_contents WHERE info_hash = decode($1, 'hex')",
        )
        .bind(&hash)
        .fetch_all(pool)
        .await
        .unwrap();
        assert_eq!(classified, ["music"]);
    })
    .await
}
