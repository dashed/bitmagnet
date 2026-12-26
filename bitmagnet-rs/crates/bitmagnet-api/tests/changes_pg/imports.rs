//! The API executable, HTTP connections and a dedicated copy of the migrated test database.
//! Only the import pool goes through the commit proxy. The observer connects directly.

#[path = "../../../bitmagnet-processor/tests/worker_pg/commit_proxy.rs"]
#[allow(dead_code, reason = "only the commit gate is needed here")]
mod commit_proxy;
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
const IMPORTS: &str = "BITMAGNET_API_IMPORT_POSTGRES_DSN";

async fn isolated(name: &str, check: impl AsyncFnOnce(&str, &PgPool)) -> Result<()> {
    let database = Database::copy(TEMPLATE_URL, name).await?;
    let result = AssertUnwindSafe(async {
        let observer = PgPool::connect(&database.url).await?;
        sqlx::raw_sql("TRUNCATE queue_jobs, torrents, torrent_sources CASCADE")
            .execute(&observer)
            .await?;
        check(&database.url, &observer).await;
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

fn start(reads: &str, imports: &str) -> Server {
    let (http, metrics) = (a_free_address(), a_free_address());
    let mut api = Running::start(env!("CARGO_BIN_EXE_bitmagnet-api"), |cmd| {
        cmd.env("BITMAGNET_POSTGRES_DSN", reads)
            .env(
                "BITMAGNET_API_EXPECTED_GOOSE_VERSION",
                NEWEST_MIGRATION.to_string(),
            )
            .env("LISTEN_ADDR", http.to_string())
            .env("BITMAGNET_METRICS_ADDR", metrics.to_string())
            .env(IMPORTS, imports);
    });
    api.runs_until("the API answers", || get(http, "/api/version").is_some());
    Server { api, http, metrics }
}

async fn held_server(database: &str) -> (Server, CommitProxy) {
    let mut url = Url::parse(database).unwrap();
    let host = (url.host_str().unwrap(), url.port().unwrap_or(5432));
    let postgres = tokio::net::lookup_host(host).await.unwrap().next().unwrap();
    let proxy = CommitProxy::before(postgres).await;
    url.set_ip_host(proxy.address.ip()).unwrap();
    url.set_port(Some(proxy.address.port())).unwrap();
    url.set_query(Some("sslmode=disable"));
    (start(database, url.as_str()), proxy)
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
    isolated("api_upload", async |url, pool| {
        let Server { api, http, metrics } = start(url, url);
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
        assert!(!api.ends_with(0).contains(url));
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
    isolated("api_commit", async |url, pool| {
        let (Server {api, http, ..}, mut proxy) = held_server(url).await;
        let mut present = Vec::new();
        for (n, fate) in [(1,Fate::ReplyLost), (2,Fate::RolledBack), (3,Fate::Acknowledged)] {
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
                assert_eq!(text, "unknown whether saved: line 1\nimport incomplete: 0 saved, 0 refused, 1 unknown; go on from line 1\n", "{fate:?}");
            }
            if fate != Fate::RolledBack {
                present.push(n);
            }
            effects(pool, &present).await;
        }
        api.terminate();
        api.ends_with(0);
    }).await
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
    isolated("api_upload_stop", async |url, pool| {
        let (Server { mut api, http, .. }, mut proxy) = held_server(url).await;
        let (client, commit) = paused(http, &mut proxy).await;
        effects(pool, &[]).await;
        api.terminate();
        // Wait for the actual stop. The upload is still open and its transaction is still held.
        api.runs_until("the listener is closed", || {
            get(http, "/api/version").is_none()
        });
        commit.end(Fate::Acknowledged).await;
        let text = answer(client, &mut proxy).await;
        assert_eq!(
            text,
            "import incomplete: 1 saved, 0 refused, 0 unknown; go on from line 2\n"
        );
        api.ends_with(0);
        effects(pool, &[1]).await;
    })
    .await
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
    isolated("api_upload_gone", async |url, pool| {
        let (Server { mut api, http, .. }, mut proxy) = held_server(url).await;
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
    isolated("api_upload_progress", async |url, pool| {
        let Server { mut api, http, .. } = start(url, url);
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
