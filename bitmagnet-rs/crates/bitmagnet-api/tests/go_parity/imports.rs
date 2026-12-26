//! Replay the fixtures in `internal/importer/httpserver` against both executables.
//! Each test owns a database copy. Read its committed rows before resetting it for the other side.

use std::net::SocketAddr;
use std::time::Duration;

use anyhow::{ensure, Result};
use reqwest::{Client, StatusCode};
use serde_json::{json, Value};
use sqlx::PgPool;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpStream;
use tokio::time::{sleep, timeout};

use super::{Access, Sides};

mod streams;

#[derive(Debug, Clone, Copy)]
enum Side {
    Go,
    Rust,
}

/// `lines(1, count, "s")` in `httpserver_integration_test.go`, including key order and newlines.
fn lines(count: usize) -> String {
    (1..=count)
        .map(|n| {
            format!(
                "{{\"Source\":\"s\",\"InfoHash\":\"{n:040x}\",\"Name\":\"torrent {n}\",\"Size\":42}}\n"
            )
        })
        .collect()
}

async fn clear(pool: &PgPool) -> Result<()> {
    sqlx::raw_sql("TRUNCATE queue_jobs, torrents, torrent_sources CASCADE")
        .execute(pool)
        .await?;
    Ok(())
}

/// Count each hash separately so that a pause can split a group. Even an empty job must show up.
async fn effects(pool: &PgPool) -> Result<[Vec<Value>; 2]> {
    let rows = sqlx::query_scalar(
        "SELECT jsonb_build_array(encode(info_hash, 'hex'), t.name, t.size, t.private, \
         s.source, s.import_id, s.published_at, h.info_hash IS NULL) \
         FROM torrents t FULL JOIN torrents_torrent_sources s USING (info_hash) \
         FULL JOIN torrent_hints h USING (info_hash) ORDER BY info_hash, s.source COLLATE \"C\"",
    )
    .fetch_all(pool)
    .await?;
    let jobs = sqlx::query_scalar(
        "SELECT jsonb_build_array(hashes.hash, queue, status, priority, \
         retries, max_retries, run_after <= clock_timestamp(), \
         payload::jsonb - 'InfoHashes' = '{}'::jsonb, \
         jsonb_array_length(payload -> 'InfoHashes') BETWEEN 1 AND 100) \
         FROM queue_jobs LEFT JOIN LATERAL jsonb_array_elements_text(payload -> 'InfoHashes') \
         AS hashes(hash) ON true ORDER BY hashes.hash",
    )
    .fetch_all(pool)
    .await?;
    Ok([rows, jobs])
}

/// Due now with two retries available, only InfoHashes in the payload and a bounded group.
fn waiting(hash: &str) -> Value {
    json!([
        hash,
        "process_torrent",
        "pending",
        20,
        0,
        2,
        true,
        true,
        true
    ])
}

fn compare(
    name: &str,
    count: usize,
    upload: impl AsyncFn(Side, SocketAddr, &PgPool) -> Result<()>,
) -> Result<()> {
    let sides = Sides::start_with(name, Access::Import, |_| Ok(Vec::new()))?;
    let (go, rust) = sides.servers().addresses();
    let pool = &sides.pool;
    sides.runtime.block_on(async {
        let run = async |side, address| -> Result<_> {
            clear(pool).await?;
            timeout(Duration::from_secs(20), upload(side, address, pool)).await??;
            effects(pool).await
        };
        let observed = run(Side::Go, go).await?;
        let mut rows = Vec::new();
        let mut jobs = Vec::new();
        for n in 1..=count {
            let hash = format!("{n:040x}");
            let title = format!("torrent {n}");
            rows.push(json!([hash, title, 42, false, "s", "file", null, true]));
            jobs.push(waiting(&hash));
        }
        assert_eq!(observed, [rows, jobs], "Go must save the expected records");
        assert_eq!(run(Side::Rust, rust).await?, observed, "committed effects");
        Ok(())
    })
}

async fn post(address: SocketAddr, input: String) -> Result<(StatusCode, String)> {
    let response = Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(20))
        .build()?
        .post(format!("http://{address}/import"))
        .header("X-Import-Id", "file")
        .body(input)
        .send()
        .await?;
    Ok((response.status(), response.text().await?))
}

/// `TestImport` in `httpserver_integration_test.go` crosses the group boundary at 100.
#[test]
#[ignore = "needs BITMAGNET_GO_SERVER and BITMAGNET_SEARCH_TEST_DATABASE_URL"]
fn both_import_the_whole_file() -> Result<()> {
    compare("import_full", 101, async |side, address, _| {
        let (status, answer) = post(address, lines(101)).await?;
        assert_eq!(status, StatusCode::OK);
        match side {
            Side::Go => assert_eq!(answer, "101 items imported\nimport complete\n"),
            Side::Rust => assert_eq!(answer, "import complete\n"),
        }
        Ok(())
    })
}

/// `TestAnImportThatIsCutOffIsNotComplete` in `long_import_integration_test.go` announces three lines
/// and sends two. For Rust let the pause send the group to PostgreSQL first. Hold its job so that
/// both complete records have been accepted and neither is committed when the client goes away.
#[test]
#[ignore = "needs BITMAGNET_GO_SERVER and BITMAGNET_SEARCH_TEST_DATABASE_URL"]
fn both_keep_the_prefix_of_a_cut_upload() -> Result<()> {
    compare("import_cut", 2, async |side, address, pool| {
        let mut gate = pool.begin().await?;
        if matches!(side, Side::Rust) {
            sqlx::query("LOCK TABLE queue_jobs IN SHARE MODE")
                .execute(&mut *gate)
                .await?;
        }
        // HTTP/1.0 keeps the streaming Rust answer free of chunk framing.
        let version = match side {
            Side::Go => "1.1",
            Side::Rust => "1.0",
        };
        let request = format!(
            "POST /import HTTP/{version}\r\nHost: {address}\r\nX-Import-Id: file\r\nContent-Length: {}\r\n\r\n{}",
            lines(3).len(),
            lines(2)
        );
        let mut client = TcpStream::connect(address).await?;
        client.write_all(request.as_bytes()).await?;
        if matches!(side, Side::Rust) {
            let blocker: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
                .fetch_one(&mut *gate)
                .await?;
            let waits = "SELECT EXISTS(SELECT FROM pg_locks WHERE NOT granted \
                AND relation = 'queue_jobs'::regclass AND $1 = ANY(pg_blocking_pids(pid)))";
            while !sqlx::query_scalar::<_, bool>(waits)
                .bind(blocker)
                .fetch_one(pool)
                .await?
            {
                sleep(Duration::from_millis(10)).await;
            }
            assert!(
                effects(pool).await?.iter().all(Vec::is_empty),
                "before COMMIT"
            );
        }
        client.shutdown().await?;
        gate.rollback().await?;
        let mut bytes = Vec::new();
        let read = client.take(4097).read_to_end(&mut bytes).await;
        ensure!(bytes.len() <= 4096, "unexpectedly long response");
        let text = std::str::from_utf8(&bytes)?;
        assert!(!text.contains("import complete"), "a cut cannot succeed");
        match side {
            Side::Go => {
                read?;
                assert!(text.starts_with("HTTP/1.1 400 Bad Request"), "{text}");
                assert!(text.contains("unexpected EOF"), "{text}");
            }
            Side::Rust => {
                // A broken connection can take the answer with it.
                if let Err(error) = read {
                    assert_eq!(error.kind(), std::io::ErrorKind::ConnectionReset);
                }
                if !text.is_empty() {
                    let (head, body) = text.split_once("\r\n\r\n").expect("response headers");
                    assert_eq!(head.split_whitespace().nth(1), Some("200"), "{head}");
                    if !body.is_empty() {
                        let last =
                            "import incomplete: 2 saved, 0 refused, 0 unknown; go on from line 3";
                        assert_eq!(body.lines().last(), Some(last), "{body}");
                    }
                }
                // Wait for the owner to release the writer before observing its effects.
                loop {
                    let (status, answer) = post(address, String::new()).await?;
                    if status != StatusCode::SERVICE_UNAVAILABLE {
                        assert_eq!(
                            (status, answer.as_str()),
                            (StatusCode::OK, "import complete\n")
                        );
                        break;
                    }
                    assert_eq!(
                        serde_json::from_str::<Value>(&answer)?["error"]["code"],
                        "busy"
                    );
                    sleep(Duration::from_millis(10)).await;
                }
            }
        }
        Ok(())
    })
}
