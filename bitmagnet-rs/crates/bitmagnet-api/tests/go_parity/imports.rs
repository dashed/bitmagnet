//! Replay the fixtures in `internal/importer/httpserver` against both executables.
//! Each test owns a database copy. Read its committed rows before resetting it for the other side.

use std::net::SocketAddr;
use std::time::Duration;

use anyhow::{ensure, Context, Result};
use bitmagnet_campaign::Seen;
use reqwest::{Client, StatusCode};
use serde_json::{json, Value};
use sqlx::PgPool;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpStream;
use tokio::time::{sleep, timeout};

use super::{Access, Sides};

mod cuts;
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

#[derive(Clone, Copy)]
struct Saved {
    go: usize,
    rust: usize,
}

impl Saved {
    fn both(count: usize) -> Self {
        Self {
            go: count,
            rust: count,
        }
    }
}

fn compare(
    sides: &Sides,
    counts: Saved,
    upload: impl AsyncFn(Side, SocketAddr, &PgPool) -> Result<&'static str>,
) -> Result<Seen> {
    let (go, rust) = sides.servers().addresses();
    let pool = &sides.pool;
    sides.runtime.block_on(async {
        let mut seen = Seen::nothing();
        for (side, address, count) in [(Side::Go, go, counts.go), (Side::Rust, rust, counts.rust)] {
            let mut rows = Vec::new();
            let mut jobs = Vec::new();
            for n in 1..=count {
                let hash = format!("{n:040x}");
                let title = format!("torrent {n}");
                rows.push(json!([hash, title, 42, false, "s", "file", null, true]));
                jobs.push(waiting(&hash));
            }
            let wanted = [rows, jobs];
            let (reply, observed) = timeout(Duration::from_secs(20), async {
                clear(pool).await?;
                let reply = upload(side, address, pool).await?;
                Ok::<_, anyhow::Error>((reply, effects(pool).await?))
            })
            .await
            .with_context(|| format!("{side:?} comparison timed out"))??;
            ensure!(
                observed == wanted,
                "{side:?} committed effects\n{observed:?} instead of {wanted:?}"
            );
            seen.mark(true, reply);
            seen.mark(true, format!("{side:?} committed prefix"));
            seen.mark(observed[0].len() == 100, "100 complete records");
            seen.mark(observed[0].len() == 99, "99 complete records");
            seen.mark(observed[0].len() == 1, "one record");
        }
        Ok(seen)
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

fn compare_whole(sides: &Sides, input: &str, count: usize) -> Result<()> {
    compare(sides, Saved::both(count), async |side, address, _| {
        let (status, answer) = post(address, input.to_owned()).await?;
        assert_eq!(status, StatusCode::OK);
        match side {
            Side::Go => assert_eq!(answer, format!("{count} items imported\nimport complete\n")),
            Side::Rust => assert_eq!(answer, "import complete\n"),
        }
        Ok("complete file")
    })?;
    Ok(())
}

/// `TestImport` in `httpserver_integration_test.go` crosses the group boundary at 100.
#[test]
#[ignore = "needs BITMAGNET_GO_SERVER and BITMAGNET_SEARCH_TEST_DATABASE_URL"]
fn both_import_the_whole_file() -> Result<()> {
    let sides = Sides::start_with("import_full", Access::Import, |_| Ok(Vec::new()))?;
    compare_whole(&sides, &lines(101), 101)
}

/// `TestAnImportThatIsCutOffIsNotComplete` in `long_import_integration_test.go` announces three lines
/// and sends two. For Rust let the pause send the group to PostgreSQL first. Hold its job so that
/// both complete records have been accepted and neither is committed when the client goes away.
#[test]
#[ignore = "needs BITMAGNET_GO_SERVER and BITMAGNET_SEARCH_TEST_DATABASE_URL"]
fn both_keep_the_prefix_of_a_cut_upload() -> Result<()> {
    let sides = Sides::start_with("import_cut", Access::Import, |_| Ok(Vec::new()))?;
    compare_cut(&sides, 2, 1, 0)?;
    Ok(())
}

/// Send the same three objects ending at the last closing brace. Only the second upload
/// promises one more byte. Go decodes the final object before reporting the read error.
/// Rust finishes an unterminated line only when all the promised bytes arrive.
#[test]
#[ignore = "needs BITMAGNET_GO_SERVER and BITMAGNET_SEARCH_TEST_DATABASE_URL"]
fn a_last_object_without_a_newline_at_eof_and_on_a_cut() -> Result<()> {
    let sides = Sides::start_with("import_last", Access::Import, |_| Ok(Vec::new()))?;
    let file = lines(3);
    let input = file.strip_suffix('\n').context("missing final newline")?;
    compare_whole(&sides, input, 3)?;
    compare_short(
        &sides,
        input,
        &file,
        Saved { go: 3, rust: 2 },
        "unexpected EOF",
    )?;
    Ok(())
}

/// Stop at a line boundary or inside the next record, well before its closing brace.
/// The generated fixture uses ASCII and starts each record with the same keys.
fn compare_cut(sides: &Sides, count: usize, missing: usize, next_bytes: usize) -> Result<Seen> {
    let promised = lines(count + missing);
    let prefix = &promised[..lines(count).len() + next_bytes];
    let message = if next_bytes == 0 {
        "unexpected EOF"
    } else {
        "unexpected end of JSON input"
    };
    compare_short(sides, prefix, &promised, Saved::both(count), message)
}

fn compare_short(
    sides: &Sides,
    prefix: &str,
    promised: &str,
    counts: Saved,
    message: &'static str,
) -> Result<Seen> {
    ensure!(
        promised.starts_with(prefix) && prefix.len() < promised.len(),
        "a cut needs an unsent suffix"
    );
    compare(sides, counts, async |side, address, pool| {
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
            promised.len(),
            prefix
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
            ensure!(
                effects(pool).await?.iter().all(Vec::is_empty),
                "records visible before COMMIT"
            );
        }
        client.shutdown().await?;
        gate.rollback().await?;
        let mut bytes = Vec::new();
        let read = client.take(4097).read_to_end(&mut bytes).await;
        ensure!(bytes.len() <= 4096, "unexpectedly long response");
        let text = std::str::from_utf8(&bytes)?;
        ensure!(!text.contains("import complete"), "a cut cannot succeed");
        match side {
            Side::Go => {
                read?;
                ensure!(
                    text.lines().next() == Some("HTTP/1.1 400 Bad Request"),
                    "Go cut status\n{text}"
                );
                let (_, body) = text.split_once("\r\n\r\n").context("no response headers")?;
                ensure!(
                    body == message,
                    "Go cut response\n{body:?} instead of {message:?}"
                );
                Ok(message)
            }
            Side::Rust => {
                // A broken connection can take the answer with it.
                let reset = read.is_err();
                if let Err(error) = read {
                    ensure!(
                        error.kind() == std::io::ErrorKind::ConnectionReset,
                        "Rust read after a cut\n{error}"
                    );
                }
                if !text.is_empty() {
                    let (head, body) =
                        text.split_once("\r\n\r\n").context("no response headers")?;
                    ensure!(
                        head.split_whitespace().nth(1) == Some("200"),
                        "Rust cut status\n{head}"
                    );
                    if !body.is_empty() {
                        let count = counts.rust;
                        let expected = format!(
                            "could not read: the upload was cut off\n\
                             import incomplete: {count} saved, 0 refused, 0 unknown; go on from line {}\n",
                            count + 1
                        );
                        ensure!(
                            body == expected || (reset && expected.starts_with(body)),
                            "Rust cut verdict\n{body:?} instead of {expected:?}"
                        );
                    }
                }
                // Wait for the owner to release the writer before observing its effects.
                loop {
                    let (status, answer) = post(address, String::new()).await?;
                    if status != StatusCode::SERVICE_UNAVAILABLE {
                        ensure!(
                            status == StatusCode::OK && answer == "import complete\n",
                            "Rust did not release its writer\n{status} {answer}"
                        );
                        break;
                    }
                    ensure!(
                        serde_json::from_str::<Value>(&answer)?["error"]["code"] == "busy",
                        "unexpected waiting response\n{answer}"
                    );
                    sleep(Duration::from_millis(10)).await;
                }
                Ok("Rust writer available again")
            }
        }
    })
}
