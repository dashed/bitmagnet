//! What the largest lists of files do to the server: to its memory, and to the others who ask it.

use std::pin::pin;
use std::process::Command;
use std::time::{Duration, Instant};

use anyhow::{bail, ensure, Result};
use bitmagnet_model::{serialize_files, BlobFile};
use futures::future::join_all;
use reqwest::Client;
use serde_json::{json, Value};

use crate::servers::Server;
use crate::Sides;

const MIB: u64 = 1024 * 1024;
const AT_ONCE: usize = 20;
/// How long they wait for room, counted in the time that one list takes alone.
const WAIT: u32 = 4;
/// What the server may need above what it has when it is idle, for the lists that it has room for.
const MOST_MEMORY: u64 = 700 * MIB;
/// As many as one torrent may have.
const FILES: u32 = 300_000;

/// Nearly as many bytes as a list may have, and it hardly gets smaller when it is compressed.
fn largest_list() -> Vec<BlobFile> {
    const LETTERS: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    let mut state = 1_u64;
    let mut letter = || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        char::from(LETTERS[(state >> 32) as usize % LETTERS.len()])
    };
    let files = (0..FILES).map(|index| {
        let mut path: String = (0..191).map(|_| letter()).collect();
        path.push_str(".mkv");
        BlobFile {
            index,
            path,
            extension: String::new(),
            size: 1 << 40,
        }
    });
    files.collect()
}

async fn save(sides: &Sides, hash: [u8; 20], list: Option<&[u8]>) -> Result<()> {
    let torrent = sqlx::query(
        "INSERT INTO torrents (info_hash, name, size, private, files_status, files_count, \
         files_data, created_at, updated_at) \
         VALUES ($1, 'large', 1, false, 'multi', 1, $2, now(), now())",
    );
    let torrent = torrent.bind(hash.to_vec()).bind(list);
    torrent.execute(&sides.pool).await?;
    Ok(())
}

fn first_file(hash: [u8; 20]) -> Value {
    let hash: String = hash.iter().map(|byte| format!("{byte:02x}")).collect();
    json!({ "infoHash": hash, "limit": 1, "order": { "by": "path" } })
}

async fn ask(http: &Client, server: &Server, request: &Value) -> Result<(u16, Value)> {
    let url = format!("http://{}/api/torrents/files", server.address());
    let answer = http.post(url).json(request).send().await?;
    Ok((answer.status().as_u16(), answer.json().await?))
}

/// How long somebody waits who only wants to know the version.
async fn small_question(http: &Client, server: &Server) -> Result<Duration> {
    tokio::time::sleep(Duration::from_millis(10)).await;
    let began = Instant::now();
    let url = format!("http://{}/api/version", server.address());
    http.get(url).send().await?.error_for_status()?;
    Ok(began.elapsed())
}

/// On two processors, so that two lists could keep all threads from answering. A request waits for
/// room for as long as `wait`, which is a quarter of what a search may take.
async fn on_two_processors(sides: &Sides, http: &Client, wait: Duration) -> Result<Server> {
    let limit = wait.as_millis() * 4;
    let mut command = Command::new("taskset");
    command
        .args(["--cpu-list", "0,1", env!("CARGO_BIN_EXE_bitmagnet-api")])
        .env("BITMAGNET_POSTGRES_DSN", &sides.for_rust)
        .env(
            "BITMAGNET_API_EXPECTED_GOOSE_VERSION",
            bitmagnet_db::NEWEST_MIGRATION.to_string(),
        )
        .env("SEARCH_TIME_LIMIT", format!("{limit}ms"))
        .env(
            "SEARCH_PATHSEARCH_ROUTE_TIMEOUT",
            format!("{}ms", limit / 2),
        )
        .env("BITMAGNET_API_TIME_LIMIT", format!("{}ms", limit + 2000));
    let server = Server::start(&mut command, "LISTEN_ADDR")?;
    for _ in 0..300 {
        if small_question(http, &server).await.is_ok() {
            return Ok(server);
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    bail!("the server does not answer:\n{}", server.last_words());
}

async fn many_at_once(sides: &Sides) -> Result<()> {
    let hash = [1; 20];
    let list = serialize_files(&largest_list())?;
    println!(
        "the list has {} MiB when it is compressed",
        list.len() as u64 / MIB
    );
    save(sides, hash, Some(&list)).await?;
    drop(list);
    let http = Client::builder()
        .timeout(Duration::from_secs(600))
        .build()?;
    let server = on_two_processors(sides, &http, Duration::from_secs(60)).await?;
    let idle = server.peak_memory()?;
    println!("an idle server has {} MiB", idle / MIB);

    let request = first_file(hash);
    let began = Instant::now();
    let (status, answer) = ask(&http, &server, &request).await?;
    let alone = began.elapsed();
    ensure!(
        status == 200 && answer["files"]["listed"] == FILES,
        "{status} {answer}"
    );
    let more = (server.peak_memory()? - idle) / MIB;
    println!("one request takes {alone:?} and {more} MiB more");
    drop(server);

    // Enough for some of the others to get the room, and not for all, on a slow machine as on a fast one.
    let server = on_two_processors(sides, &http, alone * WAIT).await?;
    let idle = server.peak_memory()?;
    let mut slowest = Duration::ZERO;
    let mut requests = pin!(join_all(
        (0..AT_ONCE).map(|_| ask(&http, &server, &request))
    ));
    let answers = loop {
        tokio::select! {
            answers = &mut requests => break answers,
            waited = small_question(&http, &server) => slowest = slowest.max(waited?),
        }
    };
    let (mut listed, mut busy) = (0, 0);
    for answer in answers {
        let (status, answer) = answer?;
        let error = &answer["error"];
        match status {
            200 if answer["files"]["listed"] == FILES => listed += 1,
            503 if error["code"] == "busy" && error["temporary"] == true => busy += 1,
            _ => bail!("{status} {answer}\n{}", server.last_words()),
        }
    }
    let more = server.peak_memory()? - idle;
    println!(
        "of {AT_ONCE} requests at once {listed} got the list and {busy} were told that it is busy. \
         They took {} MiB more. A small question waited {slowest:?} at most",
        more / MIB
    );
    ensure!(
        listed > 2,
        "the room was given to nobody else: {listed} lists"
    );
    ensure!(busy > 0, "it was not too much for the server");
    ensure!(more < MOST_MEMORY, "too much memory: {} MiB", more / MIB);
    ensure!(
        slowest < alone / 2,
        "a small question waited for the lists: {slowest:?}"
    );
    Ok(())
}

#[test]
#[ignore = "needs BITMAGNET_GO_SERVER and BITMAGNET_SEARCH_TEST_DATABASE_URL"]
fn many_large_lists_at_once_do_not_fill_the_memory() {
    let sides = Sides::start("lists").expect("start both servers");
    let checked = sides.runtime.block_on(many_at_once(&sides));
    checked.expect("the server keeps its limits");
}

/// They come from `torrent_files`.
async fn long_paths(sides: &Sides) -> Result<()> {
    for (number, rows, expected) in [(1, 300, Some(300)), (2, 400, None)] {
        let hash = [number; 20];
        save(sides, hash, None).await?;
        let files = sqlx::query(
            "INSERT INTO torrent_files (info_hash, index, path, size, created_at, updated_at) \
             SELECT $1, i, i || repeat('x', 200000), 1, now(), now() FROM generate_series(1, $2) i",
        );
        let files = files.bind(hash.to_vec()).bind(rows);
        files.execute(&sides.pool).await?;
        let request = first_file(hash);
        let asked = sides.servers().ask_rust("/api/torrents/files", &request);
        let (status, answer) = asked.await?;
        let listed = answer["files"]["listed"].as_u64();
        let text = answer.to_string();
        let start: String = text.chars().take(200).collect();
        ensure!(listed == expected, "{rows} rows: {status} {start}");
        ensure!(
            listed.is_some() || text.contains("too many files"),
            "{start}"
        );
    }
    Ok(())
}

#[test]
#[ignore = "needs BITMAGNET_GO_SERVER and BITMAGNET_SEARCH_TEST_DATABASE_URL"]
fn rows_have_the_limit_in_bytes_as_well() {
    let sides = Sides::start("rows").expect("start both servers");
    let checked = sides.runtime.block_on(long_paths(&sides));
    checked.expect("only 64 MiB of paths are read");
}
