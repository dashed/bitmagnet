//! What the largest lists of files do to the server: to its memory, and to the others who ask it.

use std::cell::Cell;
use std::pin::pin;
use std::process::Command;
use std::time::{Duration, Instant};

use anyhow::{bail, ensure, Context as _, Result};
use bitmagnet_model::{serialize_files, BlobFile};
use futures::future::try_join_all;
use reqwest::Client;
use serde_json::{json, Value};

use crate::servers::Server;
use crate::Sides;

const MIB: u64 = 1024 * 1024;
const AT_ONCE: usize = 20;
/// How long all of them may take together. There is room for two lists at a time, and on a slow machine
/// each can take ten seconds, so ten pairs need up to 100.
const FOR_ALL: Duration = Duration::from_secs(240);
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

/// Asks for the list until it comes, and says how often there was no room for it.
async fn ask_until_it_comes(http: &Client, server: &Server, request: &Value) -> Result<u32> {
    let mut busy = 0;
    loop {
        let (status, answer) = ask(http, server, request).await?;
        let error = &answer["error"];
        match status {
            200 if answer["files"]["listed"] == FILES => return Ok(busy),
            503 if error["code"] == "busy" && error["temporary"] == true => busy += 1,
            _ => bail!("{status} {answer}\n{}", server.last_words()),
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// How long somebody waits who only wants to know the version.
async fn small_question(http: &Client, server: &Server) -> Result<Duration> {
    tokio::time::sleep(Duration::from_millis(10)).await;
    let began = Instant::now();
    let url = format!("http://{}/api/version", server.address());
    http.get(url).send().await?.error_for_status()?;
    Ok(began.elapsed())
}

/// On two processors, so that two lists could keep all threads from answering.
async fn on_two_processors(sides: &Sides, http: &Client) -> Result<Server> {
    let mut command = Command::new("taskset");
    command
        .args(["--cpu-list", "0,1", env!("CARGO_BIN_EXE_bitmagnet-api")])
        .env("BITMAGNET_POSTGRES_DSN", &sides.for_rust)
        .env(
            "BITMAGNET_API_EXPECTED_GOOSE_VERSION",
            bitmagnet_db::NEWEST_MIGRATION.to_string(),
        );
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
    let http = Client::builder().timeout(Duration::from_secs(60)).build()?;
    let server = on_two_processors(sides, &http).await?;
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

    // Whoever waits for room is told after five seconds that the server is busy. On a slow machine no list is
    // done by then, so how many get theirs at the first try says nothing. All of them ask until they have it.
    let listed = Cell::new(0);
    let all = (0..AT_ONCE).map(async |_| {
        let busy = ask_until_it_comes(&http, &server, &request).await?;
        listed.set(listed.get() + 1);
        anyhow::Ok(busy)
    });
    let began = Instant::now();
    let mut all = pin!(tokio::time::timeout(FOR_ALL, try_join_all(all)));
    let mut slowest = Duration::ZERO;
    let ended = loop {
        tokio::select! {
            ended = &mut all => break ended,
            waited = small_question(&http, &server) => slowest = slowest.max(waited?),
        }
    };
    let more = server.peak_memory()? - idle;
    println!(
        "{} of {AT_ONCE} requests at once have the list after {:?}. They took {} MiB more. \
         A small question waited {slowest:?} at most",
        listed.get(),
        began.elapsed(),
        more / MIB
    );
    let Ok(ended) = ended else {
        bail!(
            "nobody gives the room back: {} of {AT_ONCE} have the list after {FOR_ALL:?}",
            listed.get()
        );
    };
    let busy: u32 = ended?.iter().sum();
    println!("they were told {busy} times that it is busy");
    ensure!(more < MOST_MEMORY, "too much memory: {} MiB", more / MIB);
    ensure!(
        slowest < alone / 2,
        "a small question waited for the lists: {slowest:?}"
    );
    ensure!(busy > 0, "it was not too much for the server");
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
    // Filling the table can take as long as the server keeps an idle connection.
    // Give each list a fresh connection, including the first after the readiness check.
    let server = sides.servers().rust_server();
    let http = Client::builder()
        .timeout(Duration::from_secs(30))
        .pool_max_idle_per_host(0)
        .build()?;
    for (number, rows, status_wanted, expected) in [(1, 300, 200, Some(300)), (2, 400, 400, None)] {
        let hash = [number; 20];
        save(sides, hash, None).await?;
        let files = sqlx::query(
            "INSERT INTO torrent_files (info_hash, index, path, size, created_at, updated_at) \
             SELECT $1, i, i || repeat('x', 200000), 1, now(), now() FROM generate_series(1, $2) i",
        );
        let files = files.bind(hash.to_vec()).bind(rows);
        files.execute(&sides.pool).await?;
        let request = first_file(hash);
        let (status, answer) = ask(&http, server, &request)
            .await
            .with_context(|| format!("{rows} rows, server log:\n{}", server.last_words()))?;
        let listed = answer["files"]["listed"].as_u64();
        let error = &answer["error"];
        ensure!(
            status == status_wanted && listed == expected,
            "{rows} rows: {status}, listed {listed:?}, error {error}"
        );
        if expected.is_none() {
            ensure!(
                answer.get("files").is_none()
                    && error["code"] == "invalid_request"
                    && error["message"]
                        .as_str()
                        .is_some_and(|s| s.contains("too many files")),
                "{rows} rows: {status} {error}"
            );
        }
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
