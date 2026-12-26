//! The rows of a batch are those that Go's crawler writes.
//!
//! Both get the same generated info dictionaries, each with a database of its own,
//! and all their rows are compared. Times are only compared for being there, and
//! the packed list of files after unpacking, as the two compress differently.
//! `TestPersistRows` in `internal/dhtcrawler` is the Go part. The variable
//! `BITMAGNET_CRAWLER_ROWS_GO` names its compiled tests.

use std::fmt::Write as _;
use std::io::{BufRead as _, BufReader, Read as _, Write as _};
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};
use std::time::Duration;

use bitmagnet_campaign::prelude::gens;
use bitmagnet_campaign::prelude::*;
use bitmagnet_campaign::{assert_seen, Refusal, Seen};
use bitmagnet_model::{deserialize_files, serialize_files, BlobFile};
use serde_json::{json, Value};
use sha1::Sha1;
use sha2::{Digest as _, Sha256};
use sqlx::{AssertSqlSafe, ConnectOptions as _, Row as _};
use tokio::sync::Mutex;

use super::commit_proxy::Fate;
use super::crawler::{hashes, request_as, Crawler, Stop, FILES};
use super::database::{Database, STAGES};

const GO: &str = "BITMAGNET_CRAWLER_ROWS_GO";

#[derive(Debug, Clone, PartialEq)]
enum Content {
    /// One file, which has the torrent's name.
    Single(u64),
    /// Paths of one or two names.
    Files(Vec<(Vec<String>, u64)>),
}

#[derive(Debug, Clone, PartialEq)]
struct Info {
    name: String,
    /// The key `name.utf-8`.
    other_name: Option<String>,
    content: Content,
    is_private: Option<bool>,
    /// As in version 2 (BEP 52), without the keys of version 1.
    is_v2: bool,
    before: Before,
}

/// What the database has of a torrent before the crawler saves it.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Before {
    Nothing,
    /// Another name, and nothing about files.
    ItsName,
    /// Another name and a list of files, from before there was a count.
    ItsList,
}

fn string(text: &[u8]) -> Vec<u8> {
    [text.len().to_string().as_bytes(), b":", text].concat()
}

fn number(number: u64) -> Vec<u8> {
    format!("i{number}e").into_bytes()
}

fn list(items: impl IntoIterator<Item = Vec<u8>>) -> Vec<u8> {
    let items: Vec<u8> = items.into_iter().flatten().collect();
    [b"l", items.as_slice(), b"e"].concat()
}

/// The keys in their order, as BEP 3 wants them.
fn dictionary(mut entries: Vec<(&str, Vec<u8>)>) -> Vec<u8> {
    entries.sort_by_key(|(key, _)| *key);
    entries.dedup_by_key(|(key, _)| *key);
    let entries = (entries.into_iter()).map(|(key, value)| [string(key.as_bytes()), value]);
    let entries: Vec<u8> = entries.flatten().flatten().collect();
    [b"d", entries.as_slice(), b"e"].concat()
}

impl Info {
    /// What the network calls it. In version 2, that is the beginning of a longer hash.
    fn hash(&self, raw: &[u8]) -> [u8; 20] {
        if self.is_v2 {
            let hash = Sha256::digest(raw);
            hash[..20].try_into().expect("20 bytes")
        } else {
            Sha1::digest(raw).into()
        }
    }

    fn encode(&self) -> Vec<u8> {
        let mut entries = vec![
            ("name", string(self.name.as_bytes())),
            ("piece length", number(16_384)),
        ];
        if let Some(name) = &self.other_name {
            entries.push(("name.utf-8", string(name.as_bytes())));
        }
        if let Some(is_private) = self.is_private {
            entries.push(("private", number(is_private.into())));
        }
        let leaf = |size: u64| {
            let file = dictionary(vec![
                ("length", number(size)),
                ("pieces root", string(&[9; 32])),
            ]);
            dictionary(vec![("", file)])
        };
        if self.is_v2 {
            entries.push(("meta version", number(2)));
            let tree = match &self.content {
                Content::Single(size) => vec![(self.name.as_str(), leaf(*size))],
                // Each file by its first name: a name can't be a file and a directory.
                Content::Files(files) => (files.iter())
                    .map(|(path, size)| match path.as_slice() {
                        [directory, file] => {
                            (directory.as_str(), dictionary(vec![(file, leaf(*size))]))
                        }
                        path => (path[0].as_str(), leaf(*size)),
                    })
                    .collect(),
            };
            entries.push(("file tree", dictionary(tree)));
        } else {
            entries.push(("pieces", string(&[7; 40])));
            match &self.content {
                Content::Single(size) => entries.push(("length", number(*size))),
                Content::Files(files) => {
                    let files = files.iter().map(|(path, size)| {
                        let path = path.iter().map(|name| string(name.as_bytes()));
                        dictionary(vec![("length", number(*size)), ("path", list(path))])
                    });
                    entries.push(("files", list(files)));
                }
            }
        }
        dictionary(entries)
    }
}

/// Up to four words, and most often an extension.
fn name() -> BoxGen<String> {
    let word = gens::pick_from(vec![
        "Synthetic",
        "Story",
        "S01E02",
        "1080p",
        "x265",
        "ünïcode",
        "日本語",
        "🎬",
        "'",
        "\\",
        "\"",
        "%",
        "  ",
        "..",
        "(2024)",
    ]);
    let separator = gens::pick_from(vec![" ", ".", "_", "-"]);
    let extension = gens::pick_from(vec![
        "", ".mkv", ".MP4", ".srt", ".flac", ".nfo", ".", ".tar.gz",
    ]);
    (gens::vec(word).len(1..=4), separator, extension)
        .map(|(words, separator, extension)| words.join(separator) + extension)
        .boxed()
}

fn info() -> BoxGen<Info> {
    let size = || {
        gens::frequency(vec![
            (
                1,
                BoxGen::new(gens::pick_from(vec![0, 1, 16_384, 5_000_000_000])),
            ),
            (2, BoxGen::new(gens::int(0..=2_000_000_000u64))),
        ])
    };
    let file = (gens::vec(name()).len(1..=2), size());
    let content = gens::frequency(vec![
        (1, BoxGen::new(size().map(Content::Single))),
        (
            2,
            BoxGen::new(
                gens::vec(file)
                    .len(1..=usize::try_from(FILES).expect("few") + 2)
                    .map(Content::Files),
            ),
        ),
    ]);
    let one_in_four = || gens::int(0..=3).map(|n| n == 0);
    let before = gens::frequency(vec![
        (3, BoxGen::new(gens::pick_from(vec![Before::Nothing]))),
        (
            2,
            BoxGen::new(gens::pick_from(vec![Before::ItsName, Before::ItsList])),
        ),
    ]);
    (
        (name(), gens::option(name())),
        content,
        gens::option(gens::bool()),
        (one_in_four(), before),
    )
        .map(
            |((name, other_name), content, is_private, (is_v2, before))| Info {
                name: long_enough(name),
                other_name: other_name.map(long_enough),
                content: large_enough(content),
                is_private,
                is_v2,
                before,
            },
        )
        .boxed()
}

/// Rust admits no other torrent, and here only the rows are compared. Go checks before it comes to this part.
fn long_enough(name: String) -> String {
    if name.len() < 8 {
        name + " Synthetic"
    } else {
        name
    }
}

/// Of files with the same first name, version 2 has the first.
fn large_enough(content: Content) -> Content {
    match content {
        Content::Single(size) => Content::Single(size.max(1_024)),
        Content::Files(mut files) => {
            files[0].1 = files[0].1.max(1_024);
            Content::Files(files)
        }
    }
}

/// Go's crawler, with a database of its own.
struct Go {
    process: Child,
    requests: Option<ChildStdin>,
    replies: BufReader<ChildStdout>,
}

impl Go {
    fn start(database: &Database) -> Self {
        let program = std::env::var(GO).unwrap_or_else(|_| panic!("{GO} must name Go's tests"));
        let mut address = database.options.to_url_lossy();
        // sqlx has parameters of its own there, and Go would hand them to PostgreSQL.
        address.set_query(None);
        let mut process = Command::new(program)
            .args(["-test.run", "^TestPersistRows$"])
            .env("CRAWLER_ROWS_DSN", address.as_str())
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .expect("start Go's crawler");
        Self {
            requests: process.stdin.take(),
            replies: BufReader::new(process.stdout.take().expect("its stdout")),
            process,
        }
    }

    /// Returns once the batch is saved.
    fn save(&mut self, batch: &[(String, Vec<u8>)]) {
        let batch: Vec<Value> = (batch.iter())
            .map(|(hash, info)| json!({ "hash": hash, "info": encode_hex(info) }))
            .collect();
        let requests = self.requests.as_mut().expect("Go runs");
        let sent = writeln!(requests, "{}", Value::from(batch));
        let mut reply = String::new();
        self.replies.read_line(&mut reply).expect("Go's answer");
        if sent.is_err() || reply != "saved\n" {
            self.requests = None;
            let _ = self.replies.read_to_string(&mut reply);
            panic!("Go has failed: {reply}");
        }
    }
}

impl Drop for Go {
    fn drop(&mut self) {
        self.requests = None;
        let _ = self.process.wait();
    }
}

fn encode_hex(bytes: &[u8]) -> String {
    bytes.iter().fold(String::new(), |mut text, byte| {
        let _ = write!(text, "{byte:02x}");
        text
    })
}

/// Everything that a save has written, except for what differs at each run. The jobs
/// come in the order in which they are due.
async fn rows(database: &Database) -> Vec<Value> {
    let database = database.reconnected().await;
    let mut rows = Vec::new();
    for table in STAGES {
        let sql = format!(
            "SELECT (SELECT jsonb_object_agg(key, CASE \
                       WHEN key LIKE '%\\_at' OR key = 'run_after' THEN to_jsonb(value <> 'null') \
                       ELSE value END) \
                     FROM jsonb_each(to_jsonb(t) - 'id' - 'files_data' - 'compressed_bytes')) AS row, \
                    to_jsonb(t) ->> 'files_data' AS files, \
                    to_jsonb(t) ->> 'compressed_bytes' AS size, \
                    (SELECT octet_length(files_data) FROM torrents \
                     WHERE to_jsonb(info_hash) = to_jsonb(t) -> 'info_hash')::text AS real_size \
             FROM public.{table} t ORDER BY (to_jsonb(t) ->> 'run_after')::timestamptz"
        );
        let mut found: Vec<Value> = sqlx::query(AssertSqlSafe(sql))
            .fetch_all(&database.pool)
            .await
            .expect("read the rows")
            .iter()
            .map(|row| {
                let files: Option<String> = row.get("files");
                let size: Option<String> = row.get("size");
                if table == "torrent_file_summary" {
                    assert_eq!(size, row.get("real_size"), "the size of the packed files");
                }
                json!({
                    "table": table,
                    "row": row.get::<Value, _>("row"),
                    "files": files.map(|files| unpack(&files)),
                })
            })
            .collect();
        if table != "queue_jobs" {
            found.sort_by_key(Value::to_string);
        }
        rows.append(&mut found);
    }
    rows
}

fn unpack(files: &str) -> String {
    let digits = files.strip_prefix("\\x").expect("bytes");
    let bytes: Vec<u8> = (0..digits.len())
        .step_by(2)
        .map(|at| u8::from_str_radix(&digits[at..at + 2], 16).expect("a byte"))
        .collect();
    format!("{:?}", deserialize_files(&bytes).expect("a list of files"))
}

/// What the crawler saved, if it is what Go saves.
async fn compare(
    rust: &Database,
    go: &mut (Go, Database),
    batch: &[Info],
) -> Result<Seen, Refusal> {
    let mut torrents: Vec<(Vec<u8>, &Info)> = Vec::new();
    for info in batch {
        let raw = info.encode();
        if torrents.iter().all(|(known, _)| *known != raw) {
            torrents.push((raw, info));
        }
    }
    let requests: Vec<_> = (torrents.iter())
        .map(|(raw, info)| request_as(info.hash(raw), raw))
        .collect();
    let hashes = hashes(&requests);
    let list = serialize_files(&[BlobFile {
        index: 0,
        extension: "old".into(),
        path: "a file.old".into(),
        size: 5,
    }])
    .expect("a packed list");
    for database in [rust, &go.1] {
        database.empty().await;
        for (hash, (_, info)) in hashes.iter().zip(&torrents) {
            if info.before != Before::Nothing {
                let has_list = info.before == Before::ItsList;
                sqlx::query(
                    "INSERT INTO torrents (info_hash, name, size, private, created_at, updated_at, files_status, files_data, file_extensions) \
                     VALUES (decode($1, 'hex'), 'an older name', 5, false, now(), now(), \
                             (CASE WHEN $2 THEN 'multi' ELSE 'no_info' END)::\"FilesStatus\", $3, \
                             CASE WHEN $2 THEN '[\"old\"]'::jsonb ELSE '[]' END)",
                )
                .bind(hash)
                .bind(has_list)
                .bind(has_list.then(|| list.clone()))
                .execute(&database.pool)
                .await
                .expect("a torrent that is there");
            }
        }
    }

    let mut crawler = Crawler::start(rust, "rows", requests.len()).await;
    let mut stop = crawler.save(rust, &requests).await;
    if stop == Stop::Commits {
        stop = crawler.end(rust, Fate::Acknowledged).await;
    }
    let counted = crawler.counted();
    crawler.kill(rust).await;
    if stop != Stop::Ended || counted.ended() != counted.saved {
        let shown = format!("{stop:?} and {counted:?}");
        return Err(Refusal::new("the save ends otherwise", shown));
    }
    let infos: Vec<_> = (hashes.iter().cloned())
        .zip(torrents.iter().map(|(raw, _)| raw.clone()))
        .collect();
    go.0.save(&infos);

    let (ours, theirs) = (rows(rust).await, rows(&go.1).await);
    for (ours, theirs) in ours.iter().zip(&theirs) {
        if ours != theirs {
            let reason = format!("another row in {}", ours["table"]);
            let shown = format!("Rust: {ours}\nGo:   {theirs}");
            return Err(Refusal::new(reason, shown));
        }
    }
    if ours.len() != theirs.len() {
        let shown = format!("{} rows, and Go has {}", ours.len(), theirs.len());
        return Err(Refusal::new("another number of rows", shown));
    }

    let mut seen = Seen::nothing();
    for (hash, (_, info)) in hashes.iter().zip(&torrents) {
        let row = ours.iter().find(|row| {
            row["table"] == "torrents" && row["row"]["info_hash"] == format!("\\x{hash}")
        });
        let Some((row, files)) = row.map(|row| (&row["row"], &row["files"])) else {
            continue;
        };
        seen.mark(info.is_v2, "a torrent of version 2 is saved");
        seen.mark(
            info.before != Before::Nothing && row["name"] != "an older name",
            "a torrent that is there gets its new name",
        );
        seen.mark(
            row["files_status"] == "over_threshold",
            "too many files, and the torrent is saved without them",
        );
        seen.mark(
            (files.as_str()).is_some_and(|files| files.contains("a file.old")),
            "too many files, and the list that was there stays",
        );
    }
    Ok(seen)
}

/// The crawlers, each with a database of its own.
struct Both {
    rust: Database,
    go: Mutex<(Go, Database)>,
}

impl Both {
    async fn start(purpose: &str) -> Self {
        let rust = Database::copy(&format!("{purpose}_rust")).await;
        let go = Database::copy(&format!("{purpose}_go")).await;
        Self {
            rust,
            go: Mutex::new((Go::start(&go), go)),
        }
    }

    async fn compare(&self, batch: &[Info]) -> Result<Seen, Refusal> {
        compare(&self.rust, &mut *self.go.lock().await, batch).await
    }

    async fn end(self) {
        let (program, go) = self.go.into_inner();
        drop(program);
        self.rust.drop().await;
        go.drop().await;
    }
}

/// It gets three jobs, which are due in the order of the batch.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL and BITMAGNET_CRAWLER_ROWS_GO"]
async fn a_large_batch_has_the_rows_of_go() {
    let both = Both::start("large").await;
    let batch: Vec<Info> = (0..250)
        .map(|n| Info {
            name: format!("Synthetic Story {n}"),
            other_name: None,
            content: Content::Single(1_024 + n),
            is_private: None,
            is_v2: false,
            before: Before::Nothing,
        })
        .collect();
    both.compare(&batch).await.expect("the rows of Go");
    assert_eq!(both.rust.jobs().await.len(), 3);
    both.end().await;
}

#[test]
#[ignore = "requires BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL and BITMAGNET_CRAWLER_ROWS_GO"]
fn a_batch_has_the_rows_of_go() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("a runtime");
    let both = runtime.block_on(Both::start("rows"));
    let config = Config::default()
        .name("crawler_rows")
        .seed(20_261_224)
        .tests(200)
        // With other work on the machine, 200 batches took more than five minutes.
        .timeout(Duration::from_secs(1_200))
        .no_regressions();
    let batches = gens::vec(info()).len(1..=8);
    let report = bitmagnet_campaign::run(&config, batches, |batch: Vec<Info>| {
        runtime.block_on(both.compare(&batch))
    });
    let labels = [
        "a torrent of version 2 is saved",
        "a torrent that is there gets its new name",
        "too many files, and the torrent is saved without them",
        "too many files, and the list that was there stays",
    ];
    assert_seen(&report, labels.map(|label| (label, 1)));
    runtime.block_on(both.end());
}
