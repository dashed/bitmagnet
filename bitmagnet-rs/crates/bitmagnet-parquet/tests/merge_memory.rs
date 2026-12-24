//! `fold` and `merge-base` with the real DuckDB, in a container that may use little memory. And the
//! search server, which reads with DuckDB.
//!
//! The image has both programs with DuckDB, which takes long to compile:
//!
//! ```sh
//! BITMAGNET_FILESEARCH_IMAGE=bitmagnet-filesearch:ci \
//!   cargo test -p bitmagnet-parquet --test merge_memory -- --ignored --nocapture
//! ```
#![cfg(target_os = "linux")]
#![allow(clippy::disallowed_methods)]

use std::hash::{DefaultHasher, Hasher as _};
use std::os::unix::fs::MetadataExt as _;
use std::path::Path;
use std::process::{Command, Output};

use arrow::array::AsArray as _;
use arrow::datatypes::UInt64Type;
use bitmagnet_model::BlobFile;
use bitmagnet_parquet::export::Sinks;
use bitmagnet_parquet::generation::{Kind, Layer, Layout};
use bitmagnet_parquet::publish::{Change, Finished};
use bitmagnet_parquet::SortMode;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

const SEGMENTS: u64 = 12;
const TORRENTS: u64 = 8_000;
const FILES: u32 = 80;

/// Every segment also has this many torrents of the one before, with other files.
const AGAIN: u64 = 500;

fn number(of: impl std::hash::Hash) -> u64 {
    let mut hasher = DefaultHasher::new();
    of.hash(&mut hasher);
    hasher.finish()
}

fn hash_of(torrent: u64) -> String {
    format!("{:016x}{torrent:024x}", number(torrent))
}

/// Names that do not compress much.
fn files_of(torrent: u64, segment: u64) -> Vec<BlobFile> {
    let file = |index: u32| {
        let at = |part: u64| number((torrent, segment, index, part));
        let extension = format!("{:03x}", at(0) % 4096);
        BlobFile {
            index,
            path: format!(
                "{:016x}/{:016x}{:016x}{:016x}.{extension}",
                at(1),
                at(2),
                at(3),
                at(4)
            ),
            extension,
            size: at(5) >> 24,
        }
    };
    (0..FILES).map(file).collect()
}

/// The torrents of a segment.
fn torrents_in(segment: u64) -> std::ops::Range<u64> {
    (segment * TORRENTS).saturating_sub(AGAIN)..(segment + 1) * TORRENTS
}

fn files(layout: &Layout, kind: Kind, torrents: impl Iterator<Item = (u64, u64)>) -> Finished {
    let draft = layout.draft(kind).unwrap();
    let mut sinks = Sinks::create(draft.dir(), SortMode::None, kind != Kind::Base).unwrap();
    for (torrent, segment) in torrents {
        let files = files_of(torrent, segment);
        sinks.push_torrent(&hash_of(torrent), Ok(files)).unwrap();
    }
    sinks.finish(draft.dir()).unwrap();
    draft.finish().unwrap()
}

fn write_tree(root: &Path) -> Layout {
    let layout = Layout::new(root);
    let base = files(
        &layout,
        Kind::Base,
        torrents_in(0).map(|torrent| (torrent, 0)),
    );
    layout
        .publish(Change::Rebuild { base, until: 100 })
        .unwrap();
    for at in 1..=SEGMENTS {
        let torrents = torrents_in(at).map(|torrent| (torrent, at));
        // Ten seconds apart. A fold needs a free number between its neighbours.
        let to = 100 + 10 * at.cast_signed();
        let segment = files(&layout, Kind::Segment, torrents);
        layout
            .publish(Change::Seal {
                segment,
                from: to - 10,
                to,
            })
            .unwrap();
    }
    layout
}

/// How many files there are, and a sum that every one of them changes.
#[derive(Debug, PartialEq)]
struct Sum(u64, u64);

impl Sum {
    fn add(&mut self, hash: &str, path: &str, size: u64) {
        self.0 += 1;
        self.1 = self.1.wrapping_add(number((hash, path, size)));
    }
}

fn expected() -> Sum {
    let mut sum = Sum(0, 0);
    for torrent in 0..(SEGMENTS + 1) * TORRENTS {
        let last = (0..=SEGMENTS)
            .rev()
            .find(|at| torrents_in(*at).contains(&torrent));
        for file in files_of(torrent, last.unwrap()) {
            sum.add(&hash_of(torrent), &file.path, file.size);
        }
    }
    sum
}

/// What a reader finds that takes the newest layer of each torrent.
fn found(layout: &Layout) -> Sum {
    let mut sum = Sum(0, 0);
    let mut hidden = std::collections::HashSet::new();
    let layers = layout.layers(&layout.names().unwrap());
    for layer in layers.into_iter().rev() {
        let Layer {
            fact, tombstones, ..
        } = layer;
        read(&fact, |batch| {
            let texts = |name: &str| batch[name].as_string::<i32>().clone();
            let (hashes, paths) = (texts("info_hash"), texts("path"));
            let sizes = batch["size"].as_primitive::<UInt64Type>();
            for row in 0..batch.num_rows() {
                if !hidden.contains(hashes.value(row)) {
                    sum.add(hashes.value(row), paths.value(row), sizes.value(row));
                }
            }
        });
        if let Some(tombstones) = tombstones {
            read(&tombstones, |batch| {
                let hashes = batch["info_hash"].as_string::<i32>();
                hidden.extend(hashes.iter().flatten().map(str::to_owned));
            });
        }
    }
    sum
}

fn read(file: &Path, mut each: impl FnMut(&arrow::array::RecordBatch)) {
    let file = std::fs::File::open(file).unwrap();
    let reader = ParquetRecordBatchReaderBuilder::try_new(file).unwrap();
    for batch in reader.build().unwrap() {
        each(&batch.unwrap());
    }
}

/// Runs the program of the image as the user of this test.
fn run(root: &Path, memory: &str, options: &[&str], arguments: &[&str]) -> Output {
    let image = std::env::var("BITMAGNET_FILESEARCH_IMAGE").expect("the name of an image");
    let user = std::fs::metadata(root).unwrap();
    let output = Command::new("docker")
        .args(["run", "--rm", "--network", "none"])
        .args(["--memory", memory, "--memory-swap", memory])
        .args(["--user", &format!("{}:{}", user.uid(), user.gid())])
        .args(["--volume", &format!("{}:/tree", root.display())])
        .args(["--entrypoint", "/usr/local/bin/bitmagnet-parquet"])
        .args(options)
        .args([&image, "--root", "/tree"])
        .args(arguments)
        .output()
        .expect("docker");
    println!(
        "{arguments:?} with {memory}: {}\n{}{}",
        output.status,
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    output
}

#[test]
#[ignore = "requires docker and BITMAGNET_FILESEARCH_IMAGE, an image with bitmagnet-parquet"]
fn a_backlog_is_merged_in_little_memory() {
    let dir = tempfile::tempdir().unwrap();
    let layout = write_tree(&dir.path().join("tree"));
    let expected = expected();
    assert_eq!(found(&layout), expected);
    let segments = || layout.names().unwrap().segments().to_vec();

    // A program that does not see the limit takes as much as the machine has, and the kernel
    // kills it. So this backlog is large enough to show something. Nothing is lost.
    let nothing = dir.path().join("nothing");
    std::fs::create_dir(&nothing).unwrap();
    let hidden = format!("{}:/sys/fs/cgroup:ro", nothing.display());
    let killed = run(
        layout.root(),
        "1g",
        &["--volume", &hidden],
        &["fold", "--tier", "0"],
    );
    assert_eq!(killed.status.code(), Some(137), "killed");
    assert_eq!(segments().len() as u64, SEGMENTS);

    let folded = run(layout.root(), "1g", &[], &["fold", "--tier", "0"]);
    assert!(folded.status.success());
    let left = segments();
    assert!(left.len() < 1 + SEGMENTS as usize / 2, "{left:?}");
    assert!(left.iter().any(|segment| segment.tier == 1), "{left:?}");
    assert_eq!(found(&layout), expected);

    // With too little for the base, it says what to change, and the tree stays as it was. What it
    // has written, DuckDB's own files too, goes with the next prune.
    let merge = |memory, options: &[&str]| run(layout.root(), memory, options, &["merge-base"]);
    let before = layout.names().unwrap();
    let failed = merge("2g", &["--env", "BITMAGNET_SORT_MEMORY=64MB"]);
    assert_eq!(failed.status.code(), Some(1));
    let said = String::from_utf8_lossy(&failed.stderr);
    assert!(said.contains("DuckDB had 64 MB of memory (threads: 1)"));
    assert!(said.contains("Out of Memory"));
    assert_eq!(layout.names().unwrap(), before);
    assert_eq!(found(&layout), expected);
    assert!(run(layout.root(), "1g", &[], &["prune"]).status.success());
    let bases = std::fs::read_dir(layout.root().join("base")).unwrap();
    let mut bases: Vec<_> = bases.map(|entry| entry.unwrap().file_name()).collect();
    bases.sort();
    assert_eq!(bases, ["current", "v100"]);

    // A known limit: 1 GB is not enough for this base. It is not killed.
    let status = merge("1g", &[]).status;
    assert!(matches!(status.code(), Some(0 | 1)), "{status}");
    assert_eq!(found(&layout), expected);
    assert!(merge("2g", &[]).status.success());
    assert_eq!(segments(), []);
    assert_eq!(found(&layout), expected);
}

fn output_of(command: &mut Command) -> Vec<u8> {
    let output = command.output().unwrap();
    assert!(output.status.success(), "{command:?}: {output:?}");
    output.stdout
}

fn docker(arguments: &[&str]) -> String {
    let output = output_of(Command::new("docker").args(arguments));
    String::from_utf8(output).unwrap().trim().to_owned()
}

/// A container that ends with this value.
struct Container(String);

impl Drop for Container {
    fn drop(&mut self) {
        println!(
            "{:?}",
            Command::new("docker").args(["logs", &self.0]).output()
        );
        let _ = Command::new("docker")
            .args(["rm", "--force", &self.0])
            .output();
    }
}

#[test]
#[ignore = "requires docker and BITMAGNET_FILESEARCH_IMAGE, an image with bitmagnet-filesearch"]
fn the_search_server_counts_the_files_of_a_tree() {
    let dir = tempfile::tempdir().unwrap();
    let layout = Layout::new(dir.path().join("tree"));
    let base = files(&layout, Kind::Base, (0..10).map(|torrent| (torrent, 0)));
    layout
        .publish(Change::Rebuild { base, until: 100 })
        .unwrap();

    let image = std::env::var("BITMAGNET_FILESEARCH_IMAGE").expect("the name of an image");
    let user = std::fs::metadata(layout.root()).unwrap();
    let server = Container(docker(&[
        "run",
        "--detach",
        "--publish=127.0.0.1::50052",
        &format!("--user={}:{}", user.uid(), user.gid()),
        &format!("--volume={}:/tree:ro", layout.root().display()),
        "--env=BITMAGNET_PARQUET_ROOT=/tree",
        &image,
    ]));
    let address = docker(&["port", &server.0, "50052/tcp"]);

    // A message of gRPC is one byte for "not compressed", its length in four, and itself. This one
    // has no field, so it asks for all files.
    let request = dir.path().join("request");
    std::fs::write(&request, [0; 5]).unwrap();
    let ask = |method: &str| {
        let service = format!("http://{address}/bitmagnet.v1.FileSearchService");
        output_of(
            Command::new("curl")
                .args(["--silent", "--show-error", "--http2-prior-knowledge"])
                .args(["--retry", "30", "--retry-delay", "1", "--retry-all-errors"])
                .args(["--header", "content-type: application/grpc"])
                .args(["--header", "te: trailers"])
                .args(["--data-binary", &format!("@{}", request.display())])
                .arg(format!("{service}/{method}")),
        )
    };
    // The first field is the status, and 1 is "serving".
    let health = ask("HealthCheck");
    assert_eq!(health.get(5..7), Some(&[8, 1][..]), "{health:?}");
    // The only field is the number of files: 800, in two bytes with 7 bits each.
    assert_eq!(10 * FILES, 800);
    assert_eq!(ask("CountFiles"), [0, 0, 0, 0, 3, 8, 0x80 | 32, 6]);
}
