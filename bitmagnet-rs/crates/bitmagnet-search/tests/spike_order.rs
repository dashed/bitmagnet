//! A spike: how the index orders equal candidates.
use std::collections::HashMap;

use bitmagnet_search::pathsearch::{document::PathDocument, index, indexer::upsert, query, schema};
use bitmagnet_search::proto::{PathCandidatesRequest, SortBy};
use tantivy::{Index, IndexWriter};

fn torrent(number: u32, name: &str, path: &str) -> PathDocument {
    let mut info_hash = [0; 20];
    // Not in the order in which they are written.
    info_hash[..4].copy_from_slice(&number.wrapping_mul(2_654_435_761).to_be_bytes());
    PathDocument {
        info_hash: info_hash.to_vec(),
        name: name.to_owned(),
        paths: vec![path.to_owned()],
        size: 1,
        files_count: 1,
        seeders: 0,
        published_at: 0,
    }
}

struct Files {
    index: Index,
    fields: schema::Fields,
    writer: IndexWriter,
    reader: tantivy::IndexReader,
}

impl Files {
    fn new() -> Self {
        let index = Index::create_in_ram(schema::build_schema());
        schema::register_tokenizer(&index).unwrap();
        Self {
            fields: schema::Fields::from_schema(&index.schema()).unwrap(),
            writer: index::writer(&index, 256 << 20, 1).unwrap(),
            reader: index::reader(&index).unwrap(),
            index,
        }
    }
    fn write(&mut self, docs: &[PathDocument]) {
        for doc in docs {
            upsert(&self.writer, &self.fields, doc).unwrap();
        }
        self.writer.commit().unwrap();
        self.reader.reload().unwrap();
    }
    fn found(&self, text: &str, limit: u32) -> Vec<(Vec<u8>, f32)> {
        self.sorted(text, limit, "")
    }

    /// `sort` names a field, the largest first. Without one it is by relevance.
    fn sorted(&self, text: &str, limit: u32, sort: &str) -> Vec<(Vec<u8>, f32)> {
        let request = PathCandidatesRequest {
            query: text.to_owned(),
            limit,
            oversample: 1,
            sort: if sort.is_empty() {
                Vec::new()
            } else {
                vec![SortBy {
                    field: sort.to_owned(),
                    descending: true,
                }]
            },
        };
        query::run_path_candidates(&self.index, &self.reader, &self.fields, request)
            .unwrap()
            .candidates
            .into_iter()
            .map(|it| (it.info_hash, it.score))
            .collect()
    }
}

#[test]
fn equal_candidates() {
    let equal = |numbers: std::ops::Range<u32>| -> Vec<_> {
        numbers
            .map(|n| torrent(n, "Aurora", "films/aurora.mkv"))
            .collect()
    };
    let mut files = Files::new();
    files.write(&equal(0..30));
    files.write(&equal(30..50));
    let before = files.found("aurora", 100);
    println!(
        "segments {}",
        files.reader.searcher().segment_readers().len()
    );
    let pages = |files: &Files, from: usize| files.found("aurora", 100)[from..from + 10].to_vec();
    let first = pages(&files, 0);
    // One of the first page is written again with the same text, as after a new count of files.
    files.write(&equal(0..1));
    let second = pages(&files, 10);
    println!(
        "the same torrent again: {}",
        second
            .iter()
            .filter(|it| first.iter().any(|f| f.0 == it.0))
            .count()
    );
    let after = files.found("aurora", 100);
    let seen: Vec<_> = first.iter().chain(&second).map(|it| it.0.clone()).collect();
    let missed = after[..20]
        .iter()
        .filter(|it| !seen.contains(&it.0))
        .count();
    println!("first 20 now, that neither page had: {missed}");
    let changed = before
        .iter()
        .zip(&after)
        .filter(|(b, a)| b.0 != a.0)
        .count();
    println!("places that changed: {changed} of {}", before.len());
    // More small commits, until some are merged.
    for n in 0..30 {
        files.write(&[torrent(1000 + n, "other", "other/file.txt")]);
    }
    let merged = files.found("aurora", 100);
    let changed = after
        .iter()
        .zip(&merged)
        .filter(|(b, a)| b.0 != a.0)
        .count();
    println!(
        "places that changed after 30 unrelated commits: {changed} of {}",
        after.len()
    );
}

#[test]
fn equal_texts_and_their_scores() {
    let words = [
        "aurora",
        "borealis",
        "season",
        "1080p",
        "x264",
        "complete",
        "documentary",
        "winter",
    ];
    let mut files = Files::new();
    // Segments in which other words are frequent.
    for segment in 0..6_u32 {
        let mut docs = Vec::new();
        for n in 0..400_u32 {
            let one = words[((n + segment) % 8) as usize];
            let two = words[((n * (segment + 1)) % 5) as usize];
            docs.push(torrent(
                segment * 10_000 + n,
                &format!("{one}.{two}"),
                &format!("{two}/{one}.mkv"),
            ));
        }
        for (at, word) in words.iter().enumerate() {
            docs.push(torrent(
                1_000_000 + segment * 100 + at as u32,
                &format!("the.{word}.film"),
                &format!("a/{word}.mkv"),
            ));
        }
        files.write(&docs);
    }
    println!(
        "segments {}",
        files.reader.searcher().segment_readers().len()
    );
    let of = |number: u32| torrent(number, "", "").info_hash.to_vec();
    for (at, word) in words.iter().enumerate() {
        let scores: HashMap<_, _> = files.found(word, 4999).into_iter().collect();
        let equal: Vec<_> = (0..6)
            .map(|s| scores.get(&of(1_000_000 + s * 100 + at as u32)).copied())
            .collect();
        println!("{word}: {equal:?}");
    }
}

/// 400,000 torrents. Half of them have the same text. `alike`: those have one time and one size too.
fn many(alike: bool) -> Files {
    let words = [
        "aurora",
        "borealis",
        "season",
        "1080p",
        "x264",
        "complete",
        "documentary",
        "winter",
    ];
    let mut files = Files::new();
    for segment in 0..8_u32 {
        let docs = (0..50_000_u32).map(|n| {
            let number = segment * 50_000 + n;
            // Half of them are equal, and the others have up to eight more words.
            let mut torrent = if n % 2 == 0 {
                torrent(number, "aurora", "films/aurora.mkv")
            } else {
                let more: Vec<_> = (0..n % 9)
                    .map(|at| words[((n / 9 + at * n) % 8) as usize])
                    .collect();
                torrent(
                    number,
                    &format!("aurora.{}", more.join(".")),
                    &format!("{}/{n}.mkv", more.join("/")),
                )
            };
            if !alike {
                // Ten in each second, as a crawler saves them.
                torrent.published_at =
                    1_600_000_000 + i64::from(number.wrapping_mul(2_654_435_761) % 40_000);
                torrent.size = u64::from(number.wrapping_mul(40_503) % 1_000_003) * 1_000;
            }
            torrent
        });
        files.write(&docs.collect::<Vec<_>>());
    }
    files
}

#[test]
fn how_long_it_takes() {
    for alike in [false, true] {
        let files = many(alike);
        let segments = files.reader.searcher().segment_readers().len();
        println!("time: alike {alike}, {segments} segments");
        for text in ["aurora", "season", "winter 1080p", "mk"] {
            for (limit, sort) in [(200, ""), (4_999, ""), (4_999, "seeders")] {
                let mut took: Vec<_> = (0..15)
                    .map(|_| {
                        let start = std::time::Instant::now();
                        let found = files.sorted(text, limit, sort);
                        assert!(!found.is_empty());
                        start.elapsed()
                    })
                    .collect();
                took.sort();
                // The fastest says most on a busy machine.
                println!(
                    "time: alike {alike}|{text}|{limit}|{sort}|{:.2}|{:.2}",
                    took[0].as_secs_f64() * 1e3,
                    took[7].as_secs_f64() * 1e3
                );
            }
        }
    }
}
