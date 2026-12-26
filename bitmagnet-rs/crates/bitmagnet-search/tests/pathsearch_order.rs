//! Candidates that are equal in everything come in the order of their info hashes, wherever the index
//! has put them. So whoever reads page by page sees each of them once.

use bitmagnet_campaign::prelude::*;
use bitmagnet_campaign::{assert_seen, run, Refusal, Seen};
use bitmagnet_search::pathsearch::document::PathDocument;
use bitmagnet_search::pathsearch::indexer::upsert;
use bitmagnet_search::pathsearch::{index, query, schema};
use bitmagnet_search::proto::PathCandidatesRequest;
use tantivy::merge_policy::NoMergePolicy;
use tantivy::{Index, IndexReader, IndexWriter};

const HEAP: usize = 256 * 1024 * 1024;

/// The numbers of the torrents are not in the order of their info hashes.
fn info_hash(number: u32) -> Vec<u8> {
    let mut bytes = vec![0; 20];
    bytes[..4].copy_from_slice(&number.wrapping_mul(2_654_435_761).to_be_bytes());
    bytes
}

fn torrent(number: u32, name: &str, path: &str) -> PathDocument {
    PathDocument {
        info_hash: info_hash(number),
        name: name.to_owned(),
        paths: vec![path.to_owned()],
        size: 1,
        files_count: 1,
        seeders: 0,
        published_at: 0,
    }
}

fn aurora(number: u32) -> PathDocument {
    torrent(number, "Aurora", "films/aurora.mkv")
}

struct Paths {
    index: Index,
    fields: schema::Fields,
    writer: IndexWriter,
    reader: IndexReader,
}

impl Paths {
    fn new() -> Self {
        let index = Index::create_in_ram(schema::build_schema());
        schema::register_tokenizer(&index).expect("the tokenizer registers");
        Self {
            fields: schema::Fields::from_schema(&index.schema()).expect("the fields are there"),
            writer: index::writer(&index, HEAP, 1).expect("a writer"),
            reader: index::reader(&index).expect("a reader"),
            index,
        }
    }

    /// Each commit makes a segment, and Tantivy merges some of them by itself.
    fn write(&mut self, torrents: impl IntoIterator<Item = PathDocument>) {
        for torrent in torrents {
            upsert(&self.writer, &self.fields, &torrent).expect("write a torrent");
        }
        self.writer.commit().expect("commit");
        self.reader.reload().expect("reload");
    }

    /// Makes one segment of the first `count`.
    fn merge(&mut self, count: usize) {
        let segments = self.index.searchable_segment_ids().expect("the segments");
        let merged = self.writer.merge(&segments[..count]);
        merged.wait().expect("merge");
        self.reader.reload().expect("reload");
    }

    /// The best candidates, at most `limit`, with their scores.
    fn best(&self, words: &str, limit: u32) -> Vec<(Vec<u8>, f32)> {
        let request = PathCandidatesRequest {
            query: words.to_owned(),
            limit: limit - 1,
            oversample: 1,
            sort: Vec::new(),
        };
        let found = query::run_path_candidates(&self.index, &self.reader, &self.fields, request)
            .expect("a search");
        let candidates = found.candidates.into_iter();
        candidates.map(|it| (it.info_hash, it.score)).collect()
    }
}

/// Between two pages, a torrent of the page before is written again with the same text. That
/// happens whenever its row changes, for example its seeders.
#[test]
fn equal_candidates_are_on_one_page_each() {
    let mut paths = Paths::new();
    paths.write((0..30).map(aurora));
    paths.write((30..50).map(aurora));

    let mut seen = Vec::new();
    for page in 1..=5_u32 {
        // As the server does it: the best candidates up to the end of the page.
        let best = paths.best("aurora", page * 10);
        let start = seen.len();
        seen.extend(best.into_iter().skip(start).map(|(info_hash, _)| info_hash));
        let again = (0..50).find(|number| Some(&info_hash(*number)) == seen.get(start));
        paths.write(again.map(aurora));
    }

    let mut all: Vec<_> = (0..50).map(info_hash).collect();
    let missed = all.iter().filter(|it| !seen.contains(it)).count();
    let mut once = seen.clone();
    once.sort_unstable();
    once.dedup();
    let repeated = seen.len() - once.len();
    all.sort_unstable();
    assert!(
        missed == 0 && repeated == 0,
        "{missed} torrents are on no page, and {repeated} are there again"
    );
    assert_eq!(seen, all, "not in the order of the info hashes");
}

/// Texts with one of the grams of [`TEXT`], so that this gram is frequent where many of them are.
const OTHERS: [&str; 5] = ["ab", "bc", "cd", "de", "ef"];
const TEXT: &str = "abcdef";

#[derive(Debug, Clone, PartialEq)]
struct Case {
    /// How many of the others each commit writes, beside one torrent with the text.
    commits: Vec<[u32; 5]>,
    /// So many of the segments become one.
    merged: usize,
}

fn case(g: &mut Source) -> Case {
    let count = gens::int(0..=30u32);
    let commits = 0..g.draw(&gens::int(2..=8usize));
    Case {
        commits: commits
            .map(|_| std::array::from_fn(|_| g.draw(&count)))
            .collect(),
        merged: g.draw(&gens::int(0..=7usize)),
    }
}

/// Tantivy adds up the parts of a score from the rarest gram of a segment to the most frequent one. So
/// the same text can get another last bit in another segment.
fn judge(case: &Case) -> Result<Seen, Refusal> {
    let mut paths = Paths::new();
    // Tantivy's own merges come when they come.
    paths.writer.set_merge_policy(Box::new(NoMergePolicy));
    let mut number = 1000;
    for (at, others) in (0..).zip(&case.commits) {
        let mut torrents = vec![torrent(at, TEXT, TEXT)];
        for (text, count) in OTHERS.iter().zip(others) {
            for _ in 0..*count {
                number += 1;
                torrents.push(torrent(number, text, text));
            }
        }
        paths.write(torrents);
    }
    let merged = case.merged.min(case.commits.len());
    if merged > 1 {
        paths.merge(merged);
    }

    let segments = paths.reader.searcher().segment_readers().len();
    let found = paths.best(TEXT, 100);
    let scores: Vec<_> = found.iter().map(|(_, score)| score.to_bits()).collect();
    if found.len() != case.commits.len() {
        return Err(Refusal::new("a torrent is missing", format!("{scores:?}")));
    }
    if !found.is_sorted_by_key(|(info_hash, _)| info_hash) {
        let what = "the same text is not equal in every segment";
        return Err(Refusal::new(
            what,
            format!("{segments} segments, {scores:?}"),
        ));
    }
    let mut seen = Seen::nothing();
    seen.mark(segments > 1, "several segments");
    seen.mark(segments > 1 && merged > 1, "one of them is merged");
    let differ = scores.iter().any(|score| *score != scores[0]);
    seen.mark(differ, "the same text with other last bits");
    Ok(seen)
}

#[test]
fn the_same_text_is_equal_in_every_segment() {
    let config = Config::default()
        .name("path_scores")
        .seed(20_261_226)
        .tests(300)
        .no_regressions();
    let report = run(&config, case, |case: Case| judge(&case));
    println!("{report:?}");
    assert_seen(
        &report,
        [
            ("several segments", 100),
            ("one of them is merged", 50),
            ("the same text with other last bits", 50),
        ],
    );
}
