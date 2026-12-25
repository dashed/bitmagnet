//! Candidates that are equal in everything come in the order of their info hashes, wherever the index
//! has put them. So whoever reads page by page sees each of them once.

use bitmagnet_search::pathsearch::document::PathDocument;
use bitmagnet_search::pathsearch::indexer::upsert;
use bitmagnet_search::pathsearch::{index, query, schema};
use bitmagnet_search::proto::PathCandidatesRequest;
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

/// In each segment other words are frequent, and Tantivy adds up a score in the order of that.
#[test]
fn the_same_text_is_equal_in_every_segment() {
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
    let mut paths = Paths::new();
    for segment in 0..6_usize {
        let others = (0..400_usize).map(|at| {
            let one = words[(at + segment) % 8];
            let two = words[(at * (segment + 1)) % 5];
            let number = u32::try_from(segment * 1000 + at).expect("a small number");
            torrent(number, &format!("{one}.{two}"), &format!("{two}/{one}.mkv"))
        });
        let same = words.iter().enumerate().map(|(at, word)| {
            let number = u32::try_from(100_000 + at * 10 + segment).expect("a small number");
            torrent(
                number,
                &format!("the.{word}.film"),
                &format!("a/{word}.mkv"),
            )
        });
        paths.write(others.chain(same).collect::<Vec<_>>());
    }
    let segments = paths.reader.searcher().segment_readers().len();
    assert!(segments > 1, "nothing to compare");

    let mut wrong = Vec::new();
    for (at, word) in (100_000..).step_by(10).zip(words) {
        let same: Vec<_> = (at..at + 6).map(info_hash).collect();
        for words in [
            word.to_owned(),
            format!("{word} film"),
            format!("the {word} mkv"),
        ] {
            let mut found = paths.best(&words, 5_000);
            found.retain(|(info_hash, _)| same.contains(info_hash));
            assert_eq!(found.len(), 6, "{words}");
            if !found.is_sorted_by_key(|(info_hash, _)| info_hash.clone()) {
                let scores: Vec<_> = found.iter().map(|(_, score)| *score).collect();
                wrong.push(format!("{words}: {scores:?}"));
            }
        }
    }
    assert!(
        wrong.is_empty(),
        "{segments} segments\n{}",
        wrong.join("\n")
    );
}
