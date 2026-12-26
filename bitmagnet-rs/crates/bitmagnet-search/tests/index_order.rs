//! Torrents that are equal in everything come in the order of their IDs, wherever the main index has
//! put them. So whoever reads page by page sees each of them once. `pathsearch_order.rs` has the same
//! for the path index.

use bitmagnet_search::indexer::upsert;
use bitmagnet_search::proto::{ContentType, Pagination, SearchRequest, SortBy, TorrentDocument};
use bitmagnet_search::query::run_search;
use bitmagnet_search::{index, schema};
use tantivy::{Index, IndexReader, IndexWriter};

const PAGE: u32 = 10;

/// The numbers of the torrents are not in the order of their info hashes.
fn info_hash(number: u32) -> Vec<u8> {
    let mut bytes = vec![0; 20];
    bytes[..4].copy_from_slice(&number.wrapping_mul(2_654_435_761).to_be_bytes());
    bytes
}

/// A torrent can be several films. Two numbers after each other are the rows of one torrent.
fn aurora(number: u32) -> TorrentDocument {
    TorrentDocument {
        info_hash: info_hash(number / 2),
        content_source: "tmdb".to_owned(),
        content_id: (number % 2).to_string(),
        torrent_name: "Aurora".to_owned(),
        content_type: ContentType::Movie as i32,
        size: 1,
        published_at: 1,
        ..TorrentDocument::default()
    }
}

/// What tells a row from all others.
fn id(row: TorrentDocument) -> (Vec<u8>, String) {
    (row.info_hash, row.content_id)
}

struct Main {
    index: Index,
    fields: schema::Fields,
    writer: IndexWriter,
    reader: IndexReader,
}

impl Main {
    fn new() -> Self {
        let index = Index::create_in_ram(schema::build_schema());
        index::register_tokenizer(&index);
        Self {
            fields: schema::Fields::from_schema(&index.schema()).expect("the fields are there"),
            writer: index::writer(&index).expect("a writer"),
            reader: index::reader(&index).expect("a reader"),
            index,
        }
    }

    /// Each commit makes at least one segment.
    fn write(&mut self, torrents: impl IntoIterator<Item = TorrentDocument>) {
        for torrent in torrents {
            upsert(&self.writer, &self.fields, &torrent).expect("write a torrent");
        }
        self.writer.commit().expect("commit");
        self.reader.reload().expect("reload");
    }

    fn page(&self, words: &str, sort: &[SortBy], offset: u32, limit: u32) -> Vec<TorrentDocument> {
        let request = SearchRequest {
            query: words.to_owned(),
            pagination: Some(Pagination { limit, offset }),
            sort: sort.to_vec(),
            ..SearchRequest::default()
        };
        let found = run_search(&self.index, &self.reader, &self.fields, request).expect("a search");
        let hits = found.hits.into_iter();
        hits.map(|hit| hit.document.expect("a document")).collect()
    }
}

/// Reads 50 rows page by page. Between two pages, one of the page before is written again as it is.
/// That happens whenever its row changes, for example its seeders.
fn read_page_by_page(words: &str, sort: &[SortBy]) {
    let mut main = Main::new();
    main.write((0..30).map(aurora));
    main.write((30..50).map(aurora));

    let mut seen = Vec::new();
    for page in 0..5 {
        let start = seen.len();
        let found = main.page(words, sort, page * PAGE, PAGE);
        seen.extend(found.into_iter().map(id));
        let again = (0..50).find(|number| Some(&id(aurora(*number))) == seen.get(start));
        main.write(again.map(aurora));
    }

    let mut all: Vec<_> = (0..50).map(|number| id(aurora(number))).collect();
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
    assert_eq!(seen, all, "not in the order of the IDs");
}

#[test]
fn two_rows_of_one_torrent_straddle_the_page_boundary() {
    for order in [[1, 0], [0, 1]] {
        let mut main = Main::new();
        main.write(order.map(aurora));
        let first = main.page("aurora", &[], 0, 1);
        assert_eq!(
            first.into_iter().map(id).collect::<Vec<_>>(),
            [id(aurora(0))]
        );

        main.write([aurora(0)]);
        let second = main.page("aurora", &[], 1, 1);
        assert_eq!(
            second.into_iter().map(id).collect::<Vec<_>>(),
            [id(aurora(1))]
        );
    }
}

#[test]
fn equal_torrents_are_on_one_page_each() {
    read_page_by_page("aurora", &[]);
}

#[test]
fn equal_torrents_are_on_one_page_each_behind_a_sort() {
    let sort = SortBy {
        field: "seeders".to_owned(),
        descending: true,
    };
    read_page_by_page("aurora", &[sort]);
}

/// Without words all torrents fit equally well.
#[test]
fn equal_torrents_are_on_one_page_each_without_words() {
    read_page_by_page("", &[]);
}
