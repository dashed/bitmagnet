//! Takes the steps that `spock test` picks from `docs/dev/rust-rewrite/spec/path_pages.spock` with
//! the real path index or the real main index. `docs/dev/rust-rewrite/spec/drive-path-pages.sh`
//! starts it.
//!
//! What is real: the index, how a torrent is written to it, its merges and its search. The index is
//! in memory. The main index is asked for the page itself. For the path index, the client is a loop
//! here that takes its page from the best candidates, as the server does. The driver itself counts
//! only the changes that it made.

use std::io::{BufRead as _, Write as _};

use anyhow::{bail, ensure, Context as _, Result};
use bitmagnet_search::pathsearch::document::PathDocument;
use bitmagnet_search::pathsearch::indexer::upsert;
use bitmagnet_search::pathsearch::{index, query, schema};
use bitmagnet_search::proto::{
    Pagination, PathCandidatesRequest, SearchRequest, SortBy, TorrentDocument,
};
use serde_json::{json, Value};
use tantivy::collector::TopDocs;
use tantivy::indexer::NoMergePolicy;
use tantivy::query::TermQuery;
use tantivy::schema::{Field, IndexRecordOption, Value as _};
use tantivy::{Index, IndexReader, IndexWriter, TantivyDocument, Term};

const HEAP: usize = 256 * 1024 * 1024;
const TORRENTS: u8 = 4;
/// Its bytes are the info hash of a torrent that the model doesn't have.
const ANOTHER: u8 = 200;

fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    // `cargo test` runs this too. Only spock passes such arguments.
    if args.first().is_none_or(|first| first != "drive") {
        println!("run by spock test, see docs/dev/rust-rewrite/spec/drive-path-pages.sh");
        return Ok(());
    }
    let setup = Setup::parse(&args[1..])?;
    let mut pages = Pages::new(setup.clone())?;
    for line in std::io::stdin().lock().lines() {
        let request: Value = serde_json::from_str(&line?)?;
        let outcome = match request["op"].as_str() {
            Some("quit") => break,
            Some("reset") => {
                pages = Pages::new(setup.clone())?;
                Ok("took")
            }
            Some("step") => {
                let action = request["action"].as_str().unwrap_or_default();
                let action = action.rsplit("::").next().unwrap_or_default();
                pages.step(action, &request["args"])
            }
            _ => bail!("unknown request {request}"),
        };
        let reply = outcome.and_then(|outcome| {
            let state = pages.state()?;
            Ok(json!({ "outcome": outcome, "state": state }))
        });
        let reply = reply.unwrap_or_else(|error| json!({ "error": format!("{error:#}") }));
        let mut stdout = std::io::stdout().lock();
        writeln!(stdout, "{reply}")?;
        stdout.flush()?;
    }
    Ok(())
}

/// What a test block passes in `args`.
#[derive(Clone)]
struct Setup {
    /// Drives the main index in place of the path index.
    main: bool,
    page: usize,
    changes: u32,
    /// How many more torrents have the word, and fit worse.
    others: u32,
    sort: Vec<SortBy>,
    /// Asks Tantivy's own collector, as the code did before.
    by_place: bool,
    /// Writes a torrent with the time of its last update in place of its creation.
    by_last_update: bool,
}

impl Setup {
    fn parse(args: &[String]) -> Result<Self> {
        let mut setup = Self {
            main: false,
            page: 1,
            changes: 0,
            others: 0,
            sort: Vec::new(),
            by_place: false,
            by_last_update: false,
        };
        for arg in args {
            match arg.split_once('=').context("arguments are name=value")? {
                ("index", "main") => setup.main = true,
                ("page", value) => setup.page = value.parse()?,
                ("changes", value) => setup.changes = value.parse()?,
                ("others", value) => setup.others = value.parse()?,
                ("ascending" | "descending", field) => setup.sort.push(SortBy {
                    field: field.to_owned(),
                    descending: arg.starts_with("descending"),
                }),
                ("bug", "by_place") => setup.by_place = true,
                ("bug", "by_last_update") => setup.by_last_update = true,
                _ => bail!("unknown argument {arg}"),
            }
        }
        Ok(setup)
    }
}

/// The torrents of the model. All have the same text.
fn torrent(number: u8) -> PathDocument {
    PathDocument {
        info_hash: vec![number; 20],
        name: "Aurora".to_owned(),
        paths: vec!["films/aurora.mkv".to_owned()],
        size: if number == 1 { 2 } else { 1 },
        files_count: 1,
        seeders: 0,
        published_at: if number == 0 { 2 } else { 1 },
    }
}

/// It has the word too, in a longer text. If that counted for nothing, its time and size would put it
/// before those of the model.
fn another(number: u32) -> PathDocument {
    let mut info_hash = vec![ANOTHER; 20];
    info_hash[16..].copy_from_slice(&number.to_be_bytes());
    PathDocument {
        info_hash,
        name: "Aurora.winter.season.complete".to_owned(),
        size: 1_000,
        published_at: 1_000,
        ..torrent(0)
    }
}

enum Fields {
    Path(schema::Fields),
    Main(bitmagnet_search::schema::Fields),
}

impl Fields {
    /// Where the name of a torrent is, and a part of it that all have.
    fn words(&self) -> (Field, &'static str) {
        match self {
            Self::Path(fields) => (fields.name, "au"),
            Self::Main(fields) => (fields.text_a, "aurora"),
        }
    }

    fn info_hash(&self) -> Field {
        match self {
            Self::Path(fields) => fields.info_hash,
            Self::Main(fields) => fields.info_hash,
        }
    }

    fn write(&self, writer: &IndexWriter, torrent: PathDocument) -> Result<()> {
        match self {
            Self::Path(fields) => upsert(writer, fields, &torrent)?,
            Self::Main(fields) => {
                let torrent = TorrentDocument {
                    info_hash: torrent.info_hash,
                    torrent_name: torrent.name,
                    file_paths: torrent.paths,
                    size: torrent.size,
                    files_count: u32::try_from(torrent.files_count)?,
                    seeders: u32::try_from(torrent.seeders)?,
                    published_at: torrent.published_at,
                    ..TorrentDocument::default()
                };
                bitmagnet_search::indexer::upsert(writer, fields, &torrent)?;
            }
        }
        Ok(())
    }
}

struct Pages {
    setup: Setup,
    index: Index,
    fields: Fields,
    writer: IndexWriter,
    reader: IndexReader,
    /// What the client has read.
    pages: Vec<Vec<u8>>,
    changes: u32,
}

impl Pages {
    fn new(setup: Setup) -> Result<Self> {
        let (index, fields) = if setup.main {
            let index = Index::create_in_ram(bitmagnet_search::schema::build_schema());
            bitmagnet_search::index::register_tokenizer(&index);
            let fields = bitmagnet_search::schema::Fields::from_schema(&index.schema())?;
            (index, Fields::Main(fields))
        } else {
            let index = Index::create_in_ram(schema::build_schema());
            schema::register_tokenizer(&index)?;
            let fields = schema::Fields::from_schema(&index.schema())?;
            (index, Fields::Path(fields))
        };
        let writer = index::writer(&index, HEAP, 1)?;
        // Spock says when there is a merge.
        writer.set_merge_policy(Box::new(NoMergePolicy));
        let mut pages = Self {
            fields,
            reader: index::reader(&index)?,
            writer,
            index,
            setup,
            pages: Vec::new(),
            changes: 0,
        };
        for number in 0..pages.setup.others {
            pages.fields.write(&pages.writer, another(number))?;
        }
        // All in one file, in the order by relevance. So only a change can give a wrong one.
        pages.write(&[0, 1, 2, 3])?;
        Ok(pages)
    }

    /// Each commit makes a file of its own.
    fn write(&mut self, numbers: &[u8]) -> Result<()> {
        for number in numbers {
            let mut torrent = torrent(*number);
            if self.setup.by_last_update {
                torrent.published_at += 10 * i64::from(self.changes);
            }
            self.fields.write(&self.writer, torrent)?;
        }
        self.writer.commit()?;
        self.reader.reload()?;
        Ok(())
    }

    fn merge(&mut self) -> Result<()> {
        let segments = self.index.searchable_segment_ids()?;
        if segments.len() > 1 {
            self.writer.merge(&segments).wait()?;
        }
        self.reader.reload()?;
        let left = self.reader.searcher().segment_readers().len();
        ensure!(left == 1, "{left} files after a merge");
        Ok(())
    }

    /// At most `count` torrents, after the first `start`. Those of the model come before all others,
    /// so the client ends with them. If another one is among them, it is left out, and there is one
    /// too few.
    fn part(&self, start: usize, count: usize) -> Result<Vec<u8>> {
        let end = (start + count).min(usize::from(TORRENTS));
        let found = match &self.fields {
            _ if self.setup.by_place => self.best_by_place(end)?,
            Fields::Main(fields) => return self.page_of_main(fields, start, count),
            Fields::Path(fields) => self.best_of_path(fields, end)?,
        };
        Ok(found.into_iter().skip(start).collect())
    }

    fn page_of_main(
        &self,
        fields: &bitmagnet_search::schema::Fields,
        start: usize,
        count: usize,
    ) -> Result<Vec<u8>> {
        let request = SearchRequest {
            query: "aurora".to_owned(),
            pagination: Some(Pagination {
                limit: u32::try_from(count)?,
                offset: u32::try_from(start)?,
            }),
            sort: self.setup.sort.clone(),
            ..SearchRequest::default()
        };
        let found =
            bitmagnet_search::query::run_search(&self.index, &self.reader, fields, request)?;
        ensure!(found.total_hits == self.total(), "{found:?}");
        let documents = found.hits.into_iter().filter_map(|hit| hit.document);
        let numbers = documents.map(|it| number(&it.info_hash));
        numbers
            .filter(|number| !matches!(number, Ok(ANOTHER)))
            .collect()
    }

    fn total(&self) -> u64 {
        u64::from(TORRENTS) + u64::from(self.setup.others)
    }

    fn best_of_path(&self, fields: &schema::Fields, limit: usize) -> Result<Vec<u8>> {
        let request = PathCandidatesRequest {
            query: "aurora".to_owned(),
            // The index adds up both, and 0 means the default for each. So two is the least.
            limit: u32::try_from(limit)?.max(2) - 1,
            oversample: 1,
            sort: self.setup.sort.clone(),
        };
        let found = query::run_path_candidates(&self.index, &self.reader, fields, request)?;
        ensure!(found.candidate_total == self.total(), "{found:?}");
        let candidates = found.candidates.iter().take(limit);
        let candidates = candidates.map(|it| number(&it.info_hash));
        candidates
            .filter(|number| !matches!(number, Ok(ANOTHER)))
            .collect()
    }

    fn best_by_place(&self, limit: usize) -> Result<Vec<u8>> {
        let (field, word) = self.fields.words();
        let term = Term::from_field_text(field, word);
        let query = TermQuery::new(term, IndexRecordOption::WithFreqs);
        let searcher = self.reader.searcher();
        let found = searcher.search(&query, &TopDocs::with_limit(limit).order_by_score())?;
        let places = found.into_iter().map(|(_, place)| {
            let torrent: TantivyDocument = searcher.doc(place)?;
            let info_hash = torrent.get_first(self.fields.info_hash());
            number(info_hash.and_then(|it| it.as_bytes()).unwrap_or_default())
        });
        places.collect()
    }

    fn is_at_the_end(&self) -> bool {
        let last = self.pages.last();
        last.is_some_and(|page| page.len() < self.setup.page)
    }

    fn step(&mut self, action: &str, args: &Value) -> Result<&'static str> {
        match action {
            "read" if !self.is_at_the_end() => {
                let start = self.pages.len() * self.setup.page;
                self.pages.push(self.part(start, self.setup.page)?);
            }
            "begin_again" if self.is_at_the_end() => self.pages.clear(),
            "write_again" if self.changes < self.setup.changes => {
                let number = args[0].as_u64().context("which torrent?")?;
                self.changes += 1;
                self.write(&[u8::try_from(number)?])?;
            }
            "merge" if self.changes < self.setup.changes => {
                self.merge()?;
                self.changes += 1;
            }
            "read" | "begin_again" | "write_again" | "merge" => return Ok("refused"),
            _ => return Ok("unsupported"),
        }
        Ok("took")
    }

    fn state(&self) -> Result<Value> {
        Ok(json!({
            "pages": self.pages,
            "changes": self.changes,
            "order": self.part(0, usize::from(TORRENTS))?,
        }))
    }
}

/// The number of the torrent with this info hash.
fn number(info_hash: &[u8]) -> Result<u8> {
    info_hash.first().copied().context("no info hash")
}
