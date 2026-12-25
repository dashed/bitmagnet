//! Which candidates are the best, and in which order they come.
//!
//! Tantivy's own collector gives equal documents in the order of their place in the index. An
//! update moves a torrent to another place, and so can a merge. Then the next page would skip a
//! torrent or show one again. So nothing in the order here depends on the place: of equal
//! candidates the newest comes first, then the largest, then the one with the smallest info hash.
//! The time is that of the torrent's creation. Neither it nor the size changes when a torrent is
//! written again.
//!
//! The info hash alone would do, but it is read from the stored documents. Millions can be equal,
//! for example in a search for `mkv`, and nearly all of them differ in their time or size, which
//! are fast fields.

use tantivy::collector::{Collector, SegmentCollector};
use tantivy::columnar::Column;
use tantivy::{i64_to_u64, u64_to_i64};
use tantivy::{DocAddress, DocId, Order, Score, SegmentOrdinal, SegmentReader};

/// How many of the last bits of a score don't count, of 23. Tantivy adds up the parts of a score in an
/// order that depends on the segment, so the same text can get another last bit in another one. What
/// is left tells scores apart that differ by a thousandth. A step of one size for all would not do: if
/// nearly every torrent has the word, all scores are close to 0.
const LOOSE_BITS: u32 = 13;

/// What the best candidates have most of.
#[derive(Clone, Copy)]
pub(super) enum By {
    Score,
    U64(&'static str, Order),
    I64(&'static str, Order),
}

/// What is compared first, then the time and the size. The more, the better.
type Rank = [u64; 3];

/// A document that can be among the best.
pub(super) struct Found {
    rank: Rank,
    pub(super) score: Score,
    pub(super) address: DocAddress,
}

impl Found {
    /// The value of the field that `by` names, and 0 for a negative one.
    pub(super) fn sort_value(&self, by: By) -> u64 {
        match by {
            By::Score => 0,
            By::U64(_, order) => turn(self.rank[0], order),
            By::I64(_, order) => {
                u64::try_from(u64_to_i64(turn(self.rank[0], order))).unwrap_or_default()
            }
        }
    }

    /// The order of the candidates, for documents with these info hashes.
    pub(super) fn place<'a>(&self, info_hash: &'a [u8]) -> (std::cmp::Reverse<Rank>, &'a [u8]) {
        (std::cmp::Reverse(self.rank), info_hash)
    }
}

/// The largest rank for the smallest value, if that one comes first.
fn turn(value: u64, order: Order) -> u64 {
    match order {
        Order::Desc => value,
        Order::Asc => !value,
    }
}

/// Finds the best `limit` documents, and all others that are equal to the last of them. The info
/// hashes have to say which of those come first.
pub(super) struct Best {
    pub(super) by: By,
    pub(super) limit: usize,
}

impl Best {
    /// Leaves only what this looks for. Says how good the last of it is, if any was left out.
    fn keep(&self, found: &mut Vec<Found>) -> Option<Rank> {
        let last = self
            .limit
            .checked_sub(1)
            .filter(|last| found.len() > last + 1)?;
        let (_, last, _) = found.select_nth_unstable_by_key(last, |it| std::cmp::Reverse(it.rank));
        let last = last.rank;
        found.retain(|it| it.rank >= last);
        Some(last)
    }
}

impl Collector for Best {
    type Fruit = Vec<Found>;
    type Child = BestOfSegment;

    fn for_segment(
        &self,
        segment: SegmentOrdinal,
        reader: &SegmentReader,
    ) -> tantivy::Result<BestOfSegment> {
        let fields = reader.fast_fields();
        Ok(BestOfSegment {
            best: Self {
                by: self.by,
                limit: self.limit,
            },
            first: match self.by {
                By::Score => First::Score,
                By::U64(field, order) => First::U64(fields.u64(field)?, order),
                By::I64(field, order) => First::I64(fields.i64(field)?, order),
            },
            published_at: fields.i64("published_at")?,
            size: fields.u64("size")?,
            segment,
            found: Vec::new(),
            room: self.limit.saturating_mul(2),
            last: None,
        })
    }

    fn requires_scoring(&self) -> bool {
        matches!(self.by, By::Score)
    }

    fn merge_fruits(&self, segments: Vec<Vec<Found>>) -> tantivy::Result<Vec<Found>> {
        let mut found = segments.into_iter().flatten().collect();
        self.keep(&mut found);
        Ok(found)
    }
}

/// What is compared first, for the documents of one segment.
enum First {
    Score,
    U64(Column<u64>, Order),
    I64(Column<i64>, Order),
}

pub(super) struct BestOfSegment {
    best: Best,
    first: First,
    published_at: Column<i64>,
    size: Column<u64>,
    segment: SegmentOrdinal,
    found: Vec<Found>,
    /// How many are found before the others are left out again. Twice as many as were kept, so that
    /// each document is looked at only a few times.
    room: usize,
    /// How good a document has to be.
    last: Option<Rank>,
}

impl BestOfSegment {
    /// What is compared first, unless the document is already worse by that. Then it needs no look at
    /// the other fields.
    fn first(&self, doc: DocId, score: Score) -> Option<u64> {
        let first = match &self.first {
            // The bits of numbers that are not negative are in the order of the numbers.
            First::Score => u64::from((score.to_bits() + (1 << (LOOSE_BITS - 1))) >> LOOSE_BITS),
            First::U64(field, order) => turn(field.first(doc).unwrap_or_default(), *order),
            First::I64(field, order) => turn(time(field, doc), *order),
        };
        self.last
            .is_none_or(|last| first >= last[0])
            .then_some(first)
    }
}

/// A time as a number that is larger for a later one.
fn time(field: &Column<i64>, doc: DocId) -> u64 {
    i64_to_u64(field.first(doc).unwrap_or_default())
}

impl SegmentCollector for BestOfSegment {
    type Fruit = Vec<Found>;

    fn collect(&mut self, doc: DocId, score: Score) {
        let Some(first) = self.first(doc, score) else {
            return;
        };
        let size = self.size.first(doc).unwrap_or_default();
        let rank = [first, time(&self.published_at, doc), size];
        if self.last.is_some_and(|last| rank < last) {
            return;
        }
        let address = DocAddress::new(self.segment, doc);
        self.found.push(Found {
            rank,
            score,
            address,
        });
        if self.found.len() > self.room {
            self.last = self.best.keep(&mut self.found);
            self.room = self.found.len().saturating_mul(2);
        }
    }

    fn harvest(mut self) -> Vec<Found> {
        self.best.keep(&mut self.found);
        self.found
    }
}

#[cfg(test)]
mod tests {
    use tantivy::collector::{Collector as _, SegmentCollector as _};
    use tantivy::query::EnableScoring;
    use tantivy::Index;

    use super::{Best, By};
    use crate::pathsearch::document::PathDocument;
    use crate::pathsearch::indexer::upsert;
    use crate::pathsearch::query::build_path_query;
    use crate::pathsearch::{index, schema};

    /// What a search does, in numbers that don't depend on the machine.
    #[derive(Debug, PartialEq)]
    struct Work {
        matches: usize,
        /// Those that are as good as the last one by their score. Their time and size are read too.
        looked_at: usize,
        /// Those whose info hash is read from the stored documents.
        fetched: usize,
    }

    /// Half of 4,000 torrents have the same text, which fits best. The best 100 are asked for.
    /// `alike`: those are of one time and size too.
    fn work(alike: bool) -> Work {
        let index = Index::create_in_ram(schema::build_schema());
        schema::register_tokenizer(&index).unwrap();
        let fields = schema::Fields::from_schema(&index.schema()).unwrap();
        let mut writer = index::writer(&index, 256 * 1024 * 1024, 1).unwrap();
        for number in 0..4_000_u32 {
            let same = number % 2 == 0;
            let torrent = PathDocument {
                info_hash: number.to_be_bytes().repeat(5),
                name: if same {
                    "aurora"
                } else {
                    "aurora.winter.season"
                }
                .to_owned(),
                paths: vec!["films/aurora.mkv".to_owned()],
                size: 1_000,
                files_count: 1,
                seeders: 0,
                published_at: if alike { 0 } else { i64::from(number) },
            };
            upsert(&writer, &fields, &torrent).unwrap();
            if number % 1_000 == 999 {
                writer.commit().unwrap();
            }
        }
        let reader = index::reader(&index).unwrap();
        reader.reload().unwrap();

        let searcher = reader.searcher();
        let query = build_path_query(&index, &fields, "aurora");
        let weight = query
            .weight(EnableScoring::enabled_from_searcher(&searcher))
            .unwrap();
        let (by, limit) = (By::Score, 100);
        let best = Best { by, limit };
        let (mut matches, mut looked_at) = (0, 0);
        let mut found = Vec::new();
        for (at, segment) in (0..).zip(searcher.segment_readers()) {
            let mut of_segment = best.for_segment(at, segment).unwrap();
            let mut collect = |doc, score| {
                matches += 1;
                looked_at += usize::from(of_segment.first(doc, score).is_some());
                of_segment.collect(doc, score);
            };
            weight.for_each(segment, &mut collect).unwrap();
            found.push(of_segment.harvest());
        }
        let fetched = best.merge_fruits(found).unwrap().len();
        Work {
            matches,
            looked_at,
            fetched,
        }
    }

    /// Tantivy's own collector fetched 100 in both cases. All 4,000 have the word, so all scores are
    /// close to 0 here, and those with more words are worse nevertheless.
    #[test]
    fn only_torrents_that_are_equal_in_everything_cost_more() {
        let (usual, worst) = (work(false), work(true));
        println!("usual: {usual:?}, worst: {worst:?}");
        assert_eq!((usual.matches, usual.fetched), (4_000, 100));
        assert!(usual.looked_at < 3_000, "{usual:?}");
        assert_eq!((worst.matches, worst.fetched), (4_000, 2_000));
    }
}
