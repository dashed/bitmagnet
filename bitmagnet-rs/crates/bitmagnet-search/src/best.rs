//! Which documents of an index are the best, and in which order they come. Both indexes ask here.
//!
//! Tantivy's own collector gives equal documents in the order of their place in the index. An
//! update moves a torrent to another place, and so can a merge. Then the next page would skip a
//! torrent or show one again. So nothing in the order here depends on the place: of equal
//! documents the newest comes first, then the largest, then the one with the smallest ID.
//! The time is the one that the database keeps from the first time it got the torrent. Neither it
//! nor the size changes when a torrent is written again.
//!
//! The ID alone would do, but it is read from the stored documents. Millions can be equal, for
//! example in a search for `mkv`, and nearly all of them differ in their time or size, which are
//! fast fields.

use std::cmp::Reverse;
use std::ops::Range;

use tantivy::collector::{Collector, Count, MultiCollector, SegmentCollector};
use tantivy::columnar::Column;
use tantivy::query::Query;
use tantivy::{i64_to_u64, u64_to_i64};
use tantivy::{
    DocAddress, DocId, Order, Score, Searcher, SegmentOrdinal, SegmentReader, TantivyDocument,
};

use crate::proto::SortBy;

/// How many of the last bits of a score don't count, of 23. Tantivy adds up the parts of a score in an
/// order that depends on the segment, so the same text can get another last bit in another one. What
/// is left tells scores apart that differ by a thousandth. A step of one size for all would not do: if
/// nearly every torrent has the word, all scores are close to 0.
const LOOSE_BITS: u32 = 13;

/// What the best documents have most of.
#[derive(Clone, Copy)]
pub(crate) enum By {
    Score,
    U64(&'static str, Order),
    I64(&'static str, Order),
}

impl By {
    /// Only the first field counts. `numbers` are the fields that the index can sort by, besides the
    /// time. An unknown one means the score, as none does.
    pub(crate) fn new(sort: &[SortBy], numbers: &[&'static str]) -> Self {
        let Some(first) = sort.first() else {
            return Self::Score;
        };
        let order = if first.descending {
            Order::Desc
        } else {
            Order::Asc
        };
        if first.field == TIME {
            return Self::I64(TIME, order);
        }
        let number = numbers.iter().find(|name| **name == first.field);
        number.map_or(Self::Score, |name| Self::U64(name, order))
    }
}

/// Both indexes have these two.
const TIME: &str = "published_at";
const SIZE: &str = "size";

/// One of the best documents.
pub(crate) struct Hit<Id> {
    pub(crate) id: Id,
    pub(crate) score: Score,
    /// The value of the field that is sorted by. 0 for a negative one, and if the score decides.
    pub(crate) sort_value: u64,
    pub(crate) address: DocAddress,
}

/// The documents from `page.start` to `page.end` in the order of `by`, and how many match in all.
///
/// `id` reads what tells a document from all others. It has to stay the same when the document is
/// written again.
pub(crate) fn page<Id: Ord>(
    searcher: &Searcher,
    query: &dyn Query,
    by: By,
    page: Range<usize>,
    id: impl Fn(&TantivyDocument) -> anyhow::Result<Id>,
) -> anyhow::Result<(Vec<Hit<Id>>, usize)> {
    if page.is_empty() {
        return Ok((Vec::new(), searcher.search(query, &Count)?));
    }
    // One walk through the index for both.
    let mut collectors = MultiCollector::new();
    let best = collectors.add_collector(Best {
        by,
        limit: page.end,
    });
    let count = collectors.add_collector(Count);
    let mut fruits = searcher.search(query, &collectors)?;
    let total = count.extract(&mut fruits);

    let (mut found, before) = in_doubt(best.extract(&mut fruits), &page);
    // The index stores neighbours together, and there can be many that are equal.
    found.sort_unstable_by_key(|it| it.address);
    let mut found = found
        .into_iter()
        .map(|it| Ok((Reverse(it.rank), id(&searcher.doc(it.address)?)?, it)))
        .collect::<anyhow::Result<Vec<_>>>()?;
    found.sort_unstable_by(|(left, a, _), (right, b, _)| (left, a).cmp(&(right, b)));
    let hits = found.into_iter().skip(page.start - before);
    let hits = hits.take(page.len()).map(|(_, id, it)| Hit {
        id,
        score: it.score,
        sort_value: it.sort_value(by),
        address: it.address,
    });
    Ok((hits.collect(), total))
}

/// Those that can be on the page, once their IDs are compared, and how many come before all of them.
fn in_doubt(mut found: Vec<Found>, page: &Range<usize>) -> (Vec<Found>, usize) {
    found.sort_unstable_by_key(|it| Reverse(it.rank));
    let last = found.len().min(page.end).checked_sub(1);
    let (Some(first), Some(last)) = (found.get(page.start), last.and_then(|at| found.get(at)))
    else {
        return (Vec::new(), page.start);
    };
    let (first, last) = (first.rank, last.rank);
    let before = found.partition_point(|it| it.rank > first);
    found.truncate(found.partition_point(|it| it.rank >= last));
    (found.split_off(before), before)
}

/// What is compared first, then the time and the size. The more, the better.
type Rank = [u64; 3];

/// A document that can be among the best.
struct Found {
    rank: Rank,
    score: Score,
    address: DocAddress,
}

impl Found {
    fn sort_value(&self, by: By) -> u64 {
        match by {
            By::Score => 0,
            By::U64(_, order) => turn(self.rank[0], order),
            By::I64(_, order) => {
                u64::try_from(u64_to_i64(turn(self.rank[0], order))).unwrap_or_default()
            }
        }
    }
}

/// The largest rank for the smallest value, if that one comes first.
fn turn(value: u64, order: Order) -> u64 {
    match order {
        Order::Desc => value,
        Order::Asc => !value,
    }
}

/// Finds the best `limit` documents, and all others that are equal to the last of them. The IDs have
/// to say which of those come first.
struct Best {
    by: By,
    limit: usize,
}

impl Best {
    /// Leaves only what this looks for. Says how good the last of it is, if any was left out.
    fn keep(&self, found: &mut Vec<Found>) -> Option<Rank> {
        let last = self
            .limit
            .checked_sub(1)
            .filter(|last| found.len() > last + 1)?;
        let (_, last, _) = found.select_nth_unstable_by_key(last, |it| Reverse(it.rank));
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
            published_at: fields.i64(TIME)?,
            size: fields.u64(SIZE)?,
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

struct BestOfSegment {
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
    use tantivy::{DocAddress, Index};

    use super::{in_doubt, Best, By, Found};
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

    /// Torrents 0 to 9 are all better than the next ten, and so on. Those of one ten are equal.
    #[test]
    fn a_later_page_reads_only_the_ids_that_can_be_on_it() {
        let found = || {
            let numbers = (0..100_u32).rev();
            let found = numbers.map(|number| Found {
                rank: [u64::from(100 - number / 10), 0, 0],
                score: 0.0,
                address: DocAddress::new(0, number),
            });
            found.collect::<Vec<_>>()
        };
        for (page, first, count) in [
            (0..10, 0, 10),
            (15..25, 10, 20),
            (33..34, 30, 10),
            (95..200, 90, 10),
            (100..110, 100, 0),
        ] {
            let (ids, before) = in_doubt(found(), &page);
            let mut numbers: Vec<_> = ids.iter().map(|it| it.address.doc_id).collect();
            numbers.sort_unstable();
            assert_eq!(
                numbers,
                (first..first + count).collect::<Vec<_>>(),
                "{page:?}"
            );
            assert_eq!(before, first as usize, "{page:?}");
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
