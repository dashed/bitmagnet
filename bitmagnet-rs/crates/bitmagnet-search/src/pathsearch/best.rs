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

/// Scores that round to the same number of these are equal. Tantivy adds up the parts of a score in
/// an order that depends on the segment, so the same text can get another last bit in another one.
const SCORE_STEPS: Score = 64.0;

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

impl SegmentCollector for BestOfSegment {
    type Fruit = Vec<Found>;

    fn collect(&mut self, doc: DocId, score: Score) {
        let time = |field: &Column<i64>| i64_to_u64(field.first(doc).unwrap_or_default());
        let first = match &self.first {
            // Scores are not negative, and a cast of a larger one stops at the largest number.
            First::Score => (score * SCORE_STEPS).round() as u64,
            First::U64(field, order) => turn(field.first(doc).unwrap_or_default(), *order),
            First::I64(field, order) => turn(time(field), *order),
        };
        // Most documents end here, and need no look at the other fields.
        if self.last.is_some_and(|last| first < last[0]) {
            return;
        }
        let size = self.size.first(doc).unwrap_or_default();
        let rank = [first, time(&self.published_at), size];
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
