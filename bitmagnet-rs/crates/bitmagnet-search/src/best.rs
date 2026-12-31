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
    let (before, end) = in_doubt_window(&found, page, |it| it.rank);
    if before == end {
        return (Vec::new(), before);
    }
    found.truncate(end);
    (found.split_off(before), before)
}

/// For a slice sorted by `Reverse(rank_of(item))`, returns `(before, end)` such
/// that `items[before..end]` are exactly the candidates that can appear on `page`
/// once IDs break ties, and `before` is the number of strictly better items ahead
/// of all of them.
fn in_doubt_window<T>(
    items: &[T],
    page: &Range<usize>,
    rank_of: impl Fn(&T) -> Rank,
) -> (usize, usize) {
    let last = items.len().min(page.end).checked_sub(1);
    let (Some(first), Some(last)) = (items.get(page.start), last.and_then(|at| items.get(at)))
    else {
        return (page.start, page.start);
    };
    let (first, last) = (rank_of(first), rank_of(last));
    let before = items.partition_point(|it| rank_of(it) > first);
    let end = items.partition_point(|it| rank_of(it) >= last);
    (before, end)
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

/// The `nth` largest rank in `items` (`nth < items.len()`).
fn nth_largest_rank<T>(items: &mut [T], nth: usize, rank_of: &impl Fn(&T) -> Rank) -> Rank {
    if items.len() <= 8 {
        let mut chosen = rank_of(&items[0]);
        for item in items.iter() {
            let candidate = rank_of(item);
            let mut greater = 0usize;
            let mut greater_or_eq = 0usize;
            for other in items.iter() {
                let r = rank_of(other);
                if r > candidate {
                    greater += 1;
                }
                if r >= candidate {
                    greater_or_eq += 1;
                }
            }
            if greater <= nth && nth < greater_or_eq {
                chosen = candidate;
                break;
            }
        }
        return chosen;
    }
    let (_, last, _) = items.select_nth_unstable_by_key(nth, |it| Reverse(rank_of(it)));
    rank_of(last)
}

/// Compacts `items` in-place to keep the top `limit` elements together with every
/// element tied with the `limit`-th rank (so IDs can break ties later).
/// Returns `(kept_len, cutoff)` where `cutoff` is `Some(last)` iff `limit > 0`
/// and `items.len() > limit`.
fn compact_best<T>(
    items: &mut [T],
    limit: usize,
    rank_of: impl Fn(&T) -> Rank,
) -> (usize, Option<Rank>) {
    let Some(last) = limit.checked_sub(1).filter(|last| items.len() > last + 1) else {
        return (items.len(), None);
    };
    let cutoff = nth_largest_rank(items, last, &rank_of);
    let mut kept = 0;
    for idx in 0..items.len() {
        if rank_of(&items[idx]) >= cutoff {
            items.swap(kept, idx);
            kept += 1;
        }
    }
    (kept, Some(cutoff))
}

impl Best {
    /// Leaves only what this looks for. Says how good the last of it is, if any was left out.
    fn keep(&self, found: &mut Vec<Found>) -> Option<Rank> {
        let (kept, cutoff) = compact_best(found, self.limit, |it| it.rank);
        found.truncate(kept);
        cutoff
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

#[cfg(kani)]
mod proofs {
    use super::*;

    /// Any 4 elements of a totally ordered `Rank = [u64; 3]` have at most 4
    /// distinct values per coordinate, so they are order-isomorphic to 4
    /// elements in `{0..4}^3` across all three lexicographic fields.
    fn any_rank() -> Rank {
        let a: u8 = kani::any();
        let b: u8 = kani::any();
        let c: u8 = kani::any();
        kani::assume(a < 4 && b < 4 && c < 4);
        [u64::from(a), u64::from(b), u64::from(c)]
    }

    fn rank_eq(a: Rank, b: Rank) -> bool {
        a[0] == b[0] && a[1] == b[1] && a[2] == b[2]
    }

    /// Order-statistic characterization: `cutoff` is the `limit`-th largest rank
    /// among `ranks` iff it appears in `ranks`, strictly fewer than `limit` items
    /// beat it, and at least `limit` items meet or beat it.
    fn is_kth_largest(ranks: &[Rank], limit: usize, cutoff: Rank) -> bool {
        let mut present = false;
        let mut strictly_greater = 0usize;
        let mut greater_or_equal = 0usize;
        for &r in ranks {
            if rank_eq(r, cutoff) {
                present = true;
            }
            if r > cutoff {
                strictly_greater += 1;
            }
            if r >= cutoff {
                greater_or_equal += 1;
            }
        }
        present && strictly_greater < limit && greater_or_equal >= limit
    }

    #[kani::proof]
    fn turn_orders_descending_and_ascending_and_is_its_own_inverse() {
        let a: u64 = kani::any();
        let b: u64 = kani::any();
        let desc: bool = kani::any();
        let order = if desc { Order::Desc } else { Order::Asc };

        let ta = turn(a, order);
        let tb = turn(b, order);
        assert_eq!(turn(ta, order), a, "turn must be an involution");
        if desc {
            assert_eq!(
                ta >= tb,
                a >= b,
                "descending order keeps larger values first"
            );
        } else {
            assert_eq!(
                ta >= tb,
                a <= b,
                "ascending order puts smaller values first"
            );
        }

        kani::cover!(desc && a > b);
        kani::cover!(!desc && a < b);
        kani::cover!(a == b && a == 0);
        kani::cover!(!desc && a == u64::MAX);
    }

    /// `compact_best` retains every document at or above the `limit`-th rank,
    /// including every tie at the boundary so IDs can decide later.
    #[kani::proof]
    #[kani::unwind(6)]
    fn compact_best_retains_top_limit_and_every_tie_at_cutoff() {
        let limit: usize = kani::any();
        kani::assume(limit <= 4);

        let ranks = [any_rank(), any_rank(), any_rank(), any_rank()];
        let mut items = [(ranks[0], 0u8), (ranks[1], 1), (ranks[2], 2), (ranks[3], 3)];

        let (kept, cutoff) = compact_best(&mut items, limit, |it| it.0);

        if limit == 0 || limit >= 4 {
            assert!(cutoff.is_none(), "no cutoff when nothing is dropped");
            assert_eq!(kept, 4, "nothing is dropped when within limit");
        } else {
            let kth = cutoff.expect("cutoff must be returned when limit < len");
            assert!(
                is_kth_largest(&ranks, limit, kth),
                "cutoff must be the exact limit-th largest rank"
            );
            assert!(kept <= 4, "kept count cannot exceed input length");

            let mut seen = [false; 4];
            for &(rank, id) in &items[..kept] {
                let idx = usize::from(id);
                assert!(idx < 4, "kept item must come from input");
                assert!(!seen[idx], "kept items must not duplicate input");
                seen[idx] = true;
                assert!(rank_eq(rank, ranks[idx]), "rank must be unchanged");
                assert!(rank >= kth, "every kept item must meet or beat cutoff");
            }

            for i in 0..4 {
                assert_eq!(
                    seen[i],
                    ranks[i] >= kth,
                    "every document at or above the cutoff must be kept before IDs are compared"
                );
            }
        }

        kani::cover!(cutoff.is_none() && limit == 4);
        kani::cover!(cutoff.is_some() && kept == limit);
        kani::cover!(cutoff.is_some() && kept > limit);
    }

    /// Two-stage compaction across segments (per-segment `compact_best` followed
    /// by merging the survivors and running `compact_best` again) retains the
    /// exact same global qualifying set as compacting all documents at once.
    #[kani::proof]
    #[kani::unwind(6)]
    fn two_segment_compaction_matches_global_cutoff() {
        let limit: usize = kani::any();
        kani::assume(limit >= 1 && limit <= 4);

        let ranks = [any_rank(), any_rank(), any_rank(), any_rank()];
        let mut seg1 = [(ranks[0], 0u8), (ranks[1], 1)];
        let mut seg2 = [(ranks[2], 2u8), (ranks[3], 3)];

        let (k1, _) = compact_best(&mut seg1, limit, |it| it.0);
        let (k2, _) = compact_best(&mut seg2, limit, |it| it.0);

        let mut merged = [(Rank::default(), 0u8); 4];
        let mut mlen = 0;
        for &it in &seg1[..k1] {
            merged[mlen] = it;
            mlen += 1;
        }
        for &it in &seg2[..k2] {
            merged[mlen] = it;
            mlen += 1;
        }
        let (kept, _) = match mlen {
            1 => compact_best(&mut merged[..1], limit, |it| it.0),
            2 => compact_best(&mut merged[..2], limit, |it| it.0),
            3 => compact_best(&mut merged[..3], limit, |it| it.0),
            4 => compact_best(&mut merged[..4], limit, |it| it.0),
            _ => unreachable!("two 2-element segments yield 1..=4 survivors"),
        };

        let mut seen = [false; 4];
        let mut min_kept: Option<Rank> = None;
        for &(rank, id) in &merged[..kept] {
            let idx = usize::from(id);
            assert!(idx < 4, "merged item must come from one of the segments");
            assert!(!seen[idx], "merged items must be unique");
            seen[idx] = true;
            assert!(
                rank_eq(rank, ranks[idx]),
                "rank must be preserved across merge"
            );
            min_kept = Some(match min_kept {
                None => rank,
                Some(prev) => prev.min(rank),
            });
        }
        let kth = min_kept.expect("non-empty segments yield at least one merged item");
        assert!(
            is_kth_largest(&ranks, limit, kth),
            "merged cutoff must equal the global limit-th largest rank"
        );
        for i in 0..4 {
            assert_eq!(
                seen[i],
                ranks[i] >= kth,
                "every segment's qualifying documents must survive merge"
            );
        }

        kani::cover!(limit == 1 && kept == 1 && seen[2]);
        kani::cover!(limit == 2 && kept > 2);
    }

    /// `in_doubt_window` isolates the exact equivalence window of candidates
    /// that can appear on `page` once IDs break ties, together with the exact
    /// count `before` of strictly better documents ahead of that window.
    #[kani::proof]
    #[kani::unwind(6)]
    fn in_doubt_window_isolates_exact_tie_window_for_page() {
        let page_start: usize = kani::any();
        let page_len: usize = kani::any();
        kani::assume(page_start <= 4);
        kani::assume(page_len >= 1 && page_len <= 4);
        let page = page_start..(page_start + page_len);

        let r0 = any_rank();
        let r1 = any_rank();
        let r2 = any_rank();
        let r3 = any_rank();
        kani::assume(r0 >= r1 && r1 >= r2 && r2 >= r3);
        let ranks = [r0, r1, r2, r3];

        let (before, end) = in_doubt_window(&ranks, &page, |&r| r);

        if page.start >= 4 {
            assert_eq!(before, page.start, "empty page reports page.start before");
            assert_eq!(end, page.start, "empty page has empty tie window");
        } else {
            let first = ranks[page.start];
            let last = ranks[page.end.min(4) - 1];

            let mut expected_before = 0usize;
            let mut expected_end = 0usize;
            for &r in &ranks {
                if r > first {
                    expected_before += 1;
                }
                if r >= last {
                    expected_end += 1;
                }
            }

            assert_eq!(
                before, expected_before,
                "before must count strictly better documents"
            );
            assert_eq!(
                end, expected_end,
                "end must include every document tied with page end"
            );
            assert!(before <= page.start, "before must not exceed page.start");
            assert!(
                end >= page.end.min(4),
                "window must cover the entire requested page"
            );
            for &r in &ranks[before..end] {
                assert!(
                    r <= first && r >= last,
                    "every in-doubt document lies in [last, first]"
                );
            }
        }

        kani::cover!(page_start == 1 && page_len == 2 && before == 0);
        kani::cover!(page_start == 1 && page_len == 1 && before == 1 && end - before == 2);
        kani::cover!(page_start == 4 && before == end);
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
