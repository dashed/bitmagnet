//! Parts of an encoded filter, for a filter that is kept where one can read and
//! write some of its bytes. A hash touches a few of them only.

use std::collections::{BTreeMap, BTreeSet};

use crate::{
    apply, check_header, header_bytes, test_cells, Addition, Bytes, StableBloomCodecError,
    StableBloomFilter, StableBloomGeometry,
};

/// How an encoded filter is cut into parts of the same length. The last part is
/// shorter, and can be empty.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PartLayout {
    geometry: StableBloomGeometry,
    part_bytes: usize,
}

impl PartLayout {
    /// # Panics
    ///
    /// If a part is too short for the header of the filter.
    #[must_use]
    pub fn new(geometry: StableBloomGeometry, part_bytes: usize) -> Self {
        assert!(
            part_bytes >= header_bytes(geometry),
            "the header is in the first part"
        );
        Self {
            geometry,
            part_bytes,
        }
    }

    /// The parts that [`PartialStableBloomFilter::test`] needs for these data.
    #[must_use]
    pub fn parts_to_test<'a>(&self, data: impl IntoIterator<Item = &'a [u8]>) -> BTreeSet<usize> {
        self.parts(
            data.into_iter()
                .flat_map(|data| crate::hash_indices(data, self.geometry)),
        )
    }

    /// The parts that [`PartialStableBloomFilter::add`] needs for these additions.
    #[must_use]
    pub fn parts_to_add<'a>(
        &self,
        additions: impl IntoIterator<Item = &'a Addition>,
    ) -> BTreeSet<usize> {
        self.parts(
            additions
                .into_iter()
                .flat_map(|addition| addition.cells(self.geometry)),
        )
    }

    /// The parts with these cells, and those that every filter is checked by.
    fn parts(&self, cells: impl Iterator<Item = usize>) -> BTreeSet<usize> {
        let bits = usize::from(self.geometry.bits_per_cell());
        cells
            .flat_map(|cell| [cell * bits / 8, (cell * bits + bits - 1) / 8])
            .map(|byte| (header_bytes(self.geometry) + byte) / self.part_bytes)
            .chain(self.parts_to_check())
            .collect()
    }

    /// The parts with the header, with the last byte, and with what may come after
    /// it. They show whether it is the filter that is expected. The last two are one
    /// part, unless the filter fills its parts.
    fn parts_to_check(&self) -> [usize; 3] {
        let last_byte = self.geometry.encoded_bytes() - 1;
        [0, last_byte / self.part_bytes, self.last_part()]
    }

    fn last_part(&self) -> usize {
        self.geometry.encoded_bytes() / self.part_bytes
    }

    fn length_of(&self, part: usize) -> usize {
        if part == self.last_part() {
            self.geometry.encoded_bytes() % self.part_bytes
        } else {
            self.part_bytes
        }
    }
}

/// Some [parts](PartLayout) of an encoded filter. It does the same to them as
/// [`StableBloomFilter`] does to all of them.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PartialStableBloomFilter {
    layout: PartLayout,
    parts: BTreeMap<usize, Vec<u8>>,
}

impl PartialStableBloomFilter {
    /// These parts of a filter with nothing in it.
    #[must_use]
    pub fn empty(layout: PartLayout, parts: &BTreeSet<usize>) -> Self {
        let mut parts: BTreeMap<_, _> = parts
            .iter()
            .map(|&part| (part, vec![0; layout.length_of(part)]))
            .collect();
        if let Some(first) = parts.get_mut(&0) {
            StableBloomFilter::write_header(
                layout.geometry,
                &vec![0; layout.geometry.hash_functions()],
                &mut &mut first[..],
            )
            .expect("the header fits into the first part");
        }
        Self { layout, parts }
    }

    /// Parts that were read, each with the bytes that there are. The filter must be
    /// the expected one.
    ///
    /// # Panics
    ///
    /// If one of the parts is missing that [`PartLayout`] always asks for.
    pub fn from_parts(
        layout: PartLayout,
        parts: BTreeMap<usize, Vec<u8>>,
    ) -> Result<Self, StableBloomCodecError> {
        let expected = layout.geometry.encoded_bytes();
        for part in layout.parts_to_check() {
            assert!(parts.contains_key(&part), "part {part} was not read");
        }
        for (&part, bytes) in &parts {
            let end = part * layout.part_bytes + bytes.len();
            match bytes.len().cmp(&layout.length_of(part)) {
                std::cmp::Ordering::Less => {
                    return Err(StableBloomCodecError::Truncated {
                        expected,
                        actual: end,
                    })
                }
                std::cmp::Ordering::Greater => {
                    return Err(StableBloomCodecError::TrailingBytes {
                        expected,
                        actual_at_least: end,
                    })
                }
                std::cmp::Ordering::Equal => {}
            }
        }
        check_header(&parts[&0], layout.geometry)?;
        Ok(Self { layout, parts })
    }

    /// As [`StableBloomFilter::test`].
    ///
    /// # Panics
    ///
    /// If it needs a part that is not there.
    #[must_use]
    pub fn test(&self, data: &[u8]) -> bool {
        test_cells(self, self.layout.geometry, data)
    }

    /// As [`StableBloomFilter::add`].
    ///
    /// # Panics
    ///
    /// If it needs a part that is not there.
    pub fn add(&mut self, addition: &Addition) {
        apply(self, self.layout.geometry, addition);
    }

    #[must_use]
    pub fn into_parts(self) -> BTreeMap<usize, Vec<u8>> {
        self.parts
    }

    /// Where a byte of the packed cells is.
    fn locate(&self, byte: usize) -> (usize, usize) {
        let byte = header_bytes(self.layout.geometry) + byte;
        (byte / self.layout.part_bytes, byte % self.layout.part_bytes)
    }
}

impl Bytes for PartialStableBloomFilter {
    fn byte(&self, index: usize) -> u8 {
        let (part, at) = self.locate(index);
        self.parts[&part][at]
    }

    fn set_byte(&mut self, index: usize, value: u8) {
        let (part, at) = self.locate(index);
        self.parts.get_mut(&part).expect("a part that was read")[at] = value;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{DecrementStartSource, RandomDecrementStartSource};
    use std::num::NonZeroUsize;

    use bitmagnet_campaign::prelude::*;
    use bitmagnet_campaign::{assert_seen, Refusal, Seen};

    /// What PostgreSQL keeps of a large object in one row.
    const PAGE_BYTES: usize = 2_048;

    struct Start(usize);

    impl DecrementStartSource for Start {
        fn next_start(&mut self, _: NonZeroUsize) -> usize {
            self.0
        }
    }

    /// The filter that Go and Rust share.
    fn shared_geometry() -> StableBloomGeometry {
        StableBloomGeometry::new(100_000_000, 2, 5, 49).unwrap()
    }

    /// Some data to add, and the first cell of the run that it lowers.
    type Add = ([u8; 20], usize);

    /// A filter with something in every part of it, and what is added in each write.
    #[derive(Clone, Debug)]
    struct Case {
        layout: PartLayout,
        cells: u8,
        writes: Vec<Vec<Add>>,
    }

    fn writes(g: &mut Source, layout: PartLayout) -> Vec<Vec<Add>> {
        let writes = g.int(1..=3usize);
        (0..writes)
            .map(|_| (0..g.int(1..=4usize)).map(|_| add(g, layout)).collect())
            .collect()
    }

    fn add(g: &mut Source, layout: PartLayout) -> Add {
        let mut data = [0; 20];
        // So few that the same one comes again.
        data[19] = g.int(0..=9u8);
        (data, start(g, layout))
    }

    /// Any cell, or one from which the run goes over the end of the filter or of a
    /// part.
    fn start(g: &mut Source, layout: PartLayout) -> usize {
        let geometry = layout.geometry;
        let before = g.int(0..=geometry.decrement_cells());
        let end = match g.int(0..=2) {
            0 => return g.int(0..geometry.cell_count()),
            1 => geometry.cell_count(),
            _ => {
                let border = g.int(1..=layout.last_part().max(1)) * layout.part_bytes;
                (border - header_bytes(geometry)) * 8 / usize::from(geometry.bits_per_cell())
            }
        };
        end.min(geometry.cell_count())
            .saturating_sub(before)
            .min(geometry.cell_count() - 1)
    }

    /// A filter that is small enough for its parts to be few.
    fn small(g: &mut Source) -> Case {
        let cells = g.int(1..400usize);
        let geometry = StableBloomGeometry::new(
            cells,
            g.int(1..=8u8),
            g.int(1..=cells.min(5)),
            g.int(0..=cells.min(60)),
        )
        .unwrap();
        let layout = PartLayout::new(geometry, header_bytes(geometry) + g.int(0..40usize));
        Case {
            layout,
            cells: g.int(0..=u8::MAX),
            writes: writes(g, layout),
        }
    }

    fn shared(g: &mut Source) -> Case {
        let layout = PartLayout::new(shared_geometry(), PAGE_BYTES);
        Case {
            layout,
            cells: g.int(0..=u8::MAX),
            writes: writes(g, layout),
        }
    }

    fn encoded(filter: &StableBloomFilter) -> Vec<u8> {
        let mut bytes = Vec::new();
        filter.write_to(&mut bytes).unwrap();
        bytes
    }

    /// What someone reads who asks for these parts of `bytes`.
    fn read(
        bytes: &[u8],
        layout: PartLayout,
        parts: impl IntoIterator<Item = usize>,
    ) -> BTreeMap<usize, Vec<u8>> {
        let read = |part: usize| {
            let start = (part * layout.part_bytes).min(bytes.len());
            let end = (start + layout.part_bytes).min(bytes.len());
            (part, bytes[start..end].to_vec())
        };
        parts.into_iter().map(read).collect()
    }

    /// Writes some parts in one place and the whole filter in another, with the same
    /// decrements. Every byte has to be the same after each write.
    fn both_ways(case: Case) -> Result<Seen, Refusal> {
        let Case {
            layout,
            cells,
            writes,
        } = case;
        let geometry = layout.geometry;
        let mut bytes = encoded(&StableBloomFilter::new(geometry));
        bytes[header_bytes(geometry)..].fill(cells);
        let mut whole = StableBloomFilter::from_bytes(&bytes, geometry).unwrap();
        let mut seen = Seen::nothing();

        for write in &writes {
            let mut additions = Vec::new();
            let mut runs = Vec::new();
            for (data, start) in write {
                let addition = Addition::new(data, geometry, &mut Start(*start));
                let goes_on_at_the_first =
                    start + geometry.decrement_cells() > geometry.cell_count();
                let run = Addition {
                    set: Vec::new(),
                    ..addition.clone()
                };
                let parts: BTreeSet<_> = run
                    .decrements(geometry)
                    .map(|cell| cell * usize::from(geometry.bits_per_cell()) / 8)
                    .map(|byte| (header_bytes(geometry) + byte) / layout.part_bytes)
                    .collect();
                runs.push((goes_on_at_the_first, read(&bytes, layout, parts)));
                additions.push(addition);
                whole.add(data, &mut Start(*start));
            }
            let parts = read(&bytes, layout, layout.parts_to_add(&additions));
            let mut some = PartialStableBloomFilter::from_parts(layout, parts).unwrap();
            for addition in &additions {
                some.add(addition);
            }
            for (part, changed) in some.into_parts() {
                let start = part * layout.part_bytes;
                bytes[start..start + changed.len()].copy_from_slice(&changed);
            }
            let expected = encoded(&whole);
            // Not `assert_eq`, which would print 25 MB.
            let differs = bytes.iter().zip(&expected).position(|(a, b)| a != b);
            if (bytes.len(), differs) != (expected.len(), None) {
                let shown = format!("{layout:?}, {write:?}: at {differs:?}");
                return Err(Refusal::new(
                    "the parts are not as in the whole filter",
                    shown,
                ));
            }
            for (goes_on_at_the_first, before) in runs {
                let after = read(&bytes, layout, before.keys().copied());
                let lowered = before
                    .iter()
                    .filter(|(part, bytes)| after[*part] != **bytes);
                let over = match goes_on_at_the_first {
                    true => "a run over the end changes several parts",
                    false => "a run over a border changes several parts",
                };
                seen.mark(lowered.count() > 1, over);
            }
        }

        let all: Vec<[u8; 20]> = (0..=9)
            .map(|last| {
                let mut data = [0; 20];
                data[19] = last;
                data
            })
            .collect();
        let to_test = layout.parts_to_test(all.iter().map(|data| &data[..]));
        let some = PartialStableBloomFilter::from_parts(layout, read(&bytes, layout, to_test));
        let some = some.unwrap();
        for data in &all {
            let is_in_it = some.test(data);
            if is_in_it != whole.test(data) {
                let shown = format!("{layout:?}, {data:?}: {is_in_it}");
                return Err(Refusal::new("the parts have another answer", shown));
            }
            seen.mark(is_in_it, "a hash that is in it");
            seen.mark(!is_in_it, "a hash that is not");
        }
        Ok(seen)
    }

    fn check_both_ways(name: &str, tests: u64, case: fn(&mut Source) -> Case) {
        let config = Config::default()
            .name(name)
            .seed(20_261_224)
            .tests(tests)
            .no_regressions();
        let report = bitmagnet_campaign::run(&config, case, both_ways);
        let labels = [
            "a run over the end changes several parts",
            "a run over a border changes several parts",
            "a hash that is in it",
            "a hash that is not",
        ];
        assert_seen(&report, labels.map(|label| (label, 1)));
    }

    #[test]
    fn some_parts_change_as_the_whole_filter_does() {
        check_both_ways("bloom_parts", 3_000, small);
    }

    /// The real one has 25 MB, so there are fewer of them.
    #[test]
    #[ignore = "takes minutes without --release"]
    fn some_pages_change_as_the_whole_shared_filter_does() {
        check_both_ways("shared_bloom_pages", 100, shared);
    }

    #[test]
    fn an_empty_filter_is_the_same_in_parts() {
        let mut rng = fastrand::Rng::with_seed(35);
        for _ in 0..1_000 {
            let layout = arbitrary_layout(&mut rng);
            let bytes = encoded(&StableBloomFilter::new(layout.geometry));
            let all: BTreeSet<usize> = (0..=layout.last_part()).collect();
            assert_eq!(
                PartialStableBloomFilter::empty(layout, &all).into_parts(),
                read(&bytes, layout, all)
            );
        }
    }

    #[test]
    fn a_filter_of_another_length_or_geometry_is_refused() {
        let mut rng = fastrand::Rng::with_seed(36);
        for _ in 0..1_000 {
            let layout = arbitrary_layout(&mut rng);
            let check = |bytes: &[u8]| {
                let parts = read(bytes, layout, layout.parts_to_test([]));
                PartialStableBloomFilter::from_parts(layout, parts)
            };
            let bytes = encoded(&StableBloomFilter::new(layout.geometry));
            assert!(check(&bytes).is_ok());

            let shorter = &bytes[..rng.usize(..bytes.len())];
            assert!(matches!(
                check(shorter),
                Err(StableBloomCodecError::Truncated { .. })
            ));
            let mut longer = bytes.clone();
            longer.resize(bytes.len() + rng.usize(1..200), 0);
            assert!(matches!(
                check(&longer),
                Err(StableBloomCodecError::TrailingBytes { .. })
            ));
            let mut other = bytes;
            other[rng.usize(..24)] ^= 1;
            assert!(matches!(
                check(&other),
                Err(StableBloomCodecError::HeaderMismatch { .. })
            ));
        }
    }

    /// Its last part is empty, whether or not something is missing before it.
    #[test]
    fn a_truncated_filter_that_fills_its_last_page_is_refused() {
        // Two pages: the header, and four cells in each of the other bytes.
        let with_cells = |cells| StableBloomGeometry::new(cells, 2, 1, 1).unwrap();
        let cells = (2 * PAGE_BYTES - header_bytes(with_cells(1))) * 4;
        let geometry = with_cells(cells);
        assert_eq!(geometry.encoded_bytes(), 2 * PAGE_BYTES);
        let layout = PartLayout::new(geometry, PAGE_BYTES);
        let bytes = encoded(&StableBloomFilter::new(geometry));
        let check = |length: usize| {
            let parts = read(&bytes[..length], layout, layout.parts_to_test([]));
            PartialStableBloomFilter::from_parts(layout, parts)
        };
        assert!(check(bytes.len()).is_ok());
        for length in [0, 1, PAGE_BYTES, PAGE_BYTES + 1, bytes.len() - 1] {
            assert!(
                matches!(check(length), Err(StableBloomCodecError::Truncated { .. })),
                "{length} bytes"
            );
        }
    }

    fn arbitrary_layout(rng: &mut fastrand::Rng) -> PartLayout {
        let cells = rng.usize(1..400);
        let geometry = StableBloomGeometry::new(
            cells,
            rng.u8(1..=8),
            rng.usize(1..=cells.min(5)),
            rng.usize(0..=cells.min(60)),
        )
        .unwrap();
        PartLayout::new(geometry, header_bytes(geometry) + rng.usize(0..40))
    }

    #[test]
    fn a_hash_touches_few_pages_of_the_shared_filter() {
        let geometry = shared_geometry();
        let layout = PartLayout::new(geometry, PAGE_BYTES);
        assert_eq!(
            (layout.last_part(), layout.length_of(12_207)),
            (12_207, 155)
        );
        for data in 0..1_000_u64 {
            let mut starts = RandomDecrementStartSource::new();
            let addition = Addition::new(&data.to_be_bytes(), geometry, &mut starts);
            // Five cells, a run on one or two pages, the first page and the last one.
            assert!(layout.parts_to_add([&addition]).len() <= 9);
        }
    }
}
