//! Proofs about the code of this crate, run by Kani: `cargo kani -p bitmagnet-bloom`.
//!
//! Each holds for every content of the cells, and unless it says otherwise for every geometry that
//! the constructor accepts, so also for the two filters in production (10 and 100 million cells).
//! What they rest on, and what they leave out, is in docs/dev/rust-rewrite/spec/README.md.
//!
//! "Once added, always found" is not among them, because it is false: this filter forgets. See
//! [`an_entry_outlives_two_more_but_not_always_three`].

use super::*;

/// The hash functions of both filters in production. The proofs about whole entries are for five.
const HASHES: usize = 5;

/// Any geometry that the constructor makes of legal numbers. It is put together here, because the
/// checks of the constructor would make every proof slow. That it makes the same of them is in
/// [`a_geometry_is_accepted_if_and_only_if_it_keeps_the_documented_limits`].
fn any_geometry() -> StableBloomGeometry {
    any_geometry_of(kani::any_where(|bits| 1 <= *bits && *bits <= 8))
}

fn any_geometry_of(bits_per_cell: u8) -> StableBloomGeometry {
    any_geometry_with(bits_per_cell, any_number())
}

/// A number from 1 to 2^32. No legal one is higher.
fn any_number() -> usize {
    kani::any::<u32>() as usize + 1
}

fn any_geometry_with(bits_per_cell: u8, hash_functions: usize) -> StableBloomGeometry {
    let cell_count = any_number();
    let decrement_cells = any_number() - usize::from(kani::any::<bool>());
    kani::assume(cell_count * usize::from(bits_per_cell) <= 1 << 32);
    kani::assume(hash_functions <= cell_count && decrement_cells <= cell_count);
    made_of(cell_count, bits_per_cell, hash_functions, decrement_cells)
}

/// The reference for what the constructor makes of legal numbers.
fn made_of(
    cell_count: usize,
    bits_per_cell: u8,
    hash_functions: usize,
    decrement_cells: usize,
) -> StableBloomGeometry {
    let packed_bytes = (cell_count * usize::from(bits_per_cell)).div_ceil(8);
    StableBloomGeometry {
        cell_count: NonZeroUsize::new(cell_count).unwrap(),
        bits_per_cell,
        hash_functions: NonZeroUsize::new(hash_functions).unwrap(),
        decrement_cells,
        packed_bytes,
        // As Go writes it: six numbers of 8 bytes, three of 1 byte, the indexes and the cells.
        encoded_bytes: 6 * 8 + 3 + 8 * hash_functions + packed_bytes,
    }
}

/// The packed cells of a filter of this geometry, with any content.
fn any_cells(geometry: StableBloomGeometry) -> &'static mut [u8] {
    let cells = kani::arbitrary::any_slice_mut_unbounded::<u8>();
    kani::assume(cells.len() == geometry.packed_bytes());
    unsafe { CELL_COUNT = geometry.cell_count() };
    cells
}

fn any_index(geometry: StableBloomGeometry) -> usize {
    kani::any_where(|&index| index < geometry.cell_count())
}

/// For the proofs about whole entries and the stream.
fn any_geometry_with_five_hashes() -> StableBloomGeometry {
    any_geometry_with(kani::any_where(|bits| 1 <= *bits && *bits <= 8), HASHES)
}

fn any_filter() -> StableBloomFilter {
    let geometry = any_geometry_with_five_hashes();
    let index_buffer: [usize; HASHES] = kani::any();
    StableBloomFilter {
        geometry,
        // SAFETY: a fresh allocation of its own, made as `Box<[u8]>` makes one of this length.
        cells: unsafe { Box::from_raw(any_cells(geometry)) },
        index_buffer: Box::new(index_buffer),
    }
}

/// The decrements may start at any cell.
struct AnyStart;

impl DecrementStartSource for AnyStart {
    fn next_start(&mut self, cell_count: NonZeroUsize) -> usize {
        kani::any_where(|&start| start < cell_count.get())
    }
}

/// The start that the proof has chosen.
struct Start(usize);

impl DecrementStartSource for Start {
    fn next_start(&mut self, _: NonZeroUsize) -> usize {
        self.0
    }
}

/// Entries for a proof. Each has any five cells, instead of those that its hash gives it.
///
/// This leaves out no entry: its cells depend on nothing but its bytes and the geometry, and
/// [`every_index_is_the_index_of_a_cell`]. An entry is named by its only byte.
static mut CELLS_OF: [[usize; HASHES]; 4] = [[0; HASHES]; 4];

fn any_entries(geometry: StableBloomGeometry) -> [[usize; HASHES]; 4] {
    let cells: [[usize; HASHES]; 4] = kani::any();
    for entry in &cells {
        for &index in entry {
            kani::assume(index < geometry.cell_count());
        }
    }
    unsafe { CELLS_OF = cells };
    cells
}

/// Stands for `hash_kernel`.
fn name_of(data: &[u8]) -> (u64, u64) {
    (u64::from(data[0]), 0)
}

/// Stands for `bloom_index`.
fn any_cell_of(name: u64, _: u64, ordinal: usize, _: usize) -> usize {
    unsafe { CELLS_OF[name as usize][ordinal] }
}

/// The proofs about whole runs and entries look at up to six cells, and those can be any cells. The
/// stand-ins for `get_cell` and `set_cell` keep what these hold: a cell holds what was written to it
/// last. That is what [`writing_a_cell_changes_its_bits_and_no_others`] and the proofs about reading
/// say. What any other cell holds is not known, so no proof can rest on it.
///
/// A place without a cell has an index that no cell has.
static mut CELLS: [usize; 6] = [usize::MAX; 6];
static mut HELD: [u8; 6] = [0; 6];
static mut CELL_COUNT: usize = 0;

/// What the stand-ins get instead of the packed cells, which they do not look at.
const NO_BYTES: &[u8] = &[];

/// Looks at these cells, whatever they hold.
fn look_at(cells: &[usize], bits_per_cell: u8) {
    for (place, &index) in cells.iter().enumerate() {
        unsafe {
            CELLS[place] = index;
            HELD[place] = kani::any::<u8>() & u8::MAX >> (8 - bits_per_cell);
        }
    }
}

/// Stands for `get_cell`. It refuses what the proofs about `get_cell` leave out.
fn held(_: &(impl Bytes + ?Sized), bits_per_cell: u8, index: usize) -> u8 {
    unsafe {
        assert!(index < CELL_COUNT);
        let mut place = 0;
        while place < 6 {
            if CELLS[place] == index {
                return HELD[place];
            }
            place += 1;
        }
    }
    kani::any::<u8>() & u8::MAX >> (8 - bits_per_cell)
}

/// Stands for `set_cell`. It refuses what the proof about `set_cell` leaves out. An entry can have a
/// cell twice, so this goes through all.
fn hold(_: &mut (impl Bytes + ?Sized), bits_per_cell: u8, index: usize, value: u8) {
    unsafe {
        assert!(index < CELL_COUNT && value <= u8::MAX >> (8 - bits_per_cell));
        let mut place = 0;
        while place < 6 {
            if CELLS[place] == index {
                HELD[place] = value;
            }
            place += 1;
        }
    }
}

/// [`held`] for a proof that looks at one cell. Kani refuses a loop in what the body of a loop with an
/// invariant calls.
fn first_held_at(_: &(impl Bytes + ?Sized), bits_per_cell: u8, index: usize) -> u8 {
    unsafe {
        assert!(index < CELL_COUNT);
        if CELLS[0] == index {
            HELD[0]
        } else {
            kani::any::<u8>() & u8::MAX >> (8 - bits_per_cell)
        }
    }
}

/// [`hold`] for a proof that looks at one cell.
fn hold_first_at(_: &mut (impl Bytes + ?Sized), bits_per_cell: u8, index: usize, value: u8) {
    unsafe {
        assert!(index < CELL_COUNT && value <= u8::MAX >> (8 - bits_per_cell));
        if CELLS[0] == index {
            HELD[0] = value;
        }
    }
}

/// What the first cell holds that a proof looks at.
pub(super) fn first_held() -> u8 {
    unsafe { HELD[0] }
}

/// For `loop_modifies`: all that [`hold_first_at`] changes.
pub(super) fn all_that_changes() -> *const [u8; 6] {
    &raw const HELD
}

/// Whether `index` is one of the `count` cells from `start` on. The first cell follows the last.
fn in_run(index: usize, start: usize, count: usize, cell_count: usize) -> bool {
    let steps = if index >= start {
        index - start
    } else {
        index + cell_count - start
    };
    steps < count
}

/// The invariant of the loop in `decrement_adjacent`, for the one cell that its proof looks at. If it
/// is in the run so far, it holds one less than `before`, but not less than zero.
pub(super) fn run_is_decremented(
    before: u8,
    start: usize,
    count: usize,
    cell_count: usize,
) -> bool {
    let hit = in_run(unsafe { CELLS[0] }, start, count, cell_count);
    first_held() == before - u8::from(hit && before != 0)
}

/// Stands for `decrement_adjacent`, and does what
/// [`a_decrement_takes_one_from_each_cell_of_its_run_down_to_zero`] says.
fn take_one_from_the_run(
    _: &mut (impl Bytes + ?Sized),
    _: u8,
    start: usize,
    count: usize,
    cell_count: usize,
) {
    unsafe {
        assert!(cell_count == CELL_COUNT && start < cell_count && count <= cell_count);
        for place in 0..6 {
            let hit = in_run(CELLS[place], start, count, cell_count);
            HELD[place] -= u8::from(hit && HELD[place] != 0);
        }
    }
}

/// The reference for the packing: cell `i` of `b` bits is made of the bits `i * b` to
/// `i * b + b - 1`, the lowest first, and bit `n` of the filter is bit `n % 8` of byte `n / 8`.
fn bit(cells: &[u8], position: usize) -> bool {
    cells[position / 8] >> (position % 8) & 1 == 1
}

#[kani::proof]
fn a_geometry_is_accepted_if_and_only_if_it_keeps_the_documented_limits() {
    let cell_count: usize = kani::any();
    let bits_per_cell: u8 = kani::any();
    let hash_functions: usize = kani::any();
    let decrement_cells: usize = kani::any();

    let geometry =
        StableBloomGeometry::new(cell_count, bits_per_cell, hash_functions, decrement_cells);

    let bits = cell_count as u128 * u128::from(bits_per_cell);
    let within_limits = cell_count != 0
        && 1 <= bits_per_cell
        && bits_per_cell <= 8
        && 1 <= hash_functions
        && hash_functions <= cell_count
        && decrement_cells <= cell_count
        && bits <= 1 << 32;
    assert_eq!(geometry.is_ok(), within_limits);
    if let Ok(geometry) = geometry {
        let expected = made_of(cell_count, bits_per_cell, hash_functions, decrement_cells);
        assert_eq!(geometry, expected);
    }
    kani::cover!(within_limits && bits == 1 << 32, "the largest filter");
    kani::cover!(!within_limits && bits == (1 << 32) + 1, "one bit too many");
}

#[kani::proof]
fn every_index_is_the_index_of_a_cell() {
    let cell_count = kani::any_where(|&count: &usize| count != 0);

    let index = bloom_index(kani::any(), kani::any(), kani::any(), cell_count);

    assert!(index < cell_count);
    kani::cover!(
        index == 99_999_999 && cell_count == 100_000_000,
        "the last cell"
    );
}

fn reading_gives_the_bits_of_the_cell<const BITS: u8>() {
    let geometry = any_geometry_of(BITS);
    let cells = any_cells(geometry);
    let index = any_index(geometry);
    let width = usize::from(BITS);

    let value = get_cell(cells, BITS, index);

    let place = kani::any_where(|&place: &usize| place < 8);
    let expected = place < width && bit(cells, index * width + place);
    assert_eq!(value >> place & 1 == 1, expected);
    let first = index * width % 8;
    kani::cover!(
        expected && first + place == if 8 % width == 0 { 7 } else { 8 },
        "the last bit of a byte, or the first of the next one"
    );
    kani::cover!(geometry.cell_count() == 100_000_000, "the production size");
}

/// A proof for each width that a cell can have. One for all of them takes much longer.
macro_rules! reading {
    ($($name:ident $bits:literal)*) => {$(
        #[kani::proof]
        #[kani::unwind(3)]
        fn $name() {
            reading_gives_the_bits_of_the_cell::<$bits>();
        }
    )*};
}

reading! {
    reading_a_cell_of_1_bit_gives_it 1
    reading_a_cell_of_2_bits_gives_them 2
    reading_a_cell_of_3_bits_gives_them 3
    reading_a_cell_of_4_bits_gives_them 4
    reading_a_cell_of_5_bits_gives_them 5
    reading_a_cell_of_6_bits_gives_them 6
    reading_a_cell_of_7_bits_gives_them 7
    reading_a_cell_of_8_bits_gives_them 8
}

#[kani::proof]
#[kani::unwind(3)]
fn writing_a_cell_changes_its_bits_and_no_others() {
    let geometry = any_geometry();
    let cells = any_cells(geometry);
    let index = any_index(geometry);
    let width = usize::from(geometry.bits_per_cell());
    let value = kani::any_where(|&value: &u8| value <= geometry.max_cell_value());
    let position = kani::any_where(|&position: &usize| position / 8 < cells.len());
    let before = bit(cells, position);

    set_cell(cells, geometry.bits_per_cell(), index, value);

    let first = index * width;
    let own = first <= position && position < first + width;
    let expected = if own {
        value >> (position - first) & 1 == 1
    } else {
        before
    };
    assert_eq!(bit(cells, position), expected);
    kani::cover!(own && first % 8 + width > 8, "a cell in two bytes");
    kani::cover!(
        !own && before && position / 8 == first / 8,
        "a neighbour in the same byte"
    );
    kani::cover!(
        geometry.cell_count() == 100_000_000 && width == 2,
        "the production size"
    );
}

#[kani::proof]
#[kani::unwind(7)]
#[kani::stub(get_cell, first_held_at)]
#[kani::stub(set_cell, hold_first_at)]
fn a_decrement_takes_one_from_each_cell_of_its_run_down_to_zero() {
    let geometry = any_geometry();
    let cells = any_cells(geometry);
    let (start, index) = (any_index(geometry), any_index(geometry));
    let width = geometry.bits_per_cell();
    let count = geometry.decrement_cells();
    look_at(&[index], width);
    let before = first_held();

    decrement_adjacent(cells, width, start, count, geometry.cell_count());

    let hit = in_run(index, start, count, geometry.cell_count());
    let expected = if hit && before != 0 {
        before - 1
    } else {
        before
    };
    assert_eq!(first_held(), expected);
    kani::cover!(hit && before == 0, "a cell that is zero already");
    kani::cover!(
        hit && index < start && before > 1,
        "a run that goes on at the first cell"
    );
    kani::cover!(!hit && before != 0, "a cell beside the run");
    kani::cover!(
        geometry.cell_count() == 100_000_000 && count == 49 && hit,
        "the filter of the blocked torrents"
    );
}

/// What `add` must leave in a cell that held `before`.
fn after_an_add(
    filter: &StableBloomFilter,
    entry: &[usize; HASHES],
    start: usize,
    index: usize,
    before: u8,
) -> u8 {
    let geometry = filter.geometry;
    let run = in_run(
        index,
        start,
        geometry.decrement_cells(),
        geometry.cell_count(),
    );
    if entry.contains(&index) {
        geometry.max_cell_value()
    } else if run && before != 0 {
        before - 1
    } else {
        before
    }
}

#[kani::proof]
#[kani::unwind(7)]
#[kani::stub(hash_kernel, name_of)]
#[kani::stub(bloom_index, any_cell_of)]
#[kani::stub(get_cell, held)]
#[kani::stub(set_cell, hold)]
#[kani::stub(decrement_adjacent, take_one_from_the_run)]
fn add_fills_the_cells_of_the_entry_and_decrements_one_run() {
    let mut filter = any_filter();
    let geometry = filter.geometry;
    let entry = any_entries(geometry)[0];
    let (start, index) = (any_index(geometry), any_index(geometry));
    look_at(&[index], geometry.bits_per_cell());
    let before = held(NO_BYTES, geometry.bits_per_cell(), index);

    filter.add(&[0], &mut Start(start));

    let after = held(NO_BYTES, geometry.bits_per_cell(), index);
    assert_eq!(after, after_an_add(&filter, &entry, start, index, before));
    kani::cover!(after == before && before != 0, "a cell that stays");
    kani::cover!(after < before, "a cell of the run");
    kani::cover!(after > before, "a cell of the entry");
}

#[kani::proof]
#[kani::unwind(7)]
#[kani::stub(hash_kernel, name_of)]
#[kani::stub(bloom_index, any_cell_of)]
#[kani::stub(get_cell, held)]
#[kani::stub(set_cell, hold)]
#[kani::stub(decrement_adjacent, take_one_from_the_run)]
fn test_and_add_answers_like_test_and_leaves_what_add_leaves() {
    let mut filter = any_filter();
    let geometry = filter.geometry;
    let entry = any_entries(geometry)[0];
    let (start, index) = (any_index(geometry), any_index(geometry));
    let [a, b, c, d, e] = entry;
    look_at(&[a, b, c, d, e, index], geometry.bits_per_cell());
    let before = held(NO_BYTES, geometry.bits_per_cell(), index);
    let found = filter.test(&[0]);

    let answer = filter.test_and_add(&[0], &mut Start(start));

    assert_eq!(answer, found);
    let after = held(NO_BYTES, geometry.bits_per_cell(), index);
    assert_eq!(after, after_an_add(&filter, &entry, start, index, before));
    kani::cover!(answer, "an entry that is found");
    kani::cover!(!answer, "an entry that is not");
}

#[kani::proof]
#[kani::unwind(7)]
#[kani::stub(hash_kernel, name_of)]
#[kani::stub(bloom_index, any_cell_of)]
#[kani::stub(get_cell, held)]
#[kani::stub(set_cell, hold)]
#[kani::stub(decrement_adjacent, take_one_from_the_run)]
fn test_finds_an_entry_if_and_only_if_none_of_its_cells_is_zero() {
    let filter = any_filter();
    let entry = any_entries(filter.geometry)[0];
    look_at(&entry, filter.geometry.bits_per_cell());

    let found = filter.test(&[0]);

    let width = filter.geometry.bits_per_cell();
    let zeros = entry
        .iter()
        .filter(|&&index| held(NO_BYTES, width, index) == 0)
        .count();
    assert_eq!(found, zeros == 0);
    kani::cover!(found, "found");
    kani::cover!(zeros == 1, "only one cell is zero");
}

#[kani::proof]
#[kani::unwind(7)]
#[kani::stub(hash_kernel, name_of)]
#[kani::stub(bloom_index, any_cell_of)]
#[kani::stub(get_cell, held)]
#[kani::stub(set_cell, hold)]
#[kani::stub(decrement_adjacent, take_one_from_the_run)]
fn right_after_add_an_entry_is_found() {
    let mut filter = any_filter();
    look_at(
        &any_entries(filter.geometry)[0],
        filter.geometry.bits_per_cell(),
    );
    let found_before = filter.test(&[0]);

    filter.add(&[0], &mut AnyStart);

    assert!(filter.test(&[0]));
    kani::cover!(!found_before, "a new entry");
    kani::cover!(
        filter.geometry.cell_count() == 100_000_000 && filter.geometry.decrement_cells() == 49,
        "the filter of the blocked torrents"
    );
}

/// With the two bits a cell that production has. The last cover is the way in which this filter
/// forgets: `the_production_filter_can_forget_an_entry_after_three_more` runs it.
#[kani::proof]
#[kani::unwind(7)]
#[kani::stub(hash_kernel, name_of)]
#[kani::stub(bloom_index, any_cell_of)]
#[kani::stub(get_cell, held)]
#[kani::stub(set_cell, hold)]
#[kani::stub(decrement_adjacent, take_one_from_the_run)]
fn an_entry_outlives_two_more_but_not_always_three() {
    let mut filter = any_filter();
    kani::assume(filter.geometry.bits_per_cell() == 2);
    look_at(
        &any_entries(filter.geometry)[0],
        filter.geometry.bits_per_cell(),
    );
    filter.add(&[0], &mut AnyStart);

    for other in 1..3 {
        filter.add(&[other], &mut AnyStart);
        assert!(filter.test(&[0]));
    }

    filter.add(&[3], &mut AnyStart);
    kani::cover!(filter.test(&[0]), "still found after three more");
    kani::cover!(
        !filter.test(&[0]) && filter.geometry.decrement_cells() == 49,
        "forgotten after three more"
    );
}

#[kani::proof]
#[kani::unwind(7)]
#[kani::stub(hash_kernel, name_of)]
#[kani::stub(bloom_index, any_cell_of)]
fn a_new_filter_finds_nothing() {
    let geometry = any_geometry_with_five_hashes();
    any_entries(geometry);

    assert!(!StableBloomFilter::new(geometry).test(&[0]));
    kani::cover!(geometry.cell_count() == 100_000_000, "the production size");
}

/// Stands for `SliceCursor::new`, with which the reading of a stream begins. The bound says nothing. It
/// makes the lifetime a parameter of the function, as it is one of `SliceCursor`.
fn nothing_is_read<'a>(_: &'a [u8]) -> SliceCursor<'a>
where
    'a: 'a,
{
    panic!("a stream of a wrong length is read");
}

#[kani::proof]
#[kani::stub(SliceCursor::new, nothing_is_read)]
fn a_stream_of_a_wrong_length_is_an_error() {
    let expected = any_geometry();
    let bytes = kani::arbitrary::any_slice_ref_unbounded::<u8>();
    kani::assume(bytes.len() != expected.encoded_bytes());

    let decoded = StableBloomFilter::from_bytes(bytes, expected);

    assert!(if bytes.len() < expected.encoded_bytes() {
        matches!(decoded, Err(StableBloomCodecError::Truncated { .. }))
    } else {
        matches!(decoded, Err(StableBloomCodecError::TrailingBytes { .. }))
    });
    kani::cover!(bytes.is_empty(), "nothing at all");
    kani::cover!(
        bytes.len() == expected.encoded_bytes() + 1 && expected.cell_count() == 100_000_000,
        "one byte too many for the production size"
    );
}

/// The reference for the stream: what Go's `(*StableBloomFilter).WriteTo` writes before the cells,
/// all numbers with the highest byte first.
fn is_header(bytes: &[u8], geometry: StableBloomGeometry, indexes: &[usize; HASHES]) -> bool {
    let word = |at: usize| {
        let mut word = 0;
        for byte in &bytes[at..at + 8] {
            word = word << 8 | u64::from(*byte);
        }
        word
    };
    let max = (1_u16 << geometry.bits_per_cell()) - 1;
    word(0) == geometry.cell_count() as u64
        && word(8) == geometry.decrement_cells() as u64
        && word(16) == HASHES as u64
        && u16::from(bytes[24]) == max
        && word(25) == HASHES as u64
        && (0..HASHES).all(|ordinal| word(33 + 8 * ordinal) == indexes[ordinal] as u64)
        && bytes[73] == geometry.bits_per_cell()
        && u16::from(bytes[74]) == max
        && word(75) == geometry.cell_count() as u64
        && word(83) == geometry.packed_bytes() as u64
}

/// The length of the header with five hash functions.
const HEADER: usize = 91;

/// Where a filter is written to: it keeps the header and one byte of the cells, which can be any.
struct Written {
    length: usize,
    header: [u8; HEADER],
    at: usize,
    cells_at: Option<u8>,
}

impl Write for Written {
    fn write_all(&mut self, bytes: &[u8]) -> io::Result<()> {
        if self.length < HEADER {
            self.header[self.length..self.length + bytes.len()].copy_from_slice(bytes);
        } else if (self.length - HEADER..self.length - HEADER + bytes.len()).contains(&self.at) {
            self.cells_at = Some(bytes[self.at - (self.length - HEADER)]);
        }
        self.length += bytes.len();
        Ok(())
    }

    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.write_all(bytes).map(|()| bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[kani::proof]
#[kani::unwind(9)]
fn a_filter_is_written_as_go_writes_it() {
    let filter = any_filter();
    let geometry = filter.geometry;
    let mut written = Written {
        length: 0,
        header: [0; HEADER],
        at: kani::any_where(|&at| at < geometry.packed_bytes()),
        cells_at: None,
    };

    let count = filter.write_to(&mut written);

    assert_eq!(written.length, HEADER + geometry.packed_bytes());
    assert!(matches!(count, Ok(count) if count == written.length));
    let indexes = [0, 1, 2, 3, 4].map(|ordinal| filter.index_buffer[ordinal]);
    assert!(is_header(&written.header, geometry, &indexes));
    assert_eq!(written.cells_at, Some(filter.cells[written.at]));
    kani::cover!(geometry.cell_count() == 100_000_000, "the production size");
}

/// With [`a_filter_is_written_as_go_writes_it`]: what was written is read back unchanged.
#[kani::proof]
#[kani::unwind(9)]
fn a_stream_is_accepted_if_and_only_if_its_header_is_right() {
    let expected = any_geometry_with_five_hashes();
    let bytes = kani::arbitrary::any_slice_ref_unbounded::<u8>();
    kani::assume(bytes.len() == expected.encoded_bytes());
    let indexes: [usize; HASHES] = kani::any();
    let right = is_header(bytes, expected, &indexes);
    let in_range = indexes.iter().all(|&index| index < expected.cell_count());

    let decoded = StableBloomFilter::from_bytes(bytes, expected);

    if right {
        assert_eq!(decoded.is_ok(), in_range);
    }
    if let Ok(filter) = &decoded {
        let read = [0, 1, 2, 3, 4].map(|ordinal| filter.index_buffer[ordinal]);
        assert!(is_header(bytes, expected, &read));
        let at = kani::any_where(|&at: &usize| at < expected.packed_bytes());
        assert_eq!(filter.cells[at], bytes[HEADER + at]);
    }
    kani::cover!(right && in_range, "a stream that is accepted");
    kani::cover!(right && !in_range, "an index outside of the filter");
    kani::cover!(decoded.is_err() && bytes[74] == 0, "a wrong header");
}
