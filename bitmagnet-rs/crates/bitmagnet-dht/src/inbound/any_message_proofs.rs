//! What strings, numbers and lists are made of never makes the decoder panic, and it reads nothing beyond the
//! message for them. This holds for messages of every length.
//!
//! Each function has a proof of its own, in which those that it calls have stand-ins. A stand-in may do
//! anything that the proof of the real function allows, and it checks that it may be called there: at a
//! place in the message or right behind it, and not deeper than one level below the deepest.
//!
//! A stand-in for the entries of a container reads two of them, each from any place at which an entry can
//! begin, because what an entry can do depends on where it is and on whether there was one before.
//!
//! There are two loops. Each step of `pass_over` goes on by one byte, and each step of `each_entry` by at
//! least one, so both end inside the message. The steps are proven for every message, the loops for short
//! ones.
//!
//! The standard library is taken on trust for its loops over the digits of a number.

use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

use super::*;

/// Where a container is refused.
const TOO_DEEP: usize = MAX_INBOUND_NESTING_DEPTH + 1;

/// Any message that is let in, and any place in it or right behind it.
fn any_cursor() -> Cursor<'static> {
    let input: &[u8] = kani::arbitrary::any_slice_ref_unbounded();
    kani::assume(input.len() <= MAX_INBOUND_DATAGRAM_BYTES);
    Cursor {
        input,
        offset: kani::any_where(|&place| place <= input.len()),
        values: kani::any_where(|&values| values <= MAX_INBOUND_VALUES),
    }
}

/// The level of what is called next, at least.
static LEVEL: AtomicUsize = AtomicUsize::new(0);

/// Any level that a value can be on. What it calls for itself is on the same one.
fn any_level() -> usize {
    let depth = kani::any_where(|&depth| depth <= TOO_DEEP);
    LEVEL.store(depth, Relaxed);
    depth
}

/// Any level that a container can be on. What is in it is one further down, so this ends.
fn any_level_of_a_container() -> usize {
    let depth = any_level();
    LEVEL.store(depth + 1, Relaxed);
    depth
}

/// What each function promises to those that call it. An error ends the whole decoder.
fn reads_on<T>(
    mut cursor: Cursor<'static>,
    read: impl FnOnce(&mut Cursor<'static>) -> Result<T, InboundError>,
) -> bool {
    let (length, start) = (cursor.input.len(), cursor.offset);

    let read = read(&mut cursor).is_ok();

    let end = cursor.offset;
    assert!(start <= end && end <= length, "it stays in the message");
    if read {
        assert!(start < end, "it goes on");
        assert!(
            cursor.values <= MAX_INBOUND_VALUES,
            "the next one can be counted"
        );
    }
    kani::cover!(read && end == length, "up to the end of the message");
    kani::cover!(!read, "an error");
    read
}

/// The same for what gives out a part of the message. The bytes in it can be any, so only its length says
/// something.
fn reads_a_part(read: impl FnOnce(&mut Cursor<'static>) -> Result<&'static [u8], InboundError>) {
    let cursor = any_cursor();
    let start = cursor.offset;
    let mut is_a_part = true;

    reads_on(cursor, |cursor| {
        let part = read(cursor)?;
        is_a_part = start
            .checked_add(part.len())
            .is_some_and(|end| end <= cursor.offset);
        Ok(())
    });

    assert!(is_a_part, "no more than it has read");
}

/// What the stand-ins do: all that `reads_on` allows. The answer is where it began.
fn go_on(cursor: &mut Cursor<'_>) -> Result<usize, InboundError> {
    let (length, start) = (cursor.input.len(), cursor.offset);
    assert!(start <= length, "it begins in the message");
    assert!(
        cursor.values <= MAX_INBOUND_VALUES,
        "the next one can be counted"
    );
    cursor.offset = kani::any_where(|&end| start <= end && end <= length);
    cursor.values = kani::any_where(|&values| values <= MAX_INBOUND_VALUES);
    if cursor.offset == start || kani::any() {
        Err(kani::any())
    } else {
        Ok(start)
    }
}

fn go_on_below(cursor: &mut Cursor<'_>, depth: usize) -> Result<usize, InboundError> {
    assert!(depth <= TOO_DEEP, "no deeper than it may");
    assert!(LEVEL.load(Relaxed) <= depth, "one level further down");
    go_on(cursor)
}

/// Any part of what a stand-in has read.
fn part_since<'a>(cursor: &Cursor<'a>, start: usize) -> &'a [u8] {
    let from = kani::any_where(|&from| start <= from && from <= cursor.offset);
    let to = kani::any_where(|&to| from <= to && to <= cursor.offset);
    &cursor.input[from..to]
}

fn any_bytes<'a>(
    cursor: &mut Cursor<'a>,
    _: &'static str,
) -> Result<(usize, &'a [u8]), InboundError>
where
    'a: 'a,
{
    go_on(cursor).map(|start| (start, part_since(cursor, start)))
}

fn any_raw_integer<'a>(cursor: &mut Cursor<'a>) -> Result<(usize, &'a [u8]), InboundError>
where
    'a: 'a,
{
    go_on(cursor).map(|start| (start, part_since(cursor, start)))
}

fn any_integer<'a>(cursor: &mut Cursor<'a>, _: &'static str) -> Result<(usize, i64), InboundError>
where
    'a: 'a,
{
    go_on(cursor).map(|start| (start, kani::any()))
}

fn any_scalar_bytes<'a>(
    cursor: &mut Cursor<'a>,
    _: &'static str,
    depth: usize,
) -> Result<(usize, &'a [u8]), InboundError>
where
    'a: 'a,
{
    go_on_below(cursor, depth).map(|start| (start, part_since(cursor, start)))
}

/// Stands for the end of any run of bytes.
fn any_run<'a>(cursor: &mut Cursor<'a>, _: impl Fn(&u8) -> bool) -> &'a [u8]
where
    'a: 'a,
{
    let (length, start) = (cursor.input.len(), cursor.offset);
    assert!(start <= length, "it begins in the message");
    cursor.offset = kani::any_where(|&end| start <= end && end <= length);
    &cursor.input[start..cursor.offset]
}

/// What stands for a function that takes another one. Kani compares the text of their types, and these say
/// `Self`.
impl<'a> Cursor<'a> {
    /// The entries of a container: two of them, each from any place at which one can begin.
    fn any_entries(
        &mut self,
        mut read: impl FnMut(&mut Self) -> Result<(), InboundError>,
    ) -> Result<(), InboundError> {
        let start = self.offset;
        assert!(start <= self.input.len(), "it begins in the message");
        for _ in 0..2 {
            if kani::any() {
                self.offset = kani::any_where(|&place| start <= place && place < self.input.len());
                self.values = kani::any_where(|&values| values <= MAX_INBOUND_VALUES);
                kani::assume(self.input[self.offset] != b'e');
                read(self)?;
            }
        }
        go_on(self).map(drop)
    }

    /// The only entry of a list, if it has only one.
    fn any_only_entry<T: Scalar<'a>>(
        &mut self,
        _: &'static str,
        depth: usize,
        _: impl Fn(&mut Self, &'static str, usize) -> Result<T, InboundError>,
    ) -> Result<Option<T>, InboundError> {
        let start = go_on_below(self, depth)?;
        Ok(if kani::any() {
            Some(T::any_since(self, start))
        } else {
            None
        })
    }
}

/// What a list with only one entry can have in it.
trait Scalar<'a>: Sized {
    fn any_since(cursor: &Cursor<'a>, start: usize) -> Self;
}

impl<'a> Scalar<'a> for (usize, &'a [u8]) {
    fn any_since(cursor: &Cursor<'a>, start: usize) -> Self {
        (start, part_since(cursor, start))
    }
}

impl Scalar<'_> for (usize, i64) {
    fn any_since(_: &Cursor<'_>, start: usize) -> Self {
        (start, kani::any())
    }
}

impl Scalar<'_> for bool {
    fn any_since(_: &Cursor<'_>, _: usize) -> Self {
        kani::any()
    }
}

fn any_length(_: &[u8]) -> Option<usize> {
    kani::any()
}

fn any_number(_: &[u8]) -> Option<i64> {
    kani::any()
}

fn any_answer(_: &[u8]) -> bool {
    kani::any()
}

// ---- The two loops ----

/// Any length: one more byte belongs to the run only if there is one.
#[kani::proof]
#[kani::unwind(14)]
fn a_run_of_bytes_ends_in_the_message() {
    let bytes: &'static [u8; 12] = Box::leak(Box::new(kani::any()));
    let input = &bytes[..kani::any_where(|&length: &usize| length <= bytes.len())];
    let start = kani::any_where(|&start: &usize| start <= input.len());
    let mut cursor = Cursor {
        input,
        offset: start,
        values: 0,
    };

    let run = cursor.pass_over(|byte| *byte != b'e');

    let end = cursor.offset;
    assert!(
        start <= end && end <= input.len(),
        "it stays in the message"
    );
    assert!(run.len() == end - start, "all that it has passed");
    kani::cover!(end == bytes.len() && start == 0, "up to the end");
    kani::cover!(end == start && end < input.len(), "not one byte");
}

/// For every message: an entry goes on, or the container ends with its `e`. Less of the message is left each time,
/// and a length can't fall for ever. So the loop over the entries ends.
#[kani::proof]
fn an_entry_goes_on_or_the_container_ends() {
    let mut cursor = any_cursor();
    let start = cursor.offset;
    let next = cursor.input.get(start).copied();
    let mut has_read = false;

    let read = cursor.reads_entry(&mut |cursor: &mut Cursor<'static>| {
        has_read = true;
        go_on(cursor).map(drop)
    });

    let end = cursor.offset;
    assert!(
        start <= end && end <= cursor.input.len(),
        "it stays in the message"
    );
    assert!(read.is_err() || start < end, "it goes on");
    assert!(
        read.is_err() || cursor.input.len() - end < cursor.input.len() - start,
        "less of the message is left"
    );
    assert!(
        has_read == next.is_some_and(|byte| byte != b'e'),
        "an entry is read unless there is none"
    );
    kani::cover!(matches!(read, Ok(true)), "an entry");
    kani::cover!(matches!(read, Ok(false)), "the end");
    kani::cover!(read.is_err() && next.is_none(), "nothing is left");
}

/// The loop as a whole, for up to 6 bytes, so up to 5 entries. With 12 bytes there was no verdict after eight
/// minutes. That it ends for every length is what the proof before this one says about each step.
#[kani::proof]
#[kani::unwind(8)]
fn the_entries_of_a_container_end_in_the_message() {
    let bytes: &'static [u8; 6] = Box::leak(Box::new(kani::any()));
    let input = &bytes[..kani::any_where(|&length: &usize| length <= bytes.len())];
    let start = kani::any_where(|&start: &usize| start <= input.len());
    let cursor = Cursor {
        input,
        offset: start,
        values: 0,
    };
    let mut entries = 0;

    let read = reads_on(cursor, |cursor| {
        cursor.each_entry(|cursor| {
            entries += 1;
            go_on(cursor).map(drop)
        })
    });

    kani::cover!(read && entries == 5, "as many as fit");
    kani::cover!(read && entries == 0, "none");
}

// ---- Strings and numbers ----

/// For every number so far and every byte.
#[kani::proof]
fn a_number_grows_by_a_digit_or_is_none() {
    let (value, digit): (usize, u8) = (kani::any(), kani::any());

    let more = append_digit(value, &digit);

    let expected = (digit >= b'0').then(|| {
        let digit = u128::try_from(value).unwrap() * 10 + u128::from(digit - b'0');
        usize::try_from(digit).ok()
    });
    assert!(
        more == expected.flatten(),
        "ten times as much and the digit"
    );
    kani::cover!(more.is_some(), "a digit more");
    kani::cover!(
        more.is_none() && digit == b'9',
        "a number that is too large"
    );
}

#[kani::proof]
#[kani::unwind(3)]
#[kani::stub(all_digits, any_answer)]
fn any_text_is_a_number_or_not() {
    let cursor = any_cursor();
    let text = part_since(
        &Cursor {
            offset: cursor.input.len(),
            ..cursor
        },
        0,
    );

    let is_a_number = valid_generic_integer(text);

    kani::cover!(is_a_number, "a number");
    kani::cover!(!is_a_number && text.is_empty(), "nothing");
}

#[kani::proof]
#[kani::stub(Cursor::pass_over, any_run)]
#[kani::stub(parse_decimal_usize, any_length)]
fn a_string_of_any_length_stays_in_the_message() {
    reads_a_part(|cursor| Ok(cursor.parse_bytes("a string")?.1));
}

#[kani::proof]
#[kani::stub(Cursor::pass_over, any_run)]
#[kani::stub(parse_decimal_usize, any_length)]
fn a_raw_string_of_any_length_stays_in_the_message() {
    reads_a_part(Cursor::parse_raw_bytes);
}

#[kani::proof]
#[kani::unwind(3)]
#[kani::stub(Cursor::pass_over, any_run)]
fn the_text_of_any_number_stays_in_the_message() {
    reads_a_part(|cursor| Ok(cursor.parse_integer_raw()?.1));
}

#[kani::proof]
#[kani::stub(Cursor::parse_integer_raw, any_raw_integer)]
#[kani::stub(valid_generic_integer, any_answer)]
#[kani::stub(parse_decimal_i64, any_number)]
fn a_number_of_any_length_stays_in_the_message() {
    reads_on(any_cursor(), |cursor| cursor.parse_integer("a number"));
}

// ---- Values of one kind, alone or in a list with only that ----

#[kani::proof]
#[kani::stub(Cursor::each_entry, Cursor::any_entries)]
#[kani::unwind(3)]
fn a_list_with_one_entry_stays_in_the_message() {
    let depth = any_level_of_a_container();
    let read = reads_on(any_cursor(), |cursor| {
        cursor.only_entry("a list", depth, |cursor, _, depth| {
            go_on_below(cursor, depth).map(|_| kani::any::<bool>())
        })
    });
    kani::cover!(
        read && depth == MAX_INBOUND_NESTING_DEPTH,
        "on the deepest level"
    );
}

#[kani::proof]
#[kani::stub(Cursor::parse_bytes, any_bytes)]
#[kani::stub(Cursor::only_entry, Cursor::any_only_entry)]
fn a_string_or_a_list_with_one_stays_in_the_message() {
    let depth = any_level();
    reads_a_part(|cursor| Ok(cursor.parse_scalar_bytes("a string", depth)?.1));
}

#[kani::proof]
#[kani::stub(Cursor::parse_integer, any_integer)]
#[kani::stub(Cursor::only_entry, Cursor::any_only_entry)]
fn a_number_or_a_list_with_one_stays_in_the_message() {
    let depth = any_level();
    reads_on(any_cursor(), |cursor| {
        cursor.parse_scalar_integer("a number", depth)
    });
}

#[kani::proof]
#[kani::unwind(7)]
#[kani::stub(Cursor::parse_bytes, any_bytes)]
#[kani::stub(Cursor::parse_integer_raw, any_raw_integer)]
#[kani::stub(Cursor::only_entry, Cursor::any_only_entry)]
fn a_yes_or_no_stays_in_the_message() {
    let depth = any_level();
    reads_on(any_cursor(), |cursor| cursor.parse_bool("a bool", depth));
}

#[kani::proof]
#[kani::unwind(21)]
#[kani::stub(Cursor::parse_scalar_bytes, any_scalar_bytes)]
fn an_id_stays_in_the_message() {
    let depth = any_level();
    reads_on(any_cursor(), |cursor| cursor.parse_id("an ID", depth));
}
