//! Every function in the inbound decoder never panics and never reads beyond the message, for every
//! packet up to `MAX_INBOUND_DATAGRAM_BYTES`.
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

use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

use crate::CompactNode;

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
    reads_on(any_cursor(), |cursor| cursor.parse_node_id("an ID", depth));
}

/// For every 64-bit magnitude so far and every byte, appending a digit agrees with exact 128-bit
/// arithmetic and never panics.
#[kani::proof]
fn a_signed_number_grows_by_a_digit_or_is_none() {
    let (value, digit): (u64, u8) = (kani::any(), kani::any());

    let more = append_u64_digit(value, &digit);

    let expected = digit.is_ascii_digit().then(|| {
        let next = u128::from(value) * 10 + u128::from(digit - b'0');
        u64::try_from(next).ok()
    });
    assert!(
        more == expected.flatten(),
        "ten times as much and the digit"
    );
    kani::cover!(more.is_some(), "a digit more");
    kani::cover!(more == Some(i64::MIN.unsigned_abs()), "reaches |i64::MIN|");
    kani::cover!(
        more.is_none() && digit == b'9',
        "a magnitude that is too large"
    );
}

// ---- Lists, dictionaries, skipped values and whole messages of any form ----

fn any_compact_addr(_: &[u8]) -> Result<CompactAddr, crate::CompactCodecError> {
    if kani::any() {
        Ok(CompactAddr {
            ip: std::net::IpAddr::V4(std::net::Ipv4Addr::UNSPECIFIED),
            port: kani::any(),
        })
    } else {
        Err(crate::CompactCodecError::InvalidAddressLength(0))
    }
}

fn any_byte_string(_: impl Into<Vec<u8>>) -> ByteString {
    ByteString::default()
}

fn any_raw_bytes<'a>(cursor: &mut Cursor<'a>) -> Result<&'a [u8], InboundError>
where
    'a: 'a,
{
    go_on(cursor).map(|start| part_since(cursor, start))
}

fn any_skip<'a>(cursor: &mut Cursor<'a>, depth: usize) -> Result<(), InboundError>
where
    'a: 'a,
{
    go_on_below(cursor, depth).map(drop)
}

fn any_skip_raw_container<'a>(
    cursor: &mut Cursor<'a>,
    _: u8,
    depth: usize,
) -> Result<(), InboundError>
where
    'a: 'a,
{
    go_on_below(cursor, depth).map(drop)
}

fn any_compare(_: &[u8], _: &[u8]) -> Ordering {
    match kani::any::<u8>() & 3 {
        0 => Ordering::Less,
        1 => Ordering::Equal,
        _ => Ordering::Greater,
    }
}

fn any_scalar_integer<'a>(
    cursor: &mut Cursor<'a>,
    _: &'static str,
    depth: usize,
) -> Result<(usize, i64), InboundError>
where
    'a: 'a,
{
    go_on_below(cursor, depth).map(|start| (start, kani::any()))
}

fn any_node_id<'a>(
    cursor: &mut Cursor<'a>,
    _: &'static str,
    depth: usize,
) -> Result<NodeId, InboundError>
where
    'a: 'a,
{
    go_on_below(cursor, depth).map(|_| NodeId::from(kani::any::<[u8; 20]>()))
}

fn any_info_hash<'a>(
    cursor: &mut Cursor<'a>,
    _: &'static str,
    depth: usize,
) -> Result<InfoHash, InboundError>
where
    'a: 'a,
{
    go_on_below(cursor, depth).map(|_| InfoHash::from(kani::any::<[u8; 20]>()))
}

fn any_bool<'a>(
    cursor: &mut Cursor<'a>,
    _: &'static str,
    depth: usize,
) -> Result<bool, InboundError>
where
    'a: 'a,
{
    go_on_below(cursor, depth).map(|_| kani::any())
}

fn any_byte_list<'a>(
    cursor: &mut Cursor<'a>,
    _: &'static str,
    depth: usize,
) -> Result<Vec<ByteString>, InboundError>
where
    'a: 'a,
{
    go_on_below(cursor, depth).map(|_| Vec::new())
}

fn any_addresses<'a>(
    cursor: &mut Cursor<'a>,
    depth: usize,
) -> Result<Vec<CompactAddr>, InboundError>
where
    'a: 'a,
{
    go_on_below(cursor, depth).map(|_| Vec::new())
}

fn any_nodes(_: &[u8], _: bool) -> Result<Vec<CompactNode>, crate::CompactCodecError> {
    if kani::any() {
        Ok(Vec::new())
    } else {
        Err(crate::CompactCodecError::InvalidIdLength(0))
    }
}

fn any_samples(_: &[u8]) -> Result<Vec<InfoHash>, crate::CompactCodecError> {
    if kani::any() {
        Ok(Vec::new())
    } else {
        Err(crate::CompactCodecError::InvalidIdLength(0))
    }
}

fn any_bloom(_: &[u8]) -> Result<ScrapeBloomFilter, crate::ScrapeBloomError> {
    if kani::any() {
        Ok(ScrapeBloomFilter::EMPTY)
    } else {
        Err(crate::ScrapeBloomError::InvalidLength(0))
    }
}

fn any_args<'a>(cursor: &mut Cursor<'a>, depth: usize) -> Result<MessageArgs, InboundError>
where
    'a: 'a,
{
    go_on_below(cursor, depth).map(|_| MessageArgs {
        id: NodeId::ZERO,
        info_hash: None,
        target: None,
        token: ByteString::default(),
        port: None,
        implied_port: false,
        want: None,
        no_seed: 0,
        scrape: 0,
    })
}

fn any_return<'a>(cursor: &mut Cursor<'a>, depth: usize) -> Result<MessageReturn, InboundError>
where
    'a: 'a,
{
    go_on_below(cursor, depth).map(|_| MessageReturn {
        id: NodeId::ZERO,
        nodes: None,
        nodes6: None,
        token: None,
        values: None,
        interval: None,
        num: None,
        samples: None,
        seeders_bloom: None,
        peers_bloom: None,
    })
}

fn any_error<'a>(cursor: &mut Cursor<'a>, depth: usize) -> Result<KrpcError, InboundError>
where
    'a: 'a,
{
    go_on_below(cursor, depth).map(|_| KrpcError {
        code: kani::any(),
        message: ByteString::default(),
    })
}

impl<'a> Cursor<'a> {
    /// One arbitrary entry of a stateless list.
    fn any_entry(
        &mut self,
        mut read: impl FnMut(&mut Self) -> Result<(), InboundError>,
    ) -> Result<(), InboundError> {
        let start = self.offset;
        assert!(start <= self.input.len(), "it begins in the message");
        if kani::any() {
            self.offset = kani::any_where(|&place| start <= place && place < self.input.len());
            self.values = kani::any_where(|&values| values <= MAX_INBOUND_VALUES);
            kani::assume(self.input[self.offset] != b'e');
            read(self)?;
        }
        go_on(self).map(drop)
    }

    /// Two arbitrary fields of a dictionary, each with an arbitrary key slice inside the message.
    fn any_fields(
        &mut self,
        _: &'static str,
        _: &'static str,
        depth: usize,
        mut read: impl FnMut(&mut Self, &'a [u8]) -> Result<(), InboundError>,
    ) -> Result<(), InboundError> {
        let start = self.offset;
        assert!(start <= self.input.len(), "it begins in the message");
        assert!(depth <= TOO_DEEP, "no deeper than it may");
        assert!(LEVEL.load(Relaxed) <= depth, "at or below the caller level");
        if depth > MAX_INBOUND_NESTING_DEPTH {
            return Err(kani::any());
        }
        let caller = LEVEL.swap(depth + 1, Relaxed);
        for _ in 0..2 {
            if kani::any() {
                self.offset = kani::any_where(|&place| start <= place && place < self.input.len());
                self.values = kani::any_where(|&values| values <= MAX_INBOUND_VALUES);
                let bytes: &'static [u8; 13] = Box::leak(Box::new(kani::any()));
                let key = &bytes[..kani::any_where(|&len: &usize| len <= bytes.len())];
                read(self, key)?;
            }
        }
        LEVEL.store(caller, Relaxed);
        go_on_below(self, depth).map(drop)
    }
}

#[kani::proof]
#[kani::unwind(3)]
#[kani::stub(Cursor::each_entry, Cursor::any_entries)]
#[kani::stub(Cursor::parse_scalar_bytes, any_scalar_bytes)]
fn a_dictionary_of_fields_stays_in_the_message() {
    let depth = any_level_of_a_container();
    let read = reads_on(any_cursor(), |cursor| {
        cursor.each_field("dict", "key", depth, |cursor, _| {
            go_on_below(cursor, depth + 1).map(drop)
        })
    });
    kani::cover!(
        read && depth == MAX_INBOUND_NESTING_DEPTH,
        "on the deepest level"
    );
}

#[kani::proof]
#[kani::unwind(3)]
#[kani::stub(Cursor::each_entry, Cursor::any_entry)]
#[kani::stub(Cursor::parse_scalar_bytes, any_scalar_bytes)]
#[kani::stub(ByteString::new, any_byte_string)]
fn a_list_of_strings_stays_in_the_message() {
    let depth = any_level_of_a_container();
    reads_on(any_cursor(), |cursor| {
        cursor
            .parse_byte_list("a.want", depth)
            .map(std::mem::forget)
    });
}

#[kani::proof]
#[kani::unwind(3)]
#[kani::stub(Cursor::each_entry, Cursor::any_entries)]
#[kani::stub(Cursor::parse_bytes, any_bytes)]
#[kani::stub(CompactAddr::decode, any_compact_addr)]
fn a_list_of_addresses_stays_in_the_message() {
    let depth = any_level_of_a_container();
    reads_on(any_cursor(), |cursor| cursor.parse_addresses(depth));
}

#[kani::proof]
#[kani::unwind(3)]
#[kani::stub(Cursor::parse_bytes, any_bytes)]
#[kani::stub(Cursor::parse_integer, any_integer)]
#[kani::stub(Cursor::each_entry, Cursor::any_entries)]
#[kani::stub(Cursor::skip_generic, any_skip)]
#[kani::stub(ByteString::new, any_byte_string)]
fn an_error_of_any_form_stays_in_the_message() {
    let depth = any_level_of_a_container();
    reads_on(any_cursor(), |cursor| cursor.parse_error(depth));
}

#[kani::proof]
#[kani::unwind(3)]
#[kani::stub(Cursor::parse_bytes, any_bytes)]
#[kani::stub(Cursor::parse_integer_raw, any_raw_integer)]
#[kani::stub(valid_generic_integer, any_answer)]
#[kani::stub(Cursor::skip_generic_list, any_skip)]
#[kani::stub(Cursor::skip_generic_dictionary, any_skip)]
fn any_skipped_value_stays_in_the_message() {
    let depth = any_level();
    reads_on(any_cursor(), |cursor| cursor.skip_generic(depth));
}

#[kani::proof]
#[kani::unwind(3)]
#[kani::stub(Cursor::each_entry, Cursor::any_entries)]
#[kani::stub(Cursor::skip_generic, any_skip)]
fn any_skipped_list_stays_in_the_message() {
    let depth = any_level_of_a_container();
    reads_on(any_cursor(), |cursor| cursor.skip_generic_list(depth));
}

#[kani::proof]
#[kani::unwind(3)]
#[kani::stub(Cursor::each_entry, Cursor::any_entries)]
#[kani::stub(Cursor::parse_bytes, any_bytes)]
#[kani::stub(compare_keys, any_compare)]
#[kani::stub(Cursor::skip_generic, any_skip)]
fn any_skipped_dictionary_stays_in_the_message() {
    let depth = any_level_of_a_container();
    reads_on(any_cursor(), |cursor| cursor.skip_generic_dictionary(depth));
}

#[kani::proof]
#[kani::unwind(3)]
#[kani::stub(Cursor::parse_raw_bytes, any_raw_bytes)]
#[kani::stub(Cursor::pass_over, any_run)]
#[kani::stub(Cursor::skip_raw_container, any_skip_raw_container)]
fn any_skipped_raw_value_stays_in_the_message() {
    let depth = any_level();
    reads_on(any_cursor(), |cursor| cursor.skip_raw(depth));
}

#[kani::proof]
#[kani::unwind(3)]
#[kani::stub(Cursor::each_entry, Cursor::any_entries)]
#[kani::stub(Cursor::skip_raw, any_skip)]
fn any_skipped_raw_container_stays_in_the_message() {
    let depth = any_level_of_a_container();
    let token = kani::any_where(|&token: &u8| matches!(token, b'l' | b'd'));
    reads_on(any_cursor(), |cursor| {
        cursor.skip_raw_container(token, depth)
    });
}

fn any_argument<'a>(
    cursor: &mut Cursor<'a>,
    _: &[u8],
    depth: usize,
    _: &mut MessageArgs,
) -> Result<(), InboundError>
where
    'a: 'a,
{
    go_on_below(cursor, depth).map(drop)
}

fn any_return_field<'a>(
    cursor: &mut Cursor<'a>,
    _: &[u8],
    depth: usize,
    _: &mut MessageReturn,
) -> Result<(), InboundError>
where
    'a: 'a,
{
    go_on_below(cursor, depth).map(drop)
}

#[kani::proof]
#[kani::unwind(21)]
#[kani::stub(Cursor::parse_node_id, any_node_id)]
#[kani::stub(Cursor::parse_info_hash, any_info_hash)]
#[kani::stub(Cursor::parse_scalar_bytes, any_scalar_bytes)]
#[kani::stub(Cursor::parse_scalar_integer, any_scalar_integer)]
#[kani::stub(Cursor::parse_bool, any_bool)]
#[kani::stub(Cursor::parse_byte_list, any_byte_list)]
#[kani::stub(Cursor::parse_bytes, any_bytes)]
#[kani::stub(Cursor::skip_generic, any_skip)]
#[kani::stub(ByteString::new, any_byte_string)]
fn an_argument_of_any_form_stays_in_the_message() {
    let depth = any_level();
    let bytes: [u8; 13] = kani::any();
    let key = &bytes[..kani::any_where(|&len: &usize| len <= bytes.len())];
    let mut args = MessageArgs {
        id: NodeId::ZERO,
        info_hash: None,
        target: None,
        token: ByteString::default(),
        port: None,
        implied_port: false,
        want: None,
        no_seed: 0,
        scrape: 0,
    };
    reads_on(any_cursor(), |cursor| {
        cursor.parse_argument(key, depth, &mut args)
    });
}

#[kani::proof]
#[kani::unwind(4)]
#[kani::stub(Cursor::each_field, Cursor::any_fields)]
#[kani::stub(Cursor::parse_argument, any_argument)]
fn arguments_of_any_form_stay_in_the_message() {
    let depth = any_level();
    reads_on(any_cursor(), |cursor| cursor.parse_args(depth));
}

#[kani::proof]
#[kani::unwind(10)]
#[kani::stub(Cursor::parse_node_id, any_node_id)]
#[kani::stub(Cursor::parse_scalar_bytes, any_scalar_bytes)]
#[kani::stub(decode_nodes, any_nodes)]
#[kani::stub(Cursor::parse_addresses, any_addresses)]
#[kani::stub(Cursor::parse_scalar_integer, any_scalar_integer)]
#[kani::stub(decode_samples, any_samples)]
#[kani::stub(Cursor::parse_bytes, any_bytes)]
#[kani::stub(ScrapeBloomFilter::from_slice, any_bloom)]
#[kani::stub(Cursor::skip_raw, any_skip)]
#[kani::stub(Cursor::skip_generic, any_skip)]
#[kani::stub(ByteString::new, any_byte_string)]
fn a_return_field_of_any_form_stays_in_the_message() {
    let depth = any_level();
    let bytes: [u8; 9] = kani::any();
    let key = &bytes[..kani::any_where(|&len: &usize| len <= bytes.len())];
    let mut response = MessageReturn {
        id: NodeId::ZERO,
        nodes: None,
        nodes6: None,
        token: None,
        values: None,
        interval: None,
        num: None,
        samples: None,
        seeders_bloom: None,
        peers_bloom: None,
    };
    reads_on(any_cursor(), |cursor| {
        cursor.parse_return_field(key, depth, &mut response)
    });
}

#[kani::proof]
#[kani::unwind(4)]
#[kani::stub(Cursor::each_field, Cursor::any_fields)]
#[kani::stub(Cursor::parse_return_field, any_return_field)]
fn a_return_of_any_form_stays_in_the_message() {
    let depth = any_level();
    reads_on(any_cursor(), |cursor| cursor.parse_return(depth));
}

fn any_message_field<'a>(
    cursor: &mut Cursor<'a>,
    _: &[u8],
    _: &mut KrpcMessage,
) -> Result<(), InboundError>
where
    'a: 'a,
{
    go_on_below(cursor, 2).map(drop)
}

#[kani::proof]
#[kani::unwind(4)]
#[kani::stub(Cursor::parse_scalar_bytes, any_scalar_bytes)]
#[kani::stub(Cursor::parse_args, any_args)]
#[kani::stub(Cursor::parse_return, any_return)]
#[kani::stub(Cursor::parse_error, any_error)]
#[kani::stub(Cursor::parse_bytes, any_bytes)]
#[kani::stub(CompactAddr::decode, any_compact_addr)]
#[kani::stub(Cursor::parse_bool, any_bool)]
#[kani::stub(Cursor::skip_generic, any_skip)]
#[kani::stub(ByteString::new, any_byte_string)]
fn a_message_field_of_any_form_stays_in_the_message() {
    LEVEL.store(2, Relaxed);
    let bytes: [u8; 3] = kani::any();
    let key = &bytes[..kani::any_where(|&len: &usize| len <= bytes.len())];
    let mut message = KrpcMessage {
        transaction_id: ByteString::default(),
        message_type: ByteString::default(),
        query: ByteString::default(),
        args: None,
        response: None,
        error: None,
        observed_addr: None,
        read_only: false,
        client_id: ByteString::default(),
    };
    reads_on(any_cursor(), |cursor| {
        cursor.parse_message_field(key, &mut message)
    });
}

#[kani::proof]
#[kani::unwind(4)]
#[kani::stub(Cursor::each_field, Cursor::any_fields)]
#[kani::stub(Cursor::parse_message_field, any_message_field)]
fn a_message_of_any_form_stays_in_the_message() {
    LEVEL.store(1, Relaxed);
    let input: &[u8] = kani::arbitrary::any_slice_ref_unbounded();
    kani::assume(input.len() <= MAX_INBOUND_DATAGRAM_BYTES + 1);
    let decoded = KrpcMessage::decode_inbound(input);
    if input.len() > MAX_INBOUND_DATAGRAM_BYTES {
        assert!(
            matches!(
                decoded,
                Err(InboundError::Limit {
                    kind: InboundLimitKind::DatagramBytes,
                    ..
                })
            ),
            "an oversized datagram is refused"
        );
    }
    kani::cover!(decoded.is_ok(), "a decoded message");
    kani::cover!(
        matches!(
            decoded,
            Err(InboundError::Syntax {
                kind: InboundSyntaxKind::TrailingData,
                ..
            })
        ),
        "trailing bytes"
    );
    kani::cover!(
        input.len() == MAX_INBOUND_DATAGRAM_BYTES + 1,
        "one byte over the limit"
    );
}
