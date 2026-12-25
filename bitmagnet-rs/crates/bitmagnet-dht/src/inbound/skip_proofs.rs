//! Proofs about the values that nobody asked for: skipping one ends inside the input and behind the place
//! where it began, or is an error.
//!
//! These are for every input of up to `LONGEST` bytes, every place in it and every depth. Each function has
//! a proof of its own, in which those that it calls have stand-ins. A stand-in may do anything that the
//! proof of the real function allows. So what holds for values without others in them holds one level
//! further up, and so on for all levels. How many values there are is left out.

use super::*;

const LONGEST: usize = 12;

fn any_short_cursor(bytes: &[u8; LONGEST]) -> Cursor<'_> {
    let input = &bytes[..kani::any_where(|&length: &usize| length <= LONGEST)];
    Cursor {
        input,
        offset: kani::any_where(|&place| place <= input.len()),
        values: 0,
    }
}

/// Who skips a value looks only at whether it is an error.
impl kani::Arbitrary for InboundError {
    fn any() -> Self {
        InboundError::Syntax {
            kind: InboundSyntaxKind::UnexpectedValueType,
            offset: kani::any(),
        }
    }
}

/// Stands for the start of a value, without the count of them.
fn begin_uncounted<'a>(cursor: &mut Cursor<'a>) -> Result<usize, InboundError>
where
    'a: 'a,
{
    if cursor.offset < cursor.input.len() {
        Ok(cursor.offset)
    } else {
        Err(kani::any())
    }
}

/// Stands for a function that reads a string or a number: it ends anywhere behind the place where it
/// began and inside the input, with any part of what is between, or is an error.
fn any_part<'a>(cursor: &mut Cursor<'a>) -> Result<(usize, &'a [u8]), InboundError> {
    let start = cursor.offset;
    cursor.offset = kani::any_where(|&end| start <= end && end <= cursor.input.len());
    if cursor.offset == start || kani::any() {
        return Err(kani::any());
    }
    let from = kani::any_where(|&from| start < from && from <= cursor.offset);
    let to = kani::any_where(|&to| from <= to && to <= cursor.offset);
    Ok((start, &cursor.input[from..to]))
}

fn any_string<'a>(
    cursor: &mut Cursor<'a>,
    _: &'static str,
) -> Result<(usize, &'a [u8]), InboundError>
where
    'a: 'a,
{
    any_part(cursor)
}

fn any_number<'a>(cursor: &mut Cursor<'a>) -> Result<(usize, &'a [u8]), InboundError>
where
    'a: 'a,
{
    any_part(cursor)
}

fn any_raw_string<'a>(cursor: &mut Cursor<'a>) -> Result<&'a [u8], InboundError>
where
    'a: 'a,
{
    any_part(cursor).map(|(_, value)| value)
}

/// Stands for the skipping of a whole value.
fn any_value<'a>(cursor: &mut Cursor<'a>, _: usize) -> Result<(), InboundError>
where
    'a: 'a,
{
    any_part(cursor).map(drop)
}

fn any_raw_container<'a>(cursor: &mut Cursor<'a>, _: u8, _: usize) -> Result<(), InboundError>
where
    'a: 'a,
{
    any_part(cursor).map(drop)
}

/// What `any_part` may do is all that `read` does.
fn reads_a_part(read: fn(&mut Cursor<'static>) -> Option<&'static [u8]>) {
    let bytes: &'static [u8; LONGEST] = Box::leak(Box::new(kani::any()));
    let mut cursor = any_short_cursor(bytes);
    let start = cursor.offset;

    let part = read(&mut cursor);

    let end = cursor.offset;
    assert!(start <= end && end <= cursor.input.len());
    if let Some(part) = part {
        let behind = part.as_ptr_range().end as usize - cursor.input.as_ptr() as usize;
        assert!(start < behind - part.len() && behind <= end);
        kani::cover!(
            start > 0 && end == LONGEST && part.len() > 1,
            "up to the end"
        );
    }
    kani::cover!(part.is_none() && end > start, "an error on the way");
}

#[kani::proof]
#[kani::unwind(14)]
fn a_string_is_a_part_of_the_input() {
    reads_a_part(|cursor| Some(cursor.parse_bytes("a string").ok()?.1));
}

#[kani::proof]
#[kani::unwind(14)]
fn a_raw_string_is_a_part_of_the_input() {
    reads_a_part(|cursor| cursor.parse_raw_bytes().ok());
}

#[kani::proof]
#[kani::unwind(14)]
fn a_number_is_a_part_of_the_input() {
    reads_a_part(|cursor| Some(cursor.parse_integer_raw().ok()?.1));
}

/// Skips a value, or a part of one, at any place and depth: that ends inside the input, and further on if
/// it is no error. The answer is what a proof covers: the first byte, how deep it is, and how long it is
/// if it goes up to the longest end.
fn ends_inside(
    skip: fn(&mut Cursor<'_>, usize) -> Result<(), InboundError>,
) -> (Option<u8>, usize, Option<usize>) {
    let bytes: [u8; LONGEST] = kani::any();
    let mut cursor = any_short_cursor(&bytes);
    let (start, depth) = (cursor.offset, kani::any());

    let skipped = skip(&mut cursor, depth);

    let end = cursor.offset;
    assert!(start <= end && end <= cursor.input.len());
    assert!(skipped.is_err() || start < end);
    let length = (skipped.is_ok() && end == LONGEST).then_some(end - start);
    (bytes.get(start).copied(), depth, length)
}

#[kani::proof]
#[kani::unwind(14)]
#[kani::stub(Cursor::parse_bytes, any_string)]
#[kani::stub(Cursor::parse_integer_raw, any_number)]
#[kani::stub(Cursor::skip_generic_list, any_value)]
#[kani::stub(Cursor::skip_generic_dictionary, any_value)]
fn a_skipped_value_ends_inside_the_input() {
    let (first, _, length) = ends_inside(|cursor, depth| cursor.skip_generic(depth));
    kani::cover!(length.is_some() && first == Some(b'd'), "a dictionary");
    kani::cover!(length.is_some() && first == Some(b'i'), "a number");
    kani::cover!(length.is_some() && first == Some(b'7'), "a string");
}

#[kani::proof]
#[kani::unwind(14)]
#[kani::stub(Cursor::begin_value, begin_uncounted)]
#[kani::stub(Cursor::skip_generic, any_value)]
fn a_skipped_list_ends_inside_the_input() {
    let (_, depth, length) = ends_inside(|cursor, depth| cursor.skip_generic_list(depth));
    kani::cover!(length == Some(LONGEST), "all of the input");
    kani::cover!(length > Some(2) && depth == 8, "values on the ninth level");
}

#[kani::proof]
#[kani::unwind(14)]
#[kani::stub(Cursor::begin_value, begin_uncounted)]
#[kani::stub(Cursor::parse_bytes, any_string)]
#[kani::stub(Cursor::skip_generic, any_value)]
fn a_skipped_dictionary_ends_inside_the_input() {
    let (_, depth, length) = ends_inside(|cursor, depth| cursor.skip_generic_dictionary(depth));
    kani::cover!(length == Some(LONGEST), "all of the input");
    kani::cover!(length > Some(2) && depth == 8, "values on the ninth level");
}

#[kani::proof]
#[kani::unwind(14)]
#[kani::stub(Cursor::begin_value, begin_uncounted)]
#[kani::stub(Cursor::parse_raw_bytes, any_raw_string)]
#[kani::stub(Cursor::skip_raw_container, any_raw_container)]
fn a_skipped_raw_value_ends_inside_the_input() {
    let (first, _, length) = ends_inside(|cursor, depth| cursor.skip_raw(depth));
    kani::cover!(length.is_some() && first == Some(b'd'), "a dictionary");
    kani::cover!(length == Some(LONGEST) && first == Some(b'i'), "a number");
    kani::cover!(length.is_some() && first == Some(b'7'), "a string");
}

#[kani::proof]
#[kani::unwind(14)]
#[kani::stub(Cursor::begin_value, begin_uncounted)]
#[kani::stub(Cursor::skip_raw, any_value)]
fn a_skipped_raw_container_ends_inside_the_input() {
    let (first, depth, length) = ends_inside(|cursor, depth| {
        let token = kani::any_where(|&token: &u8| matches!(token, b'l' | b'd'));
        cursor.skip_raw_container(token, depth)
    });
    kani::cover!(
        length == Some(LONGEST) && first == Some(b'd'),
        "a dictionary"
    );
    kani::cover!(
        length > Some(2) && first == Some(b'l') && depth == 8,
        "a list with values on the ninth level"
    );
}
