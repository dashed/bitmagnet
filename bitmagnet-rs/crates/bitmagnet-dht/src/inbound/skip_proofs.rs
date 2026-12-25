//! Proofs about the values that nobody asked for: skipping one ends inside the input and behind the place
//! where it began, or is an error.
//!
//! These are for every input of up to `LONGEST` bytes, every place in it and every depth. For a value
//! that holds others it is taken on trust that the same holds one level deeper, down to the level where
//! no container can start. Strings and numbers have stand-ins, and the first three proofs show that the
//! real functions do nothing that a stand-in can't do. How many values there are is left out.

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

#[kani::proof_for_contract(Cursor::skip_generic)]
#[kani::unwind(14)]
#[kani::stub(Cursor::begin_value, begin_uncounted)]
#[kani::stub(Cursor::parse_bytes, any_string)]
#[kani::stub(Cursor::parse_integer_raw, any_number)]
fn a_skipped_value_ends_inside_the_input() {
    let bytes: [u8; LONGEST] = kani::any();
    let mut cursor = any_short_cursor(&bytes);
    let start = cursor.offset;
    let skipped = cursor.skip_generic(kani::any()).is_ok();
    let (first, ends) = (bytes.get(start), cursor.offset == LONGEST);
    kani::cover!(skipped && ends && first == Some(&b'd'), "a dictionary");
    kani::cover!(skipped && ends && first == Some(&b'l'), "a list");
    kani::cover!(!skipped && first == Some(&b'x'), "no value");
}

#[kani::proof_for_contract(Cursor::skip_raw)]
#[kani::unwind(14)]
#[kani::stub(Cursor::begin_value, begin_uncounted)]
#[kani::stub(Cursor::parse_raw_bytes, any_raw_string)]
fn a_skipped_raw_value_ends_inside_the_input() {
    let bytes: [u8; LONGEST] = kani::any();
    let mut cursor = any_short_cursor(&bytes);
    let start = cursor.offset;
    let skipped = cursor.skip_raw(kani::any()).is_ok();
    let (first, ends) = (bytes.get(start), cursor.offset == LONGEST);
    kani::cover!(skipped && ends && first == Some(&b'd'), "a dictionary");
    kani::cover!(skipped && ends && first == Some(&b'i'), "a number");
    kani::cover!(!skipped && first == Some(&b'x'), "no value");
}
