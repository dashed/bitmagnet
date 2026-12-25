//! Proofs about the smallest parts of the decoder, run by Kani. Those about messages are in `message_proofs`.
//!
//! The expected values come from BEP 3: "Strings are length-prefixed base ten followed by a colon and
//! the string." "Integers are represented by an 'i' followed by the number in base 10 followed by an
//! 'e'. Integers have no size limitation. i-0e is invalid. All encodings with a leading zero, such as
//! i03e, are invalid, other than i0e, which of course corresponds to 0." The limits are the documented
//! ones of the parent module.

use super::*;

/// Any datagram that is let in, and any place in it or right behind it.
fn any_cursor() -> Cursor<'static> {
    let input: &[u8] = kani::arbitrary::any_slice_ref_unbounded();
    kani::assume(input.len() <= MAX_INBOUND_DATAGRAM_BYTES);
    Cursor {
        input,
        offset: kani::any_where(|&place| place <= input.len()),
        values: 0,
    }
}

/// The next byte, without the function that is under test.
fn next(cursor: &Cursor<'_>) -> Option<u8> {
    (cursor.offset < cursor.input.len()).then(|| cursor.input[cursor.offset])
}

#[kani::proof]
fn a_look_ahead_is_the_next_byte() {
    let cursor = any_cursor();

    let seen = cursor.peek();

    assert_eq!(seen.ok(), next(&cursor));
    kani::cover!(next(&cursor) == Some(b'd'), "a dictionary");
    kani::cover!(next(&cursor).is_none(), "nothing is left");
}

#[kani::proof]
fn a_container_ends_at_its_e_and_nowhere_else() {
    let mut cursor = any_cursor();
    let (place, next) = (cursor.offset, next(&cursor));

    let ended = cursor.end_container();

    assert_eq!(ended.ok(), next.map(|byte| byte == b'e'));
    assert_eq!(cursor.offset, place + usize::from(next == Some(b'e')));
    kani::cover!(next == Some(b'e'), "it ends");
    kani::cover!(next == Some(b'i'), "it goes on");
    kani::cover!(next.is_none(), "nothing is left");
}

#[kani::proof]
fn a_key_needs_a_value_before_the_dictionary_ends() {
    let cursor = any_cursor();
    let next = next(&cursor);

    let has_value = cursor.require_dictionary_value().is_ok();

    assert_eq!(has_value, next.is_some() && next != Some(b'e'));
    kani::cover!(next == Some(b'e'), "the dictionary ends");
    kani::cover!(next == Some(b'5'), "a string");
    kani::cover!(next.is_none(), "nothing is left");
}

/// For every depth.
#[kani::proof]
fn a_container_starts_with_its_letter_down_to_the_deepest_level() {
    let mut cursor = any_cursor();
    let (place, next) = (cursor.offset, next(&cursor));
    let (depth, is_list) = (kani::any(), kani::any());

    let started = if is_list {
        cursor.start_list("a list", depth)
    } else {
        cursor.start_dictionary("a dictionary", depth)
    };

    let letter = if is_list { b'l' } else { b'd' };
    let expected = next == Some(letter) && depth <= 8;
    assert_eq!(started.is_ok(), expected);
    assert_eq!(cursor.offset, place + usize::from(expected));
    kani::cover!(
        expected && depth == 8 && is_list,
        "a list, as deep as it can be"
    );
    kani::cover!(expected && depth == 0 && !is_list, "the message itself");
    kani::cover!(next == Some(letter) && depth == 9, "one level too deep");
}

/// BEP 3's grammar of a number: `0`, or a digit that is not zero and more digits, with `-` before it
/// or not.
fn is_a_number(text: &[u8]) -> bool {
    let (negative, digits) = match text {
        [b'-', digits @ ..] => (true, digits),
        digits => (false, digits),
    };
    match digits {
        [b'0'] => !negative,
        [b'1'..=b'9', more @ ..] => {
            let mut all = true;
            for byte in more {
                all &= matches!(byte, b'0'..=b'9');
            }
            all
        }
        _ => false,
    }
}

/// For texts of up to 20 bytes, which is as long as a number of 64 bits can be.
#[kani::proof]
#[kani::unwind(22)]
fn only_numbers_as_bep_3_writes_them_are_numbers() {
    let bytes: [u8; 20] = kani::any();
    let text = &bytes[..kani::any_where(|&length: &usize| length <= 20)];

    assert_eq!(valid_generic_integer(text), is_a_number(text));

    kani::cover!(text.len() == 1 && text[0] == b'0', "0");
    kani::cover!(
        text.len() == 2 && is_a_number(text) && text[0] == b'-',
        "-1"
    );
    kani::cover!(text.len() == 2 && text[0] == b'0', "01");
    kani::cover!(text.len() == 2 && text[0] == b'-' && text[1] == b'0', "-0");
    kani::cover!(text.len() == 20 && is_a_number(text), "20 bytes");
}

/// The number that decimal digits write, for up to 21 of them. All of that fits into 128 bits.
fn written_by(digits: &[u8]) -> u128 {
    let mut number = 0;
    for &digit in digits {
        kani::assume(digit.is_ascii_digit());
        number = 10 * number + u128::from(digit - b'0');
    }
    number
}

/// For up to 21 digits, which is one more than the largest number of 64 bits has.
#[kani::proof]
#[kani::unwind(23)]
fn a_length_is_the_number_that_its_digits_write_or_nothing() {
    let bytes: [u8; 21] = kani::any();
    let digits = &bytes[..kani::any_where(|&count: &usize| count <= 21)];
    let number = written_by(digits);

    let read = parse_decimal_usize(digits);

    assert_eq!(read, usize::try_from(number).ok());
    kani::cover!(number == 20 && digits.len() == 2, "20");
    kani::cover!(number == u128::from(u64::MAX), "the largest");
    kani::cover!(
        number == u128::from(u64::MAX) + 1,
        "one more than the largest"
    );
}

/// For texts of up to 21 bytes, so for each that can be a number of 64 bits. An `i` stands before it.
#[kani::proof]
#[kani::unwind(23)]
fn the_text_of_a_number_ends_at_the_first_e() {
    let mut input: [u8; 23] = kani::any();
    input[0] = b'i';
    let end = kani::any_where(|&end: &usize| 1 <= end && end < 23);
    kani::assume(input[end] == b'e');
    for &byte in &input[1..end] {
        kani::assume(byte != b'e');
    }
    let mut cursor = Cursor {
        input: &input,
        offset: 0,
        values: 0,
    };

    let read = cursor.parse_integer_raw();

    assert_eq!(cursor.offset, end + 1);
    if let Ok((offset, text)) = read {
        assert_eq!((offset, text.len()), (0, end - 1));
        let place: usize = kani::any();
        assert!(place >= text.len() || text[place] == input[1 + place]);
        kani::cover!(text.len() == 4, "a port");
        kani::cover!(text.len() == 20, "a long number");
    }
    kani::cover!(input[1] == b'0' && end == 3, "a leading zero");
}

/// Stands for `std::str::from_utf8`. What it takes on trust is that ASCII is UTF-8. It fails if the
/// decoder hands over anything else.
pub(super) fn ascii_is_text(bytes: &[u8]) -> Result<&str, std::str::Utf8Error> {
    for byte in bytes {
        assert!(byte.is_ascii(), "only ASCII is taken for a text");
    }
    // SAFETY: each byte is ASCII.
    Ok(unsafe { std::str::from_utf8_unchecked(bytes) })
}

/// The byte that `the_length_and_a_byte` looks at, and whether the number fits into 64 bits.
static mut PLACE: usize = 0;
static mut FITS: bool = false;

/// Stands for the parser of the standard library, which is taken on trust. It answers with the length
/// of the text and with one of its bytes, so a proof sees which text it was given.
fn the_length_and_a_byte(text: &str, radix: u32) -> Result<i64, std::num::ParseIntError> {
    assert_eq!(radix, 10);
    // SAFETY: nothing else runs, and the proof has written both before.
    let (place, fits) = unsafe { (PLACE, FITS) };
    if fits {
        Ok(length_and_byte(text.as_bytes(), place))
    } else {
        u8::from_str_radix("", 10).map(i64::from)
    }
}

fn length_and_byte(text: &[u8], place: usize) -> i64 {
    256 * i64::try_from(text.len()).unwrap() + text.get(place).map_or(0, |&byte| i64::from(byte))
}

/// For texts of up to 21 bytes, so for each that can be a number of 64 bits.
#[kani::proof]
#[kani::unwind(23)]
#[kani::stub(std::str::from_utf8, ascii_is_text)]
#[kani::stub(i64::from_str_radix, the_length_and_a_byte)]
fn a_number_is_what_the_standard_library_reads_between_i_and_e() {
    let mut input: [u8; 23] = kani::any();
    input[0] = b'i';
    let end = kani::any_where(|&end: &usize| 1 <= end && end < 23);
    kani::assume(input[end] == b'e');
    let text = &input[1..end];
    for &byte in text {
        kani::assume(byte != b'e');
    }
    let (place, fits) = (kani::any(), kani::any());
    // SAFETY: nothing else runs.
    unsafe { (PLACE, FITS) = (place, fits) };
    let mut cursor = Cursor {
        input: &input,
        offset: 0,
        values: 0,
    };

    let read = cursor.parse_integer("a number");

    let expected = is_a_number(text) && fits;
    assert_eq!(
        read.ok(),
        expected.then(|| (0, length_and_byte(text, place)))
    );
    assert_eq!(cursor.offset, end + 1);
    kani::cover!(expected && text.len() == 4, "a port");
    kani::cover!(expected && text.len() == 20, "a long number");
    kani::cover!(is_a_number(text) && !fits, "a number that does not fit");
    kani::cover!(text.len() == 2 && text[0] == b'0' && fits, "a leading zero");
}

/// The same with the parser of the standard library itself.
#[kani::proof]
#[kani::unwind(9)]
#[kani::stub(std::str::from_utf8, ascii_is_text)]
fn a_number_of_up_to_5_digits_comes_out_as_it_is_written() {
    for sign in [1, -1] {
        let mut input: [u8; 8] = kani::any();
        let first = if sign == 1 { 1 } else { 2 };
        let end = first + kani::any_where(|&count: &usize| 1 <= count && count <= 5);
        input[0] = b'i';
        if sign == -1 {
            input[1] = b'-';
        }
        kani::assume(input[end] == b'e');
        let mut number = 0;
        for &digit in &input[first..end] {
            kani::assume(digit.is_ascii_digit());
            number = 10 * number + i64::from(digit - b'0');
        }
        let mut cursor = Cursor {
            input: &input,
            offset: 0,
            values: 0,
        };

        let read = cursor.parse_integer("a number").ok();

        let expected = is_a_number(&input[1..end]).then_some(sign * number);
        assert_eq!(read.map(|(_, value)| value), expected);
        kani::cover!(expected == Some(0), "0");
        kani::cover!(expected == Some(-1), "-1");
        kani::cover!(expected == Some(6881), "a port");
    }
}

fn read_a_string(cursor: &mut Cursor<'static>, raw: bool) -> Option<&'static [u8]> {
    if raw {
        cursor.parse_raw_bytes().ok()
    } else {
        cursor.parse_bytes("a string").ok().map(|(_, value)| value)
    }
}

/// For every place in every datagram, and lengths of up to 5 digits: a datagram holds no more than
/// 65,507 bytes.
fn a_string_is_what_follows_its_length(raw: bool) {
    let mut cursor = any_cursor();
    let (input, place) = (cursor.input, cursor.offset);
    let digits = kani::any_where(|&digits: &usize| 1 <= digits && digits <= 5);
    kani::assume(place + digits < input.len() && input[place + digits] == b':');
    let length = usize::try_from(written_by(&input[place..place + digits])).unwrap();
    let zero_leads = digits > 1 && input[place] == b'0';
    let start = place + digits + 1;

    let read = read_a_string(&mut cursor, raw);

    let expected = start + length <= input.len() && (raw || !zero_leads);
    assert_eq!(read.is_some(), expected);
    if let Some(value) = read {
        assert_eq!(value.len(), length);
        assert_eq!(cursor.offset, start + length);
        let byte: usize = kani::any();
        assert_eq!(
            value.get(byte),
            if byte < length {
                input.get(start + byte)
            } else {
                None
            }
        );
        kani::cover!(length == 0, "an empty string");
        kani::cover!(
            length == 20 && cursor.offset < input.len(),
            "an ID, and more behind it"
        );
    }
    kani::cover!(start + length == input.len() + 1, "one byte is missing");
}

#[kani::proof]
#[kani::unwind(7)]
fn a_string_is_what_follows_its_length_or_an_error() {
    a_string_is_what_follows_its_length(false);
}

/// The raw values of BEP 44, where a length may have leading zeros, as in Go's library.
#[kani::proof]
#[kani::unwind(7)]
fn a_raw_string_is_what_follows_its_length_or_an_error() {
    a_string_is_what_follows_its_length(true);
}

/// A length of up to 21 digits, with 4 bytes behind it.
fn a_long_length_is_an_error_unless_the_string_is_there(raw: bool) {
    let input: &'static [u8; 26] = Box::leak(Box::new(kani::any()));
    let digits = kani::any_where(|&digits: &usize| 1 <= digits && digits <= 21);
    kani::assume(input[digits] == b':');
    let length = written_by(&input[..digits]);
    let zero_leads = digits > 1 && input[0] == b'0';
    let mut cursor = Cursor {
        input,
        offset: 0,
        values: 0,
    };

    let read = read_a_string(&mut cursor, raw);

    let rest = u128::try_from(input.len() - digits - 1).unwrap();
    assert_eq!(read.is_some(), length <= rest && (raw || !zero_leads));
    kani::cover!(length == 4 && digits == 1, "it is there");
    kani::cover!(length == u128::from(u64::MAX), "the largest length");
    kani::cover!(
        length > u128::from(u64::MAX),
        "a length that does not fit in 64 bits"
    );
}

#[kani::proof]
#[kani::unwind(23)]
fn a_string_with_a_long_length_is_an_error_unless_it_is_there() {
    a_long_length_is_an_error_unless_the_string_is_there(false);
}

#[kani::proof]
#[kani::unwind(23)]
fn a_raw_string_with_a_long_length_is_an_error_unless_it_is_there() {
    a_long_length_is_an_error_unless_the_string_is_there(true);
}

/// That 20 bytes are the only length of an ID is proven beside `Id20`. Here for strings of 19, 20 and
/// 21 bytes, with one more byte behind them.
#[kani::proof]
#[kani::unwind(5)]
fn a_string_of_20_bytes_is_read_as_an_id() {
    for (first, second) in [(b'1', b'9'), (b'2', b'0'), (b'2', b'1')] {
        let mut input: [u8; 25] = kani::any();
        (input[0], input[1], input[2]) = (first, second, b':');
        let mut cursor = Cursor {
            input: &input,
            offset: 0,
            values: 0,
        };

        let read = cursor.parse_id("an ID", 1);

        assert_eq!(read.is_ok(), second == b'0');
        if let Ok(id) = read {
            let place = kani::any_where(|&place: &usize| place < 20);
            assert_eq!(id.as_bytes()[place], input[3 + place]);
            assert_eq!(cursor.offset, 23);
            kani::cover!(place == 19, "the last byte");
        }
        kani::cover!(second == b'1', "a byte too many");
    }
}
