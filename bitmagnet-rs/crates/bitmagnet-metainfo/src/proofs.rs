//! A proof about the door to the parser, run by Kani, for bytes of any length. What stands for the digests
//! is in `verified/proofs.rs`.

use std::mem;

use super::*;
use crate::verified::proofs::{any_digests, digests_are, has_the_hash};

/// Stands for the parser, and finds nothing in the bytes. The real one never says that the hash is wrong.
fn finds_nothing(verified: &VerifiedInfo<'_>) -> Result<ParsedInfo, ParseInfoError> {
    assert!(
        any_digests(verified.raw()) == (verified.v1(), verified.v2()),
        "the parser gets the bytes that were compared"
    );
    Err(ParseInfoError::Empty)
}

/// Whoever asks for a hash gets what the parser says about bytes with that hash, and for any others that
/// the hash is wrong.
#[kani::proof]
#[kani::unwind(33)]
#[kani::stub(crate::verified::sha1, crate::verified::proofs::any_sha1)]
#[kani::stub(crate::verified::sha256, crate::verified::proofs::any_sha256)]
#[kani::stub(parse, finds_nothing)]
fn metadata_is_parsed_exactly_if_it_has_the_hash_that_was_asked_for() {
    let raw: &[u8] = kani::arbitrary::any_slice_ref_unbounded();
    let (requested, v1, v2) = (kani::any(), kani::any(), kani::any());
    digests_are(raw, v1, v2);

    let parsed = parse_info_bytes(requested, raw);

    let is_parsed = matches!(parsed, Err(ParseInfoError::Empty));
    let is_refused = matches!(parsed, Err(ParseInfoError::WrongHash));
    mem::forget(parsed);
    assert!(
        is_parsed == has_the_hash(&requested, &v1, &v2),
        "parsed exactly if it has the hash that was asked for"
    );
    assert!(is_parsed != is_refused, "or else the hash is wrong");
    kani::cover!(is_parsed && v1 == requested, "asked for by SHA-1");
    kani::cover!(is_parsed && v1 != requested, "asked for by SHA-256");
    kani::cover!(is_refused, "refused");
}
