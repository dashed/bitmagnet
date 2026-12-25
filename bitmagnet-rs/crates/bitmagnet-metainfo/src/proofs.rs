//! Proofs about the only door to the info of a torrent, run by Kani, for bytes of any length. What stands for
//! the digests is in `verified/proofs.rs`.

use std::mem;

use super::*;
use crate::verified::proofs::{any_digests, digests_are, has_the_hash};

/// Stands for all that reads the bytes, and finds nothing in them. The real one never says that the hash is
/// wrong. That these are the bytes that were compared, and all of them, is checked by [`any_digests`].
fn finds_nothing<T>(
    raw: &[u8],
    _: impl FnOnce(Object<'_, '_>) -> Result<T, ParseInfoError>,
) -> Result<T, ParseInfoError> {
    any_digests(raw);
    Err(ParseInfoError::Empty)
}

/// Whoever asks for a hash gets what is found in bytes with that hash, and for any others that the hash is
/// wrong. Nobody has read anything of those.
#[kani::proof]
#[kani::unwind(33)]
#[kani::stub(crate::verified::sha1, crate::verified::proofs::any_sha1)]
#[kani::stub(crate::verified::sha256, crate::verified::proofs::any_sha256)]
#[kani::stub(in_whole, finds_nothing)]
fn metadata_is_read_exactly_if_it_has_the_hash_that_was_asked_for() {
    let raw: &[u8] = kani::arbitrary::any_slice_ref_unbounded();
    let (requested, v1, v2) = (kani::any(), kani::any(), kani::any());
    digests_are(raw, v1, v2);

    let checked = CheckedInfo::new(requested, raw);

    let is_read = matches!(checked, Err(ParseInfoError::Empty));
    let is_refused = matches!(checked, Err(ParseInfoError::WrongHash));
    mem::forget(checked);
    assert!(
        is_read == has_the_hash(&requested, &v1, &v2),
        "read exactly if it has the hash that was asked for"
    );
    assert!(is_read != is_refused, "or else the hash is wrong");
    kani::cover!(is_read && v1 == requested, "asked for by SHA-1");
    kani::cover!(is_read && v1 != requested, "asked for by SHA-256");
    kani::cover!(is_refused, "refused");
}

/// What is decoded later is all that was compared, whatever its cost is.
#[kani::proof]
#[kani::unwind(33)]
#[kani::stub(crate::verified::sha1, crate::verified::proofs::any_sha1)]
#[kani::stub(crate::verified::sha256, crate::verified::proofs::any_sha256)]
#[kani::stub(in_whole, finds_nothing)]
fn the_metadata_that_was_compared_is_decoded() {
    let raw: &[u8] = kani::arbitrary::any_slice_ref_unbounded();
    let (requested, v1, v2) = (kani::any(), kani::any(), kani::any());
    digests_are(raw, v1, v2);

    if let Some(verified) = VerifiedInfo::new(requested, raw) {
        let cost = kani::any();
        let decoded = CheckedInfo {
            requested,
            verified,
            cost,
        }
        .decode();
        let is_read = matches!(decoded, Err(ParseInfoError::Empty));
        mem::forget(decoded);
        assert!(is_read, "it is decoded");
        kani::cover!(raw.len() > 1 << 20, "more than 1 MiB");
    }
}
