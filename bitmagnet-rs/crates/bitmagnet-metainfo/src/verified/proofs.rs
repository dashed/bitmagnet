//! Proofs about the comparison with the hash that was asked for, run by Kani, for bytes of any length.
//!
//! The digests are not part of them: any 20 and any 32 bytes stand for SHA-1 and SHA-256. What this needs
//! of the real ones is that nobody finds other bytes with the same digest.
//!
//! The expected values are those of the BEPs. BEP 9 says of the metadata: "This part can be validated by
//! the info-hash." BEP 52 says of the 32 bytes of SHA-256: "For some uses as torrent identifier it is
//! truncated to 20 bytes." The DHT is such a use.

use std::ptr;
use std::sync::Mutex;

use super::*;

/// What the digests have to be about, and what they are.
struct Digests {
    start: *const u8,
    length: usize,
    v1: [u8; 20],
    v2: [u8; 32],
}

unsafe impl Send for Digests {}

static DIGESTS: Mutex<Option<Digests>> = Mutex::new(None);

/// From now on the digests of `raw` are these.
pub(crate) fn digests_are(raw: &[u8], v1: [u8; 20], v2: [u8; 32]) {
    *DIGESTS.lock().unwrap() = Some(Digests {
        start: raw.as_ptr(),
        length: raw.len(),
        v1,
        v2,
    });
}

pub(crate) fn any_digests(raw: &[u8]) -> ([u8; 20], [u8; 32]) {
    let digests = DIGESTS.lock().unwrap();
    let digests = digests.as_ref().unwrap();
    assert!(digests.start == raw.as_ptr(), "a digest of the metadata");
    assert!(digests.length == raw.len(), "a digest of all of it");
    (digests.v1, digests.v2)
}

pub(crate) fn any_sha1(raw: &[u8]) -> [u8; 20] {
    any_digests(raw).0
}

pub(crate) fn any_sha256(raw: &[u8]) -> [u8; 32] {
    any_digests(raw).1
}

/// What the BEPs say: one of the two digests is the hash, the longer one with its first 20 bytes.
pub(crate) fn has_the_hash(requested: &[u8; 20], v1: &[u8; 20], v2: &[u8; 32]) -> bool {
    v1 == requested || (0..20).all(|place| v2[place] == requested[place])
}

/// The bytes are taken if and only if they have the hash that was asked for, and unchanged. With them come
/// their own digests, whichever of the two was asked for.
#[kani::proof]
#[kani::unwind(33)]
#[kani::stub(sha1, any_sha1)]
#[kani::stub(sha256, any_sha256)]
fn metadata_is_taken_exactly_if_it_has_the_hash_that_was_asked_for() {
    let raw: &[u8] = kani::arbitrary::any_slice_ref_unbounded();
    let (requested, v1, v2) = (kani::any(), kani::any(), kani::any());
    digests_are(raw, v1, v2);

    let verified = VerifiedInfo::new(requested, raw);

    assert!(
        verified.is_some() == has_the_hash(&requested, &v1, &v2),
        "taken exactly if it has the hash"
    );
    if let Some(verified) = &verified {
        assert!(ptr::eq(verified.raw(), raw), "the same bytes");
        assert!(
            verified.v1() == v1 && verified.v2() == v2,
            "with their own digests"
        );
    }
    kani::cover!(verified.is_some() && v1 == requested, "asked for by SHA-1");
    kani::cover!(
        verified.is_some() && v1 != requested,
        "asked for by SHA-256"
    );
    kani::cover!(verified.is_none(), "refused");
}
