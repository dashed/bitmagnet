//! The comparison with the hash that was asked for.

use sha1::{Digest as _, Sha1};
use sha2::Sha256;

#[cfg(kani)]
pub(super) mod proofs;

/// Bytes of an info dictionary that have the hash that was asked for. Only [`Self::new`] makes one, and
/// the parser takes nothing else.
#[derive(Clone, Copy, Debug)]
pub(super) struct VerifiedInfo<'a> {
    raw: &'a [u8],
    v1: [u8; 20],
    v2: [u8; 32],
}

impl<'a> VerifiedInfo<'a> {
    /// The DHT has 20 bytes for a hash, so for a torrent of the second version these are the first 20
    /// of its 32.
    pub(super) fn new(requested: [u8; 20], raw: &'a [u8]) -> Option<Self> {
        let v1 = sha1(raw);
        let v2 = sha256(raw);
        (requested == v1 || requested == v2[..20]).then_some(Self { raw, v1, v2 })
    }

    pub(super) fn raw(&self) -> &'a [u8] {
        self.raw
    }

    /// The SHA-1 of these bytes.
    pub(super) fn v1(&self) -> [u8; 20] {
        self.v1
    }

    /// The SHA-256 of these bytes.
    pub(super) fn v2(&self) -> [u8; 32] {
        self.v2
    }
}

fn sha1(raw: &[u8]) -> [u8; 20] {
    Sha1::digest(raw).into()
}

fn sha256(raw: &[u8]) -> [u8; 32] {
    Sha256::digest(raw).into()
}
