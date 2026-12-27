//! Reads the info dictionary of a torrent, version 1, 2 or both, as peers send it.
//!
//! Nothing in it can be trusted. [`CheckedInfo`] makes sure that the bytes have the hash that was
//! asked for, and says how much memory the info will take. Whoever has room for that asks for an
//! [`Admitted`]: the info, if it keeps the rules for what is saved.
//!
//! The Go app accepts the same ones. Its code is in `internal/protocol/metainfo`.

mod admission;
mod cost;
mod info;
#[cfg(kani)]
mod proofs;
mod short_text;
mod verified;

use std::fmt::Display;

use bendy::decoding::{Decoder, Object};
use thiserror::Error;
use verified::VerifiedInfo;

pub use admission::Admitted;
use bitmagnet_metadata_rules::Reason;
pub use info::{File, Info};
pub use short_text::ShortText;

/// How many lists and dictionaries may be inside each other.
pub const MAX_INFO_NESTING_DEPTH: usize = 64;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MetaVersion {
    V1,
    /// Also if the torrent has the parts of version 1 too.
    V2,
}

impl MetaVersion {
    #[must_use]
    pub const fn as_u8(self) -> u8 {
        match self {
            Self::V1 => 1,
            Self::V2 => 2,
        }
    }
}

/// An info dictionary with each hash that it goes by. Whoever has one has metadata with the hash that was
/// asked for: only [`CheckedInfo`] makes one, after the hash has been compared.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ParsedInfo {
    info: Info,
    info_hash_v1: Option<[u8; 20]>,
    info_hash_v2: Option<[u8; 32]>,
}

impl ParsedInfo {
    #[must_use]
    pub const fn info(&self) -> &Info {
        &self.info
    }

    #[must_use]
    pub const fn meta_version(&self) -> MetaVersion {
        if self.info.has_v2() {
            MetaVersion::V2
        } else {
            MetaVersion::V1
        }
    }

    #[must_use]
    pub const fn info_hash_v1(&self) -> Option<[u8; 20]> {
        self.info_hash_v1
    }

    #[must_use]
    pub const fn info_hash_v2(&self) -> Option<[u8; 32]> {
        self.info_hash_v2
    }
}

/// It is `Copy`, so that it can't have a text of any length from the info. See [`ShortText`].
#[derive(Clone, Copy, Debug, Error, PartialEq, Eq)]
pub enum ParseInfoError {
    #[error("info bytes have wrong hash")]
    WrongHash,
    #[error("invalid bencode: {0}")]
    Bencode(ShortText),
    #[error("empty info bytes")]
    Empty,
    #[error("trailing bencode object after info dictionary")]
    TrailingObject,
    #[error("{field} must be {expected}")]
    InvalidField {
        field: ShortText,
        expected: &'static str,
    },
    #[error("info needs far more room in memory than it has bytes")]
    TooLarge,
    #[error("the entry of a file has no length")]
    FileWithoutLength,
    #[error("the entry of a file has no path")]
    FileWithoutPath,
    #[error("info has a file of a negative size, or too large a size in all")]
    InvalidLength,
    #[error("info has a pieces root of the wrong size")]
    InvalidPiecesRoot,
    #[error("info has no piece length")]
    NoPieceLength,
    /// It could be read, and it breaks a rule.
    #[error("info is not to be saved: {0:?}")]
    Refused(Reason),
}

impl ParseInfoError {
    /// The same error for a field that is inside of another.
    fn inside(self, outer: impl Display) -> Self {
        match self {
            Self::InvalidField { field, expected } => Self::InvalidField {
                field: ShortText::of(format_args!("{outer}{field}")),
                expected,
            },
            other => other,
        }
    }
}

/// The bytes of an info that has the right hash. Nothing of it is decoded yet.
#[derive(Clone, Copy, Debug)]
pub struct CheckedInfo<'a> {
    requested: [u8; 20],
    verified: VerifiedInfo<'a>,
    cost: usize,
}

impl<'a> CheckedInfo<'a> {
    /// `requested` is the hash of version 1, or the first 20 bytes of that of version 2.
    pub fn new(requested: [u8; 20], raw: &'a [u8]) -> Result<Self, ParseInfoError> {
        let verified = VerifiedInfo::new(requested, raw).ok_or(ParseInfoError::WrongHash)?;
        let cost = in_whole(raw, |info| cost::of_info(info, raw.len()))?;
        Ok(Self {
            requested,
            verified,
            cost,
        })
    }

    /// About how much memory the info takes at most, from the time when it is decoded until it is
    /// saved.
    #[must_use]
    pub const fn cost(&self) -> usize {
        self.cost
    }

    pub fn decode(self) -> Result<ParsedInfo, ParseInfoError> {
        let info = in_whole(self.verified.raw(), Info::decode)?;
        let info_hash_v1 = info.has_v1().then(|| self.verified.v1());
        let info_hash_v2 = info.has_v2().then(|| self.verified.v2());
        Ok(ParsedInfo {
            info,
            info_hash_v1,
            info_hash_v2,
        })
    }
}

/// [`CheckedInfo`] for an info that may take as much memory as it wants, up to the limit for its size.
pub fn parse_info_bytes(requested: [u8; 20], raw: &[u8]) -> Result<ParsedInfo, ParseInfoError> {
    CheckedInfo::new(requested, raw)?.decode()
}

/// Reads the only value in `raw`.
fn in_whole<T>(
    raw: &[u8],
    read: impl FnOnce(Object<'_, '_>) -> Result<T, ParseInfoError>,
) -> Result<T, ParseInfoError> {
    let mut decoder = Decoder::new(raw).with_max_depth(MAX_INFO_NESTING_DEPTH);
    let value = decoder
        .next_object()
        .map_err(bencode_error)?
        .ok_or(ParseInfoError::Empty)?;
    let read = read(value)?;
    if decoder.next_object().map_err(bencode_error)?.is_some() {
        return Err(ParseInfoError::TrailingObject);
    }
    Ok(read)
}

fn bencode_error(error: bendy::decoding::Error) -> ParseInfoError {
    ParseInfoError::Bencode(ShortText::of(error))
}

/// Checks a value that is not read. The nesting has a limit in the decoder.
fn skip(value: Object<'_, '_>) -> Result<(), ParseInfoError> {
    match value {
        Object::List(mut list) => {
            while let Some(item) = list.next_object().map_err(bencode_error)? {
                skip(item)?;
            }
        }
        Object::Dict(mut dict) => {
            while let Some((_, item)) = dict.next_pair().map_err(bencode_error)? {
                skip(item)?;
            }
        }
        Object::Integer(digits) => drop(parse_integer(digits)?),
        Object::Bytes(_) => {}
    }
    Ok(())
}

fn parse_integer(digits: &str) -> Result<i64, ParseInfoError> {
    digits
        .parse()
        .map_err(|error: std::num::ParseIntError| ParseInfoError::Bencode(ShortText::of(error)))
}
