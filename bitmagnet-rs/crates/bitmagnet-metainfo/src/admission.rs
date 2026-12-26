//! Which metadata may be saved.
//!
//! The rules are in `bitmagnet-metadata-rules`. Here is what they ask about, read out of the metadata.

use std::ops::Deref;

use bitmagnet_metadata_rules::{check, Facts, Kept, Reason, Unreadable};

use crate::{CheckedInfo, ParseInfoError, ParsedInfo};

/// Metadata that keeps all rules, with the hash that was asked for. Only [`CheckedInfo::admit`] makes one, so whoever
/// has one may save it under this hash.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Admitted {
    info: ParsedInfo,
    requested: [u8; 20],
    kept: Kept,
}

impl Admitted {
    /// The hash that was asked for.
    #[must_use]
    pub const fn info_hash(&self) -> [u8; 20] {
        self.requested
    }

    /// All files together, in bytes.
    #[must_use]
    pub const fn size(&self) -> u64 {
        self.kept.size()
    }
}

impl Deref for Admitted {
    type Target = ParsedInfo;

    fn deref(&self) -> &Self::Target {
        &self.info
    }
}

impl CheckedInfo<'_> {
    /// Decodes it, and asks the rules about it.
    pub fn admit(self) -> Result<Admitted, ParseInfoError> {
        let requested = self.requested;
        let info = self.decode()?;
        let kept = check(facts(requested, &info)).map_err(ParseInfoError::Refused)?;
        Ok(Admitted {
            info,
            requested,
            kept,
        })
    }
}

fn facts(requested: [u8; 20], parsed: &ParsedInfo) -> Facts {
    let info = parsed.info();
    let (files, size) = info.files().fold((0, 0), |(files, size), file| {
        (files + 1, size + file.length)
    });
    Facts {
        has_v1: info.has_v1(),
        has_v2: info.has_v2(),
        is_sha1: parsed.info_hash_v1() == Some(requested),
        is_sha256: parsed
            .info_hash_v2()
            .is_some_and(|hash| hash[..20] == requested),
        name: info.name().len(),
        is_text: info.names().all(is_text),
        size,
        files,
    }
}

fn is_text(name: &[u8]) -> bool {
    std::str::from_utf8(name).is_ok() && !name.contains(&0)
}

impl ParseInfoError {
    /// The same for the rules, which say what becomes of the hash. A new error has to be answered here, or this
    /// doesn't compile.
    #[must_use]
    pub const fn reason(&self) -> Reason {
        Reason::Unreadable(match self {
            Self::WrongHash => return Reason::Peer,
            Self::Refused(reason) => return *reason,
            Self::Bencode(_) => Unreadable::Bencode,
            Self::Empty => Unreadable::Empty,
            Self::TrailingObject => Unreadable::Trailing,
            Self::TooLarge => Unreadable::TooLarge,
            Self::InvalidField { .. }
            | Self::FileWithoutLength
            | Self::FileWithoutPath
            | Self::InvalidLength
            | Self::InvalidPiecesRoot
            | Self::NoPieceLength => Unreadable::Field,
        })
    }
}
