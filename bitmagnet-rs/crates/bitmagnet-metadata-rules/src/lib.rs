//! Which metadata the crawler takes, once it has the hash that was asked for.
//!
//! The hash says that a torrent's metadata is the real one. It doesn't say that we want it, or that it can be saved.
//! That is decided here, from a few facts about the metadata. Reading them out of it is not part of this crate.
//!
//! The same bytes have the same hash, so another peer has nothing else to send after a refusal here. [`begin`] says
//! which peer is asked next, and when that is over.
//!
//! The crate has no dependency and is written plainly, so that it can be translated for a proof.

#![cfg_attr(not(test), no_std)]
#![forbid(unsafe_code)]

extern crate alloc;

mod lookup;

pub use lookup::{begin, Asked, Next};

/// A name with fewer bytes is too short.
pub const SHORTEST_NAME: usize = 8;

/// A torrent with fewer bytes is too small.
pub const SMALLEST_TORRENT: u64 = 1024;

/// The size of all files has to fit into its column.
pub const LARGEST_TORRENT: u64 = 0x7fff_ffff_ffff_ffff;

/// The number of files too.
pub const MOST_FILES: usize = 0x7fff_ffff;

/// What the rules ask about metadata.
#[derive(Clone, Copy)]
pub struct Facts {
    /// It is a torrent of the first version. A hybrid is one of both.
    pub has_v1: bool,
    pub has_v2: bool,
    /// The hash that was asked for is its SHA-1, as it is for a torrent of the first version.
    pub is_sha1: bool,
    /// It is the first part of its SHA-256, as it is for the second version.
    pub is_sha256: bool,
    /// How many bytes the name has that is shown.
    pub name: usize,
    /// The name, and each part of each path, is UTF-8 without a zero byte. The database takes no other text.
    pub is_text: bool,
    /// All files together, in bytes.
    pub size: u64,
    pub files: usize,
}

/// Why metadata can't be saved, although we have read it. At least one of these is true, and all that are true are said.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Odd {
    /// A torrent of this version has another hash.
    pub hash: bool,
    pub size: bool,
    pub files: bool,
}

/// Why we don't want a torrent that could be saved. At least one of these is true, and all that are true are said.
///
/// These block a hash for good, so there is one for each check that blocks it in the Go app, and no other.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Unwanted {
    pub name: bool,
    /// All files together are too small.
    pub small: bool,
    pub text: bool,
}

/// How many bytes the files of a torrent have, which keeps all rules. Only [`check`] makes one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Kept {
    size: u64,
}

impl Kept {
    /// All files together.
    #[must_use]
    pub const fn size(self) -> u64 {
        self.size
    }
}

/// Takes the metadata, or says why not.
///
/// What can't be saved is not asked if we want it. So a block never rests on something that we may have read wrongly.
///
/// # Errors
/// If it is of no version that we know, can't be saved, or isn't wanted.
pub const fn check(facts: Facts) -> Result<Kept, Reason> {
    if !is_known(facts) {
        return Err(Reason::Unreadable(Unreadable::Version));
    }
    let odd = Odd {
        hash: !is_its_hash(facts),
        size: facts.size > LARGEST_TORRENT,
        files: facts.files > MOST_FILES,
    };
    if is_odd(odd) {
        return Err(Reason::Odd(odd));
    }
    let unwanted = Unwanted {
        name: facts.name < SHORTEST_NAME,
        small: facts.size < SMALLEST_TORRENT,
        text: !facts.is_text,
    };
    if is_unwanted(unwanted) {
        return Err(Reason::Unwanted(unwanted));
    }
    Ok(Kept { size: facts.size })
}

const fn is_known(facts: Facts) -> bool {
    facts.has_v1 || facts.has_v2
}

const fn is_its_hash(facts: Facts) -> bool {
    (facts.has_v1 && facts.is_sha1) || (facts.has_v2 && facts.is_sha256)
}

const fn is_odd(odd: Odd) -> bool {
    odd.hash || odd.size || odd.files
}

const fn is_unwanted(unwanted: Unwanted) -> bool {
    unwanted.name || unwanted.small || unwanted.text
}

/// Why bytes with the right hash can't be read. These are the labels of a counter too: many of one kind are a sign of a
/// mistake in our parser.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Unreadable {
    Empty,
    Bencode,
    /// Something follows the dictionary.
    Trailing,
    /// A field has another type or value than it can have.
    Field,
    /// It takes more memory than one torrent may ever have here, or far more than it has bytes.
    TooLarge,
    /// It is of a version that we don't know.
    Version,
}

/// Why an attempt to get the metadata of a hash gave nothing to save.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reason {
    /// The peer or the connection. We have no bytes with the hash that was asked for.
    Peer,
    /// The memory for what peers send is full. That says nothing about this peer or this torrent.
    NoRoom,
    /// Too many others wait for the address of this peer, so it was not asked.
    Busy,
    /// The bytes have the hash, and our parser can't read them.
    Unreadable(Unreadable),
    /// We have read them, and what they say can't be saved.
    Odd(Odd),
    /// It could be saved, and we don't want it.
    Unwanted(Unwanted),
}

/// What becomes of the hash.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Then {
    /// Another peer may have what we want.
    AskAnother,
    /// Every other peer has the same bytes, so nobody else is asked. It isn't for good: the mistake may be ours.
    Rest,
    /// Never again.
    Block,
}

/// A new reason has to be answered here, or this doesn't compile.
#[must_use]
pub const fn then(reason: Reason) -> Then {
    match reason {
        Reason::Peer | Reason::NoRoom | Reason::Busy => Then::AskAnother,
        Reason::Unreadable(_) | Reason::Odd(_) => Then::Rest,
        Reason::Unwanted(_) => Then::Block,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const GOOD: Facts = Facts {
        has_v1: true,
        has_v2: false,
        is_sha1: true,
        is_sha256: false,
        name: 8,
        is_text: true,
        size: 1_024,
        files: 1,
    };
    const GOOD_V2: Facts = Facts {
        has_v1: false,
        has_v2: true,
        is_sha1: false,
        is_sha256: true,
        ..GOOD
    };
    const FITS: Odd = Odd {
        hash: false,
        size: false,
        files: false,
    };
    const WANTED: Unwanted = Unwanted {
        name: false,
        small: false,
        text: false,
    };

    #[test]
    fn what_keeps_all_rules_is_taken_with_its_size() {
        let hybrid = Facts {
            has_v1: true,
            ..GOOD_V2
        };
        for facts in [
            GOOD,
            GOOD_V2,
            // A hybrid has two hashes.
            hybrid,
            Facts {
                is_sha1: true,
                is_sha256: false,
                ..hybrid
            },
            Facts {
                name: usize::MAX,
                size: LARGEST_TORRENT,
                files: MOST_FILES,
                ..GOOD
            },
        ] {
            assert_eq!(check(facts).map(Kept::size), Ok(facts.size));
        }
    }

    #[test]
    fn what_cannot_be_saved_is_odd_whatever_else_is_wrong() {
        let hash = Odd { hash: true, ..FITS };
        for (facts, odd) in [
            (
                Facts {
                    is_sha1: false,
                    is_sha256: true,
                    ..GOOD
                },
                hash,
            ),
            (
                Facts {
                    is_sha1: true,
                    is_sha256: false,
                    ..GOOD_V2
                },
                hash,
            ),
            (
                Facts {
                    size: LARGEST_TORRENT + 1,
                    ..GOOD
                },
                Odd { size: true, ..FITS },
            ),
            (
                Facts {
                    files: MOST_FILES + 1,
                    ..GOOD
                },
                Odd {
                    files: true,
                    ..FITS
                },
            ),
            (
                Facts {
                    is_sha1: false,
                    files: usize::MAX,
                    ..GOOD
                },
                Odd {
                    files: true,
                    ..hash
                },
            ),
        ] {
            assert_eq!(check(facts), Err(Reason::Odd(odd)));
            let unwanted = Facts {
                name: 0,
                is_text: false,
                ..facts
            };
            assert_eq!(check(unwanted), Err(Reason::Odd(odd)));
        }
    }

    #[test]
    fn all_reasons_not_to_want_it_are_said() {
        for (facts, unwanted) in [
            (
                Facts { name: 7, ..GOOD },
                Unwanted {
                    name: true,
                    ..WANTED
                },
            ),
            (
                Facts {
                    size: 1_023,
                    ..GOOD
                },
                Unwanted {
                    small: true,
                    ..WANTED
                },
            ),
            (
                Facts {
                    is_text: false,
                    ..GOOD
                },
                Unwanted {
                    text: true,
                    ..WANTED
                },
            ),
            (
                Facts {
                    name: 0,
                    is_text: false,
                    size: 0,
                    ..GOOD
                },
                Unwanted {
                    name: true,
                    small: true,
                    text: true,
                },
            ),
        ] {
            assert_eq!(check(facts), Err(Reason::Unwanted(unwanted)));
        }
    }

    #[test]
    fn an_unknown_version_is_unreadable() {
        let facts = Facts {
            has_v1: false,
            name: 0,
            ..GOOD
        };
        assert_eq!(check(facts), Err(Reason::Unreadable(Unreadable::Version)));
    }

    #[test]
    fn without_metadata_another_peer_is_asked_and_only_what_we_do_not_want_is_blocked() {
        use Unreadable::{Bencode, Empty, Field, TooLarge, Trailing, Version};
        assert_eq!(then(Reason::Peer), Then::AskAnother);
        assert_eq!(then(Reason::NoRoom), Then::AskAnother);
        assert_eq!(then(Reason::Busy), Then::AskAnother);
        for why in [Empty, Bencode, Trailing, Field, TooLarge, Version] {
            assert_eq!(then(Reason::Unreadable(why)), Then::Rest);
        }
        assert_eq!(then(Reason::Odd(Odd { hash: true, ..FITS })), Then::Rest);
        assert_eq!(
            then(Reason::Unwanted(Unwanted {
                name: true,
                ..WANTED
            })),
            Then::Block
        );
    }
}
