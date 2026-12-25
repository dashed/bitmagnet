//! Which metadata the crawler takes, once it has the hash that was asked for.
//!
//! The hash says that a torrent's metadata is the real one. It doesn't say that we want it, or that it can be saved.
//! That is decided here, from a few facts about the metadata. Reading them out of it is not part of this crate.
//!
//! The same bytes have the same hash, so another peer has nothing else to send after a refusal here.
//!
//! The crate has no dependency and is written plainly, with loops over an index, so that it can be translated for a
//! proof.

#![cfg_attr(not(test), no_std)]
#![forbid(unsafe_code)]

/// A name with fewer bytes is too short.
pub const SHORTEST_NAME: usize = 8;

/// A torrent with fewer bytes is too small.
pub const SMALLEST_TORRENT: i64 = 1024;

/// The number of files has to fit into its column.
pub const MOST_FILES: usize = 0x7fff_ffff;

/// What the rules ask about metadata.
#[derive(Clone, Copy)]
pub struct Facts<'a> {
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
    /// The size of the one file, if the first version has no list.
    pub length: i64,
    /// The sizes in the list of the first version.
    pub list: &'a [i64],
    /// The sizes of the files in the tree of the second version.
    pub tree: &'a [i64],
    pub piece_length: i64,
    /// Each file in the tree has no root of its pieces, or one of 32 bytes.
    pub roots_are_whole: bool,
}

/// Why metadata can't be saved, although we have read it. At least one of these is true, and all that are true are said.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Odd {
    /// A torrent of this version has another hash.
    pub hash: bool,
    /// A size is negative, or all of them together are more than a number can say.
    pub sizes: bool,
    pub count: bool,
    pub piece_length: bool,
    pub roots: bool,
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
    size: i64,
}

impl Kept {
    /// All files together.
    #[must_use]
    pub const fn size(self) -> i64 {
        self.size
    }
}

/// Takes the metadata, or says why not.
///
/// What can't be saved is not asked if we want it. So a block never rests on something that we may have read wrongly.
///
/// # Errors
/// If it is of no version that we know, can't be saved, or isn't wanted.
pub fn check(facts: Facts<'_>) -> Result<Kept, Reason> {
    if !is_known(&facts) {
        return Err(Reason::Unreadable(Unreadable::Version));
    }
    let list = sum_of(facts.list);
    let tree = sum_of(facts.tree);
    // A hybrid says all of it twice. The second version counts.
    let (size, count) = if facts.has_v2 {
        (tree, facts.tree.len())
    } else if facts.list.is_empty() {
        (Some(facts.length), 1)
    } else {
        (list, facts.list.len())
    };
    let odd = Odd {
        hash: !is_its_hash(&facts),
        sizes: facts.length < 0 || !matches!((list, tree), (Some(_), Some(_))),
        count: count > MOST_FILES,
        piece_length: facts.has_v2 && facts.piece_length < 1,
        roots: facts.has_v2 && !facts.roots_are_whole,
    };
    let size = match size {
        Some(size) if !is_odd(odd) => size,
        _ => return Err(Reason::Odd(odd)),
    };
    let unwanted = Unwanted {
        name: facts.name < SHORTEST_NAME,
        small: size < SMALLEST_TORRENT,
        text: !facts.is_text,
    };
    if is_unwanted(unwanted) {
        return Err(Reason::Unwanted(unwanted));
    }
    Ok(Kept { size })
}

/// All sizes together. Nothing if one is negative, or if they are too much for a number.
fn sum_of(sizes: &[i64]) -> Option<i64> {
    let mut sum = 0;
    let mut index = 0;
    while index < sizes.len() {
        let size = sizes[index];
        if size < 0 || size > i64::MAX - sum {
            return None;
        }
        sum += size;
        index += 1;
    }
    Some(sum)
}

const fn is_known(facts: &Facts<'_>) -> bool {
    facts.has_v1 || facts.has_v2
}

const fn is_its_hash(facts: &Facts<'_>) -> bool {
    (facts.has_v1 && facts.is_sha1) || (facts.has_v2 && facts.is_sha256)
}

const fn is_odd(odd: Odd) -> bool {
    odd.hash || odd.sizes || odd.count || odd.piece_length || odd.roots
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
    /// The paths of the files are much longer than the metadata.
    Paths,
    /// It is of a version that we don't know.
    Version,
}

/// Why an attempt to get the metadata of a hash gave nothing to save.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reason {
    /// The peer or the connection. We have no bytes with the hash that was asked for.
    Peer,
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
        Reason::Peer => Then::AskAnother,
        Reason::Unreadable(_) | Reason::Odd(_) => Then::Rest,
        Reason::Unwanted(_) => Then::Block,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const GOOD: Facts<'static> = Facts {
        has_v1: true,
        has_v2: false,
        is_sha1: true,
        is_sha256: false,
        name: 8,
        is_text: true,
        length: 0,
        list: &[1_000, 24],
        tree: &[],
        piece_length: 0,
        roots_are_whole: true,
    };
    const GOOD_V2: Facts<'static> = Facts {
        has_v1: false,
        has_v2: true,
        is_sha1: false,
        is_sha256: true,
        list: &[],
        tree: &[0, 1_024],
        piece_length: 1,
        ..GOOD
    };
    const FITS: Odd = Odd {
        hash: false,
        sizes: false,
        count: false,
        piece_length: false,
        roots: false,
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
        for (facts, size) in [
            (GOOD, 1_024),
            (GOOD_V2, 1_024),
            (
                Facts {
                    length: 1_024,
                    list: &[],
                    ..GOOD
                },
                1_024,
            ),
            (
                Facts {
                    list: &[i64::MAX, 0],
                    ..GOOD
                },
                i64::MAX,
            ),
            (
                Facts {
                    name: usize::MAX,
                    ..GOOD
                },
                1_024,
            ),
            // Nothing in the first version needs its piece length, and only the tree has roots.
            (
                Facts {
                    piece_length: -1,
                    roots_are_whole: false,
                    ..GOOD
                },
                1_024,
            ),
            // The list counts, not the one size beside it.
            (Facts { length: 5, ..GOOD }, 1_024),
            // A hybrid has two hashes, and its tree counts.
            (
                Facts {
                    list: &[1],
                    ..hybrid
                },
                1_024,
            ),
            (
                Facts {
                    is_sha1: true,
                    is_sha256: false,
                    ..hybrid
                },
                1_024,
            ),
        ] {
            assert_eq!(check(facts).map(Kept::size), Ok(size));
        }
    }

    #[test]
    fn what_cannot_be_saved_is_odd_whatever_else_is_wrong() {
        let hash = Odd { hash: true, ..FITS };
        let sizes = Odd {
            sizes: true,
            ..FITS
        };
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
                    list: &[2_000, -1],
                    ..GOOD
                },
                sizes,
            ),
            (
                Facts {
                    list: &[i64::MAX, 1],
                    ..GOOD
                },
                sizes,
            ),
            // One that doesn't count is still wrong.
            (Facts { length: -1, ..GOOD }, sizes),
            (
                Facts {
                    list: &[-1],
                    ..GOOD_V2
                },
                sizes,
            ),
            (
                Facts {
                    piece_length: 0,
                    ..GOOD_V2
                },
                Odd {
                    piece_length: true,
                    ..FITS
                },
            ),
            (
                Facts {
                    roots_are_whole: false,
                    ..GOOD_V2
                },
                Odd {
                    roots: true,
                    ..FITS
                },
            ),
            (
                Facts {
                    is_sha1: false,
                    length: -1,
                    ..GOOD
                },
                Odd {
                    sizes: true,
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
        let small = Unwanted {
            small: true,
            ..WANTED
        };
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
                    list: &[1_023],
                    ..GOOD
                },
                small,
            ),
            (Facts { list: &[], ..GOOD }, small),
            (
                Facts {
                    length: 2_000,
                    tree: &[],
                    ..GOOD_V2
                },
                small,
            ),
            (
                Facts {
                    name: 0,
                    is_text: false,
                    list: &[0],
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
    fn only_a_peer_leaves_the_hash_open_and_only_what_we_do_not_want_is_blocked() {
        use Unreadable::{Bencode, Empty, Field, Paths, Trailing, Version};
        assert_eq!(then(Reason::Peer), Then::AskAnother);
        for why in [Empty, Bencode, Trailing, Field, Paths, Version] {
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
