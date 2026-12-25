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

/// Why metadata isn't taken. At least one of these is true. All of them are said, not only the first.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Broken {
    /// A torrent of this version has another hash, and is found there.
    pub hash: bool,
    pub name: bool,
    pub text: bool,
    /// A size is negative, or all of them together are more than a number can say.
    pub sizes: bool,
    /// All files together are too small. If a size is broken, nobody knows.
    pub small: bool,
    pub count: bool,
    pub piece_length: bool,
    pub roots: bool,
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
/// # Errors
/// If it is of no version that we know, or breaks a rule.
pub fn check(facts: Facts) -> Result<Kept, Reason> {
    if !facts.has_v1 && !facts.has_v2 {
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
    let broken = Broken {
        hash: !is_its_hash(&facts),
        name: facts.name < SHORTEST_NAME,
        text: !facts.is_text,
        sizes: facts.length < 0 || is_none(list) || is_none(tree),
        small: is_small(size),
        count: count > MOST_FILES,
        piece_length: facts.has_v2 && facts.piece_length < 1,
        roots: facts.has_v2 && !facts.roots_are_whole,
    };
    match size {
        Some(size) if !is_any(broken) => Ok(Kept { size }),
        _ => Err(Reason::Breaks(broken)),
    }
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

const fn is_its_hash(facts: &Facts) -> bool {
    (facts.has_v1 && facts.is_sha1) || (facts.has_v2 && facts.is_sha256)
}

const fn is_none(sum: Option<i64>) -> bool {
    match sum {
        Some(_) => false,
        None => true,
    }
}

const fn is_small(size: Option<i64>) -> bool {
    match size {
        Some(size) => size < SMALLEST_TORRENT,
        None => false,
    }
}

const fn is_any(broken: Broken) -> bool {
    broken.hash
        || broken.name
        || broken.text
        || broken.sizes
        || broken.small
        || broken.count
        || broken.piece_length
        || broken.roots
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
    /// The bytes have the hash, and what we read breaks a rule.
    Breaks(Broken),
}

/// What becomes of the hash.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Then {
    /// Another peer may have what we want.
    AskAnother,
    /// Every other peer has the same bytes, so nobody else is asked. It isn't for good: a later parser may read them.
    Rest,
    /// Never again.
    Block,
}

/// A new reason has to be answered here, or this doesn't compile.
#[must_use]
pub const fn then(reason: Reason) -> Then {
    match reason {
        Reason::Peer => Then::AskAnother,
        Reason::Unreadable(_) => Then::Rest,
        Reason::Breaks(_) => Then::Block,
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
    const NOTHING: Broken = Broken {
        hash: false,
        name: false,
        text: false,
        sizes: false,
        small: false,
        count: false,
        piece_length: false,
        roots: false,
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
    fn each_broken_rule_is_said_and_no_other() {
        let hash = Broken {
            hash: true,
            ..NOTHING
        };
        let small = Broken {
            small: true,
            ..NOTHING
        };
        let sizes = Broken {
            sizes: true,
            ..NOTHING
        };
        for (facts, broken) in [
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
                Facts { name: 7, ..GOOD },
                Broken {
                    name: true,
                    ..NOTHING
                },
            ),
            (
                Facts {
                    is_text: false,
                    ..GOOD
                },
                Broken {
                    text: true,
                    ..NOTHING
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
                Broken {
                    piece_length: true,
                    ..NOTHING
                },
            ),
            (
                Facts {
                    roots_are_whole: false,
                    ..GOOD_V2
                },
                Broken {
                    roots: true,
                    ..NOTHING
                },
            ),
            (
                Facts {
                    name: 0,
                    is_text: false,
                    list: &[0],
                    ..GOOD
                },
                Broken {
                    name: true,
                    text: true,
                    small: true,
                    ..NOTHING
                },
            ),
        ] {
            assert_eq!(check(facts), Err(Reason::Breaks(broken)));
        }
    }

    #[test]
    fn an_unknown_version_is_not_a_broken_rule() {
        let facts = Facts {
            has_v1: false,
            name: 0,
            ..GOOD
        };
        assert_eq!(check(facts), Err(Reason::Unreadable(Unreadable::Version)));
    }

    #[test]
    fn only_a_peer_that_failed_leaves_the_hash_open_and_only_a_rule_blocks_it() {
        use Unreadable::{Bencode, Empty, Field, Paths, Trailing, Version};
        assert_eq!(then(Reason::Peer), Then::AskAnother);
        for why in [Empty, Bencode, Trailing, Field, Paths, Version] {
            assert_eq!(then(Reason::Unreadable(why)), Then::Rest);
        }
        let broken = Broken {
            name: true,
            ..NOTHING
        };
        assert_eq!(then(Reason::Breaks(broken)), Then::Block);
    }
}
