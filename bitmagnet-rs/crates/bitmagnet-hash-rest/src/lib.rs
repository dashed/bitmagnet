//! Whether an info hash rests before it is looked up again.
//!
//! Nodes name the same hashes again and again, also those that weren't found. So a hash
//! rests after a failed lookup: one hour, then two, then four, and never longer than six.
//! [`known`] says whether it does, and [`ended`] is the only one that changes what is
//! remembered. Naming a hash again changes nothing.
//!
//! The memory has a fixed size. Whoever keeps it divides it into buckets, and passes the
//! one that belongs to the hash. If a bucket is full, the entry whose rest ends first makes
//! room for another, and that hash is only looked up sooner.
//!
//! There is no clock in here: `now` is a number of minutes from any beginning, and it must
//! not go back. What is proven about this crate is in `bitmagnet-proofs/HashRest`. It has
//! no dependency and is written plainly, with loops over an index, so that it can be
//! translated for that.
//!
//! **What this doesn't know.** Two hashes with the same [`Key`] are one to it. It says
//! nothing about how many lookups are saved, or whether these times are good ones.

#![cfg_attr(not(test), no_std)]
#![forbid(unsafe_code)]

/// The most minutes that a hash rests, from the end of the lookup that is the reason.
const LONGEST: u64 = 360;

/// How many failures are told apart. This many stands for more of them, too.
const MOST_FAILURES: u64 = 4;

/// For a hash that is not to blame: too many others waited to ask its peers. They still
/// would if it were looked up again at once.
const AFTER_BUSY: u64 = 10;

/// Which hashes rest.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Which {
    /// None. But failures are remembered, so that they can be counted.
    Count,
    /// To find out what it brings: a quarter as in `All`, another as in `AllByAddress`,
    /// and one half doesn't rest.
    Half,
    /// All, whoever names them.
    All,
    /// All, but only for the address that has named them.
    AllByAddress,
}

/// How a hash rests.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Group {
    /// Never.
    AsBefore,
    /// For everybody.
    ByHash,
    /// Only for the address that has named it. Another one may know more about it.
    ByAddress,
}

/// The group of a hash. It only looks at the last two bits: a node is near the hashes that it
/// names, so they have similar first bits.
#[must_use]
pub fn group_of(which: Which, hash: &[u8; 20]) -> Group {
    let last = hash[19] % 4;
    match which {
        Which::Count => Group::AsBefore,
        Which::Half => {
            if last == 0 {
                Group::ByHash
            } else if last == 2 {
                Group::ByAddress
            } else {
                Group::AsBefore
            }
        }
        Which::All => Group::ByHash,
        Which::AllByAddress => Group::ByAddress,
    }
}

/// How a lookup ends.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum End {
    /// A peer had the metadata.
    Found,
    /// No peer is known, or none of them had it, or the time was up.
    Failed,
    /// A peer had it, with the right hash, but it can't be read. All others have the same.
    Unreadable,
    /// Too many others waited to ask its peers.
    Busy,
    /// The node that has named the hash didn't answer.
    NoAnswer,
    /// There was no memory for what the peers sent.
    NoRoom,
}

/// What is remembered of a hash.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Known {
    /// How many of its lookups have failed. 4 stands for more, too.
    pub failures: u64,
    /// Whether it isn't looked up now.
    pub rests: bool,
}

/// What the end of a lookup changes.
#[derive(Clone, Copy)]
enum Change {
    Nothing,
    Forget,
    /// It rests from now on for so many minutes.
    Rest {
        minutes: u64,
        failures: u64,
    },
}

/// The rule. If the hash rests already, this lookup began before that, and only a find counts.
const fn change(before: Known, end: End) -> Change {
    match end {
        End::Found => Change::Forget,
        End::NoAnswer | End::NoRoom => Change::Nothing,
        End::Failed => {
            if before.rests {
                Change::Nothing
            } else {
                after_failures(before.failures)
            }
        }
        End::Unreadable => {
            if before.rests {
                Change::Nothing
            } else {
                Change::Rest {
                    minutes: LONGEST,
                    failures: MOST_FAILURES,
                }
            }
        }
        End::Busy => {
            if before.rests {
                Change::Nothing
            } else {
                Change::Rest {
                    minutes: AFTER_BUSY,
                    failures: before.failures,
                }
            }
        }
    }
}

/// For one more failure after so many others.
const fn after_failures(before: u64) -> Change {
    if before == 0 {
        Change::Rest {
            minutes: 60,
            failures: 1,
        }
    } else if before == 1 {
        Change::Rest {
            minutes: 120,
            failures: 2,
        }
    } else if before == 2 {
        Change::Rest {
            minutes: 240,
            failures: 3,
        }
    } else {
        Change::Rest {
            minutes: LONGEST,
            failures: MOST_FAILURES,
        }
    }
}

/// What tells a hash from others.
#[derive(Clone, Copy, Debug)]
pub struct Key {
    pub group: Group,
    /// Made from the hash with a secret key that nobody else knows, and from the address as
    /// well in [`Group::ByAddress`]. Otherwise somebody could look for a hash that makes
    /// another one rest. Only the first 41 bits count here. The others may choose the bucket.
    pub mark: u64,
}

/// What is remembered of one hash, or nothing.
///
/// From the first bit on: 41 of the mark, 20 for the minute in which the rest ends, and 3
/// for the failures and one more. So nothing that is remembered looks like [`Entry::FREE`].
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Entry {
    bits: u64,
}

/// One more than the largest number of the last 3 bits.
const FAILURES: u64 = 8;

/// The minutes begin again after so many, which is almost two years. As a number it takes 20 bits.
const MINUTES: u64 = 1_048_576;

/// What a mark is divided by, to have the first 41 bits.
const REST_OF_MARK: u64 = FAILURES * MINUTES;

impl Entry {
    /// Nobody uses it.
    pub const FREE: Self = Self { bits: 0 };

    const fn new(print: u64, now: u64, minutes: u64, failures: u64) -> Self {
        let ends = (now % MINUTES + minutes) % MINUTES;
        Self {
            bits: (print * MINUTES + ends) * FAILURES + failures + 1,
        }
    }

    const fn is_free(self) -> bool {
        self.bits == 0
    }

    const fn print(self) -> u64 {
        self.bits / REST_OF_MARK
    }

    const fn failures(self) -> u64 {
        self.bits % FAILURES - 1
    }

    /// Larger the later its rest ends or has ended, and more than [`OVER`] if it goes on.
    const fn ends(self, now: u64) -> u64 {
        let ends = self.bits / FAILURES % MINUTES;
        (ends + MINUTES - now % MINUTES + OVER) % MINUTES
    }
}

/// [`Entry::ends`] of a rest that ends now.
const OVER: u64 = MINUTES - 1 - LONGEST;

/// Whether the hash rests, and how often its lookup has failed.
#[must_use]
pub fn known(bucket: &[Entry], key: Key, now: u64) -> Known {
    let at = place_of(bucket, key.mark / REST_OF_MARK);
    if at < bucket.len() {
        Known {
            failures: bucket[at].failures(),
            rests: may_rest(key.group) && bucket[at].ends(now) > OVER,
        }
    } else {
        Known {
            failures: 0,
            rests: false,
        }
    }
}

/// A lookup of the hash has ended.
pub fn ended(bucket: &mut [Entry], key: Key, now: u64, end: End) {
    let print = key.mark / REST_OF_MARK;
    let at = place_of(bucket, print);
    match change(known(bucket, key, now), end) {
        Change::Nothing => {}
        Change::Forget => put(bucket, at, Entry::FREE),
        Change::Rest { minutes, failures } => {
            let at = if at < bucket.len() {
                at
            } else {
                room(bucket, now)
            };
            put(bucket, at, Entry::new(print, now, minutes, failures));
        }
    }
}

const fn may_rest(group: Group) -> bool {
    match group {
        Group::AsBefore => false,
        Group::ByHash | Group::ByAddress => true,
    }
}

/// Where the entry with this print is, or the length if there is none.
fn place_of(bucket: &[Entry], print: u64) -> usize {
    let mut at = 0;
    while at < bucket.len() && (bucket[at].is_free() || bucket[at].print() != print) {
        at += 1;
    }
    at
}

/// The place of a new entry: a free one, or that of the rest which ends first.
fn room(bucket: &[Entry], now: u64) -> usize {
    let mut best = 0;
    let mut at = 1;
    while at < bucket.len() {
        if leaves_before(bucket[at], bucket[best], now) {
            best = at;
        }
        at += 1;
    }
    best
}

const fn leaves_before(one: Entry, other: Entry, now: u64) -> bool {
    if other.is_free() {
        false
    } else if one.is_free() {
        true
    } else {
        one.ends(now) < other.ends(now)
    }
}

fn put(bucket: &mut [Entry], at: usize, entry: Entry) {
    if at < bucket.len() {
        bucket[at] = entry;
    }
}

#[cfg(test)]
mod tests;
