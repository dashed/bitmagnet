//! Which torrents a transaction may write, because they are still what was read.
//!
//! A torrent is classified from rows that were read earlier, and by the time its classification is
//! written, somebody may have written the torrent. So a transaction locks the rows, reads their
//! versions again and asks here ([`Rounds::after`]). If all torrents that it asked for are unchanged
//! or gone, it keeps its locks and writes. Otherwise it gives all of them back, so that nobody has to
//! wait for a torrent that is left alone, and asks again for those that were unchanged.
//!
//! What is proven about it is in `bitmagnet-proofs/Unchanged`. The crate has no dependency and is
//! written plainly, with loops over an index, so that it can be translated for that.
//!
//! **What this doesn't know.** It believes what the transaction says that it locked and read. That
//! nobody can write a locked row, and what PostgreSQL shows to whom, is up to the statements.

/// The info hash of a torrent.
pub type Hash = [u8; 20];

/// Which committed rows a torrent was classified from: its own, its hint's and those of its
/// contents, as text. Two are the same only if each part is.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Version {
    torrent: Vec<u8>,
    hint: Vec<u8>,
    contents: Vec<u8>,
}

/// What the locks are for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Hold {
    /// To write the torrent's contents. The hint isn't locked, so a crawler can add one.
    Save,
    /// To delete the torrent. All of its rows that are compared are locked.
    Delete,
}

/// What became of the torrents. Each one is in one of the lists.
#[derive(Debug, PartialEq, Eq)]
pub struct Held {
    /// The transaction holds these, and they are what was read.
    pub unchanged: Vec<Hash>,
    /// Somebody has written these since they were read, or is writing them now.
    pub changed: Vec<Hash>,
    /// These are no longer there.
    pub gone: Vec<Hash>,
}

/// The torrents about which nothing is decided yet, and what is known of the others.
pub struct Rounds {
    /// Each torrent once.
    read: Vec<(Hash, Version)>,
    hold: Hold,
    /// The places in `read` of those that nothing is decided about.
    left: Vec<usize>,
    changed: Vec<Hash>,
    gone: Vec<Hash>,
}

/// What the transaction does with its locks.
pub enum Next {
    /// It keeps them, and can write.
    Keep(Held),
    /// It gives them back. There are fewer torrents to ask for now.
    GiveBack(Rounds),
}

/// What a torrent is now, beside what was read.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Found {
    Unchanged,
    Changed,
    Gone,
}

impl Version {
    #[must_use]
    pub const fn new(torrent: Vec<u8>, hint: Vec<u8>, contents: Vec<u8>) -> Self {
        Self {
            torrent,
            hint,
            contents,
        }
    }
}

impl Rounds {
    /// Nothing is decided about any of these torrents. If one is there twice, the first counts.
    #[must_use]
    pub fn new(all: Vec<(Hash, Version)>, hold: Hold) -> Self {
        let mut left = Vec::new();
        let mut index = 0;
        while index < all.len() {
            if find(&all, &all[index].0) == index {
                left.push(index);
            }
            index += 1;
        }
        Self {
            read: all,
            hold,
            left,
            changed: Vec::new(),
            gone: Vec::new(),
        }
    }

    /// The torrents to lock and to read next. If there are none, it is over, and there is nothing to
    /// write.
    #[must_use]
    pub fn asks(&self) -> Vec<Hash> {
        named(&self.read, &self.left, Vec::new())
    }

    /// What follows once the transaction has locked what it could and has read the versions again.
    /// `locked` has the versions of the rows that it holds, and `current` those of the torrents that
    /// are there. One that somebody else has locked is missing in `locked`, or a part of it is.
    #[must_use]
    pub fn after(self, locked: &[(Hash, Version)], current: &[(Hash, Version)]) -> Next {
        let unchanged = self.places(Found::Unchanged, locked, current);
        let changed = self.places(Found::Changed, locked, current);
        let gone = self.places(Found::Gone, locked, current);
        let gone = named(&self.read, &gone, self.gone);
        if changed.is_empty() {
            return Next::Keep(Held {
                unchanged: named(&self.read, &unchanged, Vec::new()),
                changed: self.changed,
                gone,
            });
        }
        let changed = named(&self.read, &changed, self.changed);
        Next::GiveBack(Self {
            read: self.read,
            hold: self.hold,
            left: unchanged,
            changed,
            gone,
        })
    }

    /// The places of the torrents of which this is true.
    fn places(
        &self,
        what: Found,
        locked: &[(Hash, Version)],
        current: &[(Hash, Version)],
    ) -> Vec<usize> {
        let mut places = Vec::new();
        let mut index = 0;
        while index < self.left.len() {
            let place = self.left[index];
            if found(&self.read[place], self.hold, locked, current) == what {
                places.push(place);
            }
            index += 1;
        }
        places
    }

    /// The end, if there was nothing left to ask for.
    #[must_use]
    pub fn none_left(self) -> Held {
        Held {
            unchanged: Vec::new(),
            changed: self.changed,
            gone: self.gone,
        }
    }
}

fn find(all: &[(Hash, Version)], hash: &Hash) -> usize {
    let mut index = 0;
    while index < all.len() {
        if is_same_hash(&all[index].0, hash) {
            return index;
        }
        index += 1;
    }
    index
}

/// What is true of one torrent now.
fn found(
    read: &(Hash, Version),
    hold: Hold,
    locked: &[(Hash, Version)],
    current: &[(Hash, Version)],
) -> Found {
    let now = find(current, &read.0);
    if now == current.len() {
        return Found::Gone;
    }
    let place = find(locked, &read.0);
    if place == locked.len() {
        return Found::Changed;
    }
    let now = &current[now].1;
    if is_same(now, &read.1) && is_locked(&locked[place].1, now, hold) {
        Found::Unchanged
    } else {
        Found::Changed
    }
}

/// Whether what is locked is all that has to be.
fn is_locked(locked: &Version, now: &Version, hold: Hold) -> bool {
    match hold {
        Hold::Save => {
            is_same_text(&locked.torrent, &now.torrent)
                && is_same_text(&locked.contents, &now.contents)
        }
        Hold::Delete => is_same(locked, now),
    }
}

/// `list`, and after that the torrents at these places.
fn named(read: &[(Hash, Version)], places: &[usize], mut list: Vec<Hash>) -> Vec<Hash> {
    let mut index = 0;
    while index < places.len() {
        list.push(read[places[index]].0);
        index += 1;
    }
    list
}

fn is_same(one: &Version, other: &Version) -> bool {
    is_same_text(&one.torrent, &other.torrent)
        && is_same_text(&one.hint, &other.hint)
        && is_same_text(&one.contents, &other.contents)
}

fn is_same_hash(one: &Hash, other: &Hash) -> bool {
    let mut index = 0;
    while index < 20 {
        if one[index] != other[index] {
            return false;
        }
        index += 1;
    }
    true
}

fn is_same_text(one: &[u8], other: &[u8]) -> bool {
    if one.len() != other.len() {
        return false;
    }
    let mut index = 0;
    while index < one.len() {
        if one[index] != other[index] {
            return false;
        }
        index += 1;
    }
    true
}
