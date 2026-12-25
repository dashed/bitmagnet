//! The names of torrents, and which of them were there already.

use alloc::vec::Vec;

/// The name of a torrent: the hash that the crawler asks for.
pub type Hash = [u8; 20];
/// The whole hash of a version 2.
pub type FullHash = [u8; 32];

/// Names, each once. It looks at all of them for each new one: a batch has at most a thousand.
pub struct Names(Vec<Hash>);

impl Names {
    pub const fn none() -> Self {
        Self(Vec::new())
    }

    /// Whether this name wasn't there yet. From now on it is.
    pub fn is_new(&mut self, name: &Hash) -> bool {
        if self.has(name) {
            return false;
        }
        self.0.push(*name);
        true
    }

    fn has(&self, name: &Hash) -> bool {
        let mut index = 0;
        while index < self.0.len() {
            if is_same(&self.0[index], name) {
                return true;
            }
            index += 1;
        }
        false
    }
}

/// Whether metadata with these hashes is that of the name.
pub fn is_a_name_of(name: &Hash, v1: &Option<Hash>, v2: &Option<FullHash>) -> bool {
    if let Some(v1) = v1 {
        if is_same(v1, name) {
            return true;
        }
    }
    match v2 {
        Some(v2) => begins_with(v2, name),
        None => false,
    }
}

pub(crate) fn is_same(one: &Hash, other: &Hash) -> bool {
    let mut index = 0;
    while index < 20 {
        if one[index] != other[index] {
            return false;
        }
        index += 1;
    }
    true
}

pub(crate) fn is_same_full(one: &FullHash, other: &FullHash) -> bool {
    let mut index = 0;
    while index < 32 {
        if one[index] != other[index] {
            return false;
        }
        index += 1;
    }
    true
}

fn begins_with(full: &FullHash, name: &Hash) -> bool {
    let mut index = 0;
    while index < 20 {
        if full[index] != name[index] {
            return false;
        }
        index += 1;
    }
    true
}
