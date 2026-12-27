//! Which finds of a batch the crawler saves, and in which chunks their rows and jobs go: the decision
//! alone.
//!
//! This has no metadata, no rows and no database. `bitmagnet-dht-crawler` has those. It shows a
//! [`Batch`] one find after the other, and gets a [`Verdict`] for each, so none is left out without a
//! reason. The rows and jobs of those that are saved go into the chunks that [`chunk()`] says.
//!
//! A torrent of version 2 can have two names: the hash of its version 1, and the first 20 bytes of the
//! hash of its version 2. The crawler may find it under both. Then the name that the database has
//! counts, or else the one that came first.
//!
//! The crate is written plainly, with loops over an index, so that it can be translated into Lean.

#![cfg_attr(not(test), no_std)]
#![forbid(unsafe_code)]

extern crate alloc;

mod chunks;
mod names;
mod stored;
#[cfg(test)]
mod tests;

use alloc::vec::Vec;

pub use chunks::{chunk, Chunk};
pub use names::{is_a_name_of, FullHash, Hash, Names};
pub use stored::Lookup;

/// A torrent as the crawler has found it.
#[derive(Clone, Copy)]
pub struct Found {
    /// The hash that the crawler has asked for.
    pub name: Hash,
    /// The hashes of the metadata that came.
    pub v1: Option<Hash>,
    pub v2: Option<FullHash>,
    /// The name of the torrent with this version 2 in the database, as far as that is known.
    pub stored: Option<Hash>,
}

/// What becomes of a find.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Verdict {
    /// It is saved under the name that it was found with.
    Save,
    /// The database or this batch has the same torrent under another name.
    HasAnotherName,
    /// The batch has had this name before. What came first counts, also if that can't be saved.
    Again,
    /// The metadata is not that of the name.
    WrongMetadata,
}

/// What a batch has had so far.
pub struct Batch {
    names: Names,
    /// Each hash of version 2 with the name that it was found with.
    full: Vec<(FullHash, Hash)>,
}

impl Batch {
    pub const fn empty() -> Self {
        Self {
            names: Names::none(),
            full: Vec::new(),
        }
    }

    /// Takes the next find of the batch.
    pub fn find(&mut self, found: &Found) -> Verdict {
        let is_its_metadata = is_a_name_of(&found.name, &found.v1, &found.v2);
        if is_its_metadata {
            if let Some(v2) = found.v2 {
                if is_another(&found.stored, &found.name) {
                    return Verdict::HasAnotherName;
                }
                if is_another(&self.name_of(&v2), &found.name) {
                    return Verdict::HasAnotherName;
                }
                self.full.push((v2, found.name));
            }
        }
        if !self.names.is_new(&found.name) {
            return Verdict::Again;
        }
        if is_its_metadata {
            Verdict::Save
        } else {
            Verdict::WrongMetadata
        }
    }

    fn name_of(&self, v2: &FullHash) -> Option<Hash> {
        let mut index = 0;
        while index < self.full.len() {
            let (known, name) = &self.full[index];
            if names::is_same_full(known, v2) {
                return Some(*name);
            }
            index += 1;
        }
        None
    }
}

fn is_another(known: &Option<Hash>, name: &Hash) -> bool {
    match known {
        Some(known) => !names::is_same(known, name),
        None => false,
    }
}
