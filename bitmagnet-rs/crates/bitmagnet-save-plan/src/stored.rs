//! Which stored name counts for each v2 hash of one lookup.

use alloc::vec::Vec;

use crate::{names, FullHash, Hash};

/// One lookup in progress. A row outside this lookup costs the whole answer.
pub struct Lookup(Vec<(FullHash, Option<Hash>)>);

impl Lookup {
    /// The caller asks for each full hash once, in order.
    pub fn new(asked: &[FullHash]) -> Self {
        let mut slots = Vec::with_capacity(asked.len());
        let mut i = 0;
        while i < asked.len() {
            slots.push((asked[i], None));
            i += 1;
        }
        Self(slots)
    }

    /// The caller has searched for this hash in the question. Check that position before
    /// considering the name. On refusal none of the names so far can be used.
    pub fn with_row(mut self, at: Option<usize>, full: &FullHash, name: &Hash) -> Option<Self> {
        let i = match at {
            Some(i) if i < self.0.len() => i,
            _ => return None,
        };
        if !names::is_same_full(&self.0[i].0, full) {
            return None;
        }
        if let Some(known) = self.0[i].1 {
            if !smaller(name, &known) {
                return Some(self);
            }
        }
        self.0[i].1 = Some(*name);
        Some(self)
    }

    /// The least name that came for each full hash, in the order of the question.
    pub fn names(self) -> Vec<(FullHash, Option<Hash>)> {
        self.0
    }
}

// As for the crawler's InfoHash. The first byte that differs decides.
fn smaller(one: &Hash, other: &Hash) -> bool {
    let mut i = 0;
    while i < 20 {
        if one[i] != other[i] {
            return one[i] < other[i];
        }
        i += 1;
    }
    false
}
