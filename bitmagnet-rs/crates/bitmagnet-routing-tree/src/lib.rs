//! The routing tree of the DHT: a set of IDs, the rule that says which ID may join it, and a value
//! that belongs to each member.
//!
//! It has no dependencies, no I/O and no clock, so that it can be translated into Lean and proven.
//! `bitmagnet-dht` wraps it with its own type for an ID.

#![forbid(unsafe_code)]
#![cfg_attr(not(test), no_std)]

extern crate alloc;

use alloc::{boxed::Box, vec::Vec};
use core::mem;

/// 20 bytes, first byte first. Bit 0 is the highest bit of the first byte.
pub type Id = [u8; 20];

pub const ROUTING_ID_BITS: usize = 160;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RoutingPutResult {
    Rejected,
    Accepted,
    AlreadyExists,
}

/// The pure 160-bit binary tree used by the Go Kademlia table.
///
/// Storage is an empty/leaf/branch trie over `id XOR origin`. Admission is a
/// separate leading-zero bucket rule, matching the production Go tree rather
/// than imposing a conventional fixed-capacity trie node.
///
/// A value is stored with its ID and nowhere else, so that no second map has to be kept in step.
#[derive(Debug)]
pub struct RoutingTree<V> {
    origin: Id,
    bucket_capacity: usize,
    splitting_enabled: bool,
    root: TrieNode<V>,
    bucket_counts: [usize; ROUTING_ID_BITS],
}

impl<V> RoutingTree<V> {
    #[must_use]
    pub fn new(origin: Id, bucket_capacity: usize, splitting_enabled: bool) -> Self {
        Self {
            origin,
            bucket_capacity,
            splitting_enabled,
            root: TrieNode::Empty,
            bucket_counts: [0; ROUTING_ID_BITS],
        }
    }

    #[must_use]
    pub fn count(&self) -> usize {
        self.root.count()
    }

    #[must_use]
    pub fn contains(&self, id: Id) -> bool {
        self.root.contains(xor(id, self.origin), 0)
    }

    #[must_use]
    pub fn get(&self, id: Id) -> Option<&V> {
        self.root.get(xor(id, self.origin), 0)
    }

    pub fn get_mut(&mut self, id: Id) -> Option<&mut V> {
        self.root.get_mut(xor(id, self.origin), 0)
    }

    /// A member keeps the value that it has. `get_mut` changes it.
    pub fn put(&mut self, id: Id, value: V) -> RoutingPutResult {
        if id == self.origin {
            return RoutingPutResult::Rejected;
        }

        let distance = xor(id, self.origin);
        if self.root.contains(distance, 0) {
            return RoutingPutResult::AlreadyExists;
        }

        let bucket = leading_zeros(distance);
        if self.bucket_counts[bucket] >= self.bucket_capacity
            && (!self.splitting_enabled
                || self.root.count_closer_than_subpath(distance, 0) >= self.bucket_capacity)
        {
            return RoutingPutResult::Rejected;
        }

        self.root.insert_unique(distance, Box::new(value), 0);
        self.bucket_counts[bucket] += 1;
        RoutingPutResult::Accepted
    }

    /// The value of the ID that is no member any more, or nothing if it was none.
    pub fn drop(&mut self, id: Id) -> Option<V> {
        let distance = xor(id, self.origin);
        match self.root.remove(distance, 0) {
            Some(value) => {
                let bucket = leading_zeros(distance);
                self.bucket_counts[bucket] -= 1;
                Some(*value)
            }
            None => None,
        }
    }

    /// All members, in the order of their distance to the origin.
    #[must_use]
    pub fn all(&self) -> Vec<(Id, &V)> {
        self.closest(self.origin, usize::MAX)
    }

    #[must_use]
    pub fn closest(&self, id: Id, limit: usize) -> Vec<(Id, &V)> {
        let mut found = Vec::new();
        self.root
            .closest_to_subpath(xor(id, self.origin), 0, self.origin, limit, &mut found);
        found
    }

    #[cfg(test)]
    fn assert_invariants(&self) {
        use std::collections::BTreeSet;

        let mut leaves = Vec::new();
        let cached_count = self.root.assert_invariants(0, &mut leaves);
        assert_eq!(cached_count, self.count());
        assert_eq!(leaves.len(), self.count());
        assert_eq!(
            leaves.iter().copied().collect::<BTreeSet<_>>().len(),
            leaves.len()
        );

        let mut buckets = [0_usize; ROUTING_ID_BITS];
        for distance in leaves {
            assert_ne!(distance, [0; 20]);
            buckets[leading_zeros(distance)] += 1;
        }
        assert_eq!(buckets, self.bucket_counts);
    }
}

#[derive(Debug)]
enum TrieNode<V> {
    Empty,
    /// The value has a box of its own, as each node is as large as the largest kind of node.
    Leaf(Id, Box<V>),
    Branch {
        children: [Box<TrieNode<V>>; 2],
        counts: [usize; 2],
    },
}

impl<V> TrieNode<V> {
    fn contains(&self, id: Id, depth: usize) -> bool {
        match self {
            Self::Empty => false,
            Self::Leaf(existing, _) => *existing == id,
            Self::Branch { children, .. } => {
                let branch = usize::from(bit(id, depth));
                children[branch].contains(id, depth + 1)
            }
        }
    }

    fn get(&self, id: Id, depth: usize) -> Option<&V> {
        match self {
            Self::Empty => None,
            Self::Leaf(existing, value) => {
                if *existing == id {
                    Some(value)
                } else {
                    None
                }
            }
            Self::Branch { children, .. } => {
                let branch = usize::from(bit(id, depth));
                children[branch].get(id, depth + 1)
            }
        }
    }

    fn get_mut(&mut self, id: Id, depth: usize) -> Option<&mut V> {
        match self {
            Self::Empty => None,
            Self::Leaf(existing, value) => {
                if *existing == id {
                    Some(value)
                } else {
                    None
                }
            }
            Self::Branch { children, .. } => {
                let branch = usize::from(bit(id, depth));
                children[branch].get_mut(id, depth + 1)
            }
        }
    }

    fn insert_unique(&mut self, id: Id, value: Box<V>, depth: usize) {
        match self {
            Self::Empty => *self = Self::Leaf(id, value),
            Self::Leaf(..) => {
                let branch = Self::Branch {
                    children: [Box::new(Self::Empty), Box::new(Self::Empty)],
                    counts: [0, 0],
                };
                if let Self::Leaf(existing, its_value) = mem::replace(self, branch) {
                    self.insert_unique(existing, its_value, depth);
                }
                self.insert_unique(id, value, depth);
            }
            Self::Branch { children, counts } => {
                let branch = usize::from(bit(id, depth));
                children[branch].insert_unique(id, value, depth + 1);
                counts[branch] = children[branch].count();
            }
        }
    }

    #[allow(clippy::question_mark)] // `?` is a call of a trait, which would have to be translated.
    fn remove(&mut self, id: Id, depth: usize) -> Option<Box<V>> {
        match self {
            Self::Empty => None,
            Self::Leaf(existing, _) => {
                if *existing == id {
                    match mem::replace(self, Self::Empty) {
                        Self::Leaf(_, value) => Some(value),
                        _ => None,
                    }
                } else {
                    None
                }
            }
            Self::Branch { children, counts } => {
                let branch = usize::from(bit(id, depth));
                let removed = children[branch].remove(id, depth + 1);
                if removed.is_none() {
                    return None;
                }
                counts[branch] = children[branch].count();
                let total = counts[0] + counts[1];
                if total == 0 {
                    *self = Self::Empty;
                } else if total == 1 {
                    // The child with one member is a leaf, and takes the place of the branch.
                    let only = usize::from(counts[0] == 0);
                    let only = mem::replace(&mut *children[only], Self::Empty);
                    *self = only;
                }
                removed
            }
        }
    }

    fn count(&self) -> usize {
        match self {
            Self::Empty => 0,
            Self::Leaf(..) => 1,
            Self::Branch { counts, .. } => counts[0] + counts[1],
        }
    }

    /// Mirrors Go's recursive predicate exactly. In particular, the leaf case
    /// is intentionally not an ordinary numeric `distance < candidate` test.
    fn count_closer_than_subpath(&self, path: Id, depth: usize) -> usize {
        match self {
            Self::Empty => 0,
            Self::Leaf(id, _) => {
                for index in depth..ROUTING_ID_BITS {
                    if bit(path, index) && !bit(*id, index) {
                        return 0;
                    }
                }
                1
            }
            Self::Branch { children, counts } => {
                let remaining = ROUTING_ID_BITS - depth;
                if remaining == 0 {
                    return 0;
                }
                let branch = usize::from(bit(path, depth));
                if remaining == 1 {
                    return if branch == 0 {
                        counts[0]
                    } else {
                        counts[0] + counts[1]
                    };
                }
                if branch == 0 {
                    children[0].count_closer_than_subpath(path, depth + 1)
                } else {
                    counts[0] + children[1].count_closer_than_subpath(path, depth + 1)
                }
            }
        }
    }

    /// Adds members to `found` until it has `limit`, first those on the side of `path`. In the tree is an
    /// ID's distance to the origin, and in `found` the ID itself.
    fn closest_to_subpath<'a>(
        &'a self,
        path: Id,
        depth: usize,
        origin: Id,
        limit: usize,
        found: &mut Vec<(Id, &'a V)>,
    ) {
        if found.len() >= limit {
            return;
        }
        match self {
            Self::Empty => {}
            Self::Leaf(id, value) => found.push((xor(*id, origin), value)),
            Self::Branch { children, .. } => {
                let branch = usize::from(bit(path, depth));
                children[branch].closest_to_subpath(path, depth + 1, origin, limit, found);
                children[1 - branch].closest_without_path(origin, limit, found);
            }
        }
    }

    fn closest_without_path<'a>(&'a self, origin: Id, limit: usize, found: &mut Vec<(Id, &'a V)>) {
        if found.len() >= limit {
            return;
        }
        match self {
            Self::Empty => {}
            Self::Leaf(id, value) => found.push((xor(*id, origin), value)),
            Self::Branch { children, .. } => {
                children[0].closest_without_path(origin, limit, found);
                children[1].closest_without_path(origin, limit, found);
            }
        }
    }

    #[cfg(test)]
    fn assert_invariants(&self, depth: usize, leaves: &mut Vec<Id>) -> usize {
        match self {
            Self::Empty => 0,
            Self::Leaf(id, _) => {
                assert!(depth <= ROUTING_ID_BITS);
                leaves.push(*id);
                1
            }
            Self::Branch { children, counts } => {
                assert!(depth < ROUTING_ID_BITS);
                let actual = [
                    children[0].assert_invariants(depth + 1, leaves),
                    children[1].assert_invariants(depth + 1, leaves),
                ];
                assert_eq!(*counts, actual, "cached subtree count at depth {depth}");
                assert!(actual[0] + actual[1] >= 2, "empty or singleton branch");
                actual[0] + actual[1]
            }
        }
    }
}

fn xor(left: Id, right: Id) -> Id {
    core::array::from_fn(|index| left[index] ^ right[index])
}

fn bit(id: Id, index: usize) -> bool {
    id[index / 8] & (1 << (7 - index % 8)) != 0
}

fn leading_zeros(id: Id) -> usize {
    for index in 0..ROUTING_ID_BITS {
        if bit(id, index) {
            return index;
        }
    }
    ROUTING_ID_BITS
}

#[cfg(test)]
mod tests {
    use super::*;

    const ZERO: Id = [0; 20];

    fn id(value: &str) -> Id {
        std::array::from_fn(|index| u8::from_str_radix(&value[2 * index..][..2], 16).unwrap())
    }

    /// Something else for each ID.
    fn value_of(id: Id) -> String {
        format!("{id:?}")
    }

    fn ids(found: Vec<(Id, &String)>) -> Vec<Id> {
        assert!(found.iter().all(|(id, value)| value_of(*id) == **value));
        found.into_iter().map(|(id, _)| id).collect()
    }

    #[test]
    fn leaf_split_predicate_preserves_the_go_asymmetry() {
        let zero = ZERO;
        let eight = id("8000000000000000000000000000000000000000");
        let twelve = id("c000000000000000000000000000000000000000");

        let mut forward = RoutingTree::new(zero, 1, true);
        assert_eq!(
            forward.put(eight, value_of(eight)),
            RoutingPutResult::Accepted
        );
        assert_eq!(
            forward.put(twelve, value_of(twelve)),
            RoutingPutResult::Accepted
        );

        let mut reverse = RoutingTree::new(zero, 1, true);
        assert_eq!(
            reverse.put(twelve, value_of(twelve)),
            RoutingPutResult::Accepted
        );
        assert_eq!(
            reverse.put(eight, value_of(eight)),
            RoutingPutResult::Rejected
        );
    }

    #[test]
    fn dropping_to_one_item_compacts_without_changing_closest() {
        let mut tree = RoutingTree::new(ZERO, 80, true);
        let near = id("0000000000000000000000000000000000000001");
        let middle = id("4000000000000000000000000000000000000000");
        let far = id("8000000000000000000000000000000000000000");
        assert_eq!(tree.put(near, value_of(near)), RoutingPutResult::Accepted);
        tree.assert_invariants();
        assert_eq!(
            tree.put(middle, value_of(middle)),
            RoutingPutResult::Accepted
        );
        tree.assert_invariants();
        assert_eq!(tree.put(far, value_of(far)), RoutingPutResult::Accepted);
        tree.assert_invariants();
        assert_eq!(tree.drop(middle), Some(value_of(middle)));
        tree.assert_invariants();
        assert_eq!(tree.drop(far), Some(value_of(far)));
        tree.assert_invariants();
        assert_eq!(ids(tree.closest(ZERO, 80)), vec![near]);
        assert_eq!(tree.drop(near), Some(value_of(near)));
        tree.assert_invariants();
        assert_eq!(tree.count(), 0);
    }

    #[test]
    fn cached_counts_and_bucket_histogram_hold_across_rejections_and_reinsertions() {
        let mut tree = RoutingTree::new(ZERO, 4, true);
        let ids = [
            id("0000000000000000000000000000000000000002"),
            id("0000000000000000000000000000000000000003"),
            id("0000000000000000000000000000000000000004"),
            id("4000000000000000000000000000000000000000"),
            id("8000000000000000000000000000000000000000"),
            id("c000000000000000000000000000000000000000"),
        ];
        for candidate in ids {
            let _ = tree.put(candidate, value_of(candidate));
            tree.assert_invariants();
            let _ = tree.put(candidate, value_of(candidate));
            tree.assert_invariants();
        }
        for candidate in ids.into_iter().rev() {
            assert_eq!(tree.drop(candidate), Some(value_of(candidate)));
            tree.assert_invariants();
            assert_eq!(tree.drop(candidate), None);
            tree.assert_invariants();
            let _ = tree.put(candidate, value_of(candidate));
            tree.assert_invariants();
        }
    }

    #[test]
    fn closest_preserves_go_sibling_traversal_without_preallocation_from_limit() {
        let target = id("5555555555555555555555555555555555555555");
        let values = [
            id("0000000000000000000000000000000000000001"),
            id("4000000000000000000000000000000000000000"),
            id("8000000000000000000000000000000000000000"),
            id("ffffffffffffffffffffffffffffffffffffffff"),
            id("5555555555555555555555555555555555555554"),
        ];
        let mut tree = RoutingTree::new(ZERO, 80, true);
        for value in values.into_iter().rev() {
            assert_eq!(tree.put(value, value_of(value)), RoutingPutResult::Accepted);
        }
        assert_eq!(
            ids(tree.closest(target, usize::MAX)),
            vec![values[4], values[1], values[0], values[2], values[3]]
        );
        tree.assert_invariants();
    }
}
