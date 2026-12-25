//! The tree against `bitmagnet-proofs/RoutingTree/Spec.lean`, written out in Rust: a set of IDs with a value
//! for each, the rule that says which one may join it, and the order of `closest`.
//!
//! The proofs say more than this test, and are about every history. It is here for the bugs of
//! `planted/routing-tree.toml`: a proof also stops at right code that is written in another way, and here
//! each of them gives a wrong answer.

use std::collections::{BTreeMap, BTreeSet};

use bitmagnet_routing_tree::{RoutingPutResult, RoutingTree};

type Id = [u8; 20];

/// Numbers that are the same in each run, so that a planted bug always shows at the same step.
struct Numbers(u64);

impl Numbers {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0.wrapping_mul(0x2545_F491_4F6C_DD1D) >> 16
    }

    fn below(&mut self, end: usize) -> usize {
        (self.next() % end as u64) as usize
    }

    fn pick<T: Copy>(&mut self, from: &[T]) -> T {
        from[self.below(from.len())]
    }

    fn byte(&mut self) -> u8 {
        self.next().to_le_bytes()[0]
    }

    /// Any ID, or one of the few that a shape has, so that they meet in the tree.
    fn id(&mut self, shape: usize) -> Id {
        let mut id = [0; 20];
        match shape {
            0 => id.fill_with(|| self.byte()),
            1 => id[0] = self.byte() & 0xfc,
            2 => id[19] = self.byte() & 0x1f,
            _ => {
                for _ in 0..=self.below(2) {
                    let bit = self.below(160);
                    id[bit / 8] |= 128 >> (bit % 8);
                }
            }
        }
        id
    }
}

fn xor(one: Id, other: Id) -> Id {
    std::array::from_fn(|byte| one[byte] ^ other[byte])
}

/// How many bits the two have in common before the first that differs.
fn shared(one: Id, other: Id) -> u32 {
    let mut bits = 0;
    for byte in xor(one, other) {
        bits += byte.leading_zeros();
        if byte != 0 {
            break;
        }
    }
    bits
}

struct Specification {
    origin: Id,
    capacity: usize,
    splitting: bool,
    members: BTreeMap<Id, u64>,
}

impl Specification {
    /// How many members count as closer to the origin. The one with which the ID would share a leaf is
    /// compared bit by bit, as Go does it.
    fn closer(&self, id: Id) -> usize {
        let distance = xor(id, self.origin);
        let is_closer = |member: &Id| {
            let of_member = xor(*member, self.origin);
            let is_alone = |other: &Id| other == member || shared(*other, id) < shared(*member, id);
            if self.members.keys().all(is_alone) {
                (0..20).all(|byte| distance[byte] & of_member[byte] == distance[byte])
            } else {
                of_member < distance
            }
        };
        self.members
            .keys()
            .filter(|member| is_closer(member))
            .count()
    }

    /// Whether the bucket of the ID has room, and whether the ID may join.
    fn has_room(&self, id: Id) -> (bool, bool) {
        let bucket = shared(id, self.origin);
        let in_bucket = |member: &&Id| shared(**member, self.origin) == bucket;
        let bucket_has_room = self.members.keys().filter(in_bucket).count() < self.capacity;
        let may_join = bucket_has_room || self.splitting && self.closer(id) < self.capacity;
        (bucket_has_room, may_join)
    }

    fn closest(&self, target: Id, limit: usize) -> Vec<(Id, &u64)> {
        let mut closest: Vec<_> = self
            .members
            .iter()
            .map(|(id, value)| (*id, value))
            .collect();
        closest.sort_by_key(|(id, _)| (u32::MAX - shared(*id, target), xor(*id, self.origin)));
        closest.truncate(limit);
        closest
    }
}

/// One call of the tree. What went well, or which theorem of `Promises.lean` is wrong about the answer.
fn step(
    tree: &mut RoutingTree<u64>,
    of: &mut Specification,
    numbers: &mut Numbers,
    id: Id,
) -> Result<&'static str, &'static str> {
    let kind = match numbers.below(5) {
        0 | 1 => {
            let is_member = of.members.contains_key(&id);
            let (bucket_has_room, may_join) = of.has_room(id);
            let is_new = id != of.origin && !is_member;
            // A member keeps the value that it has.
            let value = numbers.next();
            let put = tree.put(id, value);
            if id == of.origin && put != RoutingPutResult::Rejected {
                return Err("origin_never_gets_in");
            }
            if id != of.origin && is_member != (put == RoutingPutResult::AlreadyExists) {
                return Err("put_adds_or_changes_nothing");
            }
            let accepted = put == RoutingPutResult::Accepted;
            if is_new && bucket_has_room && !accepted {
                return Err("gets_in_while_there_is_room");
            }
            if accepted != (is_new && may_join) {
                return Err("admission_rule");
            }
            if accepted {
                of.members.insert(id, value);
            }
            match put {
                RoutingPutResult::Accepted => "accepted",
                RoutingPutResult::Rejected => "rejected",
                RoutingPutResult::AlreadyExists => "there already",
            }
        }
        2 => {
            let expected = of.members.remove(&id);
            if tree.drop(id) != expected {
                return Err("drop_removes_exactly");
            }
            if expected.is_some() {
                "dropped"
            } else {
                "nothing to drop"
            }
        }
        3 => {
            let value = numbers.next();
            let (there, expected) = (tree.get_mut(id), of.members.get_mut(&id));
            if there.is_some() != expected.is_some() {
                return Err("get_mut_changes_one_value");
            }
            if let (Some(there), Some(expected)) = (there, expected) {
                (*there, *expected) = (value, value);
                "changed"
            } else {
                "nothing to change"
            }
        }
        _ => {
            let limit = numbers.pick(&[0, 1, 3, 8, usize::MAX]);
            let (closest, expected) = (tree.closest(id, limit), of.closest(id, limit));
            let distinct: BTreeSet<Id> = closest.iter().map(|(id, _)| *id).collect();
            if distinct.len() != closest.len()
                || closest.len() != expected.len()
                || !distinct.iter().all(|id| of.members.contains_key(id))
            {
                return Err("closest_is_distinct_members");
            }
            if closest != expected {
                return Err("closest_is_the_first");
            }
            "closest"
        }
    };
    if tree.count() != of.members.len() {
        return Err("count_is_true");
    }
    if tree.contains(id) != of.members.contains_key(&id)
        || !of.members.keys().all(|member| tree.contains(*member))
    {
        return Err("contains_is_membership");
    }
    if tree.get(id) != of.members.get(&id)
        || !of
            .members
            .iter()
            .all(|(member, value)| tree.get(*member) == Some(value))
    {
        return Err("get_is_the_value");
    }
    if tree.all() != of.closest(of.origin, usize::MAX) {
        return Err("all_is_every_member");
    }
    Ok(kind)
}

#[test]
fn each_answer_is_that_of_the_specification() {
    let mut numbers = Numbers(0x9E37_79B9_7F4A_7C15);
    let mut kinds = BTreeMap::new();
    for history in 0..5_000 {
        let shape = numbers.below(4);
        let origin = if numbers.below(3) == 0 {
            [0; 20]
        } else {
            numbers.id(shape)
        };
        let mut of = Specification {
            origin,
            capacity: numbers.pick(&[0, 1, 2, 4, 8, usize::MAX]),
            splitting: numbers.below(2) == 0,
            members: BTreeMap::new(),
        };
        let mut tree = RoutingTree::new(origin, of.capacity, of.splitting);
        for call in 1..=numbers.below(120) {
            // Near the origin the buckets are small, so half of the IDs are given by their distance to it.
            let id = match (numbers.below(40), numbers.id(shape)) {
                (0, _) => origin,
                (1..=20, distance) => xor(distance, origin),
                (_, id) => id,
            };
            match step(&mut tree, &mut of, &mut numbers, id) {
                Ok(kind) => *kinds.entry(kind).or_insert(0) += 1,
                Err(promise) => panic!("not as {promise} says, in history {history}, call {call}"),
            }
        }
    }
    // Each kind of answer has to come up, or the comparison would say little about it.
    for kind in [
        "accepted",
        "rejected",
        "there already",
        "dropped",
        "nothing to drop",
        "changed",
        "nothing to change",
        "closest",
    ] {
        assert!(kinds.get(kind) > Some(&1_000), "{kind}: {kinds:?}");
    }
}
