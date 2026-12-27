use std::collections::{BTreeMap, BTreeSet};

use super::*;

/// The rule once more, with maps and sets.
#[derive(Default)]
struct WithMaps {
    batch_v2: BTreeMap<FullHash, Hash>,
    primary_seen: BTreeSet<Hash>,
}

impl WithMaps {
    fn find(&mut self, found: &Found) -> Verdict {
        let primary = found.name;
        let valid = found.v1 == Some(primary) || found.v2.is_some_and(|v2| v2[..20] == primary);
        if valid {
            if let Some(v2) = found.v2 {
                if found.stored.is_some_and(|stored| stored != primary)
                    || self
                        .batch_v2
                        .get(&v2)
                        .is_some_and(|stored| *stored != primary)
                {
                    return Verdict::HasAnotherName;
                }
                self.batch_v2.insert(v2, primary);
            }
        }
        match (self.primary_seen.insert(primary), valid) {
            (false, _) => Verdict::Again,
            (true, false) => Verdict::WrongMetadata,
            (true, true) => Verdict::Save,
        }
    }
}

fn hash(byte: u8) -> Hash {
    let mut hash = [0; 20];
    hash[19] = byte;
    hash
}

fn full(byte: u8, end: u8) -> FullHash {
    let mut full = [end; 32];
    full[..20].copy_from_slice(&hash(byte));
    full
}

/// Every batch of three finds, over two names and three hashes of version 2 that begin with a name.
#[test]
fn every_small_batch_is_decided_as_with_maps() {
    let some = |byte| (byte > 0).then(|| hash(byte));
    let v2 = [None, Some(full(1, 0)), Some(full(2, 0)), Some(full(2, 7))];
    let finds: Vec<Found> = (0..2 * 3 * 4 * 3)
        .map(|number: u8| Found {
            name: hash(number % 2 + 1),
            v1: some(number / 2 % 3),
            v2: v2[usize::from(number / 6 % 4)],
            stored: some(number / 24 % 3),
        })
        .collect();
    let mut verdicts = [0; 4];
    for a in &finds {
        for b in &finds {
            for c in &finds {
                let (mut batch, mut with_maps) = (Batch::empty(), WithMaps::default());
                for found in [a, b, c] {
                    let verdict = batch.find(found);
                    assert_eq!(verdict, with_maps.find(found));
                    verdicts[verdict as usize] += 1;
                }
            }
        }
    }
    assert!(verdicts.iter().all(|count| *count > 0), "{verdicts:?}");
}

#[test]
fn chunks_have_each_row_once_and_in_order() {
    for all in 0..=40 {
        for at_most in 0..=42 {
            let (mut rows, mut next) = (vec![], 0);
            while let Some(chunk) = chunk(all, next, at_most) {
                assert!((1..=at_most.max(1)).contains(&chunk.rows));
                rows.extend(chunk.first..chunk.first + chunk.rows);
                next = chunk.first + chunk.rows;
            }
            assert_eq!(rows, (0..all).collect::<Vec<_>>());
            let last = chunk(usize::MAX, usize::MAX - 1, at_most);
            assert_eq!(last.map(|it| it.rows), Some(1));
        }
    }
}

/// Every answer of up to three rows for two hashes with the same beginning,
/// including a row for a third hash, and names that differ only at the end.
#[test]
fn a_lookup_uses_the_least_name_or_refuses_the_whole_answer() {
    let asked = [full(1, 0), full(1, 1)];
    let foreign = full(1, 2);
    let mut larger = [0; 20];
    larger[0] = 1;
    let names = [hash(1), hash(255), larger];
    let mut rows = vec![None];
    for key in [asked[0], asked[1], foreign] {
        for name in names {
            rows.push(Some((key, name)));
        }
    }
    for a in &rows {
        for b in &rows {
            for c in &rows {
                let mut reply = [a, b, c].into_iter().flatten();
                let expected = reply.clone().all(|(key, _)| asked.contains(key)).then(|| {
                    asked
                        .map(|key| {
                            let name = reply
                                .clone()
                                .filter(|(k, _)| *k == key)
                                .map(|(_, n)| *n)
                                .min();
                            (key, name)
                        })
                        .to_vec()
                });
                let answer = reply.try_fold(Lookup::new(&asked), |answer, (key, name)| {
                    answer.with_row(asked.binary_search(key).ok(), key, name)
                });
                assert_eq!(
                    answer.map(Lookup::names),
                    expected,
                    "all and only the least names"
                );
            }
        }
    }
    for wrong in [None, Some(1), Some(2), Some(usize::MAX)] {
        let answer = Lookup::new(&asked).with_row(wrong, &asked[0], &names[0]);
        assert!(
            answer.is_none(),
            "check the full hash at the given position"
        );
    }
}

#[test]
fn the_first_different_byte_decides_the_stored_name() {
    let key = full(1, 0);
    for at in 0..20 {
        let mut smaller = [0; 20];
        let mut larger = [0; 20];
        smaller[at] = 127;
        larger[at] = 128;
        // Every later byte would prefer the other name.
        smaller[at + 1..].fill(255);
        for order in [[smaller, larger], [larger, smaller]] {
            let answer = order
                .into_iter()
                .try_fold(Lookup::new(&[key]), |answer, name| {
                    answer.with_row(Some(0), &key, &name)
                });
            assert_eq!(
                answer.map(Lookup::names),
                Some(vec![(key, Some(smaller))]),
                "the first different byte decides at {at}."
            );
        }
    }
}

#[test]
fn an_occupied_slot_still_checks_the_full_hash() {
    let key = full(1, 0);
    for at in 0..key.len() {
        let mut other = key;
        other[at] ^= 1;
        for name in [hash(2), hash(1)] {
            let used = Lookup::new(&[key])
                .with_row(Some(0), &key, &hash(2))
                .expect("a matching row is accepted");
            assert!(
                used.with_row(Some(0), &other, &name).is_none(),
                "a wrong hash costs the whole reply at byte {at}."
            );
        }
    }
}
