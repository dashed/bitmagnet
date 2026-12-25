use std::collections::{BTreeMap, BTreeSet};

use crate::*;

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
