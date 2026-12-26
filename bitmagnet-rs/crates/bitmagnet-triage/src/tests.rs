use std::collections::{HashMap, HashSet};

use super::*;

const RULES: Rules = Rules {
    files_saved: 100,
    old_before: 900,
};

const fn hash(byte: u8) -> Hash {
    [byte; 20]
}

/// The database has all of it.
const fn complete(byte: u8) -> Row {
    Row {
        hash: hash(byte),
        files: Files::Single,
        number_of_files: None,
        has_counts: true,
        counted_at: Some(900),
    }
}

/// All lists of at most `length` of these.
fn lists<T: Copy>(of: &[T], length: usize) -> Vec<Vec<T>> {
    let mut all = vec![Vec::new()];
    let mut from = 0;
    for _ in 0..length {
        let to = all.len();
        for index in from..to {
            for next in of {
                let mut longer = all[index].clone();
                longer.push(*next);
                all.push(longer);
            }
        }
        from = to;
    }
    all
}

#[test]
fn what_a_torrent_lacks() {
    let of = |row| becomes(&hash(1), &[row], &[], RULES);
    let files = |files, number_of_files| Row {
        files,
        number_of_files,
        ..complete(1)
    };
    let counts = |has_counts, counted_at| Row {
        has_counts,
        counted_at,
        ..complete(1)
    };
    let neither = Row {
        files: Files::Nothing,
        ..counts(false, None)
    };
    for (row, lacks) in [
        (complete(1), None),
        (files(Files::Nothing, Some(3)), Some(Lacks::Files)),
        (files(Files::Several, None), Some(Lacks::NumberOfFiles)),
        (files(Files::Several, Some(101)), None),
        (files(Files::TooMany, None), Some(Lacks::NumberOfFiles)),
        (files(Files::TooMany, Some(100)), Some(Lacks::SavedFiles)),
        (files(Files::TooMany, Some(101)), None),
        (counts(false, Some(900)), Some(Lacks::Counts)),
        (counts(true, Some(899)), Some(Lacks::NewCounts)),
        (counts(true, None), Some(Lacks::NewCounts)),
        // Peers know both.
        (neither, Some(Lacks::Files)),
    ] {
        assert_eq!(of(row), lacks.map_or(Becomes::Known, Becomes::GoesOn));
    }
}

/// Compared with the same thing in maps and sets.
#[test]
fn every_small_batch_is_sorted_out() {
    let hashes = [1, 2, 3].map(hash);
    let old = |byte| Row {
        counted_at: Some(1),
        ..complete(byte)
    };
    let rows = [complete(1), old(1), complete(2), old(2), complete(3)];
    let (batches, answers) = (lists(&hashes, 3), lists(&hashes, 2));
    let (rows, others) = (lists(&rows, 2), lists(&hashes, 1));
    let mut reached = HashSet::new();
    for batch in &batches {
        let mut seen = HashSet::new();
        let firsts: Vec<_> = (batch.iter().enumerate())
            .filter(|(_, hash)| seen.insert(**hash))
            .collect();
        let asked = Batch::of(batch);
        assert_eq!(asked.count(), firsts.len());
        let expected: Vec<_> = firsts.iter().map(|(_, hash)| **hash).collect();
        assert_eq!(asked.hashes(), expected);
        for answer in &answers {
            let foreign = answer.iter().filter(|hash| !seen.contains(*hash)).count();
            let allowed = match asked.allow(answer) {
                Ok(allowed) => allowed,
                Err(count) => {
                    assert!(foreign > 0);
                    assert_eq!(count, foreign);
                    continue;
                }
            };
            assert_eq!(foreign, 0);
            let left: Vec<_> = (firsts.iter())
                .filter(|(_, hash)| answer.contains(hash))
                .collect();
            assert_eq!(allowed.count(), left.len());
            for rows in &rows {
                let last: HashMap<_, _> = rows.iter().map(|row| (row.hash, row)).collect();
                let without: Vec<_> = (left.iter())
                    .filter(|(_, hash)| !last.contains_key(*hash))
                    .map(|(_, hash)| **hash)
                    .collect();
                assert_eq!(allowed.without_row(rows), without);
                for other in &others {
                    let expected: Vec<_> = (left.iter())
                        .map(|(place, hash)| {
                            let becomes = match last.get(*hash) {
                                None if other.contains(hash) => Becomes::KnownOtherName,
                                None => Becomes::GoesOn(Lacks::Torrent),
                                Some(row) if row.counted_at == Some(1) => {
                                    Becomes::GoesOn(Lacks::NewCounts)
                                }
                                Some(_) => Becomes::Known,
                            };
                            (*place, becomes)
                        })
                        .collect();
                    reached.extend(expected.iter().map(|(_, becomes)| format!("{becomes:?}")));
                    assert_eq!(allowed.sort_out(rows, other, RULES), expected);
                }
            }
        }
    }
    assert_eq!(reached.len(), 4, "{reached:?}");
}

#[test]
fn only_counts_need_no_peer() {
    let all = [
        (Lacks::Torrent, true),
        (Lacks::Files, true),
        (Lacks::NumberOfFiles, true),
        (Lacks::SavedFiles, true),
        (Lacks::Counts, false),
        (Lacks::NewCounts, false),
    ];
    for (lacks, needs_a_peer) in all {
        assert_eq!(lacks.needs_a_peer(), needs_a_peer);
    }
}
