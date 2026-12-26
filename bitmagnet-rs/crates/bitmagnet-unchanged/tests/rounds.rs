//! Two torrents, and everything that a transaction can find out about each of them.
//!
//! What is expected is said beside each finding, without the crate's code. The proofs in
//! `bitmagnet-proofs/Unchanged` say the same for any number of torrents and any versions.

use bitmagnet_unchanged::{Hash, Held, Hold, Next, Rounds, Version};

/// The versions of the torrent, its hint and its contents, as text.
type Parts = [&'static str; 3];

const READ: Parts = ["7", "8", "a=9"];

/// What a torrent can turn out to be: what is locked of it, what is there now, and whether it can be
/// saved and deleted then. If it isn't there, that is all there is to say.
struct Finding {
    locked: Option<Parts>,
    now: Option<Parts>,
    save: bool,
    delete: bool,
}

const fn finding(locked: Option<Parts>, now: Option<Parts>, save: bool, delete: bool) -> Finding {
    Finding {
        locked,
        now,
        save,
        delete,
    }
}

fn findings() -> Vec<Finding> {
    let changed = |now| finding(Some(now), Some(now), false, false);
    let busy = |locked| finding(locked, Some(READ), false, false);
    vec![
        finding(Some(READ), Some(READ), true, true),
        // It is gone, before or after its rows were locked.
        finding(None, None, false, false),
        finding(Some(READ), None, false, false),
        // Somebody has written a part of it, or removed one. "1" is no "11".
        changed(["11", "8", "a=9"]),
        changed(["1", "8", "a=9"]),
        changed(["7", "", "a=9"]),
        changed(["7", "88", "a=9"]),
        changed(["7", "8", ""]),
        changed(["7", "8", "a=9 b=9"]),
        // Somebody else has locked a part of it, or all.
        busy(None),
        busy(Some(["", "8", "a=9"])),
        busy(Some(["7", "8", ""])),
        // Only a deletion locks the hint. Whoever saves takes in a new one.
        finding(Some(["7", "", "a=9"]), Some(READ), true, false),
        // It was written between the lock and the second look.
        finding(Some(READ), Some(["7", "8", "a=9 b=9"]), false, false),
        finding(Some(["6", "8", "a=9"]), Some(READ), false, false),
    ]
}

/// They differ in the first byte or in the last one.
const HASHES: [Hash; 2] = {
    let mut hashes = [[0; 20]; 2];
    hashes[0][0] = 1;
    hashes[1][19] = 1;
    hashes
};

fn version([torrent, hint, contents]: Parts) -> Version {
    let text = |text: &str| text.as_bytes().to_vec();
    Version::new(text(torrent), text(hint), text(contents))
}

fn read() -> Vec<(Hash, Version)> {
    HASHES.map(|hash| (hash, version(READ))).to_vec()
}

/// The torrents of which this is true.
fn those(what: [bool; 2]) -> Vec<Hash> {
    (HASHES.into_iter().zip(what))
        .filter_map(|(hash, is)| is.then_some(hash))
        .collect()
}

fn keeps(next: Next) -> Held {
    match next {
        Next::Keep(held) => held,
        Next::GiveBack(rounds) => panic!("it asks again for {:?}", rounds.asks()),
    }
}

#[test]
fn a_torrent_is_held_only_if_it_is_locked_and_still_what_was_read() {
    for hold in [Hold::Save, Hold::Delete] {
        for one in &findings() {
            for other in &findings() {
                let both = [one, other];
                let seen = |part: fn(&Finding) -> Option<Parts>| -> Vec<(Hash, Version)> {
                    (HASHES.into_iter().zip(both))
                        .filter_map(|(hash, finding)| Some((hash, version(part(finding)?))))
                        .collect()
                };
                let at = format!(
                    "{hold:?}, locked {:?}, now {:?}",
                    both.map(|finding| finding.locked),
                    both.map(|finding| finding.now)
                );
                let fine = both.map(|finding| match hold {
                    Hold::Save => finding.save,
                    Hold::Delete => finding.delete,
                });
                let gone = both.map(|finding| finding.now.is_none());
                let changed = [0, 1].map(|torrent| !fine[torrent] && !gone[torrent]);

                let rounds = Rounds::new(read(), hold);
                assert_eq!(rounds.asks(), HASHES, "{at}");
                let next = rounds.after(
                    &seen(|finding| finding.locked),
                    &seen(|finding| finding.now),
                );
                let held = match next {
                    Next::Keep(held) => {
                        assert_eq!(changed, [false, false], "kept, {at}");
                        held
                    }
                    Next::GiveBack(rounds) => {
                        assert_ne!(changed, [false, false], "given back, {at}");
                        assert_eq!(rounds.asks(), those(fine), "asked again, {at}");
                        if rounds.asks().is_empty() {
                            rounds.none_left()
                        } else {
                            keeps(rounds.after(&read(), &read()))
                        }
                    }
                };
                let expected = Held {
                    unchanged: those(fine),
                    changed: those(changed),
                    gone: those(gone),
                };
                assert_eq!(held, expected, "{at}");
            }
        }
    }
}

#[test]
fn a_torrent_that_is_named_twice_counts_once_and_as_it_is_named_first() {
    let [one, other] = HASHES;
    let later = version(["11", "8", "a=9"]);
    let named = vec![
        (one, version(READ)),
        (other, version(READ)),
        (one, later.clone()),
    ];
    let rounds = Rounds::new(named.clone(), Hold::Save);
    assert_eq!(rounds.asks(), [one, other]);
    let held = keeps(rounds.after(&read(), &read()));
    assert_eq!(held.unchanged, [one, other]);

    let now = [(one, later), (other, version(READ))];
    match Rounds::new(named, Hold::Save).after(&now, &now) {
        Next::Keep(held) => panic!("{held:?}"),
        Next::GiveBack(rounds) => assert_eq!(rounds.asks(), [other]),
    }
}

#[test]
fn without_a_torrent_there_is_nothing_to_ask_for() {
    let rounds = Rounds::new(Vec::new(), Hold::Delete);
    assert!(rounds.asks().is_empty());
    let held = rounds.none_left();
    assert_eq!(
        [held.unchanged, held.changed, held.gone].concat(),
        [[0; 20]; 0]
    );
}

#[test]
fn the_next_round_checks_even_a_torrent_that_was_locked_before() {
    let [busy, edited] = HASHES;
    let last = [3; 20];
    for hold in [Hold::Save, Hold::Delete] {
        for removed in [false, true] {
            let read = [busy, edited, last].map(|hash| (hash, version(READ)));
            let first = Rounds::new(read.to_vec(), hold);
            let Next::GiveBack(second) = first.after(&read[1..], &read) else {
                panic!("the busy torrent must release the other locks");
            };
            assert_eq!(second.asks(), [edited, last]);

            // The hint was written after the first rollback.
            let now = [(edited, version(["7", "10", "a=9"])), (last, version(READ))];
            let Next::GiveBack(third) = second.after(&now, &now) else {
                panic!("the new hint must release the last lock");
            };
            assert_eq!(third.asks(), [last]);

            let remaining = if removed { &now[2..] } else { &now[1..] };
            let held = keeps(third.after(remaining, remaining));
            assert_eq!(held.changed, [busy, edited]);
            if removed {
                assert!(held.unchanged.is_empty());
                assert_eq!(held.gone, [last]);
            } else {
                assert_eq!(held.unchanged, [last]);
                assert!(held.gone.is_empty());
            }
        }
    }
}
