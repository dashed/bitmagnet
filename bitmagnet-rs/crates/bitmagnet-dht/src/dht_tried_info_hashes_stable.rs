//! Use the stable filters, even with hashes set to rest. No lookup here starts a rest.
//! Compare the selected sample, the untouched tail and the target's actual cell and retry.

use std::net::Ipv4Addr;

use bitmagnet_campaign::prelude::{gens, Config};
use bitmagnet_campaign::{assert_seen, run, Refusal, Seen};

use super::*;
use crate::dht_sample_infohashes_worker::choose;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Step {
    Sample,
    NoRoom,
    Other,
    Restart,
}

const TARGET: InfoHash = InfoHash::ZERO;

fn start(by_hash: bool, length: usize) -> DhtTriedInfoHashes {
    let mut tried = DhtTriedInfoHashes::with_size(by_hash.then_some(DhtWhichHashesRest::All), 1, 2);
    tried.lately = DhtInfoHashDeduper::aging(TARGET, length);
    if let Some(resting) = &mut tried.resting {
        Arc::get_mut(resting).unwrap().lately = DhtInfoHashDeduper::aging(TARGET, length);
    }
    tried
}

fn replay(by_hash: bool, steps: &[Step]) -> Result<Seen, Refusal> {
    let sender = Ipv4Addr::new(192, 0, 2, 1).into();
    let mut tried = start(by_hash, steps.len());
    let mut seen = Seen::nothing();
    let (mut cell, mut retry) = (0_u8, false);
    for (index, &step) in steps.iter().enumerate() {
        let before = (cell, retry);
        if step == Step::Restart {
            tried = start(by_hash, steps.len());
            (cell, retry) = (0, false);
        } else {
            // A different fresh hash each time. If it goes on, the target after
            // it must remain untouched. Use a sample limit of one here.
            let other = step == Step::Other;
            let hash = if other {
                InfoHash::from_slice(&[u8::try_from(index + 1).unwrap(); 20]).unwrap()
            } else {
                TARGET
            };
            let mut hashes = std::iter::once(hash).chain(other.then_some(TARGET));
            let taken = choose(&mut hashes, 1, |h| tried.goes_on(h, sender).then_some(h));
            let want = other || cell == 0 || retry;
            if taken.as_slice() != want.then_some(hash).as_slice() {
                return Err(Refusal::new(
                    "wrong hash admitted",
                    format!("{step:?} by_hash={by_hash} before={before:?} taken={taken:?}"),
                ));
            }
            if !hashes.eq(other.then_some(TARGET)) {
                return Err(Refusal::new("looked past a full sample", index));
            }
            let no_room = step == Step::NoRoom;
            if let [h] = taken.as_slice() {
                let end = if no_room {
                    DhtLookupEnd::NoRoom
                } else {
                    DhtLookupEnd::Found
                };
                tried.clone().ended(*h, sender, end);
            }
            if other {
                cell = cell.saturating_sub(1);
            } else {
                if !by_hash || want {
                    cell = 3;
                }
                retry = want && no_room;
                seen.mark(taken.is_empty(), "suppressed");
                seen.mark(!taken.is_empty() && before.1, "another turn");
            }
        }
        let filter = tried.resting.as_ref().map_or(&tried.lately, |r| &r.lately);
        let got = filter.cell_and_retry(TARGET);
        if got.0 != cell {
            return Err(Refusal::new(
                "wrong cell after a sample",
                format!("{step:?} by_hash={by_hash} before={before:?} want={cell} got={got:?}"),
            ));
        }
        if got.1 != retry {
            return Err(Refusal::new(
                "wrong retry after a sample",
                format!("{step:?} by_hash={by_hash} before={before:?} want={retry} got={got:?}"),
            ));
        }
        let aging_hit =
            matches!(step, Step::Sample | Step::NoRoom) && matches!(before, (1 | 2, false));
        seen.mark(aging_hit && got.0 == 3, "refreshed a hit");
        seen.mark(aging_hit && got.0 == before.0, "left a hit alone");
        seen.mark(
            step == Step::Sample && before == (0, true) && got == (3, false),
            "spent a retry on a miss",
        );
        seen.mark(
            step == Step::Other && before.0 == 1 && got.0 == 0,
            "aged out",
        );
        seen.mark(
            step == Step::Restart && before.1 && !got.1,
            "retry lost at restart",
        );
    }
    Ok(seen)
}

#[test]
fn the_two_filters_treat_repeats_differently() {
    use Step::*;
    for steps in [
        &[Sample, Sample][..],
        &[Sample, Other, Sample, Other, Other, Sample],
        &[NoRoom, Other, Other, Other, Sample, Sample],
        &[NoRoom, NoRoom, Sample, Sample],
        &[NoRoom, Restart, Sample],
    ] {
        for by_hash in [false, true] {
            replay(by_hash, steps).unwrap();
        }
    }
}

#[test]
fn a_sample_after_a_retry_or_a_restart() {
    use Step::*;
    let config = Config::default()
        .name("sample_repeats")
        .seed(20_261_228)
        .tests(128)
        .no_regressions();
    let step = gens::pick_from(vec![Sample, NoRoom, Other, Other, Restart]);
    let histories = (gens::bool(), gens::vec(step).len(1..=16));
    let report = run(&config, histories, |(by_hash, steps)| {
        replay(by_hash, &steps)
    });
    assert_seen(
        &report,
        [
            ("suppressed", 1),
            ("another turn", 1),
            ("aged out", 1),
            ("refreshed a hit", 1),
            ("left a hit alone", 1),
            ("spent a retry on a miss", 1),
            ("retry lost at restart", 1),
        ],
    );
    assert_eq!((report.tests, report.iterations), (128, 128));
    assert!(!report.stopped_by_budget && report.discarded == 0);
}
