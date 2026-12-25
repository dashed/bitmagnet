use std::collections::HashMap;

use super::*;

const ANSWERS: [Answer; 6] = [
    Answer::Saved,
    Answer::Busy,
    Answer::Rejected,
    Answer::TooMuch,
    Answer::Failed,
    Answer::Unknown,
];

/// What whoever has the batch does.
#[derive(Debug, PartialEq, Eq)]
enum Does {
    Again { items: u64, is_busy: bool },
    Halves { items: u64, first: u64 },
    Ends { items: u64, end: End },
}

/// An answer, and what the database says if it is asked whether it can save something else.
type Said = (Answer, bool);

/// Runs a batch through the crate, as far as the script goes.
fn real(items: u64, twice: bool, script: &[Said]) -> Vec<Does> {
    let mut does = vec![];
    let mut trying = Trying::new(items, twice);
    for &(answer, can_save) in script {
        let items = trying.items();
        let next = match trying.answered(answer) {
            Step::Ask(asking) => asking.answered(can_save),
            Step::Go(next) => next,
        };
        let (what, next) = match next {
            Next::Again { trying, is_busy } => (Does::Again { items, is_busy }, Some(trying)),
            Next::Halve { trying, first } => (Does::Halves { items, first }, Some(trying)),
            Next::Ended { end, next } => (Does::Ends { items, end }, next),
        };
        does.push(what);
        let Some(next) = next else { break };
        trying = next;
    }
    does
}

/// The same, by the rules as they are written above. It looks at all answers that a part has had, and keeps
/// nothing else but whether it is a half of something that may be saved.
fn by_the_rules(items: u64, twice: bool, script: &[Said]) -> Vec<Does> {
    let mut does = vec![];
    let mut parts = vec![(items, 0, false)];
    for end in 1..=script.len() {
        let Some(&(items, start, was_maybe_saved)) = parts.last() else {
            break;
        };
        let part = &script[start..end];
        let (answer, can_save) = script[end - 1];
        let maybe_saved = was_maybe_saved || part.iter().any(|said| said.0 == Answer::Unknown);
        let is_clear = answer == Answer::Rejected || answer == Answer::TooMuch && items > 1;
        // A clear answer is the last one of its part.
        let failed = part
            .iter()
            .filter(|said| said.0 != Answer::Busy && said.1)
            .count();
        let is_too_slow = answer == Answer::TooMuch && can_save;
        let mut next = vec![];
        if answer == Answer::Saved || maybe_saved && !twice {
            let is_saved = answer == Answer::Saved;
            let end = if is_saved { End::Saved } else { End::Unknown };
            does.push(Does::Ends { items, end });
        } else if !is_clear && (answer == Answer::Busy || !can_save) {
            does.push(Does::Again {
                items,
                is_busy: true,
            });
            continue;
        } else if !is_clear && !is_too_slow && failed < 3 {
            does.push(Does::Again {
                items,
                is_busy: false,
            });
            continue;
        } else if items > 1 {
            let first = items / 2;
            does.push(Does::Halves { items, first });
            next = vec![items - first, first];
        } else {
            let end = match (maybe_saved, is_too_slow) {
                (true, _) => End::Unknown,
                (false, true) => End::TooSlow,
                (false, false) => End::Rejected,
            };
            does.push(Does::Ends { items, end });
        }
        parts.pop();
        parts.extend(next.into_iter().map(|items| (items, end, maybe_saved)));
        // The next part begins now.
        if let Some(part) = parts.last_mut() {
            part.1 = end;
        }
    }
    does
}

/// Every script of five answers, for up to five items.
#[test]
fn every_short_history_goes_by_the_rules() {
    let said: Vec<Said> = ANSWERS
        .into_iter()
        .flat_map(|answer| [(answer, true), (answer, false)])
        // Nobody asks after these two.
        .filter(|said| said.1 || !matches!(said.0, Answer::Saved | Answer::Busy))
        .collect();
    let mut histories = 0;
    for number in 0..said.len().pow(5) {
        let mut left = number;
        let script: [Said; 5] = std::array::from_fn(|_| {
            let one = said[left % said.len()];
            left /= said.len();
            one
        });
        for items in 0..=5 {
            for twice in [false, true] {
                histories += 1;
                assert_eq!(
                    real(items, twice, &script),
                    by_the_rules(items, twice, &script),
                    "{items} items, twice: {twice}, {script:?}"
                );
            }
        }
    }
    assert_eq!(histories, 12 * 100_000);
}

/// The most answers that a batch gets, if the database is never busy.
fn most(items: u64, twice: bool) -> u32 {
    /// What was found out about a batch in this state.
    type Seen = HashMap<String, u32>;
    fn after(step: Step, seen: &mut Seen) -> u32 {
        let next = match step {
            Step::Ask(asking) => asking.answered(true),
            Step::Go(next) => next,
        };
        match next {
            Next::Ended { next: None, .. } | Next::Again { is_busy: true, .. } => 0,
            Next::Ended {
                next: Some(trying), ..
            }
            | Next::Halve { trying, .. }
            | Next::Again { trying, .. } => tries(&trying, seen),
        }
    }
    fn tries(trying: &Trying, seen: &mut Seen) -> u32 {
        let state = format!(
            "{:?}, {:?}",
            trying.current,
            &trying.open[..trying.are_open]
        );
        if let Some(most) = seen.get(&state) {
            return *most;
        }
        let again = || Trying {
            current: Current { ..trying.current },
            ..*trying
        };
        let most = ANSWERS
            .into_iter()
            .filter(|answer| *answer != Answer::Busy)
            .map(|answer| 1 + after(again().answered(answer), seen))
            .max()
            .unwrap();
        seen.insert(state, most);
        most
    }
    tries(&Trying::new(items, twice), &mut Seen::new())
}

#[test]
fn the_most_answers_are_reached_and_not_passed() {
    for twice in [false, true] {
        assert_eq!(most(0, twice), TRIES);
        for items in 1..=8 {
            assert_eq!(most(items, twice), TRIES * (2 * items as u32 - 1));
        }
    }
}

/// Nothing is open that isn't the second half of something that is being tried, so it can't get deeper than
/// from the first half to its first half, down to one item.
#[test]
fn the_largest_batch_has_room() {
    for items in [1 << 63, u64::MAX] {
        let mut trying = Trying::new(items, true);
        let mut halved = 0;
        while let Step::Go(Next::Halve { trying: first, .. }) = trying.answered(Answer::Rejected) {
            trying = first;
            halved += 1;
            assert_eq!(trying.are_open, halved);
        }
        assert_eq!(halved, 63);
    }
}
