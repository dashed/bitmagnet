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
/// nothing else.
fn by_the_rules(items: u64, twice: bool, script: &[Said]) -> Vec<Does> {
    let mut does = vec![];
    let mut parts = vec![(items, 0)];
    for end in 1..=script.len() {
        let Some(&(items, start)) = parts.last() else {
            break;
        };
        let part = &script[start..end];
        let (answer, can_save) = script[end - 1];
        let maybe_saved = part.iter().any(|said| said.0 == Answer::Unknown);
        let is_clear = |said: &Said| {
            matches!(said.0, Answer::Rejected | Answer::TooMuch) && !maybe_saved && items > 1
                || said.0 == Answer::Rejected && !maybe_saved
        };
        let failed = part
            .iter()
            .filter(|said| said.0 != Answer::Busy && said.1 && !is_clear(said))
            .count();
        let is_busy = answer == Answer::Busy || !can_save && !is_clear(&(answer, can_save));
        let what = if answer == Answer::Saved {
            Err(End::Saved)
        } else if maybe_saved && !twice {
            Err(End::Unknown)
        } else if is_busy {
            Ok(true)
        } else if answer == Answer::TooMuch && !maybe_saved && items <= 1 {
            Err(End::TooSlow)
        } else if !is_clear(&(answer, can_save)) && failed < 3 {
            Ok(false)
        } else if maybe_saved {
            Err(End::Unknown)
        } else {
            Err(End::Rejected)
        };
        match what {
            Ok(is_busy) => does.push(Does::Again { items, is_busy }),
            Err(End::Rejected) if items > 1 => {
                let first = items / 2;
                does.push(Does::Halves { items, first });
                parts.pop();
                parts.extend([(items - first, end), (first, end)]);
            }
            Err(what) => {
                does.push(Does::Ends { items, end: what });
                parts.pop();
            }
        }
        // The next part begins now.
        if let Some(part) = parts.last_mut().filter(|_| what.is_err()) {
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
    fn after(step: Step) -> u32 {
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
            | Next::Again { trying, .. } => tries(&trying),
        }
    }
    fn tries(trying: &Trying) -> u32 {
        let again = || Trying {
            current: Current { ..trying.current },
            ..*trying
        };
        ANSWERS
            .into_iter()
            .filter(|answer| *answer != Answer::Busy)
            .map(|answer| 1 + after(again().answered(answer)))
            .max()
            .unwrap()
    }
    tries(&Trying::new(items, twice))
}

#[test]
fn the_most_answers_are_reached_and_not_passed() {
    for twice in [false, true] {
        assert_eq!(most(0, twice), TRIES);
        for items in 1..=3 {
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
