//! Proofs about the end of the maintenance, run by Kani: for its nine tasks, in any order, whatever
//! becomes of each, and with a stop from outside at any moment or none.
//!
//! The expected values are those of `docs/dev/rust-rewrite/spec/maintenance_stop.spock`: a stop from
//! outside is a good end, in whatever order the tasks hear it, and whoever ended by itself is named.

use super::super::MAINTENANCE_CHILDREN;
use super::*;

const TASKS: usize = 9;

/// Everything that happened, as seen from outside.
struct History {
    ends: Ends,
    is_over: [bool; TASKS],
    /// The tasks in the order in which they ended.
    order: [usize; TASKS],
    /// The stop from outside was there before the first of them.
    was_asked_first: bool,
    is_told: bool,
    ended_by_itself: [bool; TASKS],
    is_one_lost: bool,
}

impl History {
    /// The end of any task that still runs. It has a result, or it panicked if it can.
    fn one_ends(&mut self, number: usize, can_panic: bool) {
        let task = kani::any_where(|&task: &usize| task < TASKS && !self.is_over[task]);
        self.is_over[task] = true;
        self.order[number] = task;
        self.ended_by_itself[task] = !self.is_told;
        if can_panic && kani::any() {
            self.ends.lose();
            self.is_one_lost = true;
        } else {
            self.ends.end(MAINTENANCE_CHILDREN[task]);
        }
    }
}

/// The supervisor waits until a stop comes from outside or a task ends. Then it looks who else has ended,
/// tells the others, and waits for all of them. That is after this many ends.
fn any_history(before: usize, can_panic: bool) -> History {
    let mut history = History {
        ends: Ends::default(),
        is_over: [false; TASKS],
        order: [0; TASKS],
        was_asked_first: kani::any(),
        is_told: false,
        ended_by_itself: [false; TASKS],
        is_one_lost: false,
    };
    if history.was_asked_first {
        history.ends.ask();
    }
    kani::assume(history.was_asked_first || before > 0);
    for number in 0..TASKS {
        if number == before {
            history.ends.tell();
            history.is_told = true;
        }
        history.one_ends(number, can_panic);
    }
    history
}

/// The end is good if and only if the stop came from outside, no task had ended before the others were
/// told, and none failed. If one panicked, there is no end that anybody could take for a good one.
#[kani::proof]
#[kani::unwind(11)]
fn an_end_is_good_exactly_if_a_stop_from_outside_ended_every_task() {
    let before = kani::any_where(|&before: &usize| before <= TASKS);
    let history = any_history(before, true);
    let has_failed = kani::any();
    let nobody_ended_by_itself = history.ended_by_itself == [false; TASKS];

    let over = history.ends.over();

    assert!(over.is_none() == history.is_one_lost, "a panic is no end");
    if let Some(over) = over {
        let is_good = is_good(over.first, &over.ended_early, has_failed);
        let expected = history.was_asked_first && nobody_ended_by_itself && !has_failed;
        assert!(is_good == expected, "good exactly if it was stopped");
        kani::cover!(is_good, "a good end");
        kani::cover!(
            history.was_asked_first && !nobody_ended_by_itself,
            "one had ended when the stop came"
        );
        kani::cover!(
            history.was_asked_first && nobody_ended_by_itself && has_failed,
            "one failed in the stop"
        );
    }
    kani::cover!(history.is_one_lost, "a panic");
}

/// It names exactly those that ended by themselves, in their order, and the one that stopped the others.
///
/// Kani needs over 4 GB here if it chooses how many end before the stop, because the length of the list
/// depends on that.
#[kani::proof]
#[kani::unwind(12)]
fn an_end_names_who_ended_by_itself_and_who_was_first() {
    for before in 0..=TASKS {
        let history = any_history(before, false);

        let over = history.ends.over().unwrap();

        let stopped_by = (!history.was_asked_first).then_some(history.order[0]);
        assert!(
            over.first == stopped_by.map(|task| MAINTENANCE_CHILDREN[task]),
            "who was first"
        );
        assert!(over.ended_early.len() == before, "each is named once");
        for (named, task) in over.ended_early.iter().zip(history.order) {
            assert!(*named == MAINTENANCE_CHILDREN[task], "in their order");
        }
        kani::cover!(before == TASKS, "all of them");
        kani::cover!(before == 2 && over.first.is_none(), "two as the stop came");
    }
}
