//! Proofs about what becomes of a claimed job, run by Kani. Each holds for every row that a claim can
//! read, for every answer of a handler and for every draw.
//!
//! They say what is right in their own words, and use nothing of the parent module for it.

use super::*;
use crate::backoff::{backoff_seconds_with_jitter, JITTER_MODULUS};

/// What the columns can hold.
const LARGEST: i64 = 2_147_483_647;

/// A row that no claim could settle: a count that isn't one, or one more than the column holds.
fn is_miscounted(seen: Seen) -> bool {
    !(0..=LARGEST).contains(&seen.retries)
        || !(0..=LARGEST).contains(&seen.max_retries)
        || (seen.status == Waiting::Retry && seen.retries == LARGEST)
}

fn run_of(seen: Seen) -> Option<Attempt> {
    match seen.begin() {
        Begun::Runs(attempt) => Some(attempt),
        Begun::Ends { .. } | Begun::Pauses { .. } => None,
    }
}

fn any_draw() -> u32 {
    kani::any_where(|&draw| draw < JITTER_MODULUS)
}

/// How many more runs a job can have.
fn runs_left(seen: Seen) -> i64 {
    seen.max_retries - seen.retries + i64::from(seen.status == Waiting::Pending)
}

/// Which jobs run: all but those that are late, those that nobody could settle afterwards, and
/// those whose last claim was lost. Only the last ones come back.
#[kani::proof]
fn a_job_runs_unless_it_is_late_or_miscounted_or_was_lost() {
    let seen: Seen = kani::any();

    match seen.begin() {
        Begun::Runs(attempt) => {
            assert!(!seen.expired);
            assert!(!is_miscounted(seen));
            assert!(seen.lost.is_none());
            let retried = i64::from(seen.status == Waiting::Retry);
            assert_eq!(i64::from(attempt.retries()), seen.retries + retried);
            kani::cover!(retried == 0, "a first run");
            kani::cover!(attempt.retries() == 2_147_483_647, "the last number");
        }
        Begun::Ends { why, settlement } => {
            assert!(seen.expired || is_miscounted(seen));
            assert_eq!(why == Refused::Expired, seen.expired);
            // Not a try, so it isn't counted.
            let retries = seen.retries;
            assert_eq!(settlement, Settlement::Failed { retries });
            kani::cover!(why == Refused::Expired && seen.max_retries > 0, "late");
            kani::cover!(seen.lost.is_some(), "late or miscounted, and lost");
            kani::cover!(why == Refused::Miscounted && retries == -1, "below zero");
            kani::cover!(why == Refused::Miscounted && retries == LARGEST, "full");
        }
        Begun::Pauses { pauses, settlement } => {
            assert!(!seen.expired && !is_miscounted(seen));
            assert_eq!(seen.lost, Some(pauses));
            let seconds = crate::pause::seconds(pauses);
            assert_eq!(settlement, Settlement::Pause { seconds });
            kani::cover!(pauses == 0, "the first pause");
            kani::cover!(pauses == u32::MAX, "the last pause");
        }
    }
}

/// What each answer leads to, with the count of this run.
#[kani::proof]
#[kani::unwind(5)]
fn the_answer_of_the_handler_settles_the_job() {
    let seen: Seen = kani::any();
    let said: Said = kani::any();
    let draw = any_draw();
    let Some(attempt) = run_of(seen) else {
        return;
    };
    let run = attempt.retries();
    let retries = i64::from(run);

    let settlement = attempt.settle(said, Jitter::of(draw));

    let expected = match said {
        Said::Done => Settlement::Processed { retries },
        Said::Never => Settlement::Failed { retries },
        Said::Leave => Settlement::Unchanged,
        Said::Again if retries >= seen.max_retries => Settlement::Failed { retries },
        Said::Again => Settlement::Retry {
            retries,
            wait_seconds: backoff_seconds_with_jitter(run, draw),
        },
    };
    assert_eq!(settlement, expected);
    // What is written fits into the column.
    assert!((0..=LARGEST).contains(&retries));
    kani::cover!(matches!(settlement, Settlement::Processed { .. }), "done");
    kani::cover!(matches!(settlement, Settlement::Retry { .. }), "again");
    kani::cover!(
        said == Said::Again && matches!(settlement, Settlement::Failed { .. }),
        "out of tries"
    );
    kani::cover!(settlement == Settlement::Unchanged, "given back");
}

/// Each new try uses one up, so a job that always fails is claimed at most once more than it has
/// retries. This is why no job comes back for ever.
#[kani::proof]
#[kani::unwind(5)]
fn every_retry_leaves_one_run_less() {
    let seen: Seen = kani::any();
    let Some(attempt) = run_of(seen) else {
        return;
    };

    let settlement = attempt.settle(Said::Again, Jitter::of(any_draw()));

    if let Settlement::Retry { retries, .. } = settlement {
        let next = Seen {
            status: Waiting::Retry,
            retries,
            max_retries: seen.max_retries,
            expired: false,
            lost: None,
        };
        assert_eq!(runs_left(next), runs_left(seen) - 1);
        assert!(runs_left(next) > 0);
        // And the next claim can run it.
        assert!(run_of(next).is_some());
        kani::cover!(seen.status == Waiting::Pending, "after a first run");
        kani::cover!(runs_left(next) == 1, "the last try");
    } else {
        assert!(runs_left(seen) <= 1);
        kani::cover!(runs_left(seen) == 1, "that was the last");
    }
}
