//! Proofs about the wait after a failure, run by Kani. Each holds for every interval, every number of
//! failures and every longest wait.
//!
//! The expected values come from the documentation of the parent module: `first` after the first
//! failure, twice as long after each further one, never more than `longest`.

use super::*;

/// The first wait is `first`, but not more than `longest`. No failure counts as one.
#[kani::proof]
fn the_first_failure_waits_the_first_wait() {
    let (first, longest) = (kani::any(), kani::any());
    let failures = kani::any_where(|&failures: &u32| failures <= 1);

    let wait = doubled(first, failures, longest);

    assert_eq!(wait, if first < longest { first } else { longest });
    kani::cover!(wait == first && first == 15, "the first wait");
    kani::cover!(wait == longest && longest == 300, "the longest wait");
    kani::cover!(failures == 0, "no failure");
}

/// With the proof about the first failure this says what every wait is, one failure after the other.
#[kani::proof]
fn each_further_failure_doubles_the_wait_up_to_the_longest() {
    let (first, longest) = (kani::any(), kani::any());
    let failures = kani::any_where(|&failures: &u32| 1 <= failures && failures < u32::MAX);
    let before = doubled(first, failures, longest);

    let wait = doubled(first, failures + 1, longest);

    // In a wider number, where twice as long always fits.
    let twice = 2 * u128::from(before);
    assert_eq!(u128::from(wait), twice.min(u128::from(longest)));
    kani::cover!(wait == 30 && before == 15, "twice as long");
    kani::cover!(wait == 300 && before == 240, "less than twice as long");
    kani::cover!(
        failures == 64 && 0 < before && before < longest,
        "the last that can double"
    );
    kani::cover!(
        failures == 65 && before == longest,
        "more doublings than bits"
    );
}

/// A loop never runs without a pause, and a failure never makes it wait for more than five minutes.
#[kani::proof]
fn a_loop_always_pauses_and_after_a_failure_at_most_five_minutes() {
    let (interval, failures): (u64, u32) = (kani::any(), kani::any());

    let wait = next_round_secs(interval, failures);

    assert_ne!(wait, 0);
    if failures == 0 {
        assert_eq!(wait, if interval == 0 { 1 } else { interval });
    } else {
        assert!(wait <= 300);
        assert_eq!(wait, doubled(interval.max(1), failures, 300));
    }
    kani::cover!(
        failures == 0 && interval == 3600,
        "a long interval without a failure"
    );
    kani::cover!(
        failures == 1 && interval == 3600,
        "a long interval after a failure"
    );
    kani::cover!(
        failures == u32::MAX && interval == 0,
        "the last failure that counts"
    );
}
