//! How long to wait before the next try after a failure.
//!
//! Only arithmetic: no clock, no sleep, no state. The caller counts its failures in a row and
//! sleeps. The queue's jobs do not wait by this rule: theirs is Go's, with a random part, in
//! `bitmagnet-queue`.

/// The longest wait of a loop that keeps failing.
pub const LONGEST_WAIT_SECS: u64 = 300;

/// Seconds from one round of a loop to the next, after `failures` failed rounds in a row.
///
/// Without a failure that is the interval. After the first failure it is the interval again, then
/// twice as long after each further one, up to [`LONGEST_WAIT_SECS`]. An interval of 0 counts as
/// 1, so a loop never runs without a pause.
#[must_use]
pub const fn next_round_secs(interval_secs: u64, failures: u32) -> u64 {
    let interval = if interval_secs == 0 { 1 } else { interval_secs };
    if failures == 0 {
        interval
    } else {
        doubled(interval, failures, LONGEST_WAIT_SECS)
    }
}

/// `first` after the first failure, then twice as long after each further one, but never more
/// than `longest`. All three are in the caller's unit. No failure counts as one.
#[must_use]
pub const fn doubled(first: u64, failures: u32, longest: u64) -> u64 {
    let doublings = failures.saturating_sub(1);
    match longest.checked_shr(doublings) {
        Some(room) if first <= room => first << doublings,
        None if first == 0 => 0,
        _ => longest,
    }
}

#[cfg(kani)]
mod proofs;

#[cfg(test)]
mod tests {
    use super::{doubled, next_round_secs};

    #[test]
    fn a_loop_keeps_its_interval_until_it_fails() {
        for (interval, wait) in [
            (1, 1),
            (15, 15),
            (60, 60),
            (3600, 3600),
            (u64::MAX, u64::MAX),
        ] {
            assert_eq!(next_round_secs(interval, 0), wait);
        }
    }

    #[test]
    fn each_further_failure_doubles_the_wait_up_to_five_minutes() {
        let waits = |interval| [1, 2, 3, 4, 5, 6, 7].map(|n| next_round_secs(interval, n));
        assert_eq!(waits(15), [15, 30, 60, 120, 240, 300, 300]);
        assert_eq!(waits(60), [60, 120, 240, 300, 300, 300, 300]);
        assert_eq!(waits(300), [300; 7]);
        assert_eq!(waits(301), [300; 7]);
    }

    #[test]
    fn a_loop_with_an_interval_of_zero_pauses_all_the_same() {
        let waits = [0, 1, 2, 3, 9, 10, u32::MAX].map(|n| next_round_secs(0, n));
        assert_eq!(waits, [1, 1, 2, 4, 256, 300, 300]);
    }

    #[test]
    fn no_number_of_failures_overflows() {
        for failures in [63, 64, 65, 66, 100, u32::MAX] {
            assert_eq!(next_round_secs(1, failures), 300, "{failures}");
            assert_eq!(next_round_secs(u64::MAX, failures), 300, "{failures}");
            assert_eq!(doubled(0, failures, 300), 0, "{failures}");
        }
        assert_eq!(doubled(1, 64, u64::MAX), 1 << 63);
        assert_eq!(doubled(1, 65, u64::MAX), u64::MAX);
        assert_eq!(doubled(u64::MAX, 1, u64::MAX), u64::MAX);
    }

    /// The rule once more, one doubling at a time in a wider number.
    #[test]
    fn the_shortcut_agrees_with_doubling_step_by_step() {
        for longest in [0, 1, 2, 255, 256, 300, u64::MAX - 1, u64::MAX] {
            for first in [0, 1, 2, 3, 127, 128, 150, 151, 1 << 62, 1 << 63, u64::MAX] {
                let mut wait = u128::from(first);
                for failures in 1..=130 {
                    let expected = u64::try_from(wait.min(u128::from(longest))).unwrap();
                    assert_eq!(doubled(first, failures, longest), expected);
                    wait = (wait * 2).min(1 << 65);
                }
                assert_eq!(doubled(first, 0, longest), first.min(longest));
            }
        }
    }
}
