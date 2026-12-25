//! Proofs about the waits after a failed receive, run by Kani, for every number of failures.

use super::*;

/// 100 milliseconds, then twice as long each time, and after the fifth failure the socket is gone. No
/// failure counts as one.
#[kani::proof]
fn each_failure_in_a_row_waits_twice_as_long_and_the_fifth_is_the_last() {
    let in_a_row = kani::any();

    let wait = wait_after(in_a_row);

    let expected = match in_a_row {
        0 | 1 => Some(100),
        2 => Some(200),
        3 => Some(400),
        4 => Some(800),
        5.. => None,
    };
    assert_eq!(wait, expected.map(Duration::from_millis));
    kani::cover!(in_a_row == 1, "the first failure");
    kani::cover!(in_a_row == 4, "the last wait");
    kani::cover!(in_a_row == u32::MAX, "as many as can be counted");
}

/// The time that the documentation of `wait_after` names.
#[kani::proof]
#[kani::unwind(6)]
fn the_socket_is_gone_one_and_a_half_seconds_after_the_first_failure() {
    let (mut in_a_row, mut waited) = (1, Duration::ZERO);
    while let Some(wait) = wait_after(in_a_row) {
        waited += wait;
        in_a_row += 1;
    }
    assert_eq!(waited, Duration::from_millis(1_500));
    kani::cover!(in_a_row == GONE_AFTER, "after the last wait");
}
