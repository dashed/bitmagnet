//! Proofs about the pause of a job whose claim was lost, run by Kani. Each holds for every
//! number of pauses, and names the times itself.

use super::seconds;

const TEN_MINUTES: u32 = 10 * 60;
const A_DAY: u32 = 24 * 60 * 60;

/// So a job never comes back at once, and never stays away for good.
#[kani::proof]
fn a_pause_takes_ten_minutes_to_a_day() {
    let pauses: u32 = kani::any();

    let pause = seconds(pauses);

    assert!(TEN_MINUTES <= pause && pause <= A_DAY);
    kani::cover!(pause == TEN_MINUTES, "the first");
    kani::cover!(pause == A_DAY && pauses == u32::MAX, "the last");
}

/// With the first pause this says how long every one is.
#[kani::proof]
fn each_pause_is_twice_the_last_up_to_a_day() {
    let pauses: u32 = kani::any_where(|&pauses| pauses < u32::MAX);

    let (last, next) = (seconds(pauses), seconds(pauses + 1));

    let expected = if 2 * last < A_DAY { 2 * last } else { A_DAY };
    assert_eq!(seconds(0), TEN_MINUTES);
    assert_eq!(next, expected);
    kani::cover!(next == 2 * last && pauses == 6, "the last that doubles");
    kani::cover!(
        last < next && next < 2 * last,
        "less than twice, for a day is the most"
    );
    kani::cover!(last == next, "it stays at a day");
}
