//! Proofs about the wait before a job runs again, run by Kani. Each holds for every number of
//! retries that a job can have, and for every draw.
//!
//! The expected values come from the formula in the documentation of the parent module.

use super::*;

/// `retries^4 + 16 + jitter * retries`.
fn formula(retries: u32, jitter: u32) -> u64 {
    let retries = u64::from(retries);
    let square = retries * retries;
    square * square + 16 + u64::from(jitter) * retries
}

fn any_draw() -> u32 {
    kani::any_where(|&jitter| jitter < JITTER_MODULUS)
}

#[kani::proof]
#[kani::unwind(5)]
fn the_wait_is_the_formula_up_to_the_longest_wait() {
    let retries = kani::any();
    let jitter = any_draw();

    let wait = backoff_seconds_with_jitter(retries, jitter);

    // The formula grows with the retries, and 310^4 is more than the longest wait.
    const { assert!(310_u64.pow(4) > MAX_BACKOFF_SECONDS) };
    let expected = if retries < 310 {
        formula(retries, jitter)
    } else {
        MAX_BACKOFF_SECONDS
    };
    assert_eq!(wait, expected);
    kani::cover!(retries == 309 && wait < MAX_BACKOFF_SECONDS, "the formula");
    kani::cover!(retries == 310, "the first that would be too long");
    kani::cover!(retries == 65_536, "the first that needs more than 64 bits");
    kani::cover!(retries == u32::MAX, "the last");
}

#[kani::proof]
#[kani::unwind(5)]
fn every_wait_lies_within_its_envelope() {
    let retries = kani::any();

    let wait = backoff_seconds_with_jitter(retries, any_draw());

    let envelope = envelope(retries);
    assert!(16 <= envelope.min_seconds() && envelope.max_seconds() <= MAX_BACKOFF_SECONDS);
    assert!(envelope.min_seconds() <= wait && wait <= envelope.max_seconds());
    kani::cover!(
        wait == envelope.min_seconds() && retries == 5,
        "the shortest"
    );
    kani::cover!(
        wait == envelope.max_seconds() && retries == 5,
        "the longest"
    );
}

#[kani::proof]
fn every_draw_is_below_its_limit() {
    let (nanoseconds, limit) = (kani::any(), JITTER_MODULUS);

    let drawn = draw(nanoseconds, limit);

    assert!(drawn < limit);
    kani::cover!(drawn == 0, "the lowest");
    kani::cover!(drawn == limit - 1, "the highest");
}
