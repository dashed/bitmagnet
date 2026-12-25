//! Retry backoff, mirroring `queue.CalculateBackoff`
//! (`internal/queue/helpers.go:17-25`, contract §1.4).
//!
//! `CalculateBackoff(retryCount)` returns `now + (round(retryCount^4) + 15 +
//! RandInt(30)*retryCount + 1)` seconds. Splitting deterministic from jitter:
//!
//! - **deterministic** = `retryCount^4 + 16` seconds (the `round(pow(n,4))` is
//!   exact for integer `n`; `15 + 1 = 16`).
//! - **jitter** = `RandInt(30) * retryCount`, with `RandInt(30) ∈ [0, 29]`
//!   (`rand.Intn(30)`, seeded by wall clock → nondeterministic). So jitter is
//!   bounded to `[0, 29 * retryCount]`.
//!
//! Different from Go on purpose: from 310 retries on, Go's nanoseconds overflow, and the wait can be
//! anything. After 310 retries it is negative, so the job is due at once. Here the wait stops growing
//! at that point, with [`MAX_BACKOFF_SECONDS`]. The proofs in `backoff/proofs.rs` hold for every number
//! of retries.
//!
//! The golden (`testdata/parity/queue/backoff.jsonl`) pins only the
//! deterministic base and the jitter bounds, never an exact value.

use std::time::Duration;

/// Number of distinct jitter values Go draws (`rand.Intn(30)` → `[0, 29]`).
pub const JITTER_MODULUS: u32 = 30;

/// The longest wait: 292 years, the whole seconds that fit in Go's `time.Duration`.
pub const MAX_BACKOFF_SECONDS: u64 = i64::MAX as u64 / 1_000_000_000;

/// With this many retries the formula is above the longest wait, and so it is with more.
const RETRIES_FOR_THE_LONGEST_WAIT: u32 = 310;

const fn limited(seconds: u64) -> u64 {
    if seconds < MAX_BACKOFF_SECONDS {
        seconds
    } else {
        MAX_BACKOFF_SECONDS
    }
}

/// The deterministic + bounded-jitter envelope for a given retry count.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BackoffEnvelope {
    /// `retryCount^4 + 16` — the value with zero jitter.
    pub deterministic_seconds: u64,
    /// Lower jitter bound (always 0).
    pub jitter_min_seconds: u64,
    /// Upper jitter bound, `29 * retryCount`.
    pub jitter_max_seconds: u64,
}

impl BackoffEnvelope {
    /// Smallest total backoff (deterministic base, zero jitter).
    #[must_use]
    pub const fn min_seconds(self) -> u64 {
        limited(
            self.deterministic_seconds
                .saturating_add(self.jitter_min_seconds),
        )
    }

    /// Largest total backoff (deterministic base + max jitter).
    #[must_use]
    pub const fn max_seconds(self) -> u64 {
        limited(
            self.deterministic_seconds
                .saturating_add(self.jitter_max_seconds),
        )
    }
}

/// The deterministic base of the backoff: `retryCount^4 + 16` seconds, up to the longest wait.
#[must_use]
pub fn deterministic_seconds(retry_count: u32) -> u64 {
    let counted = retry_count.min(RETRIES_FOR_THE_LONGEST_WAIT);
    limited(u64::from(counted).pow(4) + 16)
}

/// The full envelope (deterministic base + `[0, 29*retryCount]` jitter bound).
#[must_use]
pub fn envelope(retry_count: u32) -> BackoffEnvelope {
    BackoffEnvelope {
        deterministic_seconds: deterministic_seconds(retry_count),
        jitter_min_seconds: 0,
        jitter_max_seconds: u64::from(JITTER_MODULUS - 1) * u64::from(retry_count),
    }
}

/// The exact backoff seconds for a given jitter draw, mirroring the Go formula
/// with `RandInt(30) = jitter`, up to the longest wait. `jitter` must be in `[0, 29]`.
///
/// # Panics
/// Panics if `jitter >= 30` (an invalid `rand.Intn(30)` result).
#[must_use]
pub fn backoff_seconds_with_jitter(retry_count: u32, jitter: u32) -> u64 {
    assert!(jitter < JITTER_MODULUS, "jitter must be < {JITTER_MODULUS}");
    limited(deterministic_seconds(retry_count) + u64::from(jitter) * u64::from(retry_count))
}

/// `RandInt(max)` — `rand.Intn(max)`, a wall-clock-seeded draw in `[0, max)`
/// (`helpers.go:10-13`). This reproduces the *shape* (uniform, time-seeded),
/// not Go's exact PRNG sequence, which is irrelevant: the value is
/// nondeterministic by design and only its bound is contractual.
fn rand_int(max: u32) -> u32 {
    use std::time::{SystemTime, UNIX_EPOCH};

    let seed = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos() as u64);
    draw(seed, max)
}

/// splitmix64 over the wall-clock nanos — a dependency-free uniform source.
fn draw(seed: u64, max: u32) -> u32 {
    let mut z = seed.wrapping_add(0x9e37_79b9_7f4a_7c15);
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^= z >> 31;
    (z % u64::from(max)) as u32
}

/// What `RandInt(30)` gave. It is always one of the 30 values, so a wait can be
/// computed from it without a check.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Jitter(u32);

impl Jitter {
    pub(crate) fn draw() -> Self {
        Self(rand_int(JITTER_MODULUS))
    }

    /// The seconds until a job with this many retries runs again.
    pub(crate) fn wait_seconds(self, retry_count: u32) -> u64 {
        backoff_seconds_with_jitter(retry_count, self.0)
    }

    #[cfg(kani)]
    pub(crate) const fn of(draw: u32) -> Self {
        assert!(draw < JITTER_MODULUS);
        Self(draw)
    }
}

#[cfg(kani)]
mod proofs;

#[cfg(test)]
mod tests {
    use super::*;

    /// 65536^4 is 2^64: a debug build panicked here, and a release build waited 16 seconds.
    #[test]
    fn the_wait_never_gets_shorter_with_more_retries() {
        let waits = [309, 310, 65_535, 65_536, u32::MAX].map(deterministic_seconds);

        assert_eq!(waits[0], 9_116_621_377);
        assert_eq!(waits[1..], [MAX_BACKOFF_SECONDS; 4]);
    }
}
