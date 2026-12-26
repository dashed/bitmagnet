//! The pauses of a stage that asks the database for the same thing again.

use std::time::Duration;

use bitmagnet_common::backoff::doubled;

/// So many times the first pause is the longest.
const LONGEST_PAUSE: u64 = 30;

/// The pauses after failures in a row, each twice as long as the one before it, up to a limit.
pub(crate) struct Pauses {
    first: u64,
    failures: u32,
}

impl Pauses {
    pub(crate) fn new(first: Duration) -> Self {
        Self {
            first: u64::try_from(first.as_millis()).unwrap_or(u64::MAX),
            failures: 0,
        }
    }

    pub(crate) async fn wait(&mut self) {
        self.failures = self.failures.saturating_add(1);
        let longest = self.first.saturating_mul(LONGEST_PAUSE);
        let pause = Duration::from_millis(doubled(self.first, self.failures, longest));
        if pause.is_zero() {
            // A task that never waits can't be dropped, and then its stage could not end.
            tokio::task::yield_now().await;
        } else {
            #[expect(clippy::disallowed_methods, reason = "the shared wait after a failure")]
            tokio::time::sleep(pause).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use tokio::time::Instant;

    use super::*;

    #[tokio::test(start_paused = true)]
    async fn the_pauses_double_up_to_thirty_times_the_first() {
        let mut pauses = Pauses::new(Duration::from_secs(1));
        for seconds in [1, 2, 4, 8, 16, 30, 30] {
            let before = Instant::now();
            pauses.wait().await;
            assert_eq!(before.elapsed(), Duration::from_secs(seconds));
        }
    }
}
