//! Warnings about something that can fail many times a second.

use std::sync::{Mutex, PoisonError};
use std::time::Duration;

use tokio::time::Instant;

/// From one warning to the next.
const QUIET: Duration = Duration::from_secs(60);

/// Counts failures, and says when it is time to warn about them: at the first one, and then at most
/// once a minute.
#[derive(Debug, Default)]
pub struct Seldom(Mutex<Counted>);

#[derive(Debug, Default)]
struct Counted {
    /// Since the last warning.
    failures: u64,
    quiet_until: Option<Instant>,
}

impl Seldom {
    #[must_use]
    pub const fn new() -> Self {
        Self(Mutex::new(Counted {
            failures: 0,
            quiet_until: None,
        }))
    }

    /// Counts one failure. If it is time for a warning, this returns how many failures there were
    /// since the last one.
    #[must_use = "somebody has to write the warning"]
    pub fn count(&self) -> Option<u64> {
        let now = Instant::now();
        let mut counted = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        counted.failures = counted.failures.saturating_add(1);
        if counted.quiet_until.is_some_and(|until| now < until) {
            return None;
        }
        counted.quiet_until = Some(now + QUIET);
        Some(std::mem::take(&mut counted.failures))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn every_failure_is_in_one_warning_and_there_is_one_a_minute() {
        let seldom = Seldom::new();
        let mut warnings = Vec::new();
        for second in 0..=180 {
            if let Some(failures) = seldom.count() {
                warnings.push((second, failures));
            }
            tokio::time::advance(Duration::from_secs(1)).await;
        }
        assert_eq!(warnings, [(0, 1), (60, 60), (120, 60), (180, 60)]);
        // Much later, after a time without a failure.
        tokio::time::advance(Duration::from_secs(10_000)).await;
        assert_eq!(seldom.count(), Some(1));
    }
}
