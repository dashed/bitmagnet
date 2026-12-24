//! How long one search may take.

use std::time::Duration;

use tokio::time::Instant;

/// The longest limit that a setting may ask for.
const LONGEST: Duration = Duration::from_secs(3_600);

/// How long a search may take, and how much of that its part with the path index.
///
/// The index has the smaller part, so that there is time left for PostgreSQL to search in its place.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct SearchTimes {
    whole: Duration,
    index: Duration,
}

/// Settings that leave no time for a search, or for one of its parts.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error(
    "the path index's part of a search ({index:?}) must be more than nothing, and less than the \
     whole search ({whole:?}), which may take an hour at most"
)]
pub(crate) struct InvalidTimes {
    whole: Duration,
    index: Duration,
}

impl SearchTimes {
    /// 20 seconds for a search, 8 of them with the path index.
    pub(crate) const DEFAULT: Self = Self {
        whole: Duration::from_secs(20),
        index: Duration::from_secs(8),
    };

    /// A limit for the whole search, and one for its part with the path index.
    ///
    /// # Errors
    ///
    /// If a part would have no time at all.
    pub(crate) fn new(whole: Duration, index: Duration) -> Result<Self, InvalidTimes> {
        if index.is_zero() || index >= whole || whole > LONGEST {
            return Err(InvalidTimes { whole, index });
        }
        Ok(Self { whole, index })
    }

    /// The limit of a whole search.
    #[must_use]
    pub(crate) const fn whole(self) -> Duration {
        self.whole
    }

    /// The limit of the path index's part.
    #[must_use]
    pub(crate) const fn index(self) -> Duration {
        self.index
    }

    /// When a search that starts now has to end.
    #[must_use]
    pub(crate) fn deadline(self) -> Instant {
        Instant::now() + self.whole
    }
}

impl Default for SearchTimes {
    fn default() -> Self {
        Self::DEFAULT
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_part_has_time() {
        let seconds = Duration::from_secs;
        assert_eq!(
            SearchTimes::new(seconds(20), seconds(8)),
            Ok(SearchTimes::DEFAULT)
        );
        for (whole, index) in [(0, 0), (20, 0), (8, 8), (8, 20), (3_601, 8)] {
            let times = SearchTimes::new(seconds(whole), seconds(index));
            assert!(times.is_err(), "{whole} s and {index} s");
        }
        assert!(SearchTimes::new(Duration::MAX, seconds(8)).is_err());
    }
}
