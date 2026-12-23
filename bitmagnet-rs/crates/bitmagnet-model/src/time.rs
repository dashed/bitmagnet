//! Moments, as PostgreSQL keeps them.

use serde::{Deserialize, Serialize};

const MICROS_PER_SECOND: i64 = 1_000_000;

/// A moment in microseconds since 1970 (UTC). A PostgreSQL `timestamptz` fits without loss.
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
#[serde(transparent)]
pub struct UnixMicros(pub i64);

impl UnixMicros {
    /// The start of a second.
    #[must_use]
    pub const fn from_seconds(seconds: i64) -> Self {
        Self(seconds.saturating_mul(MICROS_PER_SECOND))
    }

    /// The second that this moment is in, as Go's `time.Time.Unix` gives it: rounded down, also
    /// before 1970.
    #[must_use]
    pub const fn seconds(self) -> i64 {
        self.0.div_euclid(MICROS_PER_SECOND)
    }
}

#[cfg(test)]
mod tests {
    use super::UnixMicros;

    #[test]
    fn seconds_round_down_on_both_sides_of_1970() {
        assert_eq!(UnixMicros(1_999_999).seconds(), 1);
        assert_eq!(UnixMicros(-1).seconds(), -1);
        assert_eq!(UnixMicros::from_seconds(-1).seconds(), -1);
    }
}
