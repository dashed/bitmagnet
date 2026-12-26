//! The connections that find the pages of PostgreSQL's own search.
//!
//! They are apart from those that count. A page is all that somebody waits for, and it can need two
//! statements, see [`Racer`].

use std::num::NonZeroU32;
use std::sync::LazyLock;
use std::time::Duration;

use bitmagnet_common::metrics::register_computed_counters;
use bitmagnet_db::{PgPool, Racer, SecondEnds};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct PageSettings {
    /// One of them is for second statements.
    pub(crate) connections: NonZeroU32,
    /// For so long, a page has only one statement.
    pub(crate) second_after: Duration,
}

impl PageSettings {
    /// For five searches at once.
    pub(crate) const DEFAULT: Self = Self {
        connections: NonZeroU32::new(6).expect("not zero"),
        second_after: Duration::from_millis(250),
    };

    pub(crate) fn racer(self, pool: &PgPool) -> Racer {
        // Or the metric would be missing until the first one.
        LazyLock::force(&SHOW_SECOND);
        let count = |end| SECOND.count(end);
        Racer::beside(pool, self.connections, self.second_after, count)
    }
}

static SECOND: SecondEnds = SecondEnds::new();

static SHOW_SECOND: LazyLock<()> = LazyLock::new(|| {
    register_computed_counters(
        "bitmagnet_search_slow_pages_total",
        "Pages of a search whose first statement took long, by what became of the second one.",
        ["second"],
        || SECOND.each().map(|(name, count)| ([name], count)),
    );
});
