//! What the path index says to one search: an answer that names what it lacks, or why it has none.

use std::collections::BTreeSet;

/// Whether the path index may answer, as the last health check found it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Trust {
    /// It serves, and it is not too far behind.
    Trusted,
    /// The check could not reach it, or it does not serve.
    Unavailable,
    /// It is too far behind the database, or it does not know how far.
    Behind,
}

impl Trust {
    /// Why a search may not ask the index, if it may not.
    #[must_use]
    pub const fn declined(self) -> Option<Reason> {
        match self {
            Self::Trusted => None,
            Self::Unavailable => Some(Reason::IndexUnavailable),
            Self::Behind => Some(Reason::IndexBehind),
        }
    }
}

/// Why PostgreSQL has to answer in place of the path index.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reason {
    /// The last health check could not reach the index, or it does not serve.
    IndexUnavailable,
    /// The last health check found the index too far behind.
    IndexBehind,
    /// The index was asked, and failed.
    IndexFailed,
    /// The index's part of the time was over before a candidate was read.
    IndexTimedOut,
    /// The index named candidates, and PostgreSQL could not read them.
    CandidatesUnreadable,
}

/// Something that an answer from the path index lacks.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Missing {
    /// Torrents that there was no time to read.
    Time,
    /// Torrents that there was no memory to read.
    Memory,
    /// Torrents with too many files, or too large a list of them.
    LargeTorrents,
    /// The facets.
    Facets,
}

/// What the path index says to one search.
#[derive(Debug, Clone, PartialEq)]
pub enum PathAnswer<T> {
    /// The answer, and what it lacks.
    Served {
        /// The answer.
        result: T,
        /// What it lacks.
        missing: BTreeSet<Missing>,
    },
    /// This search can't use the index, or none is set up. So nothing went wrong.
    Unsuited,
    /// The search can use the index, but there is no answer from it.
    Declined(Reason),
}

impl<T> PathAnswer<T> {
    /// The same answer in another form.
    pub fn map<U>(self, change: impl FnOnce(T) -> U) -> PathAnswer<U> {
        match self {
            Self::Served { result, missing } => PathAnswer::Served {
                result: change(result),
                missing,
            },
            Self::Unsuited => PathAnswer::Unsuited,
            Self::Declined(reason) => PathAnswer::Declined(reason),
        }
    }
}
