//! Which jobs of `process_torrent` a worker claims.
//!
//! [`ProcessTorrentAdmission::of`] decides it from the worker's settings, and
//! [`ProcessTorrentAdmission::claim`] has the statement for it, together with the
//! value that this statement needs. Neither has I/O. What a statement takes is said
//! beside it, in `process_torrent_pg.rs`.

#[cfg(kani)]
mod proofs;

use bitmagnet_job_plan::Consumer;

use crate::process_torrent_pg::{
    ADMITTED_FLAGS_ON_PROCESS_TORRENT_CLAIM_SQL, ADMITTED_PROCESS_TORRENT_CLAIM_SQL,
    ORGANIC_PROCESS_TORRENT_CLAIM_SQL, SOLE_PROCESS_TORRENT_CLAIM_SQL,
};

/// The settings of a worker that say which jobs it can and may do.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(kani, derive(kani::Arbitrary))]
pub struct Abilities {
    /// Its classifier can ask TMDB and the search.
    pub live: bool,
    /// It is the queue's only consumer.
    pub sole: bool,
    /// It does what a crawler queues, up to this priority.
    pub organic_max_priority: Option<i32>,
}

/// Which payloads an admitted claim takes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(kani, derive(kani::Arbitrary))]
pub enum ProcessTorrentAdmission {
    /// Explicit `default` workflow with all three attach flags JSON `false`
    /// ([`ADMITTED_PROCESS_TORRENT_CLAIM_SQL`], migration 00035).
    FlagsOff,
    /// [`Self::FlagsOff`], or the same with all three flags JSON `true`
    /// ([`ADMITTED_FLAGS_ON_PROCESS_TORRENT_CLAIM_SQL`], migration 00036).
    FlagsOffOrOn,
    /// Every organic payload
    /// ([`ORGANIC_PAYLOAD_PREDICATE`](crate::ORGANIC_PAYLOAD_PREDICATE)) at a
    /// priority of at most `max_priority` ([`ORGANIC_PROCESS_TORRENT_CLAIM_SQL`]).
    ///
    /// Not a superset of [`Self::FlagsOffOrOn`]: an explicit payload above
    /// the bound stays with Go.
    Organic { max_priority: i32 },
    /// Every payload at every priority ([`SOLE_PROCESS_TORRENT_CLAIM_SQL`]),
    /// for a worker that is the queue's only consumer. The handler serves the
    /// [`Self::Organic`] payloads and fails the rest.
    ///
    /// It takes no bound: a job above one would wait for ever, with nobody
    /// else to claim it.
    Sole,
}

/// The statement of a claim. `$1` is the list of the jobs that it skips.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ClaimSql {
    /// It takes jobs of any priority.
    OfAnyPriority(&'static str),
    /// It takes jobs up to this priority, its `$2`.
    UpTo(&'static str, i32),
}

impl ProcessTorrentAdmission {
    /// What a worker with these abilities claims.
    ///
    /// Without a live classifier it can only do what needs none, whatever else is
    /// set. The only consumer has no bound, also if one is set.
    #[must_use]
    pub const fn of(worker: Abilities) -> Self {
        match worker {
            Abilities { live: false, .. } => Self::FlagsOff,
            Abilities { sole: true, .. } => Self::Sole,
            Abilities {
                organic_max_priority: Some(max_priority),
                ..
            } => Self::Organic { max_priority },
            Abilities {
                organic_max_priority: None,
                ..
            } => Self::FlagsOffOrOn,
        }
    }

    /// Who can take a refused job after this claim. Use the admission of the
    /// poll that took it, including when deciding how long to leave it alone.
    #[must_use]
    pub const fn consumer(self) -> Consumer {
        match self {
            Self::Sole => Consumer::Sole,
            Self::FlagsOff | Self::FlagsOffOrOn | Self::Organic { .. } => Consumer::Shared,
        }
    }

    pub(crate) const fn claim(self) -> ClaimSql {
        match self {
            Self::FlagsOff => ClaimSql::OfAnyPriority(ADMITTED_PROCESS_TORRENT_CLAIM_SQL),
            Self::FlagsOffOrOn => {
                ClaimSql::OfAnyPriority(ADMITTED_FLAGS_ON_PROCESS_TORRENT_CLAIM_SQL)
            }
            Self::Organic { max_priority } => {
                ClaimSql::UpTo(ORGANIC_PROCESS_TORRENT_CLAIM_SQL, max_priority)
            }
            Self::Sole => ClaimSql::OfAnyPriority(SOLE_PROCESS_TORRENT_CLAIM_SQL),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// These are all admissions, but for the number, about which the proofs are.
    #[test]
    fn each_admission_has_its_own_claim() {
        use ProcessTorrentAdmission as Admission;
        for (admission, claim) in [
            (
                Admission::FlagsOff,
                ClaimSql::OfAnyPriority(ADMITTED_PROCESS_TORRENT_CLAIM_SQL),
            ),
            (
                Admission::FlagsOffOrOn,
                ClaimSql::OfAnyPriority(ADMITTED_FLAGS_ON_PROCESS_TORRENT_CLAIM_SQL),
            ),
            (
                Admission::Organic { max_priority: 4 },
                ClaimSql::UpTo(ORGANIC_PROCESS_TORRENT_CLAIM_SQL, 4),
            ),
            (
                Admission::Sole,
                ClaimSql::OfAnyPriority(SOLE_PROCESS_TORRENT_CLAIM_SQL),
            ),
        ] {
            assert_eq!(admission.claim(), claim, "{admission:?}");
            let (sql, is_bound) = match claim {
                ClaimSql::OfAnyPriority(sql) => (sql, false),
                ClaimSql::UpTo(sql, _) => (sql, true),
            };
            assert_eq!(sql.contains("$2"), is_bound, "{admission:?}");
            assert_eq!(sql.contains("priority <= $2"), is_bound, "{admission:?}");
        }
    }
}
