//! Which jobs of `process_torrent` a worker claims.
//!
//! [`ProcessTorrentAdmission::of`] decides it from the worker's settings, and
//! [`ProcessTorrentAdmission::claim`] picks the claim kind and optional priority
//! bound. Neither has I/O. The SQL statements themselves live in `claim.rs`.

#[cfg(kani)]
mod proofs;

use bitmagnet_job_plan::Consumer;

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

/// Which of `claim.rs`'s `process_torrent` statements a claim runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ClaimKind {
    FlagsOff,
    FlagsOffOrOn,
    Organic,
    Sole,
}

/// The statement kind of a claim. `$1` is the list of the jobs that it skips.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ClaimSql {
    /// It takes jobs of any priority.
    OfAnyPriority(ClaimKind),
    /// It takes jobs up to this priority, its `$2`.
    UpTo(ClaimKind, i32),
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
            Self::FlagsOff => ClaimSql::OfAnyPriority(ClaimKind::FlagsOff),
            Self::FlagsOffOrOn => ClaimSql::OfAnyPriority(ClaimKind::FlagsOffOrOn),
            Self::Organic { max_priority } => ClaimSql::UpTo(ClaimKind::Organic, max_priority),
            Self::Sole => ClaimSql::OfAnyPriority(ClaimKind::Sole),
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
                ClaimSql::OfAnyPriority(ClaimKind::FlagsOff),
            ),
            (
                Admission::FlagsOffOrOn,
                ClaimSql::OfAnyPriority(ClaimKind::FlagsOffOrOn),
            ),
            (
                Admission::Organic { max_priority: 4 },
                ClaimSql::UpTo(ClaimKind::Organic, 4),
            ),
            (Admission::Sole, ClaimSql::OfAnyPriority(ClaimKind::Sole)),
        ] {
            assert_eq!(admission.claim(), claim, "{admission:?}");
        }
    }
}
