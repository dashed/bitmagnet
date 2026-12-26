//! The one order in which our transactions wait for locks in PostgreSQL.
//!
//! Transactions that wait for each other in a circle wait for ever. There is no circle if each one
//! only waits for what comes later in one order than everything that it holds. [`Lock`] is that
//! order, and there is no other list of it: `bitmagnet_db::Write` asks [`Lock::may_wait_for`] while
//! it is compiled, and the model `lock_order.spock` is compared with [`Lock::ALL`].
//!
//! What is proven about it is in `bitmagnet-proofs/LockOrder`. The crate has no dependency and is
//! written plainly, so that it can be translated for that.
//!
//! **Several locks of one kind** are taken in one go, sorted by their key. The statement needs an
//! `ORDER BY` of its own for that: PostgreSQL locks rows in the order in which it finds them.
//!
//! **What never waits,** such as `SKIP LOCKED`, can't close a circle. But somebody else can wait for
//! what it has locked, so it counts as held.
//!
//! **What this doesn't know.** Go's transactions, and whoever locks rows by hand, have orders of
//! their own. PostgreSQL still ends a circle with one of those.

#![cfg_attr(not(test), no_std)]
#![forbid(unsafe_code)]

/// What a transaction can wait for, from the first to the last.
#[derive(Clone, Copy, Debug)]
pub enum Lock {
    /// A job that is being worked on. The transaction that claims it holds it until the job is done,
    /// and those that do its work begin here too.
    Claim,
    /// The names of sources, `torrent_sources`.
    SourceNames,
    /// `torrents`. Whoever writes anything that hangs on a torrent locks the torrent first, at least
    /// `FOR NO KEY UPDATE`, which only one can have. The foreign key by itself takes `FOR KEY SHARE`,
    /// and several can have that at once. So whoever has the torrent alone never waits for its files,
    /// tags or contents, and those have no place here.
    Torrents,
    /// `torrent_hints`, which others can write that only share the torrent.
    Hints,
    /// `torrents_torrent_sources`, as well.
    Sources,
    /// `content`, all rows of it, and then what several films can share, such as `content_collections`.
    Films,
    /// `deleted_torrents`, the record of deletions.
    Deletions,
    /// The filter of deleted torrents: its advisory lock, and then its large object.
    Filter,
    /// Jobs that are added. A job with the same fingerprint may be ending just now.
    Jobs,
    /// The last lock for a claim. A separate transaction that records or removes the start
    /// waits only for that claim's note. It never locks the job. At settlement the worker
    /// can remove the note and mark its claimed job done. Then anyone adding the same job waits.
    Settled,
}

impl Lock {
    /// All of them, in their order.
    pub const ALL: [Self; 10] = [
        Self::Claim,
        Self::SourceNames,
        Self::Torrents,
        Self::Hints,
        Self::Sources,
        Self::Films,
        Self::Deletions,
        Self::Filter,
        Self::Jobs,
        Self::Settled,
    ];

    /// The place in the order.
    #[must_use]
    pub const fn rank(self) -> u8 {
        match self {
            Self::Claim => 1,
            Self::SourceNames => 2,
            Self::Torrents => 3,
            Self::Hints => 4,
            Self::Sources => 5,
            Self::Films => 6,
            Self::Deletions => 7,
            Self::Filter => 8,
            Self::Jobs => 9,
            Self::Settled => 10,
        }
    }

    /// Whether a transaction may wait for `next` if nothing that it holds is later than `self`.
    #[must_use]
    pub const fn may_wait_for(self, next: Self) -> bool {
        self.rank() < next.rank()
    }
}

#[cfg(test)]
mod tests {
    use super::Lock;

    #[test]
    fn the_list_is_the_order() {
        for (i, one) in Lock::ALL.into_iter().enumerate() {
            for (j, other) in Lock::ALL.into_iter().enumerate() {
                assert_eq!(one.may_wait_for(other), i < j, "{one:?}, {other:?}");
            }
        }
    }
}
