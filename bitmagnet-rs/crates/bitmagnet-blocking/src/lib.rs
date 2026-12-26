//! Deletes torrents for good: whoever deletes one here also blocks its hash, in the
//! same transaction, so that the crawler doesn't save it again.
//!
//! There are three ways. [`delete_and_block`] is for whoever knows the hash and wants
//! the torrent gone, whatever it is ([`Doomed`] says who that can be). [`UnchangedTorrents`] is for a job that has
//! classified the torrent, and deletes it only if it is still what was read.
//! [`delete_seen`] is for a user, and deletes a torrent only if it is the one that the
//! user saw, whatever has been written about it since.
//!
//! The hashes are kept in one filter, which Go shares ([`blocked`] asks it). Whoever saves torrents
//! asks it with [`blocked_until_the_end`], in the transaction that saves them.
//! Nothing waits in memory: a hash is blocked once the transaction is committed, for
//! every process at the same time.

mod deletion;
mod filter;
mod seen;
mod versions;

pub use deletion::{delete_and_block, Doomed};
pub use filter::{
    blocked, blocked_until_the_end, check_filter, check_rights, BlockError, BlockStep,
};
pub use seen::{delete_seen, DeletedSeen};
pub use versions::{input_versions, InputVersion, UnchangedTorrents, Written};
