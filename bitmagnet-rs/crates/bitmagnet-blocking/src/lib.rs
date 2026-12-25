//! Deletes torrents for good: whoever deletes one here also blocks its hash, in the
//! same transaction, so that the crawler doesn't save it again.
//!
//! There are two ways. [`delete_and_block`] is for whoever knows the hash and wants
//! the torrent gone, whatever it is ([`Doomed`] says who that can be). [`UnchangedTorrents`] is for a job that has
//! classified the torrent, and deletes it only if it is still what was read.
//!
//! The hashes are kept in one filter, which Go shares ([`blocked`] asks it).
//! Nothing waits in memory: a hash is blocked once the transaction is committed, for
//! every process at the same time.

mod deletion;
mod filter;
mod versions;

pub use deletion::{delete_and_block, Doomed};
pub use filter::{blocked, check_filter, check_rights, BlockError, BlockStep};
pub use versions::{input_versions, InputVersion, UnchangedTorrents, Written};
