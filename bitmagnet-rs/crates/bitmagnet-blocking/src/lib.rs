//! Deletes torrents for good: whoever deletes one here also blocks its hash, in the
//! same transaction, so that the crawler doesn't save it again.
//!
//! There are three ways. [`delete_and_block`] is for whoever knows the hash and wants
//! the torrent gone, whatever it is. [`Doomed`] says who can ask for that.
//! [`UnchangedTorrents`] is for a job that has
//! classified the torrent, and deletes it only if it is still what was read.
//! [`delete_seen`] is for a user, and deletes a torrent only if it is the one that the
//! user saw, whatever has been written about it since.
//!
//! Go and Rust share a filter ([`blocked`] asks it). The Rust crawler calls [`blocked_until_the_end`]
//! in the transaction that saves the torrents. A deletion here writes the filter before committing.
//! [`block_other_name`] can add the other name of a blocked torrent without deleting anything.
//! Go's crawler can still have an older copy in memory.

mod deletion;
mod filter;
mod seen;
mod versions;

pub use deletion::{delete_and_block, Doomed};
pub use filter::{
    block_other_name, blocked, blocked_until_the_end, check_filter, read_filter, BlockError,
    BlockStep,
};
pub use seen::{delete_seen, NotDeleted};
pub use versions::{input_versions, InputVersion, UnchangedTorrents, Written};
