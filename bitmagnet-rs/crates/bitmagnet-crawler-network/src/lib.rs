//! A made-up DHT for whole crawlers: who is there, what they know, and what they do.
//!
//! A [`World`] is plain data. It can be written down, drawn from a [`Shape`], or generated and made
//! smaller by Ephyra. What plays it is up to the user of this crate: real sockets, or a network in
//! memory on a clock that a test moves. So there are no sockets, no tasks and no clock in here. What
//! a peer says is here, for any stream: [`serve`].
//!
//! [`Value`] is for whoever plays the nodes and peers. It is written apart from the crates that the
//! crawler uses, because a mistake in one of them would otherwise be on both sides.

mod bencode;
mod counts;
mod info;
mod peer;
mod world;

pub use bencode::Value;
pub use counts::filter_of;
pub use info::{Content, Info, Version};
pub use peer::{serve, Served};
pub use world::{
    draw, is_one_of, At, Directory, Draws, Fate, HashOf, Node, PeerDoes, Range, Shape, Share,
    Speaks, Torrent, World,
};

/// The 20 bytes by which the DHT knows a torrent, or a node.
pub type Hash = [u8; 20];
