//! More silent peers than a crawler has places.
//!
//! With the smallest scaling factor, 40 requests for metadata run at once. Here are 60 torrents whose
//! peers take the connection and say nothing. The others appear once a crawler has met those. If it
//! doesn't get its places back, it saves none of them.

use std::time::Duration;

use bitmagnet_crawler_network::{PeerDoes, Shape};

use super::network::Event;
use super::run::{Case, Trouble};

/// How many requests for metadata run at once.
pub(crate) const PLACES: usize = 40;
const SILENT: usize = 60;

pub(crate) fn case() -> Case {
    let mut world = Shape {
        seed: 20_261_227,
        nodes: 10,
        torrents: SILENT + 12,
        interval: Duration::from_secs(60),
        ..Shape::default()
    }
    .world();
    for torrent in &mut world.torrents[..SILENT] {
        torrent.peers = vec![PeerDoes::Silent];
    }
    for torrent in &mut world.torrents[SILENT..] {
        torrent.peers = vec![PeerDoes::Gives];
        torrent.appears_at = Duration::from_secs(45);
    }
    Case {
        world,
        trouble: Trouble::None,
        scaling_factor: 1,
        read_after_exit: false,
    }
}

/// Whether a crawler has reached one of the silent peers.
pub(crate) fn is_silent(event: &Event) -> bool {
    matches!(event, Event::Connects(torrent, _) if *torrent < SILENT)
}
