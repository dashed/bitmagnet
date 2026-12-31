//! The queues to triage, to get-peers and to scrape. They take the same requests.

use std::net::SocketAddr;
use std::num::NonZeroUsize;

use crate::queue::{queue, GetPeers, QueueInput, QueueReceiver, Scrape, Triage};
use crate::InfoHash;

/// How much the queue to triage takes, as in Go. The batches that triage makes of it are not
/// in that number.
pub const DHT_INFO_HASH_TRIAGE_DEFAULT_CAPACITY: usize = 100;

/// How much the queue to get-peers takes, as in Go.
pub const DHT_GET_PEERS_ROUTE_CAPACITY: usize = 100;

/// How much the queue to scrape takes, as in Go.
pub const DHT_SCRAPE_ROUTE_CAPACITY: usize = 100;

/// A hash, and the DHT node that named it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DhtInfoHashTriageRequest {
    pub info_hash: InfoHash,
    pub source_node_addr: SocketAddr,
}

pub type DhtInfoHashTriageInput = QueueInput<Triage, DhtInfoHashTriageRequest>;
pub type DhtInfoHashTriageReceiver = QueueReceiver<Triage, DhtInfoHashTriageRequest>;
pub type DhtGetPeersInput = QueueInput<GetPeers, DhtInfoHashTriageRequest>;
pub type DhtGetPeersReceiver = QueueReceiver<GetPeers, DhtInfoHashTriageRequest>;
pub type DhtScrapeInput = QueueInput<Scrape, DhtInfoHashTriageRequest>;
pub type DhtScrapeReceiver = QueueReceiver<Scrape, DhtInfoHashTriageRequest>;

/// # Panics
///
/// If the limit is more than [`crate::DHT_CHANNEL_MAX_CAPACITY`]. The same goes for the others.
#[must_use]
pub fn dht_info_hash_triage_channel(
    capacity: NonZeroUsize,
) -> (DhtInfoHashTriageInput, DhtInfoHashTriageReceiver) {
    queue(capacity)
}

#[must_use]
pub fn dht_get_peers_channel() -> (DhtGetPeersInput, DhtGetPeersReceiver) {
    queue(NonZeroUsize::new(DHT_GET_PEERS_ROUTE_CAPACITY).unwrap())
}

/// # Panics
///
/// As [`dht_info_hash_triage_channel`].
#[must_use]
pub fn dht_get_peers_channel_with_capacity(
    capacity: NonZeroUsize,
) -> (DhtGetPeersInput, DhtGetPeersReceiver) {
    queue(capacity)
}

#[must_use]
pub fn dht_scrape_channel() -> (DhtScrapeInput, DhtScrapeReceiver) {
    queue(NonZeroUsize::new(DHT_SCRAPE_ROUTE_CAPACITY).unwrap())
}

/// # Panics
///
/// As [`dht_info_hash_triage_channel`].
#[must_use]
pub fn dht_scrape_channel_with_capacity(
    capacity: NonZeroUsize,
) -> (DhtScrapeInput, DhtScrapeReceiver) {
    queue(capacity)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_queues_take_as_much_as_in_go() {
        let limits = [
            DHT_INFO_HASH_TRIAGE_DEFAULT_CAPACITY,
            dht_get_peers_channel().1.length().limit(),
            dht_scrape_channel().1.length().limit(),
        ];
        assert_eq!(limits, [100; 3]);
        let capacity = NonZeroUsize::new(7).unwrap();
        let limits = [
            dht_info_hash_triage_channel(capacity).1.length().limit(),
            dht_get_peers_channel_with_capacity(capacity)
                .1
                .length()
                .limit(),
            dht_scrape_channel_with_capacity(capacity)
                .1
                .length()
                .limit(),
        ];
        assert_eq!(limits, [7; 3]);
    }
}
