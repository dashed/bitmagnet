//! The queues to the stages that fetch and save. Those before them are in `bitmagnet-dht`.

use std::net::SocketAddr;
use std::num::NonZeroUsize;
use std::sync::Arc;

use bitmagnet_dht::queue::{
    queue, PersistSource, PersistTorrent, QueueInput, QueueReceiver, RequestMetaInfo,
};
use bitmagnet_dht::{InfoHash, ScrapeBloomFilter};

use crate::budget::DhtHeldInfo;

/// How much the queue to request-metainfo takes, as in Go.
pub(crate) const DHT_REQUEST_META_INFO_ROUTE_CAPACITY: usize = 100;

/// How much the queue to persist-torrent takes, as in Go.
pub(crate) const DHT_PERSIST_TORRENT_ROUTE_CAPACITY: usize = 1_000;

/// How much the queue to persist-source takes, as in Go.
pub(crate) const DHT_PERSIST_SOURCE_ROUTE_CAPACITY: usize = 1_000;

/// A hash, the DHT node that named it, and the peers to ask one after the other.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct DhtMetaInfoRequest {
    pub info_hash: InfoHash,
    pub source_node_addr: SocketAddr,
    pub peers: Vec<SocketAddr>,
}

/// A hash, the DHT node that named it, and metadata that belongs to the hash.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DhtPersistTorrentRequest {
    pub info_hash: InfoHash,
    pub source_node_addr: SocketAddr,
    pub meta_info: Arc<DhtHeldInfo>,
}

/// A hash, the DHT node that named it, and its answer to a scrape. `peers_bloom` becomes the
/// number of leechers later.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DhtPersistSourceRequest {
    pub info_hash: InfoHash,
    pub source_node_addr: SocketAddr,
    pub seeders_bloom: ScrapeBloomFilter,
    pub peers_bloom: ScrapeBloomFilter,
}

pub(crate) type DhtRequestMetaInfoInput = QueueInput<RequestMetaInfo, DhtMetaInfoRequest>;
pub(crate) type DhtRequestMetaInfoReceiver = QueueReceiver<RequestMetaInfo, DhtMetaInfoRequest>;
pub type DhtPersistTorrentInput = QueueInput<PersistTorrent, DhtPersistTorrentRequest>;
pub(crate) type DhtPersistTorrentReceiver = QueueReceiver<PersistTorrent, DhtPersistTorrentRequest>;
pub(crate) type DhtPersistSourceInput = QueueInput<PersistSource, DhtPersistSourceRequest>;
pub(crate) type DhtPersistSourceReceiver = QueueReceiver<PersistSource, DhtPersistSourceRequest>;

/// # Panics
///
/// If the limit is more than [`bitmagnet_dht::DHT_CHANNEL_MAX_CAPACITY`].
#[must_use]
pub(crate) fn dht_request_meta_info_channel_with_capacity(
    capacity: NonZeroUsize,
) -> (DhtRequestMetaInfoInput, DhtRequestMetaInfoReceiver) {
    queue(capacity)
}

#[must_use]
pub fn dht_persist_torrent_channel() -> (DhtPersistTorrentInput, DhtPersistTorrentReceiver) {
    queue(NonZeroUsize::new(DHT_PERSIST_TORRENT_ROUTE_CAPACITY).unwrap())
}

#[must_use]
pub fn dht_persist_source_channel() -> (DhtPersistSourceInput, DhtPersistSourceReceiver) {
    queue(NonZeroUsize::new(DHT_PERSIST_SOURCE_ROUTE_CAPACITY).unwrap())
}

#[cfg(test)]
pub(crate) fn dht_request_meta_info_channel(
) -> (DhtRequestMetaInfoInput, DhtRequestMetaInfoReceiver) {
    queue(NonZeroUsize::new(DHT_REQUEST_META_INFO_ROUTE_CAPACITY).unwrap())
}

#[cfg(test)]
pub(crate) fn dht_persist_torrent_channel_with_capacity(
    capacity: NonZeroUsize,
) -> (DhtPersistTorrentInput, DhtPersistTorrentReceiver) {
    queue(capacity)
}

#[cfg(test)]
pub(crate) fn dht_persist_source_channel_with_capacity(
    capacity: NonZeroUsize,
) -> (DhtPersistSourceInput, DhtPersistSourceReceiver) {
    queue(capacity)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_queues_take_as_much_as_in_go() {
        let limits = [
            dht_request_meta_info_channel().1.length().limit(),
            dht_persist_torrent_channel().1.length().limit(),
            dht_persist_source_channel().1.length().limit(),
        ];
        assert_eq!(limits, [100, 1_000, 1_000]);
    }
}
