//! Owned database- and policy-dependent DHT crawler behavior above the
//! protocol, runtime, scheduler, and maintenance primitives in `bitmagnet-dht`.
//!
//! This crate consumes typed DHT discovery products and makes database- and
//! policy-dependent routing decisions. The core worker still receives injected
//! collaborators, while this crate supplies concrete adapters for PostgreSQL
//! triage lookup and the blocked torrents. A staged pipeline
//! supervisor owns the constructed crawler lifecycle. The separate
//! `bitmagnet-dht-crawler-app` crate supplies secret-free CLI configuration,
//! environment-only database loading, process supervision, health endpoints,
//! and an executable. Live PostgreSQL, image, restore/rollback, and deployment
//! admission remain deferred.

#[cfg(test)]
extern crate self as bitmagnet_dht_crawler;

mod app_config;
mod batch_write;
mod blocked_torrents;
mod budget;
mod cached_blocked_torrents;
mod chunks;
mod closer_nodes;
#[cfg(test)]
mod counted_memory;
mod course;
mod downstream_composition;
mod get_peers;
mod info_hash_triage;
mod lookup_end;
mod mse;
mod node_query;
mod observe_info_hash;
mod observe_only_supervisor;
mod other_names;
mod peer_wire_meta_info_requester;
mod persist_source;
mod persist_torrent;
mod persist_torrent_worker;
mod pg_insert;
mod pg_save;
mod pg_source_batch_writer;
mod pg_torrent_batch_writer;
mod pg_torrent_triage_lookup;
mod pg_torrent_v2_lookup;
mod pipeline_supervisor;
mod questions;
mod rate_limited_meta_info_requester;
mod refusals;
mod request_meta_info;
mod routes;
mod scrape;
mod search;
mod stage;
mod stage_places;

#[cfg(test)]
#[path = "../../bitmagnet-queue/tests/lean_program/mod.rs"]
mod lean_program;

#[cfg(test)]
mod composition_parity;

#[cfg(test)]
mod get_peers_parity;

#[cfg(test)]
mod peer_wire_meta_info_requester_parity;

#[cfg(test)]
mod request_meta_info_parity;

#[cfg(test)]
mod persist_source_parity;

#[cfg(test)]
mod persist_torrent_parity;

#[cfg(test)]
mod scrape_parity;

pub use app_config::{
    DhtCrawlerAppConfig, DhtCrawlerAppConfigError, DhtCrawlerAppProjection,
    DhtCrawlerObserveOnlyAppConfig,
};
pub use batch_write::DhtBatchWriter;
pub use blocked_torrents::{DhtOtherNameMarker, PgBlockedTorrents};
pub use budget::{DhtBudgetStats, DhtHeldInfo};
pub use cached_blocked_torrents::CachedBlockedTorrentsStats;
pub use course::DhtCrawlerPipelineLifecycle;
pub use info_hash_triage::{
    DhtInfoHashBlockFilter, DhtInfoHashTriageStats, DhtInfoHashTriageWorker,
    DhtInfoHashTriageWorkerExit, DhtTorrentTriageLookup, DhtTorrentTriageRow,
};
pub use observe_only_supervisor::{
    DhtCrawlerObserveOnlyConfig, DhtCrawlerObserveOnlyExit,
    DhtCrawlerObserveOnlyObservabilityHandle, DhtCrawlerObserveOnlyObservabilitySnapshot,
    DhtCrawlerObserveOnlySupervisor,
};
pub use other_names::DhtOtherNameBlocker;
pub use persist_source::{
    DhtPersistSourceWorker, DhtPersistSourceWorkerExit, DhtPersistSourceWorkerStats,
    DhtSourceBatchWriter,
};
pub use persist_torrent::{
    DhtTorrentFileSummaryWrite, DhtTorrentFileWrite, DhtTorrentPiecesWrite, DhtTorrentPlanConfig,
    DhtTorrentWrite, FileListWriteMode, DHT_TORRENT_CLASSIFIER_BATCH_LIMIT,
};
pub use persist_torrent_worker::{
    BlobEncoderHook, DhtPersistTorrentWorker, DhtPersistTorrentWorkerConfig,
    DhtPersistTorrentWorkerExit, DhtPersistTorrentWorkerStats, DhtPersistTorrentWorkerStatsHandle,
    DhtTorrentBatchWriter,
};
pub use pg_save::{PgDhtSourceBatchWriter, PgDhtTorrentBatchWriter, PgSaveLimits};
pub use pg_torrent_triage_lookup::PgDhtTorrentTriageLookup;
pub use pg_torrent_v2_lookup::PgDhtTorrentV2Lookup;
pub use pipeline_supervisor::{
    DhtCrawlerPipelineDownstreamObservabilitySnapshot, DhtCrawlerPipelineExit,
    DhtCrawlerPipelineHandles, DhtCrawlerPipelineMaintenanceObservabilitySnapshot,
    DhtCrawlerPipelineObservabilityHandle, DhtCrawlerPipelineObservabilitySnapshot,
    DhtCrawlerPipelineObservedLifecycle, DhtCrawlerPipelinePlaces,
    DhtCrawlerPipelineRuntimeObservabilitySnapshot, DhtCrawlerPipelineStartError,
    DhtCrawlerPipelineSupervisor,
};
pub use questions::DhtLookupError;
pub use refusals::DhtMetaInfoRefusals;
pub use routes::{
    dht_persist_source_channel, dht_persist_torrent_channel, DhtPersistSourceRequest,
    DhtPersistTorrentInput, DhtPersistTorrentRequest,
};
pub use stage::{test_stage_stop, DhtCrawlerStagePlaces, StageStop};

pub(crate) use app_config::DhtCrawlerAppProjectionError;
pub(crate) use cached_blocked_torrents::{CachedBlockedTorrents, CachedBlockedTorrentsStatsHandle};
pub(crate) use downstream_composition::{
    DhtCrawlerDownstreamComposition, DhtCrawlerDownstreamConfig, DhtCrawlerDownstreamConfigError,
    DhtCrawlerDownstreamLaneConfig, DhtCrawlerDownstreamStatsHandle, DhtCrawlerDownstreamWorkers,
};
pub(crate) use get_peers::{
    DhtGetPeersWorker, DhtGetPeersWorkerExit, DhtGetPeersWorkerStats, DhtGetPeersWorkerStatsHandle,
};
pub(crate) use info_hash_triage::{
    DhtInfoHashTriageConfig, DhtInfoHashTriageStatsHandle, SystemDhtInfoHashTriageClock,
};
pub(crate) use observe_info_hash::{
    DhtInfoHashObservationStats, DhtInfoHashObservationStatsHandle, DhtInfoHashObservationWorker,
    DhtInfoHashObservationWorkerExit,
};
pub(crate) use observe_only_supervisor::DhtCrawlerObserveOnlyConfigError;
pub(crate) use peer_wire_meta_info_requester::{
    random_metainfo_peer_id, DhtPeerWireMetaInfoRequester, DhtPeerWireMetaInfoRequesterConfig,
};
pub(crate) use persist_source::{DhtPersistSourceWorkerStatsHandle, DhtSourceWrite};
pub(crate) use persist_torrent_worker::{DhtExistingV2Row, DhtTorrentV2Lookup};
pub(crate) use pipeline_supervisor::DhtCrawlerPipelineLifecycleHandle;
pub(crate) use request_meta_info::{
    DhtInfoHashBlocker, DhtMetaInfoRequester, DhtRequestMetaInfoWorker,
    DhtRequestMetaInfoWorkerExit, DhtRequestMetaInfoWorkerStats,
    DhtRequestMetaInfoWorkerStatsHandle, RequestMetaInfoCollaboratorError,
};
pub(crate) use routes::{
    dht_request_meta_info_channel_with_capacity, DhtMetaInfoRequest, DhtPersistSourceInput,
    DhtPersistSourceReceiver, DhtPersistTorrentReceiver, DhtRequestMetaInfoInput,
    DhtRequestMetaInfoReceiver, DHT_REQUEST_META_INFO_ROUTE_CAPACITY,
};
pub(crate) use scrape::{
    DhtScrapeWorker, DhtScrapeWorkerConfig, DhtScrapeWorkerExit, DhtScrapeWorkerStats,
    DhtScrapeWorkerStatsHandle,
};

#[cfg(test)]
pub(crate) use app_config::DhtCrawlerAppConfigErrorKind;
#[cfg(test)]
pub(crate) use peer_wire_meta_info_requester::DhtPeerWireMetaInfoRequesterError;
#[cfg(test)]
pub(crate) use persist_source::DhtPersistSourceWorkerConfig;
#[cfg(test)]
pub(crate) use routes::{
    dht_request_meta_info_channel, DHT_PERSIST_SOURCE_ROUTE_CAPACITY,
    DHT_PERSIST_TORRENT_ROUTE_CAPACITY,
};
