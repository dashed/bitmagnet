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

mod app_config;
mod batch_write;
mod blocked_torrents;
mod budget;
mod causes;
mod chunks;
#[cfg(test)]
mod counted_memory;
mod course;
mod downstream_composition;
mod get_peers;
mod info_hash_triage;
mod lookup_end;
mod node_query;
mod observe_info_hash;
mod observe_only_supervisor;
mod peer_wire_meta_info_requester;
mod persist_source;
mod persist_source_route;
mod persist_torrent;
mod persist_torrent_route;
mod persist_torrent_worker;
mod pg_save;
mod pg_source_batch_writer;
mod pg_torrent_batch_writer;
mod pg_torrent_triage_lookup;
mod pg_torrent_v2_lookup;
mod pipeline_supervisor;
mod rate_limited_meta_info_requester;
mod request_meta_info;
mod request_meta_info_route;
mod save_filter;
mod scrape;
mod search;
mod stage;
mod stage_places;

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
pub use batch_write::{DhtBatchWriteError, DhtBatchWriter};
pub use blocked_torrents::PgBlockedTorrents;
pub use budget::{DhtBudgetStats, DhtHeldInfo};
pub use course::DhtCrawlerPipelineLifecycle;
pub use info_hash_triage::{
    DhtInfoHashBlockFilter, DhtInfoHashTriageStats, DhtInfoHashTriageWorker,
    DhtInfoHashTriageWorkerExit, DhtTorrentTriageLookup,
};
pub use observe_only_supervisor::{
    DhtCrawlerObserveOnlyConfig, DhtCrawlerObserveOnlyExit,
    DhtCrawlerObserveOnlyObservabilityHandle, DhtCrawlerObserveOnlyObservabilitySnapshot,
    DhtCrawlerObserveOnlySupervisor,
};
pub use persist_source::{
    DhtPersistSourceWorker, DhtPersistSourceWorkerExit, DhtPersistSourceWorkerStats,
    DhtSourceBatchWriter,
};
pub use persist_source_route::{dht_persist_source_channel, DhtPersistSourceRequest};
pub use persist_torrent::{
    DhtTorrentFileSummaryWrite, DhtTorrentFileWrite, DhtTorrentPiecesWrite, DhtTorrentPlanConfig,
    DhtTorrentSourceLinkWrite, DhtTorrentTransactionPlan, DhtTorrentWrite,
    DHT_TORRENT_CLASSIFIER_BATCH_LIMIT,
};
pub use persist_torrent_route::{
    dht_persist_torrent_channel, DhtPersistTorrentInput, DhtPersistTorrentRequest,
};
pub use persist_torrent_worker::{
    DhtPersistTorrentWorker, DhtPersistTorrentWorkerConfig, DhtPersistTorrentWorkerExit,
    DhtPersistTorrentWorkerStats, DhtPersistTorrentWorkerStatsHandle, DhtTorrentBatchWriter,
};
pub use pg_save::PgSaveLimits;
pub use pg_source_batch_writer::PgDhtSourceBatchWriter;
pub use pg_torrent_batch_writer::PgDhtTorrentBatchWriter;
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
pub use save_filter::DhtSaveFilter;
pub use stage::DhtCrawlerStagePlaces;

pub(crate) use app_config::DhtCrawlerAppProjectionError;
pub(crate) use downstream_composition::{
    DhtCrawlerDownstreamComposition, DhtCrawlerDownstreamConfig, DhtCrawlerDownstreamConfigError,
    DhtCrawlerDownstreamLaneConfig, DhtCrawlerDownstreamStatsHandle, DhtCrawlerDownstreamWorkers,
};
pub(crate) use get_peers::{
    DhtGetPeersWorker, DhtGetPeersWorkerExit, DhtGetPeersWorkerStats, DhtGetPeersWorkerStatsHandle,
};
pub(crate) use info_hash_triage::{
    DhtInfoHashTriageConfig, DhtInfoHashTriageStatsHandle, DhtTorrentTriageRow,
    SystemDhtInfoHashTriageClock, TriageCollaboratorError,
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
pub(crate) use persist_source_route::{DhtPersistSourceInput, DhtPersistSourceReceiver};
pub(crate) use persist_torrent_route::DhtPersistTorrentReceiver;
pub(crate) use persist_torrent_worker::{
    DhtExistingV2Row, DhtTorrentV2Lookup, PersistTorrentCollaboratorError,
};
pub(crate) use pipeline_supervisor::DhtCrawlerPipelineLifecycleHandle;
pub(crate) use request_meta_info::{
    DefaultDhtMetaInfoBanningChecker, DhtInfoHashBlocker, DhtMetaInfoBanningChecker,
    DhtMetaInfoRequester, DhtRequestMetaInfoWorker, DhtRequestMetaInfoWorkerExit,
    DhtRequestMetaInfoWorkerStats, DhtRequestMetaInfoWorkerStatsHandle,
    RequestMetaInfoCollaboratorError,
};
pub(crate) use request_meta_info_route::{
    dht_request_meta_info_channel_with_capacity, DhtMetaInfoRequest, DhtRequestMetaInfoInput,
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
pub(crate) use persist_source_route::DHT_PERSIST_SOURCE_ROUTE_CAPACITY;
#[cfg(test)]
pub(crate) use persist_torrent_route::DHT_PERSIST_TORRENT_ROUTE_CAPACITY;
#[cfg(test)]
pub(crate) use request_meta_info_route::dht_request_meta_info_channel;
