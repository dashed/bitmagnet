use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use axum::extract::State;
use axum::http::header::{CACHE_CONTROL, CONTENT_TYPE};
use axum::http::{HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use bitmagnet_common::metrics::{
    register_computed_counter, register_computed_counters, register_computed_gauge,
    register_computed_gauges, GaugeOf,
};
use bitmagnet_dht::{
    register_inbound_metrics, register_not_asked_metrics, DhtRuntimeHealthFailure,
    DhtRuntimeHealthStatus, WhoAsks,
};
use bitmagnet_dht_crawler::{
    DhtCrawlerPipelineObservabilityHandle, DhtCrawlerPipelineObservabilitySnapshot,
    DhtCrawlerPipelineObservedLifecycle, DhtCrawlerStagePlaces,
};
use serde::Serialize;

const MODE: &str = "writer";
const DATABASE_HEALTH_TIMEOUT: Duration = Duration::from_secs(2);
/// How long a batch may wait for a database that can save nothing, or gives no answer, before the writer
/// is not ready. A restart of the database is over by then.
const WAITS_LIMIT: Duration = Duration::from_secs(5 * 60);

type DatabaseHealthFuture = Pin<Box<dyn Future<Output = bool> + Send + 'static>>;

#[derive(Clone)]
struct WriterSnapshotSource {
    snapshot: Arc<dyn Fn() -> DhtCrawlerPipelineObservabilitySnapshot + Send + Sync>,
}

impl WriterSnapshotSource {
    fn from_handle(handle: DhtCrawlerPipelineObservabilityHandle) -> Self {
        Self {
            snapshot: Arc::new(move || handle.snapshot()),
        }
    }

    fn snapshot(&self) -> DhtCrawlerPipelineObservabilitySnapshot {
        (self.snapshot)()
    }

    #[cfg(test)]
    fn fixed(snapshot: DhtCrawlerPipelineObservabilitySnapshot) -> Self {
        Self {
            snapshot: Arc::new(move || snapshot.clone()),
        }
    }
}

#[derive(Clone)]
struct WriterStatusSource {
    snapshot: WriterSnapshotSource,
    database_health: Arc<dyn Fn() -> DatabaseHealthFuture + Send + Sync>,
}

impl WriterStatusSource {
    fn from_handle_and_pool(
        handle: DhtCrawlerPipelineObservabilityHandle,
        pool: bitmagnet_db::PgPool,
    ) -> Self {
        Self {
            snapshot: WriterSnapshotSource::from_handle(handle),
            database_health: Arc::new(move || {
                let pool = pool.clone();
                Box::pin(async move {
                    matches!(
                        tokio::time::timeout(DATABASE_HEALTH_TIMEOUT, bitmagnet_db::ping(&pool))
                            .await,
                        Ok(Ok(()))
                    )
                })
            }),
        }
    }

    fn snapshot(&self) -> DhtCrawlerPipelineObservabilitySnapshot {
        self.snapshot.snapshot()
    }

    async fn database_is_reachable(&self) -> bool {
        (self.database_health)().await
    }

    #[cfg(test)]
    fn fixed(snapshot: DhtCrawlerPipelineObservabilitySnapshot, database_reachable: bool) -> Self {
        Self {
            snapshot: WriterSnapshotSource::fixed(snapshot),
            database_health: Arc::new(move || Box::pin(async move { database_reachable })),
        }
    }
}

/// Stable, deliberately compact JSON projection for the writer process.
///
/// The response contains no database target, credentials, peer addresses,
/// torrent identities, payloads, or queue contents. Counter fields are sampled
/// independently and are not a transactional snapshot.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct DhtCrawlerWriterStatusResponse {
    pub mode: &'static str,
    pub status: &'static str,
    pub ready: bool,
    pub lifecycle: &'static str,
    pub database: DhtCrawlerWriterDatabaseStatus,
    pub runtime: DhtCrawlerWriterRuntimeStatus,
    pub writes: DhtCrawlerWriterWriteStatus,
}

/// Bounded database-health portion of the writer status response.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct DhtCrawlerWriterDatabaseStatus {
    pub reachable: bool,
}

/// Outbound-health portion of the writer status response.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct DhtCrawlerWriterRuntimeStatus {
    pub active: bool,
    pub health: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub health_failure: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub running_for_seconds: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_response_ago_seconds: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_success_ago_seconds: Option<f64>,
}

/// Minimal logical-write and ambiguity counters for operator admission.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct DhtCrawlerWriterWriteStatus {
    pub info_hashes_triaged: u64,
    /// How long some have been waiting for the database to say what it has of them. Then the same is asked
    /// again.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub info_hashes_not_triaged_for_seconds: Option<f64>,
    pub torrents_persisted: u64,
    pub torrent_writer_rejections: u64,
    pub torrent_writer_outcomes_unknown: u64,
    /// Torrents that took too long to save, each by itself.
    pub torrents_too_slow: u64,
    /// Tries that failed because the database could save nothing. Such a batch waits.
    pub torrent_writer_busy: u64,
    /// How long one has been waiting.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub torrents_not_saved_for_seconds: Option<f64>,
    pub sources_persisted: u64,
    /// Left out, as their torrents are not in the database, or not any more.
    pub sources_without_torrent: u64,
    pub source_writer_rejections: u64,
    pub source_writer_outcomes_unknown: u64,
    pub sources_too_slow: u64,
    pub source_writer_busy: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sources_not_saved_for_seconds: Option<f64>,
}

impl DhtCrawlerWriterStatusResponse {
    #[must_use]
    fn from_snapshot(
        snapshot: DhtCrawlerPipelineObservabilitySnapshot,
        database_reachable: bool,
    ) -> Self {
        let torrents = &snapshot.downstream.persist_torrent;
        let sources = &snapshot.downstream.persist_source;
        let triage = &snapshot.downstream.triage;
        // The process goes on: a restart would lose what waits, and help nothing.
        let goes_on = [
            triage.no_answer_for,
            torrents.not_saving_for,
            sources.not_saving_for,
        ]
        .into_iter()
        .flatten()
        .all(|waits| waits < WAITS_LIMIT);
        let ready = snapshot.is_ready() && database_reachable && goes_on;
        let (health, health_failure) = runtime_health_labels(snapshot.runtime.health.status());
        Self {
            mode: MODE,
            status: if ready { "ready" } else { "not_ready" },
            ready,
            lifecycle: lifecycle_label(snapshot.lifecycle),
            database: DhtCrawlerWriterDatabaseStatus {
                reachable: database_reachable,
            },
            runtime: DhtCrawlerWriterRuntimeStatus {
                active: snapshot.runtime.health.active,
                health,
                health_failure,
                running_for_seconds: duration_seconds(snapshot.runtime.health.running_for),
                last_response_ago_seconds: duration_seconds(
                    snapshot.runtime.health.last_response_ago,
                ),
                last_success_ago_seconds: duration_seconds(
                    snapshot.runtime.health.last_success_ago,
                ),
            },
            writes: DhtCrawlerWriterWriteStatus {
                info_hashes_triaged: triage.dequeued,
                info_hashes_not_triaged_for_seconds: duration_seconds(triage.no_answer_for),
                torrents_persisted: torrents.projected_persisted,
                torrent_writer_rejections: torrents.writer_rejections,
                torrent_writer_outcomes_unknown: torrents.writer_outcomes_unknown,
                torrents_too_slow: torrents.writer_too_slow_projected,
                torrent_writer_busy: torrents.writer_busy,
                torrents_not_saved_for_seconds: duration_seconds(torrents.not_saving_for),
                sources_persisted: sources.sources_persisted,
                sources_without_torrent: sources.sources_without_torrent,
                source_writer_rejections: sources.writer_rejections,
                source_writer_outcomes_unknown: sources.writer_outcomes_unknown,
                sources_too_slow: sources.writer_too_slow_sources,
                source_writer_busy: sources.writer_busy,
                sources_not_saved_for_seconds: duration_seconds(sources.not_saving_for),
            },
        }
    }
}

/// Build the sender-free health surface used by the writer executable.
pub fn writer_http_router(
    handle: DhtCrawlerPipelineObservabilityHandle,
    pool: bitmagnet_db::PgPool,
) -> Router {
    writer_http_router_from_source(WriterStatusSource::from_handle_and_pool(handle, pool))
}

fn writer_http_router_from_source(source: WriterStatusSource) -> Router {
    Router::new()
        .route("/livez", get(livez))
        .route("/readyz", get(readyz))
        .route("/status", get(status))
        .with_state(source)
}

/// Register the writer process's counters, gauges and peer histogram.
///
/// # Panics
///
/// Panics if called more than once in a process or if another collector has
/// already registered one of these names.
pub fn register_writer_metrics(handle: DhtCrawlerPipelineObservabilityHandle) {
    bitmagnet_common::metrics::registry()
        .register(Box::new(handle.peers_asked()))
        .expect("one peer histogram per process");
    for counter in handle.info_checks() {
        bitmagnet_common::metrics::registry()
            .register(Box::new(counter))
            .expect("one pair of info hash counters per process");
    }
    if let Some(counter) = handle.second_tries() {
        bitmagnet_common::metrics::registry()
            .register(Box::new(counter))
            .expect("one second tries counter per process");
    }
    for counter in handle.metadata_policy() {
        bitmagnet_common::metrics::registry()
            .register(Box::new(counter))
            .expect("one pair of metadata policy counters per process");
    }
    register_writer_metrics_from_source(WriterSnapshotSource::from_handle(handle));
}

fn register_writer_metrics_from_source(source: WriterSnapshotSource) {
    register_snapshot_gauge(
        &source,
        "bitmagnet_dht_crawler_pipeline_ready",
        "Whether the writer DHT pipeline has proven lifecycle and runtime readiness; database health is evaluated separately by HTTP readiness.",
        |snapshot| u8::from(snapshot.is_ready()) as f64,
    );
    register_snapshot_gauge(
        &source,
        "bitmagnet_dht_crawler_runtime_active",
        "Whether the writer-capable DHT UDP runtime is active.",
        |snapshot| u8::from(snapshot.runtime.health.active) as f64,
    );
    register_snapshot_gauge(
        &source,
        "bitmagnet_dht_crawler_info_hashes_triaged",
        "Info hashes dequeued by the writer-capable DHT triage worker.",
        |snapshot| snapshot.downstream.triage.dequeued as f64,
    );
    register_snapshot_gauge(
        &source,
        "bitmagnet_dht_crawler_info_hashes_not_triaged_seconds",
        "How long a batch of info hashes has been waiting for a database that gives no answer. 0: none waits.",
        |snapshot| waiting_seconds(snapshot.downstream.triage.no_answer_for),
    );
    register_snapshot_gauge(
        &source,
        "bitmagnet_dht_crawler_torrents_persisted",
        "Projected torrents in confirmed-success writer calls.",
        |snapshot| snapshot.downstream.persist_torrent.projected_persisted as f64,
    );
    register_snapshot_gauge(
        &source,
        "bitmagnet_dht_crawler_torrent_writer_outcomes_unknown",
        "Torrent writer calls with an unknown database outcome.",
        |snapshot| snapshot.downstream.persist_torrent.writer_outcomes_unknown as f64,
    );
    register_snapshot_gauge(
        &source,
        "bitmagnet_dht_crawler_sources_persisted",
        "Sources that are saved.",
        |snapshot| snapshot.downstream.persist_source.sources_persisted as f64,
    );
    register_snapshot_gauge(
        &source,
        "bitmagnet_dht_crawler_sources_without_torrent",
        "Sources left out, as their torrents are not in the database, or not any more.",
        |snapshot| snapshot.downstream.persist_source.sources_without_torrent as f64,
    );
    register_snapshot_gauge(
        &source,
        "bitmagnet_dht_crawler_source_writer_outcomes_unknown",
        "Source writer calls with an unknown database outcome.",
        |snapshot| snapshot.downstream.persist_source.writer_outcomes_unknown as f64,
    );
    register_snapshot_gauge(
        &source,
        "bitmagnet_dht_crawler_torrents_rejected",
        "Torrents that the database refuses, or that failed each time.",
        |snapshot| {
            snapshot
                .downstream
                .persist_torrent
                .writer_rejected_projected as f64
        },
    );
    register_snapshot_gauge(
        &source,
        "bitmagnet_dht_crawler_torrents_too_slow",
        "Torrents that took too long to save, each by itself.",
        |snapshot| {
            snapshot
                .downstream
                .persist_torrent
                .writer_too_slow_projected as f64
        },
    );
    register_snapshot_gauge(
        &source,
        "bitmagnet_dht_crawler_torrents_not_saved_seconds",
        "How long a batch of torrents has been waiting for a database that can save nothing, or gives no answer. 0: none waits.",
        |snapshot| waiting_seconds(snapshot.downstream.persist_torrent.not_saving_for),
    );
    register_snapshot_gauge(
        &source,
        "bitmagnet_dht_crawler_sources_not_saved_seconds",
        "How long a batch of sources has been waiting for a database that can save nothing. 0: none waits.",
        |snapshot| waiting_seconds(snapshot.downstream.persist_source.not_saving_for),
    );
    register_snapshot_gauge(
        &source,
        "bitmagnet_meta_info_requester_held_bytes",
        "Memory for meta info that is being read or waits to be saved, as we estimate it.",
        |snapshot| snapshot.downstream.budget.held as f64,
    );
    register_snapshot_gauge(
        &source,
        "bitmagnet_meta_info_requester_waits_total",
        "Total number of times that a meta info request had to wait for memory.",
        |snapshot| snapshot.downstream.budget.waits as f64,
    );
    let requests = source.clone();
    register_computed_counters(
        "bitmagnet_meta_info_requester_no_room_total",
        "Total number of meta info requests that failed because of the limit for memory.",
        ["reason"],
        move || {
            let requests = requests.snapshot().downstream.request_meta_info;
            [
                (["full"], requests.request_attempts_no_memory),
                (["too_large"], requests.refusals.too_large()),
            ]
        },
    );
    let requests = source.clone();
    register_computed_counters(
        "bitmagnet_meta_info_requester_refused_total",
        "Total number of times that a peer had the meta info of a torrent and it was not taken. Meta info that breaks several rules counts for each of them. `short_name`, `small` and `no_text` block the torrent's hash, and the others don't. Many of `bencode` or `field` can mean that our parser has a mistake.",
        ["reason"],
        move || {
            let requests = requests.snapshot().downstream.request_meta_info;
            let refusals = requests.refusals.by_reason();
            refusals.map(|(reason, count)| ([reason], count))
        },
    );
    register_tried_info_hashes_metrics(&source);
    register_already_asked_metrics(&source);
    register_block_filter_metrics(&source);
    let nodes_dropped = source.clone();
    register_computed_counter(
        "bitmagnet_dht_crawler_nodes_dropped_total",
        "A counter of nodes from replies that were dropped, because enough others wait to be asked.",
        move || {
            nodes_dropped
                .snapshot()
                .maintenance
                .node_handover
                .dropped_total()
        },
    );
    register_places_metrics(&source);
    let nodes = source.clone();
    register_not_asked_metrics(WhoAsks::DhtServer, move || {
        nodes.snapshot().runtime.not_asked
    });
    let peers = source.clone();
    register_not_asked_metrics(WhoAsks::MetaInfoRequester, move || {
        peers.snapshot().downstream.peers_not_asked
    });
    register_inbound_metrics(move || source.snapshot().runtime.inbound);
}

/// They are empty as long as no hash can rest.
fn register_tried_info_hashes_metrics(source: &WriterSnapshotSource) {
    let sampled = source.clone();
    register_computed_counters(
        "bitmagnet_dht_crawler_sampled_hashes_total",
        "Total number of hashes that nodes have named, by how they rest, and by whether they go on.",
        ["group", "result"],
        move || sampled.snapshot().maintenance.tried_info_hashes.sampled,
    );
    let lookups = source.clone();
    register_computed_counters(
        "bitmagnet_dht_crawler_lookups_by_history_total",
        "Total number of lookups, by how the hash rests, by how many of its lookups have failed before, and by how they end.",
        ["group", "failures", "result"],
        move || lookups.snapshot().maintenance.tried_info_hashes.lookups,
    );
}

/// Nodes left out of a lane because another question to the same address is already waiting or in flight.
fn register_already_asked_metrics(source: &WriterSnapshotSource) {
    let source = source.clone();
    register_computed_counters(
        "bitmagnet_dht_crawler_nodes_already_asked_total",
        "Total number of nodes left out because a lane already has a question for their address.",
        ["from"],
        move || {
            let m = source.snapshot().maintenance;
            [
                (["discovered"], m.scheduler.already_asked),
                (["find_node"], m.oldest_find.already_asked),
                (
                    ["ping"],
                    m.oldest_ping
                        .already_asked
                        .saturating_add(m.bootstrap_ping.already_asked),
                ),
                (
                    ["sample_infohashes"],
                    m.sample_infohashes_producer.already_asked,
                ),
            ]
        },
    );
}

fn register_block_filter_metrics(source: &WriterSnapshotSource) {
    let cache_hits = source.clone();
    register_computed_counter(
        "bitmagnet_dht_crawler_block_filter_cache_hits_total",
        "Total number of triage block-filter lookups satisfied from the in-memory Bloom filter cache.",
        move || cache_hits.snapshot().downstream.block_filter.cache_hits,
    );
    let refreshes = source.clone();
    register_computed_counters(
        "bitmagnet_dht_crawler_block_filter_refreshes_total",
        "Total number of blocked-torrents Bloom filter reloads from PostgreSQL, by outcome.",
        ["outcome"],
        move || {
            let block_filter = refreshes.snapshot().downstream.block_filter;
            [
                (["ok"], block_filter.refreshes_ok),
                (["error"], block_filter.refreshes_error),
                (["stale_discarded"], block_filter.refreshes_stale_discarded),
            ]
        },
    );
    register_snapshot_gauge(
        source,
        "bitmagnet_dht_crawler_block_filter_local_overrides",
        "Current number of locally committed blocked-torrent overrides held in RAM.",
        |snapshot| snapshot.downstream.block_filter.local_overrides as f64,
    );
    let evictions = source.clone();
    register_computed_counter(
        "bitmagnet_dht_crawler_block_filter_local_override_evictions_total",
        "Total number of cap-overflow evictions that cleared local blocked-torrent overrides and forced a reload.",
        move || {
            evictions
                .snapshot()
                .downstream
                .block_filter
                .local_override_evictions
        },
    );
}

fn waiting_seconds(waits: Option<Duration>) -> f64 {
    waits.unwrap_or_default().as_secs_f64()
}

/// For each stage. Its four numbers of places are always as many as it has, since all numbers of one
/// scrape are from one moment.
///
/// If all places of a stage hand on, the brake is a stage somewhere after it, and all places of
/// that one work or are held back. [`DhtCrawlerStagePlaces`] says more.
fn register_places_metrics(source: &WriterSnapshotSource) {
    let metrics: Vec<GaugeOf<DhtCrawlerStagePlaces>> = vec![
        GaugeOf {
            name: "bitmagnet_dht_crawler_free_places",
            help: "Places of a crawler stage that could take more work. If there are none, and the queue in front of it stays full, the brake is here, or after it if its places hand on.",
            value: |places| places.free as f64,
        },
        GaugeOf {
            name: "bitmagnet_dht_crawler_working_places",
            help: "Places of a crawler stage that work. Waiting for an answer or for a connection to the database is work.",
            value: |places| places.working as f64,
        },
        GaugeOf {
            name: "bitmagnet_dht_crawler_held_back_places",
            help: "Places of a crawler stage that wait for one of the crawler's own rate limits. If many do, more places don't help much.",
            value: |places| places.held_back as f64,
        },
        GaugeOf {
            name: "bitmagnet_dht_crawler_handing_on_places",
            help: "Places of a crawler stage that are through with their work, and wait for somebody else to have room. If all do, some stage after this one is the brake, and there all places work or are held back.",
            value: |places| places.handing_on as f64,
        },
        GaugeOf {
            name: "bitmagnet_dht_crawler_works_ended",
            help: "How often a place of a crawler stage was through with its work, whichever way it ended.",
            value: |places| places.works_ended as f64,
        },
        GaugeOf {
            name: "bitmagnet_dht_crawler_work_seconds",
            help: "How long the places of a crawler stage have worked, all together.",
            value: |places| places.work_time.as_secs_f64(),
        },
        GaugeOf {
            name: "bitmagnet_dht_crawler_held_back_seconds",
            help: "How long the places of a crawler stage have waited for one of the crawler's own rate limits, all together.",
            value: |places| places.held_back_time.as_secs_f64(),
        },
        GaugeOf {
            name: "bitmagnet_dht_crawler_hand_on_seconds",
            help: "How long the places of a crawler stage have waited for somebody else to have room, all together.",
            value: |places| places.hand_on_time.as_secs_f64(),
        },
        GaugeOf {
            name: "bitmagnet_dht_crawler_in_queue",
            help: "What waits in the queue in front of a crawler stage. If the queue is full, the stages before it wait.",
            value: |places| places.in_queue as f64,
        },
        GaugeOf {
            name: "bitmagnet_dht_crawler_queue_limit",
            help: "How much the queue in front of a crawler stage has room for.",
            value: |places| places.queue_limit as f64,
        },
    ];
    let source = source.clone();
    register_computed_gauges(metrics, "stage", move || source.snapshot().stage_places());
}

fn register_snapshot_gauge<F>(source: &WriterSnapshotSource, name: &str, help: &str, value: F)
where
    F: Fn(DhtCrawlerPipelineObservabilitySnapshot) -> f64 + Send + Sync + 'static,
{
    let source = source.clone();
    register_computed_gauge(name, help, move || value(source.snapshot()));
}

async fn livez() -> Response {
    no_store(Json(LivenessResponse {
        mode: MODE,
        status: "up",
    }))
}

async fn readyz(State(source): State<WriterStatusSource>) -> Response {
    readiness_response(source).await
}

async fn status(State(source): State<WriterStatusSource>) -> Response {
    readiness_response(source).await
}

async fn readiness_response(source: WriterStatusSource) -> Response {
    let snapshot = source.snapshot();
    let database_reachable = source.database_is_reachable().await;
    let response = DhtCrawlerWriterStatusResponse::from_snapshot(snapshot, database_reachable);
    let status = if response.ready {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    no_store((status, Json(response)))
}

#[derive(Serialize)]
struct LivenessResponse {
    mode: &'static str,
    status: &'static str,
}

fn no_store(response: impl IntoResponse) -> Response {
    let mut response = response.into_response();
    response
        .headers_mut()
        .insert(CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response.headers_mut().insert(
        CONTENT_TYPE,
        HeaderValue::from_static("application/json; charset=utf-8"),
    );
    response
}

fn duration_seconds(duration: Option<Duration>) -> Option<f64> {
    duration.map(|duration| duration.as_secs_f64())
}

fn lifecycle_label(lifecycle: DhtCrawlerPipelineObservedLifecycle) -> &'static str {
    match lifecycle {
        DhtCrawlerPipelineObservedLifecycle::Starting => "starting",
        DhtCrawlerPipelineObservedLifecycle::Ready => "ready",
        DhtCrawlerPipelineObservedLifecycle::Stopping => "stopping",
        DhtCrawlerPipelineObservedLifecycle::Stopped => "stopped",
        DhtCrawlerPipelineObservedLifecycle::Cancelled { .. } => "cancelled",
    }
}

fn runtime_health_labels(status: DhtRuntimeHealthStatus) -> (&'static str, Option<&'static str>) {
    match status {
        DhtRuntimeHealthStatus::Inactive => ("inactive", None),
        DhtRuntimeHealthStatus::Up => ("up", None),
        DhtRuntimeHealthStatus::Down(DhtRuntimeHealthFailure::NoResponseWithinInitialGrace) => {
            ("down", Some("no_response_within_initial_grace"))
        }
        DhtRuntimeHealthStatus::Down(
            DhtRuntimeHealthFailure::NoSuccessfulResponseWithinFreshness,
        ) => ("down", Some("no_successful_response_within_freshness")),
    }
}

#[cfg(test)]
mod tests {
    use axum::body::{to_bytes, Body};
    use axum::http::Request;
    use bitmagnet_common::metrics::gather_text;
    use bitmagnet_dht::{
        DhtInboundStatsSnapshot, DhtRuntimeHealthSnapshot, DhtTriedInfoHashesCounts,
        NodeHandoverStats, NotAskedSnapshot,
    };
    use bitmagnet_dht_crawler::{
        CachedBlockedTorrentsStats, DhtBudgetStats,
        DhtCrawlerPipelineDownstreamObservabilitySnapshot,
        DhtCrawlerPipelineMaintenanceObservabilitySnapshot, DhtCrawlerPipelinePlaces,
        DhtCrawlerPipelineRuntimeObservabilitySnapshot, DhtInfoHashTriageStats,
        DhtPersistSourceWorkerStats, DhtPersistTorrentWorkerStats,
    };
    use serde_json::Value;
    use tower::ServiceExt as _;

    use super::*;

    fn snapshot(
        lifecycle: DhtCrawlerPipelineObservedLifecycle,
        health: DhtRuntimeHealthSnapshot,
    ) -> DhtCrawlerPipelineObservabilitySnapshot {
        let mut downstream = DhtCrawlerPipelineDownstreamObservabilitySnapshot::default();
        downstream.request_meta_info.request_attempts_no_memory = 67;
        downstream.request_meta_info.refusals.0 = [73, 0, 0, 0, 71, 0, 0, 0, 0, 0, 0, 79];
        let mut maintenance = DhtCrawlerPipelineMaintenanceObservabilitySnapshot {
            sample_infohashes_places: DhtCrawlerStagePlaces {
                free: 12,
                working: 14,
                held_back: 16,
                handing_on: 18,
                works_ended: 20,
                work_time: Duration::from_millis(22_500),
                held_back_time: Duration::from_millis(24_250),
                hand_on_time: Duration::from_millis(26_750),
                in_queue: 28,
                queue_limit: 30,
            },
            node_handover: NodeHandoverStats {
                offered: 100,
                queued: 57,
                dropped_full: 19,
                dropped_timed_out: 13,
                dropped_closed: 7,
                dropped_stopped: 4,
                in_flight: 0,
                active_handovers: 0,
            },
            tried_info_hashes: DhtTriedInfoHashesCounts {
                sampled: vec![(["by_hash", "rests"], 73)],
                lookups: vec![(["by_address", "4+", "failed"], 79)],
            },
            ..DhtCrawlerPipelineMaintenanceObservabilitySnapshot::default()
        };
        maintenance.scheduler.already_asked = 103;
        maintenance.oldest_find.already_asked = 107;
        maintenance.oldest_ping.already_asked = 109;
        maintenance.bootstrap_ping.already_asked = 2;
        maintenance.sample_infohashes_producer.already_asked = 113;
        DhtCrawlerPipelineObservabilitySnapshot {
            lifecycle,
            runtime: DhtCrawlerPipelineRuntimeObservabilitySnapshot {
                health,
                inbound: DhtInboundStatsSnapshot {
                    reply_transport_failed: 19,
                    ..DhtInboundStatsSnapshot::default()
                },
                not_asked: NotAskedSnapshot {
                    waiting: 73,
                    busy: 79,
                    not_public: 83,
                },
                ..DhtCrawlerPipelineRuntimeObservabilitySnapshot::default()
            },
            maintenance,
            downstream: DhtCrawlerPipelineDownstreamObservabilitySnapshot {
                triage: DhtInfoHashTriageStats {
                    dequeued: 17,
                    ..DhtInfoHashTriageStats::default()
                },
                persist_torrent: DhtPersistTorrentWorkerStats {
                    projected_persisted: 11,
                    writer_rejections: 2,
                    writer_outcomes_unknown: 3,
                    ..DhtPersistTorrentWorkerStats::default()
                },
                persist_source: DhtPersistSourceWorkerStats {
                    sources_persisted: 13,
                    sources_without_torrent: 5,
                    writer_rejections: 5,
                    writer_outcomes_unknown: 7,
                    ..DhtPersistSourceWorkerStats::default()
                },
                places: DhtCrawlerPipelinePlaces {
                    request_meta_info: DhtCrawlerStagePlaces {
                        free: 23,
                        working: 29,
                        held_back: 47,
                        handing_on: 31,
                        works_ended: 37,
                        work_time: Duration::from_millis(41_500),
                        held_back_time: Duration::from_millis(53_750),
                        hand_on_time: Duration::from_millis(43_250),
                        in_queue: 59,
                        queue_limit: 61,
                    },
                    ..DhtCrawlerPipelinePlaces::default()
                },
                budget: DhtBudgetStats {
                    held: 59,
                    waits: 61,
                },
                block_filter: CachedBlockedTorrentsStats {
                    cache_hits: 127,
                    refreshes_ok: 131,
                    refreshes_error: 137,
                    refreshes_stale_discarded: 139,
                    local_overrides: 149,
                    local_override_evictions: 151,
                },
                peers_not_asked: NotAskedSnapshot {
                    waiting: 89,
                    busy: 97,
                    not_public: 101,
                },
                ..downstream
            },
        }
    }

    fn ready_snapshot() -> DhtCrawlerPipelineObservabilitySnapshot {
        snapshot(
            DhtCrawlerPipelineObservedLifecycle::Ready,
            DhtRuntimeHealthSnapshot {
                active: true,
                running_for: Some(Duration::from_secs(31)),
                last_response_ago: Some(Duration::from_secs(1)),
                last_success_ago: Some(Duration::from_secs(1)),
            },
        )
    }

    async fn request(app: Router, uri: &str) -> Response {
        app.oneshot(
            Request::builder()
                .uri(uri)
                .body(Body::empty())
                .expect("health request builds"),
        )
        .await
        .expect("health route responds")
    }

    #[tokio::test]
    async fn liveness_is_content_free_and_readiness_exposes_only_bounded_status() {
        let source = WriterStatusSource::fixed(ready_snapshot(), true);
        let app = writer_http_router_from_source(source);

        let live = request(app.clone(), "/livez").await;
        assert_eq!(live.status(), StatusCode::OK);
        assert_eq!(live.headers()[CACHE_CONTROL], "no-store");
        assert_eq!(
            live.headers()[CONTENT_TYPE],
            "application/json; charset=utf-8"
        );
        let live_body = to_bytes(live.into_body(), usize::MAX).await.unwrap();
        assert_eq!(
            serde_json::from_slice::<Value>(&live_body).unwrap(),
            serde_json::json!({"mode": "writer", "status": "up"})
        );

        let ready = request(app.clone(), "/readyz").await;
        assert_eq!(ready.status(), StatusCode::OK);
        assert_eq!(ready.headers()[CACHE_CONTROL], "no-store");
        let body = to_bytes(ready.into_body(), usize::MAX).await.unwrap();
        let json: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(json["mode"], MODE);
        assert_eq!(json["status"], "ready");
        assert_eq!(json["database"]["reachable"], true);
        assert_eq!(json["writes"]["info_hashes_triaged"], 17);
        assert_eq!(json["writes"]["torrents_persisted"], 11);
        assert_eq!(json["writes"]["sources_persisted"], 13);
        assert_eq!(json["writes"]["sources_without_torrent"], 5);
        let serialized = String::from_utf8(body.to_vec()).unwrap();
        for forbidden in [
            "postgres://",
            "password",
            "database_url",
            "peer_address",
            "0123456789abcdef0123456789abcdef01234567",
        ] {
            assert!(!serialized.to_ascii_lowercase().contains(forbidden));
        }

        let status = request(app, "/status").await;
        assert_eq!(status.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn readiness_fails_closed_before_ready_and_through_stopping_and_stale_health() {
        for snapshot in [
            snapshot(
                DhtCrawlerPipelineObservedLifecycle::Starting,
                DhtRuntimeHealthSnapshot::default(),
            ),
            snapshot(
                DhtCrawlerPipelineObservedLifecycle::Stopping,
                ready_snapshot().runtime.health,
            ),
            snapshot(
                DhtCrawlerPipelineObservedLifecycle::Ready,
                DhtRuntimeHealthSnapshot {
                    active: true,
                    running_for: Some(Duration::from_secs(61)),
                    last_response_ago: Some(Duration::from_secs(1)),
                    last_success_ago: Some(Duration::from_secs(61)),
                },
            ),
        ] {
            let response = request(
                writer_http_router_from_source(WriterStatusSource::fixed(snapshot, true)),
                "/readyz",
            )
            .await;
            assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        }
    }

    #[tokio::test]
    async fn database_failure_keeps_liveness_up_and_readiness_down() {
        let app =
            writer_http_router_from_source(WriterStatusSource::fixed(ready_snapshot(), false));
        assert_eq!(
            request(app.clone(), "/livez").await.status(),
            StatusCode::OK
        );
        let ready = request(app, "/readyz").await;
        assert_eq!(ready.status(), StatusCode::SERVICE_UNAVAILABLE);
        let body = to_bytes(ready.into_body(), usize::MAX).await.unwrap();
        let json: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(json["database"]["reachable"], false);
        assert_eq!(json["status"], "not_ready");
    }

    /// A missing right looks like this: the database answers, and nothing can be saved.
    #[tokio::test]
    async fn a_batch_that_waits_for_long_makes_the_writer_not_ready_and_leaves_it_alive() {
        let waits = |hashes: u64, torrents: u64, sources: u64| {
            let mut snapshot = ready_snapshot();
            let since = |seconds| (seconds > 0).then(|| Duration::from_secs(seconds));
            snapshot.downstream.triage.no_answer_for = since(hashes);
            snapshot.downstream.persist_torrent.not_saving_for = since(torrents);
            snapshot.downstream.persist_source.not_saving_for = since(sources);
            writer_http_router_from_source(WriterStatusSource::fixed(snapshot, true))
        };
        for (hashes, torrents, sources, expected) in [
            (0, 0, 0, StatusCode::OK),
            (299, 299, 299, StatusCode::OK),
            (300, 0, 0, StatusCode::SERVICE_UNAVAILABLE),
            (0, 300, 0, StatusCode::SERVICE_UNAVAILABLE),
            (0, 0, 300, StatusCode::SERVICE_UNAVAILABLE),
        ] {
            let app = waits(hashes, torrents, sources);
            let ready = request(app.clone(), "/readyz").await;
            assert_eq!(ready.status(), expected, "{hashes} {torrents} {sources}");
            let body = to_bytes(ready.into_body(), usize::MAX).await.unwrap();
            let json: Value = serde_json::from_slice(&body).unwrap();
            for (field, seconds) in [
                ("info_hashes_not_triaged_for_seconds", hashes),
                ("torrents_not_saved_for_seconds", torrents),
                ("sources_not_saved_for_seconds", sources),
            ] {
                let expected = (seconds > 0).then_some(seconds as f64);
                assert_eq!(json["writes"][field].as_f64(), expected, "{field}");
            }
            assert_eq!(request(app, "/livez").await.status(), StatusCode::OK);
        }
    }

    #[test]
    fn metrics_are_fresh_sender_free_non_parity_gauges() {
        let mut snapshot = ready_snapshot();
        snapshot.downstream.triage.no_answer_for = Some(Duration::from_secs(31));
        let torrents = &mut snapshot.downstream.persist_torrent;
        torrents.writer_rejected_projected = 19;
        torrents.writer_too_slow_projected = 23;
        torrents.not_saving_for = Some(Duration::from_secs(29));
        register_writer_metrics_from_source(WriterSnapshotSource::fixed(snapshot));
        let metrics = gather_text();
        for expected in [
            "bitmagnet_dht_crawler_pipeline_ready 1",
            "bitmagnet_dht_crawler_runtime_active 1",
            "bitmagnet_dht_crawler_info_hashes_triaged 17",
            "bitmagnet_dht_crawler_info_hashes_not_triaged_seconds 31",
            "bitmagnet_dht_crawler_torrents_persisted 11",
            "bitmagnet_dht_crawler_torrent_writer_outcomes_unknown 3",
            "bitmagnet_dht_crawler_sources_persisted 13",
            "bitmagnet_dht_crawler_sources_without_torrent 5",
            "bitmagnet_dht_crawler_source_writer_outcomes_unknown 7",
            "bitmagnet_dht_crawler_torrents_rejected 19",
            "bitmagnet_dht_crawler_torrents_too_slow 23",
            "bitmagnet_dht_crawler_torrents_not_saved_seconds 29",
            "bitmagnet_dht_crawler_sources_not_saved_seconds 0",
            "bitmagnet_dht_crawler_free_places{stage=\"sample_infohashes\"} 12",
            "bitmagnet_dht_crawler_working_places{stage=\"sample_infohashes\"} 14",
            "bitmagnet_dht_crawler_held_back_places{stage=\"sample_infohashes\"} 16",
            "bitmagnet_dht_crawler_handing_on_places{stage=\"sample_infohashes\"} 18",
            "bitmagnet_dht_crawler_works_ended{stage=\"sample_infohashes\"} 20",
            "bitmagnet_dht_crawler_work_seconds{stage=\"sample_infohashes\"} 22.5",
            "bitmagnet_dht_crawler_held_back_seconds{stage=\"sample_infohashes\"} 24.25",
            "bitmagnet_dht_crawler_hand_on_seconds{stage=\"sample_infohashes\"} 26.75",
            "bitmagnet_dht_crawler_in_queue{stage=\"sample_infohashes\"} 28",
            "bitmagnet_dht_crawler_queue_limit{stage=\"sample_infohashes\"} 30",
            "bitmagnet_dht_crawler_free_places{stage=\"request_meta_info\"} 23",
            "bitmagnet_dht_crawler_working_places{stage=\"request_meta_info\"} 29",
            "bitmagnet_dht_crawler_held_back_places{stage=\"request_meta_info\"} 47",
            "bitmagnet_dht_crawler_handing_on_places{stage=\"request_meta_info\"} 31",
            "bitmagnet_dht_crawler_works_ended{stage=\"request_meta_info\"} 37",
            "bitmagnet_dht_crawler_work_seconds{stage=\"request_meta_info\"} 41.5",
            "bitmagnet_dht_crawler_held_back_seconds{stage=\"request_meta_info\"} 53.75",
            "bitmagnet_dht_crawler_hand_on_seconds{stage=\"request_meta_info\"} 43.25",
            "bitmagnet_dht_crawler_in_queue{stage=\"request_meta_info\"} 59",
            "bitmagnet_dht_crawler_queue_limit{stage=\"request_meta_info\"} 61",
            "bitmagnet_dht_crawler_working_places{stage=\"triage\"} 0",
            "bitmagnet_dht_inbound_total{outcome=\"reply_transport_failed\"} 19",
            "bitmagnet_dht_server_limiter_waiting 73",
            "bitmagnet_dht_server_limiter_refused_total 79",
            "bitmagnet_dht_server_refused_addresses_total 83",
            "bitmagnet_meta_info_requester_limiter_waiting 89",
            "bitmagnet_meta_info_requester_limiter_refused_total 97",
            "bitmagnet_meta_info_requester_refused_addresses_total 101",
            "bitmagnet_meta_info_requester_held_bytes 59",
            "bitmagnet_meta_info_requester_waits_total 61",
            "bitmagnet_meta_info_requester_no_room_total{reason=\"full\"} 67",
            "bitmagnet_meta_info_requester_no_room_total{reason=\"too_large\"} 71",
            "bitmagnet_meta_info_requester_refused_total{reason=\"empty\"} 73",
            "bitmagnet_meta_info_requester_refused_total{reason=\"too_large\"} 71",
            "bitmagnet_meta_info_requester_refused_total{reason=\"other_hash\"} 0",
            "bitmagnet_meta_info_requester_refused_total{reason=\"no_text\"} 79",
            "bitmagnet_dht_crawler_sampled_hashes_total{group=\"by_hash\",result=\"rests\"} 73",
            "bitmagnet_dht_crawler_lookups_by_history_total{failures=\"4+\",group=\"by_address\",result=\"failed\"} 79",
            "bitmagnet_dht_crawler_nodes_already_asked_total{from=\"discovered\"} 103",
            "bitmagnet_dht_crawler_nodes_already_asked_total{from=\"find_node\"} 107",
            "bitmagnet_dht_crawler_nodes_already_asked_total{from=\"ping\"} 111",
            "bitmagnet_dht_crawler_nodes_already_asked_total{from=\"sample_infohashes\"} 113",
            "bitmagnet_dht_crawler_nodes_dropped_total 43",
            "bitmagnet_dht_crawler_block_filter_cache_hits_total 127",
            "bitmagnet_dht_crawler_block_filter_refreshes_total{outcome=\"ok\"} 131",
            "bitmagnet_dht_crawler_block_filter_refreshes_total{outcome=\"error\"} 137",
            "bitmagnet_dht_crawler_block_filter_refreshes_total{outcome=\"stale_discarded\"} 139",
            "bitmagnet_dht_crawler_block_filter_local_overrides 149",
            "bitmagnet_dht_crawler_block_filter_local_override_evictions_total 151",
        ] {
            assert!(metrics.lines().any(|line| line == expected), "{expected}");
        }
    }
}
