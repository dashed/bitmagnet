//! The whole crawler in a network that is made up, on a clock that only runs when everybody waits.
//!
//! Everything is the crawler's own, put together by the function that the program uses. Made up are
//! what [`Ipv4UdpSocket`] and the streams to peers stand for ([`network`]), the database
//! ([`database`]), the time, and where chance comes from.
//!
//! The judge of a run is the network. It knows what it was asked and what it gave, so no counter of
//! the crawler can prove itself right. Who is there is a world of `bitmagnet-crawler-network`, as for
//! the tests that run the program on real sockets.
//!
//! What this can't show: the real speed of a network, a system or PostgreSQL, the program around the
//! crawler, and anything that needs two threads.
//!
//! [`Ipv4UdpSocket`]: bitmagnet_dht::Ipv4UdpSocket

mod database;
mod generated;
mod network;
mod speed;

use std::collections::BTreeMap;
use std::future::ready;
use std::net::{Ipv4Addr, SocketAddrV4};
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;

use bitmagnet_crawler_network::{
    draw, At, Directory, Draws, HashOf, Range, Shape, Share, Torrent, World,
};
use bitmagnet_dht::{
    DhtCrawlerMaintenanceConfig, DhtCrawlerMaintenanceSupervisor, DhtRuntime, DhtRuntimeConfig,
    DhtStagePlaces, Id20, TokioIpv4UdpTransport,
};
use bitmagnet_program::Stop;
use tokio::task::JoinHandle;
use tokio::time::{sleep, timeout, Instant};

use self::database::Database;
use self::network::{Network, Peers, Seen};
use crate::budget::{Budget, HELD_LIMIT};
use crate::pipeline_supervisor::{DhtCrawlerPipelineExit, DhtCrawlerPipelineObservabilityHandle};
use crate::{
    DhtCrawlerDownstreamConfig, DhtCrawlerDownstreamLaneConfig, DhtCrawlerOutside,
    DhtCrawlerPipelineObservabilitySnapshot, DhtCrawlerPipelineSupervisor, DhtCrawlerStagePlaces,
    DhtPeerWireMetaInfoRequester,
};

/// The time that a stop may take before each stage drops what it still has, as in the program.
const TIME_FOR_A_STOP: Duration = Duration::from_secs(15);
/// How long the crawler gets to finish what it has, once no node names a hash any more.
const TIME_TO_FINISH: Duration = Duration::from_secs(1_800);

#[derive(Clone, Debug, Default, PartialEq)]
struct Settings {
    runtime: DhtRuntimeConfig,
    maintenance: DhtCrawlerMaintenanceConfig,
    downstream: DhtCrawlerDownstreamConfig,
    /// The averages of a run begin after this time, when the crawler has found its nodes.
    warm_up: Duration,
}

/// The addresses of the nodes and the peers.
const NODES: Range = Range {
    first: Ipv4Addr::new(50, 0, 0, 0),
    port: 6_881,
};
const PEERS: Range = Range {
    first: Ipv4Addr::new(60, 0, 0, 0),
    port: 51_413,
};

/// A world, how long everything takes there, and how often the database fails.
#[derive(Clone, Debug, PartialEq)]
struct Around {
    shape: Shape,
    /// How long a node and a peer take to answer, at most.
    answer_within: Duration,
    /// About how long the database takes for each call.
    database_takes: Duration,
    failing_calls: Share,
    /// The database saves, and its answer gets lost.
    unheard_calls: Share,
}

impl From<Shape> for Around {
    /// Nothing fails.
    fn from(shape: Shape) -> Self {
        Self {
            shape,
            answer_within: Duration::from_millis(200),
            database_takes: Duration::from_millis(50),
            failing_calls: 0,
            unheard_calls: 0,
        }
    }
}

/// What there is [`Around`] the crawler, with everybody in it.
struct Scene {
    around: Around,
    world: World,
    directory: Directory,
}

impl Scene {
    fn new(around: Around) -> Self {
        let world = around.shape.world();
        Self {
            directory: Directory::of(&world),
            world,
            around,
        }
    }

    fn draw(&self, who: Draws, number: usize) -> fastrand::Rng {
        draw(self.around.shape.seed, who, number)
    }

    /// How long this one takes to answer.
    fn takes(&self, who: Draws, number: usize) -> Duration {
        let share = self.draw(who, number).f64();
        self.around.answer_within.mul_f64(share) + Duration::from_millis(1)
    }

    fn address_of_node(&self, node: usize) -> SocketAddrV4 {
        NODES.address(node)
    }

    fn node_at(&self, address: SocketAddrV4) -> Option<usize> {
        NODES
            .number(address)
            .filter(|node| *node < self.world.nodes.len())
    }

    fn address_of_peer(&self, number: usize) -> SocketAddrV4 {
        PEERS.address(number)
    }

    /// The number of a peer among all of them, its torrent, and its number there.
    fn peer_at(&self, address: SocketAddrV4) -> Option<(usize, usize, usize)> {
        let number = PEERS.number(address)?;
        let (torrent, peer) = self.directory.whose(number);
        let is_there = peer < self.world.torrents[torrent].peers.len();
        is_there.then_some((number, torrent, peer))
    }
}

/// The rules of the crawler want a name of 8 bytes. The names of a [`Shape`] break no other.
fn is_banned(torrent: &Torrent) -> bool {
    torrent.info.name.len() < 8
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Ends {
    /// Nodes name no hash any more after the time. The crawler finishes what it has, and is stopped.
    Finished,
    /// It is stopped in the middle of its work.
    Stopped,
}

struct Outcome {
    scene: Arc<Scene>,
    seen: Seen,
    database: Arc<Database>,
    /// The torrents that it has saved, and after which time.
    saved: BTreeMap<usize, Duration>,
    /// After the time to warm up, before the stop, and after it.
    warm: DhtCrawlerPipelineObservabilitySnapshot,
    before: DhtCrawlerPipelineObservabilitySnapshot,
    after: DhtCrawlerPipelineObservabilitySnapshot,
    exit: DhtCrawlerPipelineExit,
    ends: Ends,
    stop_took: Duration,
    /// How many nodes it was asking for hashes, or waiting to ask. On average, once it was warm.
    samplers_busy: f64,
}

/// A stage with this room in its queue.
const fn lane<Places>(
    room: NonZeroUsize,
    places: Places,
) -> DhtCrawlerDownstreamLaneConfig<Places> {
    DhtCrawlerDownstreamLaneConfig {
        route_capacity: room,
        worker_max_inflight: places,
    }
}

struct Running {
    network: Arc<Network>,
    database: Arc<Database>,
    observability: DhtCrawlerPipelineObservabilityHandle,
    stop: Stop,
    run: JoinHandle<DhtCrawlerPipelineExit>,
}

/// Runs a crawler in this world for this time.
fn simulate(around: &Around, settings: &Settings, time: Duration, ends: Ends) -> Outcome {
    // The filter for hashes that have been seen draws from here.
    fastrand::seed(around.shape.seed);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .build()
        .expect("a runtime");
    runtime.block_on(async {
        let scene = Arc::new(Scene::new(around.clone()));
        let names_hashes_for = match ends {
            Ends::Finished => time,
            Ends::Stopped => Duration::MAX,
        };
        let crawler = start(scene.clone(), settings.clone(), names_hashes_for).await;
        let (warm, samplers_busy) = crawler.watch(settings.warm_up, time).await;
        if ends == Ends::Finished {
            crawler.finish().await;
        }
        let before = crawler.observability.snapshot();
        let stopped_at = Instant::now();
        // The supervisor waits for the end of that time by itself.
        drop(crawler.stop.begin("the test is over"));
        let exit = timeout(2 * TIME_FOR_A_STOP, crawler.run)
            .await
            .expect("a stop ends")
            .expect("no part of the crawler panics");
        let stop_took = stopped_at.elapsed();
        // Whatever is still going on now has nobody who waits for it.
        let queries = crawler.network.queries();
        sleep(Duration::from_secs(60)).await;
        let seen = crawler.network.seen();
        assert_eq!(seen.queries, queries, "nobody is asked after the end");
        let started = crawler.network.started;
        let saved = crawler.database.saved().into_iter();
        Outcome {
            scene,
            seen,
            saved: saved.map(|(torrent, at)| (torrent, at - started)).collect(),
            database: crawler.database,
            warm,
            before,
            after: crawler.observability.snapshot(),
            exit,
            ends,
            stop_took,
            samplers_busy,
        }
    })
}

async fn start(scene: Arc<Scene>, settings: Settings, names_hashes_for: Duration) -> Running {
    let Settings {
        runtime,
        mut maintenance,
        downstream,
        warm_up: _,
    } = settings;
    let mut random = scene.draw(Draws::Crawler, 0);
    let mut id = [0; 20];
    random.fill(&mut id);
    let id = Id20::from(id);
    maintenance.bootstrap_ping.bootstrap_nodes = vec![scene.address_of_node(0).to_string()];
    let network = Arc::new(Network::new(
        scene.clone(),
        runtime.query_timeout,
        names_hashes_for,
    ));
    let database = Arc::new(Database::new(scene));
    let transport = TokioIpv4UdpTransport::on(network.clone());
    let runtime = DhtRuntime::start_as(id, runtime, ready(transport))
        .await
        .expect("the runtime starts");
    let budget = Budget::new(HELD_LIMIT);
    let peers = DhtPeerWireMetaInfoRequester::with_config(
        id,
        budget.clone(),
        downstream.metainfo_requester,
    );
    let outside = DhtCrawlerOutside {
        block_filter: database.clone(),
        blocker: database.clone(),
        triage_lookup: database.clone(),
        torrent_lookup: database.clone(),
        torrent_writer: database.clone(),
        source_writer: database.clone(),
        requester: Arc::new(Peers {
            network: network.clone(),
            real: peers,
        }),
        budget,
    };
    let targets = Box::new(move |target: &mut [u8; 20]| {
        random.fill(target);
        Ok(())
    });
    let (supervisor, _handles) = DhtCrawlerPipelineSupervisor::assemble(
        runtime,
        outside,
        |discovery, client, table, triage, config| {
            DhtCrawlerMaintenanceSupervisor::with_config_and_targets(
                discovery, client, table, triage, config, targets,
            )
        },
        maintenance,
        downstream,
    )
    .await
    .expect("the crawler starts");
    let observability = supervisor.observability_handle();
    let stop = Stop::for_a_test(TIME_FOR_A_STOP);
    let run = tokio::spawn(supervisor.run(stop.clone()));
    Running {
        network,
        database,
        observability,
        stop,
        run,
    }
}

/// What a stage has to do, and whether it could do more.
struct Work {
    stage: &'static str,
    waits: u64,
    free: u64,
    busy: u64,
    taken: u64,
}

fn work(now: &DhtCrawlerPipelineObservabilitySnapshot) -> [Work; 6] {
    let stages = &now.downstream;
    let mut items = stages.items.clone().by_stage().into_iter();
    stages.places.by_stage().map(|(stage, places)| Work {
        stage,
        waits: places.in_queue,
        free: places.free,
        busy: places.all() - places.free,
        taken: items.next().expect("six stages").1.taken,
    })
}

/// A stage that is through with all its work and still has no free place, although all stages after
/// it have. `CrawlerFlow.tla` says that there is none, unless one waits for the maintenance.
fn held_up_by_nobody(now: &DhtCrawlerPipelineObservabilitySnapshot) -> Option<&'static str> {
    // In this order, a result only goes to a later stage.
    let stages = now.downstream.places.by_stage();
    let held_up = |places: &DhtCrawlerStagePlaces| places.handing_on == places.all();
    let is_busy = |(_, places): &(&str, DhtCrawlerStagePlaces)| places.free == 0;
    let found = (0..stages.len())
        .find(|at| held_up(&stages[*at].1) && !stages[at + 1..].iter().any(is_busy));
    // Those two also give back the nodes that they have heard of.
    found
        .map(|at| stages[at].0)
        .filter(|stage| !["get_peers", "scrape"].contains(stage))
}

impl Running {
    /// Lets the time pass, and looks at the crawler every second.
    async fn watch(
        &self,
        warm_up: Duration,
        time: Duration,
    ) -> (DhtCrawlerPipelineObservabilitySnapshot, f64) {
        let limits = self.limits();
        let started = Instant::now();
        let mut warm = self.observability.snapshot();
        let (mut looks, mut busy) = (0, 0);
        while started.elapsed() < time {
            sleep(Duration::from_secs(1)).await;
            self.look(&limits).await;
            let now = self.observability.snapshot();
            if started.elapsed() <= warm_up {
                warm = now;
                continue;
            }
            let samplers = now.maintenance.sample_infohashes_worker;
            looks += 1;
            busy += samplers.dequeued - samplers.tasks_completed;
        }
        (warm, busy as f64 / f64::from(looks.max(1)))
    }

    /// Until no stage has anything to do for longer than any of them collects a batch.
    async fn finish(&self) {
        let limits = self.limits();
        let end = Instant::now() + TIME_TO_FINISH;
        let mut quiet_since = Instant::now();
        while quiet_since.elapsed() < Duration::from_secs(150) {
            sleep(Duration::from_secs(1)).await;
            self.look(&limits).await;
            let now = self.observability.snapshot();
            let sampler = &now.maintenance.sample_infohashes_worker;
            let is_naming = sampler.sample_hashes_novel != sampler.triage_queued;
            let work = work(&now);
            if is_naming || work.iter().any(|work| work.waits > 0 || work.busy > 0) {
                quiet_since = Instant::now();
            }
            assert!(
                Instant::now() < end,
                "the crawler does not finish its work: {now:#?}"
            );
        }
    }

    fn limits(&self) -> [u64; 6] {
        let places = self.observability.snapshot().downstream.places;
        (places.by_stage()).map(|(_, places)| places.all())
    }

    async fn look(&self, limits: &[u64; 6]) {
        assert!(!self.run.is_finished(), "the crawler ends by itself");
        let now = self.observability.snapshot();
        for ((stage, places), limit) in now.downstream.places.by_stage().iter().zip(limits) {
            let all = places.all();
            assert_eq!(all, *limit, "a place of {stage} is lost: {places:?}");
        }
        let idle = |work: &Work| work.waits > 0 && work.free > 0;
        let work = work(&now);
        if !work.iter().any(idle) && held_up_by_nobody(&now).is_none() {
            return;
        }
        // Two things can happen at the same time, and one of them comes first. So once more.
        sleep(Duration::from_millis(2)).await;
        let later = self.observability.snapshot();
        if let (Some(stage), Some(_)) = (held_up_by_nobody(&now), held_up_by_nobody(&later)) {
            panic!("{stage} only hands on, and no stage after it is busy: {later:#?}");
        }
        let later = self::work(&later);
        for (work, later) in work.iter().zip(&later) {
            assert!(
                !(idle(work) && idle(later) && work.taken == later.taken),
                "{} stands still, with {} places free and {} waiting",
                later.stage,
                later.free,
                later.waits
            );
        }
    }
}

/// A rule that a run has broken.
type Broken = String;

/// So that two runs of one world break the same rule first.
fn sorted<'a>(hashes: impl IntoIterator<Item = &'a HashOf>) -> Vec<HashOf> {
    let mut hashes: Vec<_> = hashes.into_iter().copied().collect();
    hashes.sort_unstable();
    hashes
}

/// `what` it is, by the network or the database, and by the crawler.
fn same(broken: &mut Vec<Broken>, what: &str, really: u64, counted: u64) {
    if really != counted {
        broken.push(format!(
            "{what}: {really}, but the crawler counts {counted}"
        ));
    }
}

impl Outcome {
    /// Every rule that the run has broken.
    fn broken(&self) -> Vec<Broken> {
        let mut broken = Vec::new();
        self.each_hash_is_counted(&mut broken);
        if !self.exit.is_clean_external_shutdown() && self.ends == Ends::Finished {
            broken.push(format!("the end is not a clean one: {:?}", self.exit));
        }
        if self.stop_took > TIME_FOR_A_STOP + Duration::from_secs(1) {
            broken.push(format!("the stop takes {:?}", self.stop_took));
        }
        for strange in &self.seen.strange {
            broken.push(format!("the crawler has sent something strange {strange}"));
        }
        for torrent in self.saved.keys() {
            let hashes = [false, true].map(|is_second| HashOf {
                torrent: *torrent,
                is_second,
            });
            if !hashes.iter().any(|hash| self.seen.fetched.contains(hash)) {
                broken.push(format!("torrent {torrent} is saved, and no peer gave it"));
            }
            if is_banned(&self.scene.world.torrents[*torrent]) {
                broken.push(format!("torrent {torrent} is saved, and it is banned"));
            }
        }
        for hash in sorted(self.seen.asked_for_peers.union(&self.seen.asked_for_counts)) {
            if self.scene.world.torrents[hash.torrent].at == At::Blocked {
                broken.push(format!(
                    "a hash is blocked, and somebody was asked about it: {hash:?}"
                ));
            }
            if !self.seen.named.contains(&hash) {
                broken.push(format!(
                    "a hash was asked about, and nobody named it: {hash:?}"
                ));
            }
        }
        let around = &self.scene.around;
        if self.ends == Ends::Finished && around.failing_calls + around.unheard_calls == 0 {
            self.each_hash_gets_through(&mut broken);
        }
        broken
    }

    /// The crawler has had all the time that it needs, and the database never failed.
    fn each_hash_gets_through(&self, broken: &mut Vec<Broken>) {
        let seen = &self.seen;
        // The crawler asks one node only so often, and takes no more questions than it can ask soon.
        // It counts those that it has not taken, and may have asked somebody else about their hash.
        let (mut no_peers_asked, mut no_counts_asked) = (0, 0);
        for hash in sorted(&seen.named) {
            let torrent = &self.scene.world.torrents[hash.torrent];
            let is_saved = self.saved.contains_key(&hash.torrent);
            let id = Id20::from(self.scene.directory.hash(hash));
            let wrong = match torrent.at {
                // A hybrid may be saved already, under its other hash.
                At::New if !seen.asked_for_peers.contains(&hash) && !is_saved => {
                    no_peers_asked += 1;
                    continue;
                }
                At::New if seen.has_a_peer.contains(&hash) && !seen.fetched.contains(&hash) => {
                    "has a peer with the metadata, and the crawler has not got it"
                }
                At::New if seen.fetched.contains(&hash) && !is_saved && !is_banned(torrent) => {
                    "is fetched, and not saved"
                }
                // The database has the torrent under its first hash.
                At::Old if !hash.is_second && !seen.asked_for_counts.contains(&hash) => {
                    no_counts_asked += 1;
                    continue;
                }
                At::Known if seen.asked_for_peers.contains(&hash) => {
                    "is known, and somebody was asked for its peers"
                }
                At::Known if seen.asked_for_counts.contains(&hash) => {
                    "is known, and somebody was asked for its counts"
                }
                _ if seen.has_counts.contains(&hash) && !self.database.has_counts_of(id) => {
                    "has counts, and they are not saved"
                }
                _ => continue,
            };
            broken.push(format!("a hash {wrong}: {hash:?}"));
        }
        let stages = &self.after.downstream;
        for (what, really, counted) in [
            ("peers", no_peers_asked, stages.get_peers.queries_not_sent),
            ("counts", no_counts_asked, stages.scrape.queries_not_sent),
        ] {
            if really > counted {
                broken.push(format!(
                    "hashes that nobody was asked for {what} of: {really}, but the crawler counts \
                     {counted}"
                ));
            }
        }
    }

    /// What the network and the database have seen is what the crawler counts, from one end to the
    /// other. So each hash that came in went on, or left for a reason that has a counter.
    fn each_hash_is_counted(&self, broken: &mut Vec<Broken>) {
        let sampler = &self.after.maintenance.sample_infohashes_worker;
        let crawler = &self.after.downstream;
        let (triage, get_peers) = (&crawler.triage, &crawler.get_peers);
        let (meta_info, torrents) = (&crawler.request_meta_info, &crawler.persist_torrent);
        let (scrape, sources) = (&crawler.scrape, &crawler.persist_source);
        let mut same = |what: &str, really, counted| same(broken, what, really, counted);
        if self.ends == Ends::Finished {
            // In the middle of its work, an answer can come in that nobody reads any more.
            same(
                "hashes that nodes have named",
                self.seen.hashes_given,
                sampler.sample_hashes_returned,
            );
            same(
                "requests to peers",
                self.seen.requests,
                meta_info.request_attempts_started,
            );
        }
        same(
            "metadata from peers",
            self.seen.fetches,
            meta_info.request_attempts_succeeded,
        );
        same(
            "hashes in the answers of nodes",
            sampler.sample_hashes_returned,
            sampler.sample_hashes_suppressed
                + sampler.sample_hashes_novel
                + sampler.sample_hashes_left_out,
        );
        same(
            "new hashes",
            sampler.sample_hashes_novel,
            sampler.triage_queued
                + sampler.triage_closed_dropped
                + sampler.shutdown_triage_hashes_dropped,
        );
        same(
            "hashes for triage",
            sampler.triage_queued,
            triage.dequeued + triage.shutdown_queued_dropped,
        );
        same(
            "hashes that triage took",
            triage.dequeued,
            triage.input_duplicates_dropped
                + triage.filter_failure_dropped
                + triage.filter_contract_dropped
                + triage.lookup_failure_dropped
                + triage.new
                + triage.scraped
                + triage.known
                + triage.known_other_name
                + triage.blocked
                + triage.route_closed_dropped
                + triage.shutdown_batch_dropped,
        );
        same(
            "hashes for get-peers",
            triage.new,
            get_peers.dequeued + get_peers.shutdown_queued_dropped,
        );
        same(
            "hashes for a request to peers",
            get_peers.meta_info_queued,
            meta_info.dequeued + meta_info.shutdown_queued_dropped,
        );
        same(
            "torrents to save",
            meta_info.persist_queued,
            torrents.dequeued + torrents.shutdown_queued_dropped,
        );
        same(
            "hashes for scrape",
            triage.scraped + torrents.scrape_sent,
            scrape.dequeued + scrape.shutdown_queued_dropped,
        );
        same(
            "counts to save",
            scrape.persist_source_queued,
            sources.dequeued + sources.shutdown_queued_dropped,
        );
        let written = self.database.torrents_written();
        let sure = torrents.projected_persisted;
        let unsure = torrents.writer_outcome_unknown_projected + torrents.shutdown_write_abandoned;
        if !(sure..=sure + unsure).contains(&written) {
            broken.push(format!(
                "torrents that the database has saved: {written}, but the crawler counts {sure}, \
                 and is unsure about {unsure}"
            ));
        }
        for (stage, places) in crawler.places.by_stage() {
            if places.free < places.all() {
                broken.push(format!("{stage} has ended, and works: {places:?}"));
            }
        }
    }
}

mod tests {
    use super::*;

    #[test]
    fn every_torrent_gets_through_if_everybody_answers() {
        let shape = Shape {
            torrents: 100,
            appear_within: Duration::from_secs(60),
            ..Shape::default()
        };
        // A node that has named nothing new is left alone for minutes.
        let time = Duration::from_secs(1_800);
        let run = simulate(&shape.into(), &Settings::default(), time, Ends::Finished);
        assert_eq!(run.broken(), Vec::<Broken>::new());
        assert_eq!(run.saved.len(), 100);
    }

    /// A failure that can't be repeated is worth half as much.
    #[test]
    fn the_same_world_gives_the_same_run() {
        let around = Around::from(Shape {
            nodes: 60,
            torrents: 200,
            silent_nodes: 200,
            late_nodes: 100,
            leaving_nodes: 100,
            asking_nodes: 300,
            dead_peers: 300,
            closing_peers: 100,
            known_torrents: 200,
            old_torrents: 100,
            appear_within: Duration::from_secs(100),
            ..Shape::default()
        });
        let time = Duration::from_secs(120);
        let [one, two] =
            [(); 2].map(|()| simulate(&around, &Settings::default(), time, Ends::Stopped).seen);
        assert!(one.events.len() > 1_000, "{} events", one.events.len());
        for (number, (one, two)) in one.events.iter().zip(&two.events).enumerate() {
            assert_eq!(one, two, "event {number}");
        }
        assert_eq!(one.events.len(), two.events.len());
    }
}
