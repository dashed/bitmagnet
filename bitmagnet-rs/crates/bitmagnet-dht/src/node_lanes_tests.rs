//! The rules for nodes, and the stage for samples with its real producer, workers and table.

use std::collections::HashMap;
use std::net::IpAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use super::*;
use crate::dht_discovered_node_find_worker::DhtDiscoveredNodeFindWorkerCore;
use crate::dht_discovered_node_ping_worker::DhtDiscoveredNodePingWorkerCore;
use crate::dht_sample_infohashes_worker::DhtSampleInfoHashesWorkerCore;
use crate::{
    dht_discovery_channel, dht_info_hash_triage_channel, DhtSampleInfoHashesProducer,
    FindNodeResult, KTable, KTableClock, KTableCommand, NodeId, PingResult, SampleInfoHashesResult,
};

/// The time of the test, which goes on by itself when everybody waits.
struct TestClock;

impl KTableClock for TestClock {
    fn now(&self) -> std::time::Instant {
        tokio::time::Instant::now().into_std()
    }
}

fn table() -> KTable {
    KTable::with_clock(NodeId::from([0xff; 20]), Arc::new(TestClock))
}

fn node(number: u8) -> RoutingNode {
    let mut id = [0; 20];
    (id[0], id[19]) = (number, 1);
    RoutingNode {
        id: NodeId::from(id),
        addr: SocketAddr::from(([192, 0, 2, number], 6881)),
    }
}

fn put(table: &KTable, node: RoutingNode) -> KTableNodeHandle {
    table.put_node(node);
    table.node_handle(node.id).expect("the table takes it")
}

#[tokio::test]
async fn who_was_dropped_or_has_moved_is_gone() {
    let table = table();
    let (input, mut lane) = DhtDiscoveredNodeRouteInput::test_channel(6);
    for number in 1..=6 {
        input.send(put(&table, node(number))).await.unwrap();
    }
    table.batch_command(&[KTableCommand::DropNode { id: node(1).id }]);
    let v4_moved: SocketAddr = ([192, 0, 2, 9], 6881).into();
    let same_ip_new_port: SocketAddr = ([192, 0, 2, 3], 7000).into();
    let v6_mapped_other = SocketAddr::new(
        std::net::Ipv4Addr::new(192, 0, 2, 9)
            .to_ipv6_mapped()
            .into(),
        7001,
    );
    let v6_mapped_same = SocketAddr::new(
        std::net::Ipv4Addr::new(192, 0, 2, 5)
            .to_ipv6_mapped()
            .into(),
        7002,
    );
    // To another IPv4, only to another port, to IPv4-mapped IPv6 of another IP, and to IPv4-mapped IPv6 of same IP.
    for (number, addr) in [
        (2, v4_moved),
        (3, same_ip_new_port),
        (4, v6_mapped_other),
        (5, v6_mapped_same),
    ] {
        put(
            &table,
            RoutingNode {
                addr,
                ..node(number)
            },
        );
    }
    let mut dispatched = Vec::new();
    for _ in 1..=6 {
        dispatched.push(lane.recv_held().await.unwrap().dispatch_addr());
    }
    assert_eq!(
        dispatched,
        [
            None,
            None,
            Some(same_ip_new_port),
            None,
            Some(v6_mapped_same),
            Some(node(6).addr),
        ]
    );
    // Nobody can say so of a node that we have only heard of.
    assert_eq!(HeldNode::of(node(1)).dispatch_addr(), Some(node(1).addr));
}

#[tokio::test]
async fn an_ipv4_address_can_be_written_as_ipv6() {
    let (input, _lane) = DhtDiscoveredNodeRouteInput::test_channel(4);
    let v4 = node(1);
    let IpAddr::V4(ip) = v4.addr.ip() else {
        unreachable!()
    };
    let v6 = RoutingNode {
        addr: SocketAddr::new(ip.to_ipv6_mapped().into(), 1),
        ..v4
    };
    input.send(v4).await.unwrap();
    assert_eq!(input.send(v6).await, Err(NotQueued::AlreadyThere));
    let is_asked = input.already_asked();
    assert!(is_asked(v4.addr) && is_asked(v6.addr) && !is_asked(node(2).addr));
}

#[tokio::test]
async fn the_table_gives_others_for_those_that_are_asked() {
    let table = table();
    let handles = [1, 2, 3, 4].map(|number| put(&table, node(number)));
    let (input, _lane) = DhtDiscoveredNodeRouteInput::test_channel(4);
    for asked in &handles[..2] {
        input.send(asked.clone()).await.unwrap();
    }
    let late = tokio::time::Instant::now().into_std() + Duration::from_secs(1);
    for limit in [4, 2] {
        let limit = NonZeroUsize::new(limit).unwrap();
        let samples = table.get_nodes_for_sample_infohashes(limit, input.already_asked(), |left| {
            fastrand::usize(..left)
        });
        let oldest = table.get_oldest_nodes(late, Some(limit), input.already_asked());
        let numbers = |nodes: Vec<KTableNodeHandle>| {
            let mut numbers: Vec<_> = nodes.iter().map(|node| node.id().as_bytes()[0]).collect();
            numbers.sort_unstable();
            numbers
        };
        assert_eq!([numbers(samples), numbers(oldest)], [[3, 4], [3, 4]]);
    }
    for asked in &handles[2..] {
        input.send(asked.clone()).await.unwrap();
    }
    let samples =
        table.get_nodes_for_sample_infohashes(NonZeroUsize::MIN, input.already_asked(), |left| {
            fastrand::usize(..left)
        });
    assert!(samples.is_empty());
}

/// It was dropped while it waited in the queue. The other one is there still.
#[tokio::test]
async fn no_worker_asks_a_node_that_is_gone() {
    let mut asked = Vec::new();
    for lane in NodeLane::ALL {
        let table = table();
        let (input, receiver) = DhtDiscoveredNodeRouteInput::test_channel(2);
        for number in [1, 2] {
            input.send(put(&table, node(number))).await.unwrap();
        }
        drop(input);
        table.batch_command(&[KTableCommand::DropNode { id: node(1).id }]);

        let one = NonZeroUsize::MIN;
        let (discovery, _nodes) = dht_discovery_channel(one);
        let by_this = Arc::new(Mutex::new(Vec::new()));
        let network = Arc::clone(&by_this);
        let ask = move |addr: SocketAddr| network.lock().unwrap().push(addr);
        match lane {
            NodeLane::Ping => {
                DhtDiscoveredNodePingWorkerCore::new(receiver, table, one, Default::default())
                    .run_with_query(std::future::pending(), |addr| {
                        ask(addr);
                        std::future::ready(Err::<PingResult, ()>(()))
                    })
                    .await;
            }
            NodeLane::FindNode => {
                DhtDiscoveredNodeFindWorkerCore::new(
                    receiver,
                    table,
                    discovery,
                    one,
                    Default::default(),
                )
                .run_with_query(
                    std::future::pending(),
                    || NodeId::ZERO,
                    |addr, _target| {
                        ask(addr);
                        std::future::ready(Err::<FindNodeResult, ()>(()))
                    },
                )
                .await;
            }
            NodeLane::SampleInfoHashes => {
                let (triage, _hashes) = dht_info_hash_triage_channel(one);
                DhtSampleInfoHashesWorkerCore::new(
                    receiver,
                    table,
                    triage,
                    discovery,
                    one,
                    Default::default(),
                )
                .run_with(
                    std::future::pending(),
                    || NodeId::ZERO,
                    move |addr, _target| {
                        ask(addr);
                        std::future::ready(Err::<SampleInfoHashesResult, ()>(()))
                    },
                    |_, _| true,
                    || tokio::time::Instant::now().into_std(),
                    tokio::time::Instant::now,
                    |_, _| {},
                    |_, _| {},
                )
                .await;
            }
        }
        asked.push((lane, by_this.lock().unwrap().clone()));
    }
    assert_eq!(asked, NodeLane::ALL.map(|lane| (lane, vec![node(2).addr])));
}

#[derive(Default)]
struct Asked {
    now: HashMap<SocketAddr, usize>,
    most_at_once: usize,
    in_all: HashMap<SocketAddr, usize>,
}

/// Of fifty candidates ten never answer. They keep a worker each, and no more than that.
#[tokio::test(start_paused = true)]
async fn nobody_is_asked_for_samples_twice_at_once() {
    const CANDIDATES: u8 = 50;
    const SILENT: u8 = 10;
    const WORKERS: usize = 12;
    let table = table();
    for number in 1..=CANDIDATES {
        put(&table, node(number));
    }
    let (input, lane) = DhtDiscoveredNodeRouteInput::test_channel(100);
    let (producer, produced) = DhtSampleInfoHashesProducer::new(table.clone(), input);
    let asked = Arc::new(Mutex::new(Asked::default()));
    let (discovery, _nodes) = dht_discovery_channel(NonZeroUsize::MIN);
    let (triage, _hashes) = dht_info_hash_triage_channel(NonZeroUsize::MIN);
    let mut workers = DhtSampleInfoHashesWorkerCore::new(
        lane,
        table.clone(),
        triage,
        discovery,
        NonZeroUsize::new(WORKERS).unwrap(),
        Default::default(),
    );
    let network = Arc::clone(&asked);
    let query = move |addr: SocketAddr, _target| {
        let network = Arc::clone(&network);
        async move {
            {
                let mut asked = network.lock().unwrap();
                let now = asked.now.entry(addr).or_default();
                *now += 1;
                let now = *now;
                asked.most_at_once = asked.most_at_once.max(now);
                *asked.in_all.entry(addr).or_default() += 1;
            }
            let silent = (1..=SILENT).any(|number| node(number).addr == addr);
            let time = if silent { 20_000 } else { 100 };
            tokio::time::sleep(Duration::from_millis(time)).await;
            *network.lock().unwrap().now.get_mut(&addr).unwrap() -= 1;
            if silent {
                return Err(());
            }
            Ok(SampleInfoHashesResult {
                id: NodeId::ZERO,
                samples: Some(Vec::new()),
                nodes: Vec::new(),
                num: 0,
                interval: 0,
            })
        }
    };
    let stop = || tokio::time::sleep(Duration::from_secs(30));
    let work = workers.run_with(
        stop(),
        || NodeId::ZERO,
        query,
        |_, _| true,
        || tokio::time::Instant::now().into_std(),
        tokio::time::Instant::now,
        |_, _| {},
        |_, _| {},
    );
    let after_five_seconds = async {
        tokio::time::sleep(Duration::from_secs(5)).await;
        asked.lock().unwrap().in_all.len()
    };
    let (_, _, all) = tokio::join!(producer.run(stop()), work, after_five_seconds);
    assert_eq!(
        all,
        usize::from(CANDIDATES),
        "the silent ones kept the others waiting"
    );
    let asked = asked.lock().unwrap();
    assert_eq!(asked.most_at_once, 1);
    assert!(
        asked.in_all.values().all(|times| *times == 1),
        "{:?}",
        asked.in_all
    );
    // The silent ones are not in the table any more, and nobody was taken from it in vain.
    let late = tokio::time::Instant::now().into_std();
    let left = table.get_oldest_nodes(late, None, |_| false).len();
    assert_eq!(left, usize::from(CANDIDATES - SILENT));
    let produced = produced.snapshot();
    assert_eq!(
        (produced.queued, produced.already_asked),
        (CANDIDATES.into(), 0)
    );
}

#[derive(Default)]
struct DispatchedByIp {
    destinations: Vec<SocketAddr>,
    inflight: HashMap<NodeAddressKey, usize>,
    most_at_once: usize,
}

impl DispatchedByIp {
    fn enter(&mut self, addr: SocketAddr) {
        self.destinations.push(addr);
        let key = lane_key(addr);
        let count = self.inflight.entry(key).or_default();
        *count += 1;
        self.most_at_once = self.most_at_once.max(*count);
    }

    fn leave(&mut self, addr: SocketAddr) {
        let key = lane_key(addr);
        let count = self
            .inflight
            .get_mut(&key)
            .expect("dispatched query was recorded");
        *count -= 1;
        if *count == 0 {
            self.inflight.remove(&key);
        }
    }
}

/// Hold one query to IP B. Dequeue a retained node A and move A to B between permit validation
/// and dispatch via the find worker's target callback. The worker must dispatch A to A (its
/// permit-covered IP), never to B while B is held.
#[tokio::test]
async fn find_worker_dispatches_to_permit_covered_ip_when_node_moves_before_dispatch() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::sync::Notify;

    let table = table();
    let node_a = node(1);
    let node_b = node(2);
    let handle_a = put(&table, node_a);
    let handle_b = put(&table, node_b);
    let moved_a_to_b = RoutingNode {
        id: node_a.id,
        addr: SocketAddr::from(([192, 0, 2, 2], 7001)),
    };

    let (input, receiver) = DhtDiscoveredNodeRouteInput::test_channel(4);
    let (discovery, _nodes) = dht_discovery_channel(NonZeroUsize::MIN);
    let stats = crate::DhtDiscoveredNodeFindStatsHandle::default();
    let mut worker = DhtDiscoveredNodeFindWorkerCore::new(
        receiver,
        table.clone(),
        discovery,
        NonZeroUsize::new(2).unwrap(),
        stats.clone(),
    );

    let b_started = Arc::new(Notify::new());
    let release_queries = Arc::new(Notify::new());
    let dispatched = Arc::new(Mutex::new(DispatchedByIp::default()));
    let target_calls = Arc::new(AtomicUsize::new(0));

    let table_for_target = table.clone();
    let target_calls_for_cb = Arc::clone(&target_calls);
    let b_started_for_query = Arc::clone(&b_started);
    let release_for_query = Arc::clone(&release_queries);
    let dispatched_for_query = Arc::clone(&dispatched);

    let worker_task = tokio::spawn(async move {
        worker
            .run_with_query(
                std::future::pending(),
                move || {
                    let call = target_calls_for_cb.fetch_add(1, Ordering::SeqCst);
                    if call == 1 {
                        // Move retained node A to IP B between permit validation and dispatch.
                        table_for_target.put_node(moved_a_to_b);
                    }
                    NodeId::ZERO
                },
                move |addr, _target| {
                    dispatched_for_query.lock().unwrap().enter(addr);
                    if addr == node_b.addr {
                        b_started_for_query.notify_one();
                    }
                    let release = Arc::clone(&release_for_query);
                    let dispatched = Arc::clone(&dispatched_for_query);
                    async move {
                        release.notified().await;
                        dispatched.lock().unwrap().leave(addr);
                        Ok::<_, ()>(FindNodeResult {
                            id: NodeId::ZERO,
                            nodes: Vec::new(),
                        })
                    }
                },
            )
            .await
    });

    // 1. Hold one query to IP B.
    input.send(handle_b).await.unwrap();
    b_started.notified().await;

    // 2. Enqueue retained node A; its target callback moves A to B between validation and dispatch.
    input.send(handle_a).await.unwrap();
    for _ in 0..100 {
        if stats.snapshot().queries_started == 2 {
            break;
        }
        tokio::task::yield_now().await;
    }
    assert_eq!(stats.snapshot().queries_started, 2);

    // Inspect recorded destinations while both queries are still in flight.
    {
        let state = dispatched.lock().unwrap();
        assert_eq!(
            state.most_at_once, 1,
            "at most one outstanding query per canonical IP; destinations={:?}",
            state.destinations
        );
        assert_eq!(state.destinations, vec![node_b.addr, node_a.addr]);
    }

    // Release both queries and close input to verify permit release on completion.
    release_queries.notify_waiters();
    for _ in 0..100 {
        if stats.snapshot().tasks_completed == 2 {
            break;
        }
        tokio::task::yield_now().await;
    }
    assert!(!input.already_asked()(node_a.addr));
    assert!(!input.already_asked()(node_b.addr));

    drop(input);
    worker_task.await.unwrap();
}

/// Hold one query to IP B in the sample lane. Dequeue a retained node A and move A to B
/// between permit validation and dispatch (during candidate clock check, AND during target
/// snapshot). Dispatch must stay on A (permit-covered IP), while downstream sample attribution
/// still observes A's live current address per CONTRACT.md.
#[tokio::test]
async fn sample_worker_dispatches_to_permit_covered_ip_and_preserves_live_attribution() {
    use std::sync::atomic::{AtomicBool, Ordering};
    use tokio::sync::Notify;

    struct MoveOnSecondCandidateCheck {
        armed: AtomicBool,
        table: Mutex<Option<KTable>>,
        moved: RoutingNode,
    }

    impl KTableClock for MoveOnSecondCandidateCheck {
        fn now(&self) -> std::time::Instant {
            if self.armed.swap(false, Ordering::SeqCst) {
                let table = self.table.lock().unwrap().clone().unwrap();
                table.put_node(self.moved);
            }
            std::time::Instant::now()
        }
    }

    let node_a = node(1);
    let node_b = node(2);
    let moved_a_to_b = RoutingNode {
        id: node_a.id,
        addr: SocketAddr::from(([192, 0, 2, 2], 7001)),
    };
    let clock = Arc::new(MoveOnSecondCandidateCheck {
        armed: AtomicBool::new(false),
        table: Mutex::new(None),
        moved: moved_a_to_b,
    });
    let table = KTable::with_clock(
        NodeId::from([0xff; 20]),
        Arc::clone(&clock) as Arc<dyn KTableClock>,
    );
    *clock.table.lock().unwrap() = Some(table.clone());

    let handle_a = put(&table, node_a);
    let handle_b = put(&table, node_b);

    let (input, receiver) = DhtDiscoveredNodeRouteInput::test_channel(4);
    let (discovery, _nodes) = dht_discovery_channel(NonZeroUsize::MIN);
    let (triage, mut triage_rx) = dht_info_hash_triage_channel(NonZeroUsize::new(4).unwrap());
    let stats = crate::DhtSampleInfoHashesWorkerStatsHandle::default();
    let mut worker = DhtSampleInfoHashesWorkerCore::new(
        receiver,
        table.clone(),
        triage,
        discovery,
        NonZeroUsize::new(2).unwrap(),
        stats.clone(),
    );

    let b_started = Arc::new(Notify::new());
    let release_queries = Arc::new(Notify::new());
    let dispatched = Arc::new(Mutex::new(DispatchedByIp::default()));
    let sample_hash = crate::InfoHash::from([0xab; 20]);

    let b_started_for_query = Arc::clone(&b_started);
    let release_for_query = Arc::clone(&release_queries);
    let dispatched_for_query = Arc::clone(&dispatched);

    let worker_task = tokio::spawn(async move {
        worker
            .run_with(
                std::future::pending(),
                || NodeId::ZERO,
                move |addr, _target| {
                    dispatched_for_query.lock().unwrap().enter(addr);
                    if addr == node_b.addr {
                        b_started_for_query.notify_one();
                    }
                    let release = Arc::clone(&release_for_query);
                    let dispatched = Arc::clone(&dispatched_for_query);
                    async move {
                        release.notified().await;
                        dispatched.lock().unwrap().leave(addr);
                        let samples = if addr == node_a.addr {
                            vec![sample_hash]
                        } else {
                            Vec::new()
                        };
                        Ok::<_, ()>(SampleInfoHashesResult {
                            id: NodeId::ZERO,
                            samples: Some(samples),
                            nodes: Vec::new(),
                            num: 1,
                            interval: 60,
                        })
                    }
                },
                |_, _| true,
                std::time::Instant::now,
                || tokio::time::Instant::now() + Duration::from_secs(60),
                |_, _| {},
                |_, _| {},
            )
            .await
    });

    // 1. Hold one query to IP B.
    input.send(handle_b).await.unwrap();
    b_started.notified().await;

    // 2. Arm the move hook for A's is_sample_infohashes_candidate() check and enqueue A.
    clock.armed.store(true, Ordering::SeqCst);
    input.send(handle_a).await.unwrap();
    for _ in 0..100 {
        if stats.snapshot().queries_started == 2 {
            break;
        }
        tokio::task::yield_now().await;
    }
    assert_eq!(stats.snapshot().queries_started, 2);

    // Both queries are in flight: must have at most 1 per canonical IP, and A dispatched to A.
    {
        let state = dispatched.lock().unwrap();
        assert_eq!(
            state.most_at_once, 1,
            "at most one outstanding query per canonical IP; destinations={:?}",
            state.destinations
        );
        assert_eq!(state.destinations, vec![node_b.addr, node_a.addr]);
    }

    // Complete both queries and verify downstream sample attribution preserves live address.
    release_queries.notify_waiters();
    let req = triage_rx.recv().await.expect("novel hash triaged");
    assert_eq!(req.info_hash, sample_hash);
    assert_eq!(
        req.source_node_addr, moved_a_to_b.addr,
        "downstream sample attribution must keep using the node's live current address"
    );

    for _ in 0..100 {
        if stats.snapshot().tasks_completed == 2 {
            break;
        }
        tokio::task::yield_now().await;
    }
    assert!(!input.already_asked()(node_a.addr));
    assert!(!input.already_asked()(node_b.addr));

    drop(input);
    worker_task.await.unwrap();
}

/// Also verify the second window in `sample_infohashes`: a move to IP B inside `target_snapshot()`
/// (after both `dispatch_addr()` and `is_sample_candidate()`, before `query(...)`) must still
/// dispatch to IP A, while downstream attribution uses the live current address.
#[tokio::test]
async fn sample_worker_dispatches_to_permit_covered_ip_when_moved_in_target_snapshot() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::sync::Notify;

    let table = table();
    let node_a = node(1);
    let node_b = node(2);
    let handle_a = put(&table, node_a);
    let handle_b = put(&table, node_b);
    let moved_a_to_b = RoutingNode {
        id: node_a.id,
        addr: SocketAddr::from(([192, 0, 2, 2], 7002)),
    };

    let (input, receiver) = DhtDiscoveredNodeRouteInput::test_channel(4);
    let (discovery, _nodes) = dht_discovery_channel(NonZeroUsize::MIN);
    let (triage, mut triage_rx) = dht_info_hash_triage_channel(NonZeroUsize::new(4).unwrap());
    let stats = crate::DhtSampleInfoHashesWorkerStatsHandle::default();
    let mut worker = DhtSampleInfoHashesWorkerCore::new(
        receiver,
        table.clone(),
        triage,
        discovery,
        NonZeroUsize::new(2).unwrap(),
        stats.clone(),
    );

    let b_started = Arc::new(Notify::new());
    let release_queries = Arc::new(Notify::new());
    let dispatched = Arc::new(Mutex::new(DispatchedByIp::default()));
    let target_calls = Arc::new(AtomicUsize::new(0));
    let sample_hash = crate::InfoHash::from([0xcd; 20]);

    let table_for_target = table.clone();
    let target_calls_for_cb = Arc::clone(&target_calls);
    let b_started_for_query = Arc::clone(&b_started);
    let release_for_query = Arc::clone(&release_queries);
    let dispatched_for_query = Arc::clone(&dispatched);

    let worker_task = tokio::spawn(async move {
        worker
            .run_with(
                std::future::pending(),
                move || {
                    if target_calls_for_cb.fetch_add(1, Ordering::SeqCst) == 1 {
                        table_for_target.put_node(moved_a_to_b);
                    }
                    NodeId::ZERO
                },
                move |addr, _target| {
                    dispatched_for_query.lock().unwrap().enter(addr);
                    if addr == node_b.addr {
                        b_started_for_query.notify_one();
                    }
                    let release = Arc::clone(&release_for_query);
                    let dispatched = Arc::clone(&dispatched_for_query);
                    async move {
                        release.notified().await;
                        dispatched.lock().unwrap().leave(addr);
                        let samples = if addr == node_a.addr {
                            vec![sample_hash]
                        } else {
                            Vec::new()
                        };
                        Ok::<_, ()>(SampleInfoHashesResult {
                            id: NodeId::ZERO,
                            samples: Some(samples),
                            nodes: Vec::new(),
                            num: 1,
                            interval: 60,
                        })
                    }
                },
                |_, _| true,
                std::time::Instant::now,
                || tokio::time::Instant::now() + Duration::from_secs(60),
                |_, _| {},
                |_, _| {},
            )
            .await
    });

    input.send(handle_b).await.unwrap();
    b_started.notified().await;
    input.send(handle_a).await.unwrap();
    for _ in 0..100 {
        if stats.snapshot().queries_started == 2 {
            break;
        }
        tokio::task::yield_now().await;
    }
    assert_eq!(stats.snapshot().queries_started, 2);

    {
        let state = dispatched.lock().unwrap();
        assert_eq!(
            state.most_at_once, 1,
            "at most one outstanding query per canonical IP; destinations={:?}",
            state.destinations
        );
        assert_eq!(state.destinations, vec![node_b.addr, node_a.addr]);
    }

    release_queries.notify_waiters();
    let req = triage_rx.recv().await.expect("novel hash triaged");
    assert_eq!(req.info_hash, sample_hash);
    assert_eq!(req.source_node_addr, moved_a_to_b.addr);

    for _ in 0..100 {
        if stats.snapshot().tasks_completed == 2 {
            break;
        }
        tokio::task::yield_now().await;
    }
    assert!(!input.already_asked()(node_a.addr));
    assert!(!input.already_asked()(node_b.addr));

    drop(input);
    worker_task.await.unwrap();
}

/// Across ping, find_node, and sample_infohashes lanes, verify:
/// 1. Positive control: an ordinary successful query dispatches to the node's IP, updates KTable,
///    and releases its permit on completion.
/// 2. Pre-dequeue move: holding a query to IP B while queued retained node A moves to IP B causes
///    A to be skipped upon dequeue, never sends a second query to B, and immediately releases A's
///    permit while keeping B's permit held.
/// 3. Cancellation: shutting down the worker while B is in flight cancels B and releases B's permit.
#[tokio::test]
async fn all_workers_cover_ordinary_query_pre_dequeue_move_and_permit_release() {
    use tokio::sync::{oneshot, Notify};

    for lane in NodeLane::ALL {
        let table = table();
        let node_ok = node(1);
        let node_b = node(2);
        let node_c = node(3);
        let node_a = node(4);
        let handle_ok = put(&table, node_ok);
        let handle_b = put(&table, node_b);
        let handle_c = put(&table, node_c);
        let handle_a = put(&table, node_a);
        let moved_a_to_b = RoutingNode {
            id: node_a.id,
            addr: SocketAddr::from(([192, 0, 2, 2], 7004)),
        };

        let (input, receiver) = DhtDiscoveredNodeRouteInput::test_channel(8);
        let (discovery, _nodes) = dht_discovery_channel(NonZeroUsize::MIN);
        let (triage, _hashes) = dht_info_hash_triage_channel(NonZeroUsize::MIN);
        let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();

        let dispatched = Arc::new(Mutex::new(DispatchedByIp::default()));
        let ok_done = Arc::new(Notify::new());
        let b_started = Arc::new(Notify::new());
        let c_started = Arc::new(Notify::new());
        let release_c = Arc::new(Notify::new());
        let release_b = Arc::new(Notify::new());

        let ping_stats = crate::DhtDiscoveredNodePingStatsHandle::default();
        let find_stats = crate::DhtDiscoveredNodeFindStatsHandle::default();
        let sample_stats = crate::DhtSampleInfoHashesWorkerStatsHandle::default();

        let dispatched_q = Arc::clone(&dispatched);
        let ok_done_q = Arc::clone(&ok_done);
        let b_started_q = Arc::clone(&b_started);
        let c_started_q = Arc::clone(&c_started);
        let release_c_q = Arc::clone(&release_c);
        let release_b_q = Arc::clone(&release_b);

        let shutdown = async move {
            let _ = shutdown_rx.await;
        };
        let two = NonZeroUsize::new(2).unwrap();
        let worker_task: tokio::task::JoinHandle<()> = match lane {
            NodeLane::Ping => {
                let mut worker = DhtDiscoveredNodePingWorkerCore::new(
                    receiver,
                    table.clone(),
                    two,
                    ping_stats.clone(),
                );
                tokio::spawn(async move {
                    worker
                        .run_with_query(shutdown, move |addr| {
                            dispatched_q.lock().unwrap().enter(addr);
                            let dispatched = Arc::clone(&dispatched_q);
                            let ok_done = Arc::clone(&ok_done_q);
                            let b_started = Arc::clone(&b_started_q);
                            let c_started = Arc::clone(&c_started_q);
                            let release_c = Arc::clone(&release_c_q);
                            let release_b = Arc::clone(&release_b_q);
                            async move {
                                if addr == node_b.addr {
                                    b_started.notify_one();
                                    release_b.notified().await;
                                } else if addr == node_c.addr {
                                    c_started.notify_one();
                                    release_c.notified().await;
                                }
                                dispatched.lock().unwrap().leave(addr);
                                if addr == node_ok.addr {
                                    ok_done.notify_one();
                                }
                                let id = if addr == node_ok.addr {
                                    node_ok.id
                                } else if addr == node_c.addr {
                                    node_c.id
                                } else {
                                    node_b.id
                                };
                                Ok::<_, ()>(PingResult { id })
                            }
                        })
                        .await;
                })
            }
            NodeLane::FindNode => {
                let mut worker = DhtDiscoveredNodeFindWorkerCore::new(
                    receiver,
                    table.clone(),
                    discovery,
                    two,
                    find_stats.clone(),
                );
                tokio::spawn(async move {
                    worker
                        .run_with_query(
                            shutdown,
                            || NodeId::ZERO,
                            move |addr, _target| {
                                dispatched_q.lock().unwrap().enter(addr);
                                let dispatched = Arc::clone(&dispatched_q);
                                let ok_done = Arc::clone(&ok_done_q);
                                let b_started = Arc::clone(&b_started_q);
                                let c_started = Arc::clone(&c_started_q);
                                let release_c = Arc::clone(&release_c_q);
                                let release_b = Arc::clone(&release_b_q);
                                async move {
                                    if addr == node_b.addr {
                                        b_started.notify_one();
                                        release_b.notified().await;
                                    } else if addr == node_c.addr {
                                        c_started.notify_one();
                                        release_c.notified().await;
                                    }
                                    dispatched.lock().unwrap().leave(addr);
                                    if addr == node_ok.addr {
                                        ok_done.notify_one();
                                    }
                                    Ok::<_, ()>(FindNodeResult {
                                        id: NodeId::ZERO,
                                        nodes: Vec::new(),
                                    })
                                }
                            },
                        )
                        .await;
                })
            }
            NodeLane::SampleInfoHashes => {
                let mut worker = DhtSampleInfoHashesWorkerCore::new(
                    receiver,
                    table.clone(),
                    triage,
                    discovery,
                    two,
                    sample_stats.clone(),
                );
                tokio::spawn(async move {
                    worker
                        .run_with(
                            shutdown,
                            || NodeId::ZERO,
                            move |addr, _target| {
                                dispatched_q.lock().unwrap().enter(addr);
                                let dispatched = Arc::clone(&dispatched_q);
                                let ok_done = Arc::clone(&ok_done_q);
                                let b_started = Arc::clone(&b_started_q);
                                let c_started = Arc::clone(&c_started_q);
                                let release_c = Arc::clone(&release_c_q);
                                let release_b = Arc::clone(&release_b_q);
                                async move {
                                    if addr == node_b.addr {
                                        b_started.notify_one();
                                        release_b.notified().await;
                                    } else if addr == node_c.addr {
                                        c_started.notify_one();
                                        release_c.notified().await;
                                    }
                                    dispatched.lock().unwrap().leave(addr);
                                    if addr == node_ok.addr {
                                        ok_done.notify_one();
                                    }
                                    Ok::<_, ()>(SampleInfoHashesResult {
                                        id: NodeId::ZERO,
                                        samples: Some(Vec::new()),
                                        nodes: Vec::new(),
                                        num: 0,
                                        interval: 0,
                                    })
                                }
                            },
                            |_, _| true,
                            || tokio::time::Instant::now().into_std(),
                            || tokio::time::Instant::now() + Duration::from_secs(60),
                            |_, _| {},
                            |_, _| {},
                        )
                        .await;
                })
            }
        };

        // 1. Positive control: ordinary successful query completes and releases permit.
        input.send(handle_ok.clone()).await.unwrap();
        ok_done.notified().await;
        for _ in 0..100 {
            if !input.already_asked()(node_ok.addr) {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert!(
            !input.already_asked()(node_ok.addr),
            "{lane:?}: permit must be released after completion"
        );
        assert!(
            handle_ok.last_responded_at().is_some(),
            "{lane:?}: ordinary successful query must update KTable"
        );

        // 2. Fill both worker slots with B and C, then enqueue A so A waits in the lane holding
        //    permit A while B is held.
        input.send(handle_b).await.unwrap();
        b_started.notified().await;
        input.send(handle_c).await.unwrap();
        c_started.notified().await;
        input.send(handle_a).await.unwrap();
        assert!(input.already_asked()(node_a.addr));
        assert!(input.already_asked()(node_b.addr));

        // Move A to IP B BEFORE A is dequeued, then free C's slot so the worker dequeues A while
        // B is still in flight.
        table.put_node(moved_a_to_b);
        release_c.notify_one();
        for _ in 0..100 {
            let skipped = match lane {
                NodeLane::Ping => ping_stats.snapshot().gone_skipped,
                NodeLane::FindNode => find_stats.snapshot().gone_skipped,
                NodeLane::SampleInfoHashes => sample_stats.snapshot().candidate_skipped,
            };
            if skipped == 1 && !input.already_asked()(node_a.addr) {
                break;
            }
            tokio::task::yield_now().await;
        }

        // Permit A must be released immediately on skipped work; permit B stays held.
        assert!(
            !input.already_asked()(node_a.addr),
            "{lane:?}: permit A must be released after skipping moved node"
        );
        assert!(
            input.already_asked()(node_b.addr),
            "{lane:?}: permit B must remain held while B is in flight"
        );
        {
            let state = dispatched.lock().unwrap();
            assert_eq!(
                state.most_at_once, 1,
                "{lane:?}: at most one query per canonical IP; destinations={:?}",
                state.destinations
            );
            assert_eq!(
                state.destinations,
                vec![node_ok.addr, node_b.addr, node_c.addr],
                "{lane:?}: moved node A must not be dispatched to B"
            );
        }

        // 3. Cancel in-flight query B via shutdown and verify permit B is released.
        let _ = shutdown_tx.send(());
        worker_task.await.unwrap();
        assert!(
            !input.already_asked()(node_b.addr),
            "{lane:?}: permit B must be released on cancellation/shutdown"
        );
    }
}
