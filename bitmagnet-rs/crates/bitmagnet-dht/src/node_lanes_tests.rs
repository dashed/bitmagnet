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
    let (input, mut lane) = DhtDiscoveredNodeRouteInput::test_channel(4);
    for number in 1..=4 {
        input.send(put(&table, node(number))).await.unwrap();
    }
    table.batch_command(&[KTableCommand::DropNode { id: node(1).id }]);
    // To another address, and only to another port.
    for (number, addr) in [(2, ([192, 0, 2, 9], 6881)), (3, ([192, 0, 2, 3], 7000))] {
        put(
            &table,
            RoutingNode {
                addr: addr.into(),
                ..node(number)
            },
        );
    }
    let mut gone = Vec::new();
    for _ in 1..=4 {
        gone.push(lane.recv_held().await.unwrap().is_gone());
    }
    assert_eq!(gone, [true, true, false, false]);
    // Nobody can say so of a node that we have only heard of.
    assert!(!HeldNode::of(node(1)).is_gone());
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
