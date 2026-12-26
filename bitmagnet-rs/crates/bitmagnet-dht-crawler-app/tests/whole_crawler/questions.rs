//! How often a crawler asks one node the same.

use std::collections::BTreeMap;
use std::time::Duration;

use bitmagnet_crawler_network::{Speaks, World};

use super::network::{Asks, Event, Seen};

/// Needs a change that comes later.
pub(crate) const IS_CHECKED: bool = false;

/// So long a crawler waits for an answer.
const WAITS: Duration = Duration::from_secs(4);
/// The crawler and the network don't look at the clock at the same moment.
const SLACK: Duration = Duration::from_millis(200);

/// Each question that came too early after the last one of its kind to the same node. While one is open, there
/// must be no second one, and a node that has named hashes says when it wants to be asked for them again. The
/// questions about a hash don't count: one node may be asked about many hashes at once.
pub(crate) fn too_early(world: &World, seen: &Seen) -> Vec<String> {
    let mut last = BTreeMap::new();
    let mut early = Vec::new();
    for (at, event) in &seen.events {
        let Event::Asked(asks @ (Asks::Ping | Asks::FindNode | Asks::Sample), node, _) = event
        else {
            continue;
        };
        let Some(before) = last.insert((*asks, *node), *at) else {
            continue;
        };
        let (passed, wait) = (*at - before, waits_for(world, *asks, *node, before));
        if passed + SLACK < wait {
            early.push(format!(
                "asked node {node} for {asks:?} again after {} ms instead of {} ms",
                passed.as_millis(),
                wait.as_millis()
            ));
        }
    }
    early
}

/// How long a crawler has to wait after it has asked this node at this time.
fn waits_for(world: &World, asks: Asks, node: usize, asked_at: Duration) -> Duration {
    let is = &world.nodes[node];
    match is.speaks {
        _ if is.leaves_at.is_some_and(|at| at <= asked_at) => WAITS,
        Speaks::Never | Speaks::Late | Speaks::Garbles => WAITS,
        Speaks::InTime if asks == Asks::Sample => world.interval,
        Speaks::InTime | Speaks::Fails => Duration::ZERO,
    }
}

/// Nodes of all kinds, asked at the given times.
fn early(speaks: Speaks, leaves_at: Option<u64>, asked: &[(Asks, u64)]) -> usize {
    let mut world = bitmagnet_crawler_network::Shape {
        interval: Duration::from_secs(60),
        ..Default::default()
    }
    .world();
    world.nodes[1].speaks = speaks;
    world.nodes[1].leaves_at = leaves_at.map(Duration::from_millis);
    let events = (asked.iter())
        .map(|(asks, at)| (Duration::from_millis(*at), Event::Asked(*asks, 1, None)))
        .collect();
    let seen = Seen {
        events,
        ..Seen::default()
    };
    too_early(&world, &seen).len()
}

#[test]
fn a_node_is_asked_again_only_after_its_interval() {
    use Asks::{FindNode, Ping, Sample};
    let asked = |second| [(Sample, 1_000), (Sample, second)];
    assert_eq!(early(Speaks::InTime, None, &asked(61_000)), 0);
    assert_eq!(early(Speaks::InTime, None, &asked(60_000)), 1);
    assert_eq!(early(Speaks::InTime, None, &asked(1_001)), 1);
    // Every question counts from the one before it, and only from its own kind.
    let three = [(Sample, 0), (Sample, 100), (Sample, 200)];
    assert_eq!(early(Speaks::InTime, None, &three), 2);
    let kinds = [(Sample, 0), (Ping, 1), (FindNode, 2), (Ping, 3)];
    assert_eq!(early(Speaks::InTime, None, &kinds), 0);
}

#[test]
fn a_node_that_does_not_answer_has_one_question_of_a_kind_at_a_time() {
    for asks in [Asks::Ping, Asks::FindNode, Asks::Sample] {
        let asked = |second| [(asks, 1_000), (asks, second)];
        for speaks in [Speaks::Never, Speaks::Late, Speaks::Garbles] {
            assert_eq!(early(speaks, None, &asked(4_999)), 0, "{asks:?} {speaks:?}");
            assert_eq!(early(speaks, None, &asked(4_000)), 1, "{asks:?} {speaks:?}");
        }
        // An error is an answer.
        assert_eq!(early(Speaks::Fails, None, &asked(1_001)), 0, "{asks:?}");
        // One that has left owes no interval any more.
        assert_eq!(early(Speaks::InTime, Some(500), &asked(5_000)), 0);
        assert_eq!(early(Speaks::InTime, Some(500), &asked(2_000)), 1);
    }
}
