//! Networks that Ephyra picks and makes smaller, against the rules of [`Outcome::broken`].

use std::ops::ControlFlow;

use bitmagnet_campaign::prelude::*;
use bitmagnet_campaign::{assert_seen, Refusal, Seen};
use bitmagnet_dht::DhtWhichHashesRest;

use super::*;

/// A world, how much of it the crawler can do at once, and how it ends.
#[derive(Clone, Debug, PartialEq)]
struct Case {
    around: Around,
    /// The places of a stage, and the room in the queue before it.
    places: usize,
    room: usize,
    rests: Option<DhtWhichHashesRest>,
    seconds: u64,
    ends: Ends,
}

/// Mostly none, as in a network where everything is fine.
fn share(g: &mut Source, up_to: u32) -> u32 {
    if g.bool_with(0.5) {
        0
    } else {
        g.draw(&gens::int(1..=up_to))
    }
}

fn case(g: &mut Source) -> Case {
    let seed = g.draw(&gens::int(0..=u64::MAX));
    let shape = Shape {
        seed,
        nodes: g.draw(&gens::int(1..=40)),
        torrents: g.draw(&gens::int(0..=60)),
        copies: g.draw(&gens::int(1..=8)),
        silent_nodes: share(g, 800),
        late_nodes: share(g, 200),
        leaving_nodes: share(g, 500),
        forgetful_nodes: share(g, 500),
        plain_nodes: share(g, 500),
        asking_nodes: share(g, 500),
        interval: Duration::from_secs(g.draw(&gens::int(0..=120))),
        peers: g.draw(&gens::int(1..=6)),
        dead_peers: share(g, 900),
        closing_peers: share(g, 300),
        silent_peers: share(g, 300),
        lying_peers: share(g, 300),
        hybrids: share(g, 500),
        known_torrents: share(g, 400),
        old_torrents: share(g, 400),
        blocked_torrents: share(g, 400),
        banned_torrents: share(g, 400),
        appear_within: Duration::from_secs(g.draw(&gens::int(1..=60))),
    };
    let around = Around {
        shape,
        answer_within: Duration::from_millis(g.draw(&gens::int(1..=3_000))),
        database_takes: Duration::from_millis(g.draw(&gens::int(1..=10_000))),
        failing_calls: share(g, 300),
        unheard_calls: share(g, 300),
    };
    Case {
        around,
        places: g.draw(&gens::int(1..=8)),
        room: g.draw(&gens::int(1..=8)),
        rests: g.draw(&gens::pick_from(vec![
            None,
            Some(DhtWhichHashesRest::Half),
            Some(DhtWhichHashesRest::All),
        ])),
        seconds: g.draw(&gens::int(1..=120)),
        ends: if g.bool() {
            Ends::Finished
        } else {
            Ends::Stopped
        },
    }
}

/// Smaller first, then with one trouble less.
fn shrink(case: &Case, visit: &mut dyn FnMut(Case) -> ControlFlow<()>) -> ControlFlow<()> {
    let default = Around::from(Shape::default());
    let changes: [&dyn Fn(&mut Case); 26] = [
        &|case| case.around.shape.torrents /= 2,
        &|case| case.around.shape.torrents = case.around.shape.torrents.saturating_sub(1),
        &|case| case.around.shape.nodes = case.around.shape.nodes.div_ceil(2),
        &|case| case.around.shape.nodes = 1.max(case.around.shape.nodes - 1),
        &|case| case.around.shape.peers = 1.max(case.around.shape.peers - 1),
        &|case| case.around.shape.copies = 1.max(case.around.shape.copies - 1),
        &|case| case.seconds = case.seconds.div_ceil(2),
        &|case| case.around.shape.silent_nodes = 0,
        &|case| case.around.shape.late_nodes = 0,
        &|case| case.around.shape.leaving_nodes = 0,
        &|case| case.around.shape.forgetful_nodes = 0,
        &|case| case.around.shape.plain_nodes = 0,
        &|case| case.around.shape.asking_nodes = 0,
        &|case| case.around.shape.dead_peers = 0,
        &|case| case.around.shape.closing_peers = 0,
        &|case| case.around.shape.silent_peers = 0,
        &|case| case.around.shape.lying_peers = 0,
        &|case| case.around.shape.hybrids = 0,
        &|case| {
            (
                case.around.shape.known_torrents,
                case.around.shape.old_torrents,
            ) = (0, 0)
        },
        &|case| {
            (
                case.around.shape.blocked_torrents,
                case.around.shape.banned_torrents,
            ) = (0, 0)
        },
        &|case| case.rests = None,
        &|case| case.around.failing_calls = 0,
        &|case| case.around.unheard_calls = 0,
        &|case| case.around.shape.appear_within = default.shape.appear_within,
        &|case| case.around.answer_within = default.answer_within,
        &|case| case.around.database_takes = default.database_takes,
    ];
    for change in changes {
        let mut smaller = case.clone();
        change(&mut smaller);
        if smaller != *case {
            visit(smaller)?;
        }
    }
    ControlFlow::Continue(())
}

fn settings(case: &Case) -> Settings {
    let places = NonZeroUsize::new(case.places).expect("at least one");
    let room = NonZeroUsize::new(case.room).expect("at least one");
    let mut settings = Settings::default();
    settings.maintenance.rest_failed_hashes = case.rests;
    settings.maintenance.ping_capacity = room;
    settings.maintenance.find_node_capacity = room;
    settings.maintenance.sample_infohashes_capacity = room;
    settings.maintenance.sample_infohashes_places = DhtStagePlaces::new(places);
    settings.downstream.root_triage_capacity = room;
    settings.downstream.get_peers_lane = lane(room, DhtStagePlaces::new(places));
    settings.downstream.scrape_lane = lane(room, places);
    settings.downstream.request_meta_info_lane = lane(room, DhtStagePlaces::new(places));
    settings.downstream.triage.batch_limit = room;
    settings.downstream.persist_torrent.batch_limit = room;
    settings
}

/// What a run has to have been for the campaign to say something about it.
const KINDS: [&str; 8] = [
    "a new torrent is saved",
    "ten new torrents are saved",
    "a stop while a stage works",
    "a stop while a stage waits for the next one",
    "a stop while a stage is held back",
    "a stop that runs out of time",
    "a batch of torrents that is not saved",
    "a torrent that the database has under its other hash",
];

fn kinds(run: &Outcome) -> Seen {
    let places = run.before.downstream.places.by_stage();
    let after = &run.after.downstream;
    let is_stopped = run.ends == Ends::Stopped;
    let [new, ten, works, hands_on, held_back, out_of_time, not_saved, other_hash] = KINDS;
    let mut seen = Seen::nothing();
    seen.mark(!run.saved.is_empty(), new);
    seen.mark(run.saved.len() > 9, ten);
    seen.mark(
        is_stopped && places.iter().any(|(_, at)| at.working > 0),
        works,
    );
    seen.mark(places.iter().any(|(_, at)| at.handing_on > 0), hands_on);
    seen.mark(places.iter().any(|(_, at)| at.held_back > 0), held_back);
    seen.mark(run.stop_took >= TIME_FOR_A_STOP, out_of_time);
    seen.mark(after.persist_torrent.writer_rejections > 0, not_saved);
    seen.mark(after.triage.known_other_name > 0, other_hash);
    seen
}

#[test]
#[ignore = "takes minutes without --release"]
fn the_crawler_keeps_its_rules_in_every_network() {
    let networks = std::env::var("BITMAGNET_CRAWLER_NETWORKS").map_or(1_000, |number| {
        number.parse().expect("a number of networks")
    });
    let config = Config::default()
        .name("crawler_networks")
        .seed(20_261_225)
        .tests(networks)
        .timeout(Duration::from_secs(1_200))
        .no_regressions();
    let report = bitmagnet_campaign::run(&config, case.with_shrink(shrink), |case: Case| {
        let time = Duration::from_secs(case.seconds);
        let run = simulate(&case.around, &settings(&case), time, case.ends);
        Refusal::of(run.broken().into_iter().map(Refusal::from_message))?;
        Ok(kinds(&run))
    });
    assert_seen(&report, KINDS.map(|kind| (kind, 1)));
}
