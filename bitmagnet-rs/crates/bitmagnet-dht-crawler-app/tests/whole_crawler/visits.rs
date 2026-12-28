//! The same torrent and the same database, but a new process and new counts at the nodes.

use std::time::Instant;

use bitmagnet_crawler_network::{filter_of, At, Shape, World};
use serde_json::json;
use sqlx::{Connection as _, PgConnection};
use tokio::runtime::Runtime;

use super::crawlers::{Program, Setting};
use super::database::{Database, Everything, Saved};
use super::enclosed::Enclosed;
use super::network::{Asks, Event, Network};
use super::{alone, in_the_namespace, run, runtime, what_it_said};

/// In addition to the comparison across programs, keep the full job, including its identity.
async fn job(database: &Database<'_>) -> String {
    let mut connection = PgConnection::connect_with(&database.options())
        .await
        .unwrap();
    let jobs: Vec<String> = sqlx::query_scalar("SELECT to_jsonb(j)::text FROM public.queue_jobs j")
        .fetch_all(&mut connection)
        .await
        .unwrap();
    connection.close().await.unwrap();
    let [one]: [String; 1] = jobs.try_into().expect("exactly one job");
    one
}

/// The only change allowed for a source whose counts were due again.
fn refresh(saved: &mut Saved, (seeders, leechers): (u64, u64)) {
    let row = &mut saved.rows.get_mut("torrents_torrent_sources").unwrap()[0];
    row["seeders"] = json!(seeders);
    row["leechers"] = json!(leechers);
    row["seen_count"] = json!(row["seen_count"].as_u64().unwrap() + 1);
}

fn twice(
    enclosed: &Enclosed,
    runtime: &Runtime,
    number: u16,
    program: Program,
    zero: bool,
) -> [Everything; 2] {
    let database = program.database(runtime, "visits");
    let (a, b) = (run::name(0), run::name(1));
    let visit = |port: u16, world: &World, progress: &str, counts: (u64, u64)| {
        let names = run::names(world);
        let network = Network::start(world.clone(), in_the_namespace(6_881 + port));
        let network = runtime.block_on(network).expect("the network");
        let mut crawler = program.start(
            enclosed,
            (&database, database.server()),
            network.first_node(),
            3_334 + port,
            run::SCALING_FACTOR,
            zero.then_some(Setting::RefreshCounts),
        );
        let began = Instant::now();
        let (mut saved, mut quiet_since) = (Everything::new(), began);
        loop {
            let next = Instant::now() + run::BETWEEN_LOOKS;
            crawler
                .running
                .runs_until("time to look", || Instant::now() >= next);
            let now = runtime.block_on(database.everything(&names));
            if saved != now {
                (saved, quiet_since) = (now, Instant::now());
            }
            if saved.get(progress).and_then(Saved::counts) == Some(counts)
                && quiet_since.elapsed() > run::QUIET
            {
                break;
            }
            assert!(
                began.elapsed() < run::PATIENCE,
                "{program:?} zero={zero} never saved {counts:?} for {progress}: {saved:?}"
            );
        }
        let first = progress == a;
        crawler.check_visit(first, zero);
        crawler.running.terminate();
        crawler.running.ends_with(0);
        let committed = runtime.block_on(database.everything(&names));
        assert_eq!(committed, saved, "what {program:?} left after its exit");
        let seen = network.seen();
        assert!(seen.strange.is_empty(), "{:?}", seen.strange);
        (committed, seen)
    };

    let shape = Shape {
        nodes: 12,
        torrents: 1,
        copies: 12,
        peers: 1,
        ..Shape::default()
    };
    let mut first = shape.world();
    first.torrents[0].seeders = 1;
    first.torrents[0].leechers = 3;
    let (initial, seen) = visit(2 * number, &first, &a, (1, 3));
    assert_eq!(initial.len(), 1);
    assert!(initial[&a].is_there());
    assert_eq!(initial[&a].jobs.len(), 1);
    let original = runtime.block_on(job(&database));
    assert!(seen.asked_about(0, Asks::GetPeers) > 0);
    assert!(seen.count(|event| matches!(event, Event::Gave(0, _))) > 0);
    assert!(seen.asked_about(0, Asks::Scrape) > 0);
    println!(
        "{program:?} zero={zero} first {:?} with one job",
        initial[&a].counts().unwrap()
    );

    // Every sample that names B also offers A. B has counts from 60 days ago.
    let mut second = Shape {
        torrents: 2,
        ..shape
    }
    .world();
    assert_eq!(
        first.torrents[0].info.hashes(),
        second.torrents[0].info.hashes()
    );
    assert!(second.nodes.iter().all(|node| node.names.len() == 2));
    second.torrents[0].seeders = 4;
    second.torrents[0].leechers = 2;
    second.torrents[1].at = At::Old;
    second.torrents[1].seeders = 2;
    second.torrents[1].leechers = 4;
    runtime.block_on(database.prepare(&second));
    let mut expected = runtime.block_on(database.everything(&run::names(&second)));
    assert_eq!(expected.len(), 2);
    assert_eq!(expected[&a], initial[&a]);
    assert_eq!(expected[&b].counts(), Some((200, 200)));
    assert!(expected[&b].jobs.is_empty());
    if zero {
        refresh(expected.get_mut(&a).unwrap(), (4, 2));
    }
    refresh(expected.get_mut(&b).unwrap(), (2, 4));

    let (after, seen) = visit(2 * number + 1, &second, &b, (2, 4));
    assert!(
        runtime.block_on(job(&database)) == original,
        "the original job changed"
    );
    assert!(seen.asked_about(1, Asks::Scrape) > 0);
    for torrent in 0..2 {
        assert_eq!(seen.asked_about(torrent, Asks::GetPeers), 0);
    }
    assert_eq!(
        seen.count(|event| matches!(event, Event::Connects(..) | Event::Gave(..))),
        0
    );
    println!(
        "{program:?} zero={zero} second {:?} and {:?} with the same job",
        after[&a].counts().unwrap(),
        after[&b].counts().unwrap()
    );
    assert_eq!(
        after[&a].counts(),
        expected[&a].counts(),
        "{program:?} zero={zero} counts on the second visit"
    );
    assert_eq!(after, expected, "{program:?} zero={zero} after restart");
    assert_eq!(seen.asked_about(0, Asks::Scrape) > 0, zero);
    [initial, after]
}

#[test]
#[ignore = "requires a network namespace, BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL and BITMAGNET_GO_PROGRAM"]
fn when_counts_change_between_visits() {
    let _alone = alone();
    let (enclosed, runtime) = (Enclosed::check(), runtime());
    // Counts are estimates. At these four sizes no two bits coincide.
    for count in 1..=4 {
        let ones: u32 = filter_of(count).iter().map(|byte| byte.count_ones()).sum();
        assert_eq!(ones, 2 * u32::from(count));
    }
    let results: Vec<_> = std::thread::scope(|scope| {
        let (enclosed, runtime) = (&enclosed, &runtime);
        let pairs = [false, true]
            .into_iter()
            .flat_map(|zero| Program::BOTH.map(|p| (p, zero)));
        let visits: Vec<_> = (0..)
            .zip(pairs)
            .map(|(number, (program, zero))| {
                scope.spawn(move || twice(enclosed, runtime, number, program, zero))
            })
            .collect();
        visits
            .into_iter()
            .map(|visit| visit.join().map_err(what_it_said))
            .collect()
    });
    enclosed.nobody_had_a_way_out();
    let histories = results.into_iter().collect::<Result<Vec<_>, _>>().unwrap();
    assert_eq!(histories[0], histories[1], "the default minimum age");
    assert_eq!(histories[2], histories[3], "a minimum age of zero");
}
