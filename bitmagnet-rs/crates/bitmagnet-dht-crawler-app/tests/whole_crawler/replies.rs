//! What the Rust crawler can say after a connection breaks at COMMIT.
//! From PostgreSQL the two unanswered saves look different. From the crawler they look the same.

use std::sync::mpsc;
use std::time::{Duration, Instant};

use bitmagnet_commit_trace::reader::Verdict;
use bitmagnet_crawler_network::Shape;
use tokio::runtime::Runtime;
use tokio::sync::oneshot;

use super::commit_proxy::Fate::{Acknowledged, ReplyLost, RolledBack};
use super::commit_proxy::{CommitProxy, Fate, Held};
use super::commits::{self, WHOLE_CRAWLER};
use super::crawlers::{Crawler, Program};
use super::database::Everything;
use super::enclosed::Enclosed;
use super::network::{Event, Network};
use super::{alone, in_the_namespace, restarts, run, runtime, what_it_said};

#[derive(Clone, Copy)]
struct Case {
    number: u16,
    /// How to end each save, and how many torrents and jobs are already visible before doing so.
    attempts: &'static [(Fate, usize)],
    after: usize,
    /// Persisted torrents, batches with unknown outcome.
    counts: [u64; 2],
}

const CASES: [Case; 3] = [
    Case {
        number: 0,
        attempts: &[(RolledBack, 0), (RolledBack, 0), (RolledBack, 0)],
        after: 0,
        counts: [0, 1],
    },
    Case {
        number: 1,
        attempts: &[(ReplyLost, 0), (RolledBack, 1), (RolledBack, 1)],
        after: 1,
        counts: [0, 1],
    },
    Case {
        number: 2,
        attempts: &[(RolledBack, 0), (Acknowledged, 0)],
        after: 1,
        counts: [1, 0],
    },
];

/// Keep answering other transactions, even while the test looks and until the process exits.
async fn pass(
    mut proxy: CommitProxy,
    hold: usize,
    sender: mpsc::Sender<Held>,
    mut stop: oneshot::Receiver<()>,
) -> usize {
    let mut saves = 0;
    loop {
        let held = tokio::select! {
            _ = &mut stop => break,
            held = proxy.held() => held,
        };
        if run::is_a_save(&held.statements) {
            saves += 1;
            if saves <= hold {
                assert!(sender.send(held).is_ok(), "the test stopped watching");
                continue;
            }
        }
        held.end(Acknowledged).await;
    }
    proxy.cut().await;
    saves
}

fn status(crawler: &Crawler) -> [u64; 4] {
    let status = crawler.status();
    [
        "torrents_persisted",
        "torrent_writer_outcomes_unknown",
        "torrent_writer_rejections",
        "torrents_too_slow",
    ]
    .map(|name| status["writes"][name].as_u64().expect(name))
}

fn check(saved: &Everything, count: usize) {
    assert_eq!(saved.len(), count, "{saved:?}");
    if count == 1 {
        let torrent = &saved[&run::name(0)];
        assert!(torrent.is_there());
        assert_eq!(torrent.jobs.len(), 1);
        assert_eq!(torrent.jobs[0]["queue"], "process_torrent");
        assert_eq!(torrent.jobs[0]["status"], "pending");
        let sources = &torrent.rows["torrents_torrent_sources"];
        assert_eq!(sources.len(), 1);
        assert_eq!(sources[0]["source"], "dht");
        // A single file, and the default of leaving out the piece hashes.
        for table in ["torrent_files", "torrent_file_summary", "torrent_pieces"] {
            assert!(!torrent.rows.contains_key(table), "{table}");
        }
    }
}

struct Readings {
    writes: [u64; 4],
    found: Vec<[Option<u64>; 2]>,
}

fn crawl(enclosed: &Enclosed, runtime: &Runtime, case: Case) -> Readings {
    let world = Shape {
        nodes: 12,
        torrents: 1,
        peers: 1,
        ..Shape::default()
    }
    .world();
    let network = Network::start(world.clone(), in_the_namespace(6_881 + case.number));
    let network = runtime.block_on(network).expect("the network");
    let names = run::names(&world);
    let database = Program::Rust.database(runtime, "replies");
    let observer = runtime.block_on(database.observe(&commits::TABLES));
    let proxy = runtime.block_on(CommitProxy::before(database.server()));
    let address = proxy.address;
    let (sender, saves) = mpsc::channel();
    let (stop, ending) = oneshot::channel();
    let passing = runtime.spawn(pass(proxy, case.attempts.len(), sender, ending));
    let crawler = Program::Rust.start(
        enclosed,
        (&database, address),
        network.first_node(),
        3_334 + case.number,
        run::SCALING_FACTOR,
        None,
    );
    // Discovery and three stages that wait for a batch, then the retries.
    let until = Instant::now() + Duration::from_secs(420);
    let mut found = Vec::new();
    for &(fate, before) in case.attempts {
        let held = saves
            .recv_timeout(until.saturating_duration_since(Instant::now()))
            .expect("a save");
        assert_eq!(status(&crawler), [0; 4], "while a save is held");
        let (writes, peers) = crawler.saves_and_peers();
        assert_eq!(writes, [0; 2]);
        found.push(peers);
        check(&runtime.block_on(database.everything(&names)), before);
        runtime.block_on(held.end(fate));
    }
    let until = Instant::now() + Duration::from_secs(60);
    let (mut counts, mut peers) = crawler.saves_and_peers();
    while counts == [0; 2] {
        assert!(Instant::now() < until, "no outcome");
        std::thread::sleep(Duration::from_millis(50));
        (counts, peers) = crawler.saves_and_peers();
    }
    found.push(peers);
    assert_eq!(counts, case.counts);
    let said = status(&crawler);
    crawler.running.terminate();
    crawler.running.ends_with(0);
    stop.send(()).expect("the proxy");
    let attempts = runtime.block_on(passing).expect("all commits");
    assert_eq!(attempts, case.attempts.len());
    let seen = network.seen();
    assert_eq!(seen.strange, [""; 0]);
    assert_eq!(seen.count(|event| matches!(event, Event::Gave(0, 0))), 1);
    assert_eq!(
        restarts::given(&network, &world, Duration::ZERO, Duration::ZERO),
        [run::name(0)]
    );
    let saved = runtime.block_on(database.everything(&names));
    check(&saved, case.after);
    let history = runtime.block_on(observer.finish()).expect("all commits");
    for table in commits::TABLES {
        assert_eq!(history.start.rows(table).count(), 0, "{table}");
        assert_eq!(history.end.rows(table).count(), case.after, "{table}");
    }
    if case.after == 0 {
        assert!(history.commits.is_empty());
    } else {
        assert!(!history.commits.is_empty());
        let verdict = WHOLE_CRAWLER.read(&commits::recording(&history));
        assert!(matches!(verdict, Verdict::Conforms(_)), "{verdict}");
    }
    println!(
        "Case {} ended {attempts} saves, metrics {counts:?}, status {said:?}, torrents and jobs {} each.",
        case.number, saved.len()
    );
    Readings {
        writes: said,
        found,
    }
}

#[test]
#[ignore = "requires a network namespace and BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL"]
fn what_a_missing_commit_reply_means() {
    let _alone = alone();
    let (enclosed, runtime) = (Enclosed::check(), runtime());
    let readings = std::thread::scope(|scope| {
        let (enclosed, runtime) = (&enclosed, &runtime);
        let all = CASES.map(|case| scope.spawn(move || crawl(enclosed, runtime, case)));
        all.map(|one| one.join().map_err(what_it_said))
    });
    enclosed.nobody_had_a_way_out();
    let readings = readings.map(Result::unwrap);
    let expected = CASES.map(|case| [case.counts[0], case.counts[1], 0, 0]);
    assert_eq!(
        readings.each_ref().map(|one| one.writes),
        expected,
        "final /status writes"
    );
    // The one peer had already answered before the first save. Count it once through all
    // attempts, including the final reading even when no commit reply ever reached the crawler.
    assert_eq!(
        readings.map(|one| one.found),
        CASES.map(|case| vec![[Some(1); 2]; case.attempts.len() + 1]),
        "found count and sum at every save and its outcome"
    );
}
