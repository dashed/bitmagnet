//! Follow the minimum age from the command line to a worker with complete file information.
//! The fixed clock and scripted lookup both speak signed Unix microseconds.

#[path = "../../../../bitmagnet-queue/tests/lean_program/mod.rs"]
mod lean_program;

use bitmagnet_campaign::prelude::gens;
use bitmagnet_campaign::{run, Refusal, Seen};
use lean_program::{assert_agreed, config as campaign, Definition};
use serde_json::json;
use sha2::{Digest, Sha256};

use super::*;
use crate::app_config::try_parse_without_environment;

#[derive(Clone, Copy, Debug)]
struct Case {
    now: i64,
    age_ns: u64,
    updated: Option<i64>,
    seeders: bool,
    leechers: bool,
}

// Keep each case on its side of the boundary through shrinking. The expected answers
// check that even a shared mistake in the definition and the worker cannot pass.
fn cases(now: i64, distance: u32) -> [(&'static str, bool, Case); 18] {
    let edge = now - i64::from(distance);
    let age = u64::from(distance) * 1_000;
    let both = |now, age_ns, updated| Case {
        now,
        age_ns,
        updated: Some(updated),
        seeders: true,
        leechers: true,
    };
    let at = both(now, age, edge);
    let mut no_time = at;
    no_time.updated = None;
    let mut no_seeds = at;
    no_seeds.seeders = false;
    let mut no_leeches = at;
    no_leeches.leechers = false;
    let min = i64::MIN;
    let max = i64::MAX as u64;
    let limit = -9_223_372_036_854_775; // Last whole microsecond of that duration.
    let before = -2 - i64::from(distance);
    [
        ("zero asks for older counts", true, both(now, 0, edge)),
        ("zero keeps counts from now", false, both(now, 0, now)),
        ("at the cutoff", false, at),
        ("one microsecond earlier", true, both(now, age, edge - 1)),
        ("one microsecond later", false, both(now, age, edge + 1)),
        ("future counts", false, both(now, age, now + 1)),
        ("missing time", true, no_time),
        ("missing seeders", true, no_seeds),
        ("missing leechers", true, no_leeches),
        ("one nanosecond older", true, both(now, age - 1, edge)),
        ("one nanosecond younger", false, both(now, age + 1, edge)),
        ("below a microsecond", true, both(now, 999, now - 1)),
        ("one nanosecond at the epoch", true, both(0, 1, -1)),
        ("before the epoch", true, both(-1, age, before)),
        ("cutoff below i64", false, both(min, max, min)),
        ("age above i64", true, both(i64::MAX, max, min)),
        ("at the longest cutoff", false, both(0, max, limit)),
        ("past the longest cutoff", true, both(0, max, limit - 1)),
    ]
}

async fn scrape(case: Case) -> Result<(Duration, bool), Refusal> {
    let age = if case.age_ns == 0 {
        "0".to_owned()
    } else {
        format!("{}ns", case.age_ns)
    };
    let config = try_parse_without_environment(&[
        "bitmagnet-dht-crawler",
        "--expected-goose-version",
        "29",
        "--dht-crawler-rescrape-threshold",
        &age,
    ])
    .map_err(|why| {
        Refusal::new(
            "the option rejected a valid age",
            format!("{age}, {:?}", why.kind()),
        )
    })?
    .downstream_config()
    .map_err(|why| Refusal::new("a valid age failed projection", why))?
    .triage;
    let mut saved = row(
        1,
        FilesStatus::Single,
        None,
        case.seeders.then_some(0),
        case.leechers.then_some(2),
        0,
    );
    saved.dht_updated_at_unix_micros = case.updated;
    let (input, receiver) = dht_info_hash_triage_channel(NonZeroUsize::MIN);
    let (peers, mut peer_rx) = dht_get_peers_channel();
    let (scrapes, mut scrape_rx) = dht_scrape_channel();
    let (worker, stats) = DhtInfoHashTriageWorker::with_config(
        receiver,
        peers,
        scrapes,
        ScriptFilter::new([Step::Ok(vec![id(1)])]),
        ScriptLookup::new([Step::Ok(vec![saved])]),
        FixedClock::new(case.now),
        DhtInfoHashTriageConfig {
            batch_limit: NonZeroUsize::MIN,
            pause: Duration::ZERO,
            ..config
        },
    );
    input.send(request(1, 1)).await.unwrap();
    drop(input);
    assert_eq!(
        worker.run(pending()).await,
        DhtInfoHashTriageWorkerExit::InputClosed
    );
    assert!(drain_get_peers(&mut peer_rx).is_empty());
    let counts = stats.snapshot();
    assert_dequeued_is_conserved(counts);
    assert_eq!(counts.dequeued, 1);
    let asked = match (
        counts.known,
        counts.scraped,
        drain_scrape(&mut scrape_rx).as_slice(),
    ) {
        (1, 0, []) => false,
        (0, 1, [item]) if *item == request(1, 1) => true,
        _ => panic!("expected exactly one known or scraped hash"),
    };
    Ok((config.rescrape_threshold, asked))
}

#[test]
#[ignore = "needs BITMAGNET_LEAN_RESCRAPE"]
fn the_worker_asks_for_counts_only_when_needed() {
    let lean = Definition::start("BITMAGNET_LEAN_RESCRAPE");
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    let names = cases(0, 1).map(|(name, _, _)| name);
    let inputs = (
        gens::int(0..names.len()),
        gens::int(-2_000_000_000_000_000_i64..=2_000_000_000_000_000),
        gens::int(1..=1_000_000_u32),
    );
    let mut digest = Sha256::new();
    let report = run(&campaign("rescrape", 512), inputs, |(i, now, distance)| {
        let (name, needed, case) = cases(now, distance)[i];
        let query = json!([
            case.now,
            case.age_ns,
            case.updated,
            case.seeders,
            case.leechers
        ]);
        let answer = lean.ask(&query).as_bool().expect("a scrape decision");
        let (duration, asked) = runtime.block_on(scrape(case))?;
        if answer != needed || asked != answer {
            return Err(Refusal::new(
                format!("wrong route for {name}"),
                format!("{case:?}, expected {needed}, Lean {answer}, worker {asked}"),
            ));
        }
        // Truncating the option to whole microseconds early would give the same route.
        if duration.as_nanos() != u128::from(case.age_ns) {
            return Err(Refusal::new(
                "the option lost precision",
                format!("{case:?}, got {duration:?}"),
            ));
        }
        digest.update(format!("{query} {asked}\n"));
        let mut seen = Seen::nothing();
        seen.mark(asked == needed, name);
        Ok(seen)
    });
    assert_agreed(&report, &names);
    assert_eq!((report.tests, report.iterations), (512, 512));
    assert!(!report.stopped_by_budget && report.discarded == 0);
    println!("Rescrape decisions {:x}", digest.finalize());
}
