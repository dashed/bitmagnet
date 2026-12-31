//! Two sightings of each of two hashes. First use the ordinary sample
//! memory, then supply both occurrences to triage. The latter is a separate
//! input contract. A probabilistic filter needn't remember every hash.

use super::*;
use bitmagnet_dht::DhtTriedInfoHashes;

#[path = "../tests/save_pg/occurrences.rs"]
mod writes;

type Plan = (usize, bool, usize, usize, usize);

fn offer(
    run: &mut Run,
    item: usize,
    flip: bool,
    memory: Option<&DhtTriedInfoHashes>,
) -> Result<SocketAddr, Refusal> {
    let c = &mut run.crawler;
    let a = address(1_000 + item);
    let b = SocketAddr::from(([192, 0, 2, 2], a.port() + 100));
    let [first, next] = if flip { [b, a] } else { [a, b] };
    for node in [first, next] {
        if let Some(tried) = memory {
            let passed = tried.goes_on(hash(item), node.ip());
            if passed != (node == first) {
                return Err(Refusal::new(
                    "an immediate repeat took the wrong turn",
                    format!("{item} from {node}"),
                ));
            }
            if !passed {
                continue;
            }
        }
        if !c.admit(item, node) {
            return Err(Refusal::new(
                "the queue refused an occurrence",
                format!("{item} from {node}"),
            ));
        }
        c.settle();
    }
    let stats = c.stats.triage.snapshot();
    let distinct = c.offered.len() as u64;
    let repeated = if memory.is_none() { distinct } else { 0 };
    if (stats.dequeued, stats.input_duplicates_dropped) != (distinct + repeated, repeated)
        || c.asks("Triage") != json!([item])
    {
        return Err(Refusal::new(
            "the batch must drop only the extra copy",
            c.state(),
        ));
    }
    run.lines
        .push(json!({"action":"offer","args":[item],"state":c.state()}).to_string());
    run.answer(
        Question {
            stage: "Triage",
            item,
        },
        How::Well,
    )?;
    Ok(first)
}

fn episode(
    (fresh, flip, release, stop, replies): Plan,
    memory: Option<&DhtTriedInfoHashes>,
    pg: Option<Writes>,
) -> Result<Run, Refusal> {
    let mut setup = Run::setup(false, None);
    setup.pg = pg;
    if memory.is_none() {
        setup.triage_batch = NonZeroUsize::new(2);
    }
    let mut run = Run::from_ready(Crawler::start(setup));
    *run.crawler.database.source_events.lock().unwrap() = Some(Vec::new());
    for (item, order) in [(fresh, flip), (5, !flip)] {
        let first = offer(&mut run, item, order, memory)?;
        if item == fresh {
            let asked = run.crawler.get_peers.asked();
            if asked != [(item, first)] {
                return Err(Refusal::new(
                    "get-peers lost the first supplier",
                    format!("{asked:?}"),
                ));
            }
            for (stage, how) in [
                ("GetPeers", How::WellWithANode),
                ("MetaInfo", How::Well),
                ("SaveTorrent", How::Well),
            ] {
                run.answer(Question { stage, item }, how)?;
            }
        }
        let asked = run.crawler.scrapes.asked();
        if asked != [(item, first)] {
            return Err(Refusal::new(
                "scrape lost the first supplier",
                format!("{asked:?}"),
            ));
        }
        run.answer(
            Question {
                stage: "Scrape",
                item,
            },
            if item == fresh {
                How::Well
            } else {
                How::WellWithANode
            },
        )?;
    }
    let wait = run.crawler.state();
    let scrape = run.crawler.snapshot().scrape;
    if wait["back"] != 1
        || by_name(&wait["handing_on"], "Scrape") != 0
        || scrape.recursive_nodes != 1
        || scrape.recursive_nodes_queued
            + scrape.recursive_nodes_full_dropped
            + scrape.recursive_nodes_closed_dropped
            + scrape.recursive_nodes_timed_out_dropped
            + scrape.shutdown_recursive_nodes_dropped
            != 0
        || run.crawler.asks("SaveSource") != json!([fresh])
    {
        return Err(Refusal::new(
            "the handover does not hold the scraper's returned node",
            wait,
        ));
    }
    if release < 2
        && !run.take(
            if release == 0 {
                "time_passes"
            } else {
                "took_a_node"
            },
            &json!([]),
        )?
    {
        return Err(Refusal::new("the return never came free", release));
    }
    run.make(Move::Stop(stop), &BTreeSet::new())?;
    for item in [fresh, 5].into_iter().take(replies) {
        run.answer(
            Question {
                stage: "SaveSource",
                item,
            },
            How::Well,
        )?;
    }
    if replies < 2 {
        run.make(Move::Cut, &BTreeSet::new())?;
    }
    let end = run.crawler.state();
    if run.crawler.exit.is_none()
        || end["torrents"] != json!([fresh])
        || end["sources"] != json!(&[fresh, 5][..replies])
    {
        return Err(Refusal::new(
            "the stop lost a write or saved an extra one",
            end,
        ));
    }
    run.finish()?;
    let events = run
        .crawler
        .database
        .source_events
        .lock()
        .unwrap()
        .take()
        .unwrap();
    sources(&events, &run.crawler)?;
    Ok(run)
}

fn compare_pair(lean: &Definition, models: &Models, plan: Plan) -> Result<Seen, Refusal> {
    let sampled = episode(plan, Some(&DhtTriedInfoHashes::new(None)), None)?;
    let both = episode(plan, None, None)?;
    if sampled.lines.len() != both.lines.len() {
        return Err(Refusal::new(
            "an extra occurrence changed the number of steps",
            format!("{plan:?}"),
        ));
    }
    // Spock and Flow count distinct offers. Above we have checked the raw
    // triage inputs and the Double count before each lookup. This is the
    // only difference permitted in the entire settled history.
    for (p, q) in sampled.lines.iter().zip(&both.lines) {
        let left: Value = serde_json::from_str(p).unwrap();
        let mut right: Value = serde_json::from_str(q).unwrap();
        let n = right["state"]["offered"].as_array().unwrap().len();
        let taken = &mut right["state"]["taken"][0];
        if *taken != json!(["Triage", 2 * n]) {
            return Err(Refusal::new("triage lost a copy", right));
        }
        taken[1] = json!(n);
        if left != right || !accepts(lean, false, &left["state"]) {
            return Err(Refusal::new(
                "two sightings changed a handoff",
                format!("{left} vs {right}"),
            ));
        }
    }
    let end = sampled.crawler.state();
    if !accepts(lean, true, &end) || both.crawler.snapshot().triage.input_duplicates_dropped != 2 {
        return Err(Refusal::new("missing terminal occurrence", end));
    }
    let mut seen = Seen::nothing();
    let s = sampled.crawler.snapshot();
    seen.mark(
        s.scrape.recursive_nodes_closed_dropped + s.scrape.shutdown_recursive_nodes_dropped == 1,
        "the stop released the return",
    );
    seen.mark(
        s.scrape.recursive_nodes_timed_out_dropped == 1,
        "the return expired",
    );
    seen.mark(s.scrape.recursive_nodes_queued == 1, "both nodes returned");
    seen.mark(
        s.persist_source.sources_persisted == 2,
        "both sources saved",
    );
    seen.mark(
        s.persist_source.shutdown_write_abandoned == 1,
        "one source in doubt",
    );
    models.check(sampled)?;
    Ok(seen)
}

#[test]
#[ignore = "needs BITMAGNET_LEAN_FLOW and Spock"]
fn two_sightings_keep_the_first_supplier() {
    let lean = Definition::start("BITMAGNET_LEAN_FLOW");
    let models = Models::open();
    let plans = (
        gens::int(0..=4usize),
        gens::bool(),
        gens::int(0..=2usize),
        gens::int(0..=2usize),
        gens::int(0..=2usize),
    );
    let report = bitmagnet_campaign::run(&campaign("crawler_sightings", 32), plans, |plan| {
        compare_pair(&lean, &models, plan)
    });
    assert_agreed(
        &report,
        &[
            "the stop released the return",
            "the return expired",
            "both nodes returned",
            "both sources saved",
            "one source in doubt",
        ],
    );
    assert_eq!((report.tests, report.iterations), (32, 32));
    assert!(!report.stopped_by_budget && report.discarded == 0);
}
