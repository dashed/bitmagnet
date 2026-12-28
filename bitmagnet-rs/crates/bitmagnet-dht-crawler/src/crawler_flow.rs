//! Check actual handoffs and exit counts at every settled step of the same
//! histories Spock sees. The desks belong to the scripted respondents.

use super::*;
use crate::lean_program::{assert_agreed, config as campaign, Definition};

#[path = "crawler_occurrences.rs"]
mod occurrences;

fn accepts(lean: &Definition, drained: bool, state: &Value) -> bool {
    lean.ask(&json!([drained, state]))
        .as_bool()
        .expect("an accounting verdict")
}

/// One distinct hash per input here. Match each row with its earlier
/// scrape, in any reply or batch order. A zero pair is a real reply.
/// Only a rejected pair permits another attempt, once per member.
fn sources(
    events: &[SourceEvent],
    offered: &BTreeSet<usize>,
    stats: &DhtCrawlerPipelineDownstreamObservabilitySnapshot,
) -> Result<(), Refusal> {
    use SourceEvent::{Attempt, Reply, Split};

    let offered: BTreeSet<_> = offered.iter().copied().map(hash).collect();
    let mut paths = BTreeMap::new();
    for &event in events {
        let (Reply(row) | Attempt(row) | Split(row)) = event;
        paths
            .entry(row.info_hash)
            .or_insert_with(Vec::new)
            .push(event);
    }
    let mut submitted = 0;
    for (key, path) in &paths {
        if !offered.contains(key) {
            return Err(Refusal::new(
                "source for an unoffered hash",
                format!("{path:?}"),
            ));
        }
        match path[..] {
            [Reply(_)] => continue,
            [Reply(r), Attempt(a)] if r == a => {}
            [Reply(r), Attempt(a), Split(s), Attempt(b)] if r == a && r == s && r == b => {}
            _ => {
                return Err(Refusal::new(
                    "source counts do not follow the scrape",
                    format!("{path:?}"),
                ))
            }
        }
        submitted += 1;
    }
    let scrape = stats.scrape;
    let source = stats.persist_source;
    let dropped = scrape.persist_source_closed_dropped
        + scrape.shutdown_persist_source_dropped
        + source.shutdown_queued_dropped
        + source.shutdown_batch_dropped;
    if paths.len() as u64 != scrape.queries_succeeded
        || submitted != source.writer_sources_submitted
        || submitted + dropped != scrape.queries_succeeded
    {
        return Err(Refusal::new(
            "a source reply has no disposition",
            format!("{events:?}, {dropped} dropped"),
        ));
    }
    Ok(())
}

fn observed(history: &History) -> Result<(Run, Vec<SourceEvent>), Refusal> {
    let run = Run::new(history.has_room_for_two, None);
    *run.crawler.database.source_events.lock().unwrap() = Some(Vec::new());
    let run = run.play(history)?;
    let events = run
        .crawler
        .database
        .source_events
        .lock()
        .unwrap()
        .take()
        .unwrap();
    Ok((run, events))
}

/// The reduced case needs the first two offers before the batch timer.
#[test]
fn two_scrapes_keep_their_own_counts() {
    use SourceEvent::Attempt;

    let (run, mut events) = observed(&History {
        has_room_for_two: true,
        silent: BTreeSet::new(),
        moves: vec![Move::Offer, Move::Offer],
    })
    .unwrap();
    let check =
        |events: &[SourceEvent]| sources(events, &run.crawler.offered, &run.crawler.snapshot());
    check(&events).unwrap();
    let pair = events
        .windows(2)
        .position(|w| matches!(w, [Attempt(_), Attempt(_)]))
        .expect("two consecutive source rows");
    events.swap(pair, pair + 1);
    check(&events).expect("reversing whole rows is fine");

    let [Attempt(a), Attempt(b)] = &mut events[pair..pair + 2] else {
        unreachable!()
    };
    // Same two hashes and same totals. Only the association changed.
    std::mem::swap(&mut a.seeders, &mut b.seeders);
    std::mem::swap(&mut a.leechers, &mut b.leechers);
    let error = check(&events).expect_err("the wrong counts were accepted");
    assert_eq!(error.reason(), "source counts do not follow the scrape");
}

fn compare(lean: &Definition, models: &Models, history: &History) -> Result<Seen, Refusal> {
    let (run, events) = observed(history)?;
    let mut states = Vec::with_capacity(run.lines.len() + 1);
    for line in &run.lines {
        let mut step: Value = serde_json::from_str(line).expect("a recorded step");
        states.push(step["state"].take());
    }
    let mut end = run.crawler.state();
    states.push(end.clone());
    if run.crawler.exit.is_none() || !accepts(lean, true, &Value::Array(states)) {
        return Err(Refusal::new(
            "inconsistent stage history",
            run.lines.join("\n"),
        ));
    }
    let stats = run.crawler.snapshot();
    let accounted = sources(&events, &run.crawler.offered, &stats);
    models.check(run)?;
    accounted?;
    let mut seen = Seen::nothing();
    let saved = stats.persist_source.sources_persisted > 0;
    if saved {
        let earlier = end.clone();
        // With one fewer saved source, the last stage still owes one exit.
        // Booking that exit at GetPeers restores the aggregate, but the
        // earlier stage has already handed that occurrence on.
        let exits = end["ended"].as_array_mut().unwrap();
        let source = exits.iter_mut().find(|p| p[0] == "SourceSaved").unwrap();
        source[1] = json!(source[1].as_u64().unwrap() - 1);
        if accepts(lean, true, &end) {
            return Err(Refusal::new("a missing exit went unnoticed", end));
        }
        // Calling that same source a drop instead is consistent in
        // isolation. A previous read has already counted it as saved.
        let mut changed = end.clone();
        let drops = changed["dropped"].as_array_mut().unwrap();
        let lost = drops.iter_mut().find(|p| p[0] == "SaveSource").unwrap();
        lost[1] = json!(lost[1].as_u64().unwrap() + 1);
        if !accepts(lean, true, &changed) || accepts(lean, true, &json!([earlier, changed])) {
            return Err(Refusal::new("a saved source changed to a drop", changed));
        }
        let exits = end["ended"].as_array_mut().unwrap();
        let peers = exits.iter_mut().find(|p| p[0] == "NoPeers").unwrap();
        peers[1] = json!(peers[1].as_u64().unwrap() + 1);
        if accepts(lean, false, &end) || accepts(lean, true, &end) {
            return Err(Refusal::new(
                "an exit at the wrong stage went unnoticed",
                end,
            ));
        }
    }
    seen.mark(saved, "a saved source");
    seen.mark(
        stats.triage.scraped > 0 && stats.persist_torrent.scrape_sent > 0,
        "both ways to scrape",
    );
    seen.mark(
        stats.persist_torrent.writer_rejected_projected > 0
            || stats.persist_source.writer_rejected_sources > 0,
        "a refused write",
    );
    seen.mark(
        stats.persist_torrent.shutdown_write_abandoned > 0
            || stats.persist_source.shutdown_write_abandoned > 0,
        "a write still in doubt",
    );
    Ok(seen)
}

#[test]
#[ignore = "needs BITMAGNET_LEAN_FLOW and Spock"]
fn every_stage_can_account_for_its_inputs() {
    let lean = Definition::start("BITMAGNET_LEAN_FLOW");
    let models = Models::open();
    let report = bitmagnet_campaign::run(
        &campaign("crawler_flow", 64),
        history.with_shrink(shrink),
        |history| compare(&lean, &models, &history),
    );
    assert_agreed(
        &report,
        &[
            "a saved source",
            "both ways to scrape",
            "a refused write",
            "a write still in doubt",
        ],
    );
    assert_eq!((report.tests, report.iterations), (64, 64));
    assert!(!report.stopped_by_budget && report.discarded == 0);
}
