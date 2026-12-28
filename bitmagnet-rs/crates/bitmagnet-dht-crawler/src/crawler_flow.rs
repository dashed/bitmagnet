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

/// A single answer per step. Its table command has no torrent hash.
/// Associate it with the answer, then check its address and node ID.
fn paths(events: &[SourceEvent]) -> Result<BTreeMap<Id20, Vec<&SourceEvent>>, Refusal> {
    use SourceEvent::{
        Attempt, Direct, First, Reply, Saved, Sending, Settled, Silent, Split, Started, Told,
    };

    let mut paths = BTreeMap::new();
    let mut answering = None;
    let mut waiting = BTreeSet::new();
    let mut silent = 0;
    for event in events {
        let key = match event {
            First(r) => r.info_hash,
            Started(r) => {
                waiting.insert(r.info_hash);
                r.info_hash
            }
            Direct(h) | Saved(h) => *h,
            Reply(DhtSourceWrite { info_hash: h, .. }, ..) | Silent(h) => {
                waiting.remove(h);
                silent += u64::from(matches!(event, Silent(_)));
                answering = Some(*h);
                *h
            }
            Told(command) => answering.take().ok_or_else(|| {
                Refusal::new("table feedback without an answer", format!("{command:?}"))
            })?,
            Sending(r) => r.info_hash,
            Attempt(r) | Split(r) => r.info_hash,
            Settled(stopped, books) => {
                // All questions have admission here. A stop gives up
                // just those without a scripted answer by this step.
                let given_up = if *stopped { waiting.len() as u64 } else { 0 };
                if *books != (silent, 0, given_up) {
                    return Err(Refusal::new(
                        "scrape ended for the wrong reason",
                        format!("{books:?}, {silent} silent, {given_up} stopped"),
                    ));
                }
                continue;
            }
        };
        paths.entry(key).or_insert_with(Vec::new).push(event);
    }
    Ok(paths)
}

/// Triage keeps the first supplier of each hash in these histories. The
/// direct route needs a lookup row missing counts. The long route needs a
/// positive save reply, even when the database has committed without one.
fn sources(events: &[SourceEvent], crawler: &Crawler) -> Result<(), Refusal> {
    use bitmagnet_dht::KTableNodeOption::Responded;
    use KTableCommand::{DropAddr, PutNode};
    use SourceEvent::{
        Attempt, Direct, First, Reply, Saved, Sending, Silent, Split, Started, Told,
    };

    let offered: BTreeSet<_> = crawler.offered.iter().copied().map(hash).collect();
    let paths = paths(events)?;
    if !paths.keys().eq(offered.iter()) {
        return Err(Refusal::new(
            "sources disagree with the intake",
            format!("{offered:?}"),
        ));
    }
    let (mut failed, mut stopped, mut replies, mut submitted) = (0, 0, 0, 0);
    for (key, path) in paths {
        let bad = |reason| Refusal::new(reason, format!("{key:?}"));
        let (first, started, rest) = match path.as_slice() {
            [First(_)] | [First(_), Direct(_) | Saved(_)] => continue,
            [First(first), Direct(_) | Saved(_), Started(started), rest @ ..] => {
                (first, started, rest)
            }
            _ => return Err(bad("scrape did not follow one lookup or save")),
        };
        if first != started {
            return Err(Refusal::new(
                "scrape lost the first supplier",
                format!("{first:?} vs {started:?}"),
            ));
        }
        let supplier = first.source_node_addr;
        let (row, raw, next) = match rest {
            [] => {
                stopped += 1;
                continue;
            }
            [Silent(_), Told(DropAddr { addr })] if *addr == supplier => {
                failed += 1;
                continue;
            }
            [Reply(row, id, raw), Told(PutNode { node, options }), next @ ..]
                if node.id == *id && node.addr == supplier && options == &[Responded] =>
            {
                (row, raw, next)
            }
            _ => return Err(bad("scrape feedback does not follow the answer")),
        };
        replies += 1;
        let [Sending(request), attempts @ ..] = next else {
            return Err(bad("missing scrape handoff"));
        };
        if request.source_node_addr != supplier
            || [request.seeders_bloom, request.peers_bloom] != **raw
        {
            return Err(bad("scrape changed the supplier or the raw counts"));
        }
        // A zero pair is a real reply. Only a rejected pair permits
        // another attempt, once per member and in either order.
        match attempts {
            [] => continue,
            [Attempt(a)] if row == a => {}
            [Attempt(a), Split(s), Attempt(b)] if row == a && row == s && row == b => {}
            _ => return Err(bad("source counts do not follow the scrape")),
        }
        submitted += 1;
    }
    let stats = crawler.snapshot();
    let scrape = stats.scrape;
    let source = stats.persist_source;
    // The test desk admits every question. Only a stop can interrupt
    // one. Read the actual ledger independently of the query counters.
    let books = crawler.stats.scrape.endings();
    let queries = (
        scrape.queries_failed,
        scrape.queries_not_sent,
        scrape.queries_stopped,
    );
    if books != (failed, 0, stopped)
        || queries != books
        || scrape.queries_started != replies + failed + stopped
    {
        return Err(Refusal::new(
            "scrape ended for the wrong reason",
            format!("{books:?}, {queries:?}, {failed} silent, {stopped} stopped"),
        ));
    }
    let dropped = scrape.persist_source_closed_dropped
        + scrape.shutdown_persist_source_dropped
        + source.shutdown_queued_dropped
        + source.shutdown_batch_dropped;
    if replies != scrape.queries_succeeded
        || submitted != source.writer_sources_submitted
        || submitted + dropped != replies
    {
        return Err(Refusal::new(
            "a source reply has no disposition",
            format!("{replies} replies, {submitted} submitted, {dropped} dropped"),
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
    use SourceEvent::{Attempt, Started};

    let (run, mut events) = observed(&History {
        has_room_for_two: true,
        silent: BTreeSet::new(),
        moves: vec![Move::Offer, Move::Offer],
    })
    .unwrap();
    let check = |events: &[SourceEvent]| sources(events, &run.crawler);
    check(&events).unwrap();
    // Saving a pair must not cause both scrapes to ask the same node.
    let mut changed = events.clone();
    let mut starts = changed.iter_mut().filter_map(|event| match event {
        Started(query) => Some(query),
        _ => None,
    });
    let other = starts.next().unwrap().source_node_addr;
    starts.next().unwrap().source_node_addr = other;
    let error = check(&changed).expect_err("the wrong supplier was accepted");
    assert_eq!(error.reason(), "scrape lost the first supplier");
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
    // One writer answer per step. A pair exercises the association
    // between different suppliers in the same fanout.
    let pair = states
        .windows(2)
        .any(|s| s[0]["saved"].as_u64().unwrap() + 2 == s[1]["saved"].as_u64().unwrap());
    if run.crawler.exit.is_none() || !accepts(lean, true, &Value::Array(states)) {
        return Err(Refusal::new(
            "inconsistent stage history",
            run.lines.join("\n"),
        ));
    }
    let stats = run.crawler.snapshot();
    let accounted = sources(&events, &run.crawler);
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
    seen.mark(pair, "two torrents saved together");
    seen.mark(stats.scrape.queries_failed > 0, "an unanswered scrape");
    seen.mark(stats.scrape.queries_stopped > 0, "a stopped scrape");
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
            "two torrents saved together",
            "an unanswered scrape",
            "a stopped scrape",
            "both ways to scrape",
            "a refused write",
            "a write still in doubt",
        ],
    );
    assert_eq!((report.tests, report.iterations), (64, 64));
    assert!(!report.stopped_by_budget && report.discarded == 0);
}
