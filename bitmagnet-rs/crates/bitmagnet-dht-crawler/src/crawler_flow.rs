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
fn paths(events: &[SourceEvent]) -> Result<BTreeMap<InfoHash, Vec<&SourceEvent>>, Refusal> {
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
            Direct(h) | Saved(h) | SourceEvent::Lookup(h, _) => *h,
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

/// Check the fresh route up to the requests received by SaveTorrent.
/// Each step before a stop answers at most one peer. A failed attempt
/// may select only the next address from this node's original list.
fn after_lookup<'a>(
    first: &DhtInfoHashTriageRequest,
    path: &'a [&'a SourceEvent],
) -> Result<&'a [&'a SourceEvent], Refusal> {
    use LookupStep::{
        Accepted, Blocked, Expired, Failed, Fresh, List, NoAnswer, Node, Peer, Stopped, ToMetadata,
        ToPlan, Unwanted,
    };
    use SourceEvent::{Direct, Lookup, Saved};

    let bad = |reason| Refusal::new(reason, format!("{first:?}"));
    let supplier = first.source_node_addr;
    let answer = match path {
        [] | [Direct(_), ..] => return Ok(path),
        [Lookup(_, Fresh)] => return Ok(&[]),
        [Lookup(_, Fresh), Lookup(_, Node(node)), answer @ ..] if *node == supplier => answer,
        _ => return Err(bad("get-peers lost the first supplier")),
    };
    let (peers, mut rest) = match answer {
        [] | [Lookup(_, NoAnswer)] => return Ok(&[]),
        [Lookup(_, List(peers))] if peers.is_empty() => return Ok(&[]),
        [Lookup(_, List(peers)), Lookup(_, ToMetadata(node, sent)), rest @ ..]
            if !peers.is_empty() && *node == supplier && sent == peers =>
        {
            (peers, rest)
        }
        _ => return Err(bad("the metadata request lost its node or peer list")),
    };
    if rest.is_empty() {
        // A stop can release a result after the search has ended.
        return Ok(&[]);
    }
    for expected in peers {
        let [Lookup(_, Peer(actual)), reply @ ..] = rest else {
            return Err(bad("a peer attempt is missing"));
        };
        if actual != expected {
            return Err(Refusal::new(
                "metadata asked a different peer",
                format!("{first:?}: {actual} vs {expected}"),
            ));
        }
        match reply {
            [Lookup(_, Failed), next @ ..] => rest = next,
            [Lookup(_, Expired | Stopped)] | [Lookup(_, Unwanted), Lookup(_, Blocked)] => {
                return Ok(&[])
            }
            [Lookup(_, Accepted(_))] => return Ok(&[]), // A pre-plan drop, checked below.
            [Lookup(_, Accepted(info)), Lookup(_, ToPlan(node, got)), later @ ..]
                if *node == supplier
                    && info == got
                    && info.info_hash() == *first.info_hash.as_bytes()
                    && matches!(later, [] | [Saved(_), ..]) =>
            {
                return Ok(later)
            }
            _ => return Err(bad("metadata did not reach the right destination")),
        }
    }
    if !rest.is_empty() {
        return Err(bad("the lookup continued past the last peer"));
    }
    Ok(&[])
}

fn lookup_ends(
    events: &[SourceEvent],
    stats: &DhtCrawlerPipelineDownstreamObservabilitySnapshot,
) -> Result<(), Refusal> {
    use LookupStep::{Accepted, Expired, List, NoAnswer, Node, Peer, Stopped, ToPlan, Unwanted};
    let count = |check: fn(&LookupStep) -> bool| {
        events
            .iter()
            .filter(|e| matches!(e, SourceEvent::Lookup(_, step) if check(step)))
            .count() as u64
    };
    let node = stats.get_peers;
    let meta = stats.request_meta_info;
    let save = stats.persist_torrent;
    let dropped = meta.persist_closed_dropped + meta.shutdown_persist_requests_dropped;
    let unplanned = save.shutdown_queued_dropped + save.shutdown_preplan_dropped;
    if count(|s| matches!(s, Node(_))) != node.queries_started
        || count(|s| matches!(s, NoAnswer)) != node.queries_failed
        || count(|s| matches!(s, List(_))) != node.queries_succeeded
        || count(|s| matches!(s, Peer(_))) != meta.request_attempts_started
        || count(|s| matches!(s, Stopped)) != meta.stopped_request_attempts
        || count(|s| matches!(s, Expired)) != meta.out_of_time
        || count(|s| matches!(s, Unwanted)) != meta.block_succeeded
        || count(|s| matches!(s, Accepted(_))) != meta.persist_queued + dropped
        || count(|s| matches!(s, ToPlan(..))) + unplanned != meta.persist_queued
    {
        return Err(Refusal::new(
            "a metadata reply has no disposition",
            format!("{node:?}, {meta:?}, {unplanned} unplanned"),
        ));
    }
    Ok(())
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
        let [First(first), next @ ..] = path.as_slice() else {
            return Err(bad("a lookup has no supplier"));
        };
        let (started, rest) = match after_lookup(first, next)? {
            [] | [Direct(_) | Saved(_)] => continue,
            [Direct(_) | Saved(_), Started(started), rest @ ..] => (started, rest),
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
    lookup_ends(events, &stats)?;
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
    // The test desk admits every question. lookup_ends already checked
    // queries_failed against the silent nodes. An empty list is a reply.
    let peers = stats.get_peers;
    let empty = events
        .iter()
        .filter(|e| matches!(e, SourceEvent::Lookup(_, LookupStep::List(ps)) if ps.is_empty()))
        .count() as u64;
    let expected = (peers.queries_failed, 0, empty);
    let exits = crawler.stats.get_peers.endings();
    let reported = (
        peers.queries_failed,
        peers.queries_not_sent,
        peers.responses_without_peers,
    );
    if exits != expected || reported != expected {
        return Err(Refusal::new(
            "get-peers ended for the wrong reason",
            format!("{exits:?} in the ledger, {reported:?} reported, expected {expected:?}"),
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

/// Neither a rejected torrent nor a cancelled write has a later scrape
/// at which the wrong supplier could still be noticed.
#[test]
fn an_unconfirmed_write_still_needs_the_right_supplier() {
    use How::{Badly, Well};
    use Move::{Answer, Cut, Offer, Stop};
    for (cut, last) in [(false, [Answer(0, Badly), Stop(0)]), (true, [Stop(0), Cut])] {
        let mut moves = vec![Offer, Answer(0, Well), Answer(0, Well), Answer(0, Well)];
        moves.extend(last);
        let (run, mut events) = observed(&History {
            has_room_for_two: false,
            silent: BTreeSet::new(),
            moves,
        })
        .unwrap();
        let stats = run.crawler.snapshot();
        assert_eq!(stats.scrape.queries_started, 0);
        assert_eq!(
            stats.persist_torrent.writer_rejected_projected,
            u64::from(!cut)
        );
        assert_eq!(
            stats.persist_torrent.shutdown_write_abandoned,
            u64::from(cut)
        );
        sources(&events, &run.crawler).unwrap();
        let mut missing = events.clone();
        missing.retain(|e| !matches!(e, SourceEvent::Lookup(..)));
        let error = sources(&missing, &run.crawler).expect_err("missing lookup");
        assert_eq!(error.reason(), "a metadata reply has no disposition");
        let node = events
            .iter_mut()
            .find_map(|e| match e {
                SourceEvent::Lookup(_, LookupStep::ToPlan(node, _)) => Some(node),
                _ => None,
            })
            .unwrap();
        node.set_port(0);
        let error = sources(&events, &run.crawler).expect_err("the wrong supplier was accepted");
        assert_eq!(
            error.reason(),
            "metadata did not reach the right destination"
        );
    }
}

/// The scripted database writes the same row for a save and an unheard answer.
/// Swap those answers between a new torrent and a rescrape. The final rows and
/// totals agree, so check both kinds of credit after each single-row reply.
#[test]
fn the_source_reply_belongs_to_the_offered_hash() {
    use How::{Badly, Otherwise, Well};
    use SourceEvent::Attempt;

    let saved = (Well, 0);
    let refused = (Badly, 1);
    let unheard = (Otherwise, 2);
    let items = [1, 5, 3];
    for replies in [[unheard, saved, refused], [saved, unheard, refused]] {
        let mut run = Run::new(false, None);
        let events = Arc::clone(&run.crawler.database.source_events);
        *events.lock().unwrap() = Some(Vec::new());
        let mut rows = BTreeSet::new();
        let mut expected = [0; 3];
        for (item, (answer, slot)) in items.into_iter().zip(replies) {
            assert!(run.take("offer", &json!([item])).unwrap());
            let route = if item == 5 {
                &["Triage", "Scrape", "SaveSource"][..]
            } else {
                &STAGES[..]
            };
            for &stage in route {
                assert_eq!(run.crawler.asks(stage), json!([item]));
                let how = if stage == "SaveSource" { answer } else { Well };
                run.answer(Question { stage, item }, how).unwrap();
            }
            if answer != Badly {
                rows.insert(item);
            }
            assert_eq!(run.crawler.state()["sources"], json!(rows));
            expected[slot] += 1;
            let source = run.crawler.snapshot().persist_source;
            assert_eq!(
                [
                    source.sources_persisted,
                    source.writer_rejected_sources,
                    source.writer_outcome_unknown_sources,
                ],
                expected,
                "source item reason for hash {item}"
            );
            assert_eq!(
                [
                    source.writer_successes,
                    source.writer_rejections,
                    source.writer_outcomes_unknown,
                ],
                expected,
                "source writer answer for hash {item}"
            );
        }

        assert!(run.take("stop", &json!([TRIGGERS[0]])).unwrap());
        run.finish().unwrap();
        let exit = run.crawler.exit.as_ref().unwrap().as_ref().unwrap();
        assert!(exit.is_clean_external_shutdown());
        let events = events.lock().unwrap().take().unwrap();
        let attempts: Vec<_> = events
            .iter()
            .filter_map(|event| match event {
                Attempt(row) => Some(row.info_hash),
                _ => None,
            })
            .collect();
        assert_eq!(attempts, items.map(hash));
        sources(&events, &run.crawler).unwrap();
    }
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

    // Each positive reply here adds one batch to the desk's set of distinct sources.
    let end = run.crawler.state();
    let rows = end["sources"].as_array().unwrap().len() as u64;
    let batches = readings(&run, &end)
        .windows(2)
        .filter(|s| s[0]["sources"] != s[1]["sources"])
        .count() as u64;
    assert!(batches > 0 && batches < rows, "need a paired write");
    let stats = run.crawler.snapshot();
    let exit = run.crawler.exit.as_ref().and_then(|e| e.as_ref().ok());
    assert_eq!(stats.check_exit(exit), Ok(()));

    // Every successful scrape in this run produced one result for a distinct source.
    let scrape = run.crawler.stats.scrape.item_counts();
    assert_eq!(scrape.went_on, rows, "scrapes with a result");
    assert_eq!(scrape.found, rows, "scrape results");
    assert_eq!(scrape.handed_on, rows, "delivered scrape results");
    assert_eq!(stats.scrape.persist_source_queued, rows);
    assert_eq!(
        (scrape.waiting, scrape.refused, scrape.results_dropped),
        (0, 0, 0)
    );

    assert_eq!(stats.persist_source.dequeued, rows, "source intake");
    assert_eq!(stats.persist_source.sources_persisted, rows);
    assert_eq!(stats.persist_source.batches, batches);
    assert_eq!(
        stats.places.persist_source.works_ended, batches,
        "completed source batches"
    );

    let mut wrong = events.clone();
    let peer = wrong
        .iter_mut()
        .find_map(|e| match e {
            SourceEvent::Lookup(_, LookupStep::Peer(peer)) => Some(peer),
            _ => None,
        })
        .unwrap();
    peer.set_ip(Ipv4Addr::UNSPECIFIED.into());
    let error = check(&wrong).expect_err("same port at the wrong address");
    assert_eq!(error.reason(), "metadata asked a different peer");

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

fn readings(run: &Run, end: &Value) -> Vec<Value> {
    let mut states = Vec::with_capacity(run.lines.len() + 1);
    for line in &run.lines {
        let mut step: Value = serde_json::from_str(line).expect("a recorded step");
        states.push(step["state"].take());
    }
    states.push(end.clone());
    states
}

fn compare(lean: &Definition, models: &Models, history: &History) -> Result<Seen, Refusal> {
    let (run, events) = observed(history)?;
    let mut end = run.crawler.state();
    let states = readings(&run, &end);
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
        // An unanswered write also leaves at SaveSource. The stage totals
        // alone cannot tell that the reason for an earlier exit changed.
        let mut changed = end.clone();
        let exits = changed["ended"].as_array_mut().unwrap();
        let lost = exits.iter_mut().find(|p| p[0] == "SourceUnheard").unwrap();
        lost[1] = json!(lost[1].as_u64().unwrap() + 1);
        if !accepts(lean, true, &changed) || accepts(lean, true, &json!([earlier, changed])) {
            return Err(Refusal::new("a saved source became unanswered", changed));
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
    let metadata = stats.request_meta_info;
    seen.mark(metadata.banned > 0, "an unwanted torrent");
    seen.mark(
        metadata.stopped_request_attempts > 0,
        "a stopped peer request",
    );
    seen.mark(metadata.out_of_time > 0, "a metadata deadline");
    seen.mark(
        events
            .iter()
            .any(|e| matches!(e, SourceEvent::Lookup(_, LookupStep::Peer(p)) if p.port() == 2)),
        "a second peer",
    );
    seen.mark(pair, "two torrents saved together");
    seen.mark(
        stats.get_peers.queries_failed > 0 && stats.get_peers.responses_without_peers > 0,
        "silence and an empty get-peers reply",
    );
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

/// A reply confirms the first half, but neither result can be handed on
/// until the other half gets an answer. One more input changes neither count.
fn check_a_confirmed_half(lean: &Definition, models: &Models) {
    let mut run = Run::new(true, None);
    assert!(run.offer_the_next().unwrap());
    assert!(run.offer_the_next().unwrap());
    let mut answer = |stage, item, how| run.answer(Question { stage, item }, how).unwrap();
    answer("Triage", 0, How::Well);
    for item in [0, 1] {
        answer("GetPeers", item, How::Well);
        answer("MetaInfo", item, How::Well);
    }
    answer("SaveTorrent", 0, How::Otherwise);
    answer("SaveTorrent", 0, How::Well);
    let earlier = run.crawler.state();
    assert!(run.offer_the_next().unwrap());
    let mut later = run.crawler.state();
    assert_eq!(earlier["saved"], 1);
    assert_eq!(later["saved"], 1);
    assert_eq!(by_name(&later["taken"], "SaveTorrent"), 2);
    assert_eq!(run.crawler.torrents_asked_about(), 1);
    assert_eq!(by_name(&later["sent"], "Scrape"), 0);

    run.finish().unwrap();
    let mut end = run.crawler.state();
    let passed = run.crawler.snapshot().persist_torrent.scrape_sent;
    assert!(passed >= 2);
    models.check(run).unwrap();
    assert!(accepts(lean, false, &json!([earlier, later])));
    assert!(accepts(lean, true, &end));

    later["saved"] = json!(2);
    assert!(
        !accepts(lean, false, &later),
        "a pending write counted as saved"
    );
    end["saved"] = json!(passed - 1);
    assert!(
        !accepts(lean, true, &end),
        "a handoff without a confirmed save"
    );

    // Zero could fit this observation alone, but contradicts the preceding one.
    later["saved"] = json!(0);
    assert!(accepts(lean, false, &later));
    assert!(
        !accepts(lean, false, &json!([earlier, later])),
        "a confirmed save disappeared"
    );
}

/// The expected label comes from the command, independently of the observations.
fn one(lean: &Definition, item: usize, drained: bool, states: &[Value]) -> bool {
    lean.ask(&json!([item, drained, states]))
        .as_bool()
        .expect("an accounting verdict for one offer")
}

/// Each step in this script moves the item to the next desk. Change just
/// one visible label at a time without touching any of the counts.
fn check_changes(lean: &Definition, item: usize, states: &[Value]) {
    let other = 4;
    assert!(!one(lean, other, true, states));
    let waiting = &states[..2];
    assert!(one(lean, item, false, waiting));
    assert!(!one(lean, item, true, waiting));
    for (i, stage) in STAGES.into_iter().enumerate() {
        let mut changed = states.to_vec();
        let pending = &mut changed[i + 1]["asks"][i];
        assert_eq!(*pending, json!([stage, [item]]));
        pending[1] = json!([other]);
        assert!(!one(lean, item, true, &changed), "{stage} changed item");
    }
    for table in ["torrents", "sources"] {
        let mut changed = states.to_vec();
        let rows = &mut changed.last_mut().unwrap()[table];
        assert_eq!(*rows, json!([item]));
        *rows = json!([other]);
        assert!(!one(lean, item, true, &changed), "{table} changed item");
    }
}

/// In this fixture an unheard answer writes the row too. Delay a
/// visible row by one step, or invent one after a refusal. Leave
/// the label, counts and all other observations alone.
fn check_table(lean: &Definition, states: &[Value], item: usize, table: &str, present: bool) {
    let mut changed = states.to_vec();
    let row = json!([item]);
    if present {
        let first = changed
            .iter_mut()
            .find(|state| state[table] == row)
            .unwrap();
        assert_eq!(first["stopped"], false);
        first[table] = json!([]);
    } else {
        for state in changed.iter_mut().rev().take(2) {
            assert_eq!(state[table], json!([]));
            state[table] = row.clone();
        }
    }
    assert!(accepts(lean, true, &json!(changed)));
    assert!(!one(lean, item, true, &changed), "wrong row in {table}");
}

/// A lost reply stands for three attempts in the scripted database.
/// The settled steps show only one request. Check each call at the writer.
fn check_one_offer(lean: &Definition, models: &Models) {
    use How::{Badly, Otherwise, Well};

    for item in [1, 3] {
        for (answer, tries, reason) in [
            (Well, 1, "SourceSaved"),
            (Badly, 1, "TorrentRefused"),
            (Otherwise, 3, "TorrentUnheard"),
        ] {
            let mut run = Run::new(false, None);
            let attempts = Arc::clone(&run.crawler.database.torrent_attempts);
            *attempts.lock().unwrap() = Some(Vec::new());
            assert!(run.take("offer", &json!([item])).unwrap());
            for stage in STAGES {
                assert_eq!(run.crawler.asks(stage), json!([item]));
                let how = if stage == "SaveTorrent" { answer } else { Well };
                run.answer(Question { stage, item }, how).unwrap();
                if how != Well {
                    break;
                }
            }
            assert!(run.take("stop", &json!([TRIGGERS[0]])).unwrap());
            run.finish().unwrap();
            let end = run.crawler.state();
            assert_eq!(by_name(&end["ended"], reason), 1);
            let states = readings(&run, &end);
            assert!(one(lean, item, true, &states));
            check_table(lean, &states, item, "torrents", answer != Badly);
            if item == 1 && answer == Well {
                check_changes(lean, item, &states);
            }
            models.check(run).unwrap();
            let calls = attempts.lock().unwrap().take().unwrap();
            assert_eq!(
                calls,
                vec![vec![hash(item)]; tries],
                "each SaveTorrent attempt must carry the offered hash"
            );
        }
    }
}

/// A silent node, an empty reply and a reply with a peer must leave different records.
/// With a peer the hash gets past GetPeers and ends at MetaInfo instead.
fn check_get_peers(lean: &Definition, models: &Models) {
    use How::{Badly, Otherwise, Well};
    use Move::{Answer, Offer, Stop};

    for (how, reason, expected) in [
        (Well, "NoInfo", (0, 0, 0)),
        (Badly, "NoNode", (1, 0, 0)),
        (Otherwise, "NoPeers", (0, 0, 1)),
    ] {
        let mut moves = vec![Offer, Answer(0, Well), Answer(0, how)];
        if how == Well {
            moves.push(Answer(0, Badly));
        }
        moves.push(Stop(0));
        let (run, events) = observed(&History {
            has_room_for_two: false,
            silent: BTreeSet::new(),
            moves,
        })
        .unwrap();
        let end = run.crawler.state();
        assert_eq!(end["offered"], json!([0]));
        assert_eq!(by_name(&end["ended"], reason), 1);
        sources(&events, &run.crawler).unwrap();
        assert!(one(lean, 0, true, &readings(&run, &end)));
        let books = run.crawler.stats.get_peers.endings();
        let meta = run.crawler.stats.request_meta_info.snapshot();
        models.check(run).unwrap();
        assert_eq!(books, expected, "get-peers recorded a different exit");
        assert_eq!(
            (meta.all_peers_failed, meta.refused),
            (u64::from(how == Well), 0),
            "a failed peer did not offer metadata"
        );
    }
}

/// One hash at a time, including the direct route from Triage to Scrape.
/// Only the unanswered metadata request runs to its deadline.
fn check_other_exits(lean: &Definition, models: &Models) {
    use How::{Badly, Otherwise, Well};

    let lookup = ("Triage", Some(Well));
    let peers = ("GetPeers", Some(Well));
    let scrape = ("Scrape", Some(Well));
    for (item, reason, steps) in [
        (7, "IsBlocked", &[][..]),
        (6, "IsKnown", &[lookup]),
        (0, "NotLookedUp", &[("Triage", Some(Badly))]),
        (
            0,
            "IsBanned",
            &[lookup, peers, ("MetaInfo", Some(Otherwise))],
        ),
        (0, "OutOfTime", &[lookup, peers, ("MetaInfo", None)]),
        (5, "NotScraped", &[lookup, ("Scrape", Some(Badly))]),
        (
            5,
            "SourceSaved",
            &[lookup, scrape, ("SaveSource", Some(Well))],
        ),
        (
            5,
            "SourceRefused",
            &[lookup, scrape, ("SaveSource", Some(Badly))],
        ),
        (
            5,
            "SourceUnheard",
            &[lookup, scrape, ("SaveSource", Some(Otherwise))],
        ),
    ] {
        let mut run = Run::new(false, None);
        let events = Arc::clone(&run.crawler.database.source_events);
        *events.lock().unwrap() = Some(Vec::new());
        assert!(run.take("offer", &json!([item])).unwrap());
        for &(stage, answer) in steps {
            assert_eq!(run.crawler.asks(stage), json!([item]));
            if let Some(how) = answer {
                run.answer(Question { stage, item }, how).unwrap();
            } else {
                assert!(run.take("five_minutes_pass", &json!([])).unwrap());
            }
        }
        let ended = by_name(&run.crawler.state()["ended"], reason);
        assert!(run.take("stop", &json!([TRIGGERS[0]])).unwrap());
        run.finish().unwrap();
        let end = run.crawler.state();
        assert_eq!(end["offered"], json!([item]));
        let events = events.lock().unwrap().take().unwrap();
        sources(&events, &run.crawler).unwrap();
        let states = readings(&run, &end);
        assert!(one(lean, item, true, &states));
        if matches!(reason, "SourceSaved" | "SourceUnheard" | "SourceRefused") {
            check_table(lean, &states, item, "sources", reason != "SourceRefused");
        }
        models.check(run).unwrap();
        assert_eq!(ended, 1, "the only offer should end as {reason}");
    }
}

/// Stop with the only question unanswered. The cutoff drops a lookup
/// but leaves a write uncertain, even on a second reading of the books.
fn check_cut(lean: &Definition, models: &Models) {
    for (item, desk, before) in [
        (0, "Triage", &[][..]),
        (0, "SaveTorrent", &["Triage", "GetPeers", "MetaInfo"]),
        (5, "SaveSource", &["Triage", "Scrape"]),
    ] {
        let mut run = Run::new(false, None);
        assert!(run.take("offer", &json!([item])).unwrap());
        for &stage in before {
            run.answer(Question { stage, item }, How::Well).unwrap();
        }
        assert_eq!(run.crawler.asks(desk), json!([item]));
        assert!(run.take("stop", &json!([TRIGGERS[0]])).unwrap());
        assert_eq!(run.crawler.asks(desk), json!([item]));
        assert!(run.take("cut", &json!([])).unwrap());
        assert!(run.crawler.exit.is_some());
        run.finish().unwrap();
        let mut states = readings(&run, &run.crawler.state());
        models.check(run).unwrap();
        assert!(one(lean, item, true, &states));

        // Change both final readings so no cumulative count decreases.
        for state in states.iter_mut().rev().take(2) {
            assert_eq!(state["cut_off"], true);
            let mut replace = |field: &str, name: &str, was, now| {
                let pairs = state[field].as_array_mut().unwrap();
                let pair = pairs.iter_mut().find(|p| p[0] == name).unwrap();
                assert_eq!(pair[1], was);
                pair[1] = json!(now);
            };
            if desk == "Triage" {
                replace("dropped", desk, 1, 0);
                replace("ended", "NotLookedUp", 0, 1);
            } else {
                replace("unsure", desk, 1, 0);
                replace("dropped", desk, 0, 1);
            }
        }
        assert!(accepts(lean, true, &json!(states)));
        assert!(!one(lean, item, true, &states), "wrong cutoff at {desk}");
    }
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
            "an unwanted torrent",
            "a stopped peer request",
            "a metadata deadline",
            "a second peer",
            "two torrents saved together",
            "silence and an empty get-peers reply",
            "an unanswered scrape",
            "a stopped scrape",
            "both ways to scrape",
            "a refused write",
            "a write still in doubt",
        ],
    );
    assert_eq!((report.tests, report.iterations), (64, 64));
    assert!(!report.stopped_by_budget && report.discarded == 0);
    check_a_confirmed_half(&lean, &models);
}

#[test]
#[ignore = "needs BITMAGNET_LEAN_FLOW and Spock"]
fn one_offer_keeps_its_label() {
    let lean = Definition::start("BITMAGNET_LEAN_FLOW");
    let models = Models::open();
    check_one_offer(&lean, &models);
    check_get_peers(&lean, &models);
    check_other_exits(&lean, &models);
    check_cut(&lean, &models);
}
