//! A batch has occurrences, the two questions have lists, and the routes have
//! actual requests. They need not have the same lengths or order.

use bitmagnet_campaign::prelude::{gens, Config};
use bitmagnet_campaign::{assert_seen, run, Refusal, Seen};

use super::*;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Reply {
    MissingFilesLast,
    RecentCountsLast,
    BothOld,
    NeitherSaved,
    OtherName,
    OtherFailed,
    NoneAllowed,
    Foreign,
    LookupFailed,
    FilterFailed,
}

const REPLIES: [Reply; 10] = [
    Reply::MissingFilesLast,
    Reply::RecentCountsLast,
    Reply::BothOld,
    Reply::NeitherSaved,
    Reply::OtherName,
    Reply::OtherFailed,
    Reply::NoneAllowed,
    Reply::Foreign,
    Reply::LookupFailed,
    Reply::FilterFailed,
];

fn answers(reply: Reply) -> Arc<ScriptLookup> {
    let saved = |hash, stamp| row(hash, FilesStatus::Single, None, Some(1), Some(2), stamp);
    let at_cutoff = saved(1, 900);
    let missing = row(1, FilesStatus::NoInfo, None, None, None, 1_000);
    let old = saved(2, 899);
    match reply {
        Reply::MissingFilesLast => ScriptLookup::new([Step::Ok(vec![at_cutoff, old, missing])]),
        Reply::RecentCountsLast => ScriptLookup::new([Step::Ok(vec![missing, old, at_cutoff])]),
        Reply::BothOld => ScriptLookup::new([Step::Ok(vec![at_cutoff, old, saved(1, 899)])]),
        Reply::OtherName => {
            ScriptLookup::with_other_hashes([Step::Ok(vec![old])], [Step::Ok(vec![id(1)])])
        }
        Reply::OtherFailed => {
            ScriptLookup::with_other_hashes([Step::Ok(vec![])], [Step::Err("unusable other name")])
        }
        Reply::LookupFailed => ScriptLookup::new([Step::Err("unusable lookup")]),
        _ => ScriptLookup::new([Step::Ok(vec![])]),
    }
}

type Handoff = (Route, DhtInfoHashTriageRequest);

fn handoffs(reply: Reply, reversed: bool) -> (Vec<Handoff>, usize) {
    // At 1000 with a minimum age of 100, a complete row at 900 stays,
    // a row at 899 is scraped. Incomplete files never need the clock.
    let peer = |h| (Route::New, request(h, h));
    let scrape = |h| (Route::Scraped, request(h, h));
    let (mut order, reads) = match reply {
        Reply::MissingFilesLast => (vec![peer(1), scrape(2)], 1),
        Reply::RecentCountsLast => (vec![scrape(2)], 2),
        Reply::BothOld => (vec![scrape(1), scrape(2)], 2),
        Reply::NeitherSaved | Reply::OtherFailed => (vec![peer(1), peer(2)], 0),
        Reply::OtherName => (vec![scrape(2)], 1),
        _ => (vec![], 0),
    };
    if reversed {
        order.reverse();
    }
    (order, reads)
}

async fn check(reply: Reply, reversed: bool, extra: u8, echoes: u8) -> Result<Seen, Refusal> {
    let mut batch = vec![request(1, 1), request(2, 2)];
    batch.extend((0..extra).map(|i| request(1, i + 3)));
    batch.push(request(3, 9));
    let pair = if reversed {
        [id(2), id(1)]
    } else {
        [id(1), id(2)]
    };
    let mut filtered = pair.to_vec();
    filtered.extend(std::iter::repeat_n(pair[0], usize::from(echoes)));
    match reply {
        Reply::NoneAllowed | Reply::FilterFailed => filtered.clear(),
        Reply::Foreign => filtered.extend([id(4), id(4)]),
        _ => {}
    }
    let filter = ScriptFilter::new([if reply == Reply::FilterFailed {
        Step::Err("unusable filter")
    } else {
        Step::Ok(filtered.clone())
    }]);
    let lookup = answers(reply);
    let clock = FixedClock::new(1_000);
    let (input, rx) = dht_info_hash_triage_channel(NonZeroUsize::new(batch.len()).unwrap());
    let (peers, mut peer_rx) = dht_get_peers_channel();
    let (scrapes, mut scrape_rx) = dht_scrape_channel();
    let (worker, stats) = DhtInfoHashTriageWorker::with_config(
        rx,
        peers,
        scrapes,
        filter.clone(),
        lookup.clone(),
        clock.clone(),
        config(batch.len()),
    );
    for item in batch {
        input.send(item).await.unwrap();
    }
    drop(input);
    // What the worker tries is separate from what the two receivers get.
    let order = Arc::new(Mutex::new(Vec::new()));
    let record = Arc::clone(&order);
    let exit = worker
        .run_with(pending(), move |_, route, item| {
            record.lock().unwrap().push((route, *item));
        })
        .await;
    if exit != DhtInfoHashTriageWorkerExit::InputClosed {
        return Err(Refusal::new("batch did not drain", format!("{exit:?}")));
    }

    let asked = !matches!(
        reply,
        Reply::NoneAllowed | Reply::Foreign | Reply::FilterFailed
    );
    let other = match reply {
        Reply::NeitherSaved | Reply::OtherFailed => vec![pair.to_vec()],
        Reply::OtherName => vec![vec![id(1)]],
        _ => vec![],
    };
    if filter.calls() != [vec![id(1), id(2), id(3)]] {
        return Err(Refusal::new(
            "wrong filter question",
            format!("{:?}", filter.calls()),
        ));
    }
    let questions = lookup.calls();
    let aliases = lookup.other_hash_calls.lock().unwrap().clone();
    let expected_questions = if asked {
        std::slice::from_ref(&filtered)
    } else {
        &[]
    };
    if questions != expected_questions {
        return Err(Refusal::new(
            "changed filter answer at lookup",
            format!("{questions:?}"),
        ));
    }
    if aliases != other {
        return Err(Refusal::new(
            "wrong alternate question",
            format!("{aliases:?}"),
        ));
    }

    let (want, reads) = handoffs(reply, reversed);
    let tried = order.lock().unwrap().clone();
    let new = drain_get_peers(&mut peer_rx);
    let scraped = drain_scrape(&mut scrape_rx);
    let expected = |route| {
        want.iter()
            .filter_map(|(r, q)| (*r == route).then_some(*q))
            .collect::<Vec<_>>()
    };
    if tried
        .iter()
        .any(|(_, q)| q.info_hash == id(1) && q != &request(1, 1))
    {
        return Err(Refusal::new(
            "a duplicate replaced the original request",
            format!("{tried:?}"),
        ));
    }
    if tried != want {
        return Err(Refusal::new(
            "wrong ordered requests",
            format!("wanted {want:?}, tried {tried:?}"),
        ));
    }
    if new != expected(Route::New) || scraped != expected(Route::Scraped) {
        return Err(Refusal::new(
            "wrong receiver contents",
            format!("{new:?}, {scraped:?}"),
        ));
    }
    if clock.calls.load(Ordering::Relaxed) != reads {
        return Err(Refusal::new("wrong clock use", format!("{reply:?}")));
    }
    let counts = stats.snapshot();
    let wanted = DhtInfoHashTriageStats {
        dequeued: 3 + u64::from(extra),
        batches: 1,
        input_duplicates_dropped: u64::from(extra),
        filter_calls: 1,
        filter_failures: u64::from(reply == Reply::FilterFailed),
        filter_hashes_returned: filtered.len() as u64,
        filter_failure_dropped: 3 * u64::from(reply == Reply::FilterFailed),
        filter_contract_dropped: 3 * u64::from(reply == Reply::Foreign),
        unknown_filtered_hashes_dropped: 2 * u64::from(reply == Reply::Foreign),
        lookup_calls: u64::from(asked),
        lookup_failures: u64::from(reply == Reply::LookupFailed),
        lookup_failure_dropped: 2 * u64::from(reply == Reply::LookupFailed),
        other_hash_lookup_failures: u64::from(reply == Reply::OtherFailed),
        blocked: if reply == Reply::NoneAllowed {
            3
        } else {
            u64::from(asked)
        },
        known: u64::from(reply == Reply::RecentCountsLast),
        known_other_name: u64::from(reply == Reply::OtherName),
        new: new.len() as u64,
        scraped: scraped.len() as u64,
        ..DhtInfoHashTriageStats::default()
    };
    if counts != wanted {
        return Err(Refusal::new(
            "wrong reason for an occurrence",
            format!("wanted {wanted:?}, got {counts:?}"),
        ));
    }
    assert_dequeued_is_conserved(counts);

    let mut seen = Seen::nothing();
    seen.mark(counts.blocked == 3 && questions.is_empty(), "all blocked");
    seen.mark(counts.filter_contract_dropped == 3, "foreign answer");
    seen.mark(counts.filter_failure_dropped == 3, "failed filter");
    seen.mark(counts.lookup_failure_dropped == 2, "failed lookup");
    seen.mark(counts.known_other_name == 1, "other name found");
    seen.mark(
        counts.other_hash_lookup_failures == 1 && new.len() == 2,
        "other name unavailable",
    );
    seen.mark(counts.known == 1, "last row kept");
    seen.mark(
        new == [request(2, 2), request(1, 1)],
        "reordered peer requests",
    );
    seen.mark(
        scraped == [request(2, 2), request(1, 1)],
        "reordered scrape requests",
    );
    seen.mark(
        tried == [(Route::Scraped, request(2, 2)), (Route::New, request(1, 1))],
        "scrape before peers",
    );
    Ok(seen)
}

#[tokio::test]
async fn each_batch_matches_all_twenty_bytes_of_a_hash() {
    // Reply twice with the same pair. One key leaves the batch between replies.
    let first = request(1, 1);
    for byte in 0..20 {
        let mut bytes = *first.info_hash.as_bytes();
        bytes[byte] ^= 0x80;
        let other = DhtInfoHashTriageRequest {
            info_hash: InfoHash::from(bytes),
            ..request(1, 2)
        };
        let reply = vec![other.info_hash, first.info_hash];
        let filter = ScriptFilter::new([Step::Ok(reply.clone()), Step::Ok(reply.clone())]);
        let saved = row(1, FilesStatus::Single, None, None, None, 1_000);
        let lookup = ScriptLookup::new([Step::Ok(vec![saved])]);
        let (input, receiver) = dht_info_hash_triage_channel(NonZeroUsize::new(4).unwrap());
        let (peers, mut peer_requests) = dht_get_peers_channel();
        let (scrape, mut scrape_requests) = dht_scrape_channel();
        let (worker, stats) = DhtInfoHashTriageWorker::with_config(
            receiver,
            peers,
            scrape,
            filter.clone(),
            lookup.clone(),
            FixedClock::new(1_000),
            config(3),
        );
        for item in [first, other, request(1, 3), first] {
            input.send(item).await.unwrap();
        }
        drop(input);

        assert_eq!(
            worker.run(crate::stage::test_stage_stop(pending())).await,
            DhtInfoHashTriageWorkerExit::InputClosed
        );
        assert_eq!(
            filter.calls(),
            [
                vec![first.info_hash, other.info_hash],
                vec![first.info_hash]
            ],
            "byte {byte} must distinguish the two keys"
        );
        assert_eq!(lookup.calls(), [reply]);
        assert_eq!(
            *lookup.other_hash_calls.lock().unwrap(),
            [vec![other.info_hash]]
        );
        assert_eq!(drain_get_peers(&mut peer_requests), [other]);
        assert_eq!(drain_scrape(&mut scrape_requests), [first]);
        let snapshot = stats.snapshot();
        assert_eq!(snapshot.dequeued, 4);
        assert_eq!(snapshot.batches, 2);
        assert_eq!(snapshot.input_duplicates_dropped, 1);
        assert_eq!(snapshot.unknown_filtered_hashes_dropped, 1);
        assert_eq!(snapshot.filter_contract_dropped, 1);
        assert_dequeued_is_conserved(snapshot);
    }
}

#[tokio::test]
async fn each_occurrence_has_one_destination_or_reason() {
    for reply in REPLIES {
        for reversed in [false, true] {
            if let Err(why) = check(reply, reversed, 1, 1).await {
                panic!("{reply:?} reversed={reversed}: {why}");
            }
        }
    }
}

#[test]
#[ignore = "the release job runs generated crawler histories"]
fn repeated_answers_keep_the_first_request_and_last_row() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    let config = Config::default()
        .name("triage_replies")
        .seed(20_261_227)
        .tests(512)
        .no_regressions();
    let inputs = (
        gens::int(0..REPLIES.len()),
        gens::bool(),
        gens::int(1..=4_u8),
        gens::int(1..=4_u8),
    );
    let report = run(&config, inputs, |(reply, reversed, extra, echoes)| {
        runtime.block_on(check(REPLIES[reply], reversed, extra, echoes))
    });
    let cases = [
        "all blocked",
        "foreign answer",
        "failed filter",
        "failed lookup",
        "other name found",
        "other name unavailable",
        "last row kept",
        "reordered peer requests",
        "reordered scrape requests",
        "scrape before peers",
    ];
    assert_seen(&report, cases.map(|label| (label, 1)));
    assert_eq!((report.tests, report.iterations), (512, 512));
    assert!(!report.stopped_by_budget && report.discarded == 0);
}
