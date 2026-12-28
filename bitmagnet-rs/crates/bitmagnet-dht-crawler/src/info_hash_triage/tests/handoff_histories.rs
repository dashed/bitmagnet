//! Both queues have a prefix. Triage still holds a result for each.
//! Exercise the real sends one at a time and check the books while they wait.

use bitmagnet_campaign::prelude::{gens, Config};
use bitmagnet_campaign::{assert_seen, run, Refusal, Seen};
use bitmagnet_dht::{
    dht_get_peers_channel_with_capacity, dht_scrape_channel_with_capacity, queue::QueueReceiver,
};

use super::*;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Next {
    Take,
    Close,
    Cut,
}

use Next::{Close, Cut, Take};

// A cut ends the batch. Otherwise there is a second wait on the other route.
const STEPS: [&[Next]; 7] = [
    &[Take, Take],
    &[Close, Take],
    &[Take, Close],
    &[Close, Close],
    &[Cut],
    &[Take, Cut],
    &[Close, Cut],
];

fn advance<Q>(
    queue: &mut QueueReceiver<Q, DhtInfoHashTriageRequest>,
    next: Next,
    read: &mut Vec<DhtInfoHashTriageRequest>,
) {
    match next {
        Take => read.push(queue.try_recv().expect("a full queue")),
        Close => queue.close(),
        Cut => unreachable!(),
    }
}

async fn check(cap: u8, scrape_first: bool, extra: u8, steps: &[Next]) -> Result<Seen, Refusal> {
    let capacity = NonZeroUsize::new(usize::from(cap)).unwrap();
    let (peers, mut peer_rx) = dht_get_peers_channel_with_capacity(capacity);
    let (scrapes, mut scrape_rx) = dht_scrape_channel_with_capacity(capacity);
    let prefix = 2 * cap;
    let last = prefix + 2;
    let route = |i: u8| {
        if (i % 2 == 1) == scrape_first {
            Route::Scraped
        } else {
            Route::New
        }
    };
    // A second source for hash 1, one blocked hash and one still current.
    let mut batch: Vec<_> = (1..=last).rev().map(|i| request(i, i)).collect();
    batch.extend((0..extra).map(|i| request(1, i + 10)));
    batch.extend([request(8, 8), request(9, 9)]);
    let size = batch.len();
    let (send, input) = dht_info_hash_triage_channel(NonZeroUsize::new(size).unwrap());
    for item in batch {
        send.send(item).await.unwrap();
    }
    drop(send);
    let saved = |h, stamp| row(h, FilesStatus::Single, None, Some(1), Some(1), stamp);
    let counts = (1..=last)
        .filter(|&i| route(i) == Route::Scraped)
        .map(|i| saved(i, 899));
    let (worker, stats) = DhtInfoHashTriageWorker::with_config(
        input,
        peers,
        scrapes,
        ScriptFilter::new([Step::Ok((1..=last).chain([8]).map(id).collect())]),
        ScriptLookup::new([Step::Ok(counts.chain([saved(8, 900)]).collect())]),
        FixedClock::new(1_000),
        config(size),
    );

    let mut new = Vec::new();
    let mut scraped = Vec::new();
    let (stop, stopped) = tokio::sync::oneshot::channel();
    let attempt = Arc::new(Notify::new());
    let signal = attempt.clone();
    let task = worker.run_with(
        async move {
            let _ = stopped.await;
        },
        move |call, _, _| {
            if call > usize::from(prefix) {
                signal.notify_one();
            }
        },
    );
    tokio::pin!(task);
    let mut passed = 0;
    let mut refused = 0;
    for (i, &step) in steps.iter().enumerate() {
        // On this single-thread runtime the sender has to yield before we can
        // act. Neither receiver has room for the pending request.
        tokio::select! {
            _ = attempt.notified() => {}
            ended = &mut task => return Err(Refusal::new("batch ended before handoff", format!("{ended:?}"))),
        }
        let book = stats.items.counts();
        let waiting = 2 - i as u64;
        if peer_rx.length().waiting() != Some(capacity.get())
            || scrape_rx.length().waiting() != Some(capacity.get())
            || (book.handing_on, book.free, book.works_ended) != (1, 0, 1)
            || (book.waiting, book.handed_on, book.refused)
                != (waiting, u64::from(prefix) + passed, refused)
            || book.found != u64::from(last)
            || book.worked != size as u64
        {
            return Err(Refusal::new(
                "wrong disposition while waiting",
                format!("{:?}", *book),
            ));
        }
        match step {
            Cut => {
                stop.send(()).unwrap();
                break;
            }
            Close => refused += 1,
            Take => passed += 1,
        }
        if (i == 0) == scrape_first {
            advance(&mut scrape_rx, step, &mut scraped);
        } else {
            advance(&mut peer_rx, step, &mut new);
        }
    }

    let exit = task.await;
    new.extend(drain_get_peers(&mut peer_rx));
    scraped.extend(drain_scrape(&mut scrape_rx));
    let want = |which| {
        (1..=last)
            .filter(|&i| {
                route(i) == which
                    && (i <= prefix || steps.get(usize::from(i - prefix - 1)) == Some(&Take))
            })
            .map(|i| request(i, i))
            .collect::<Vec<_>>()
    };
    if new != want(Route::New) || scraped != want(Route::Scraped) {
        return Err(Refusal::new(
            "wrong request at a receiver",
            format!("{new:?}, {scraped:?}"),
        ));
    }
    let cut = 2 - passed - refused;
    let expected = if cut == 0 {
        DhtInfoHashTriageWorkerExit::InputClosed
    } else {
        DhtInfoHashTriageWorkerExit::Shutdown {
            queued_dropped: 0,
            batch_dropped: cut as usize,
        }
    };
    let book = stats.items.counts();
    let s = stats.snapshot();
    let received = (new.len() + scraped.len()) as u64;
    if exit != expected
        || (s.dequeued, s.input_duplicates_dropped, s.blocked, s.known)
            != (size as u64, u64::from(extra), 1, 1)
        || (s.new, s.scraped) != (new.len() as u64, scraped.len() as u64)
        || (s.route_closed_dropped, s.shutdown_batch_dropped) != (refused, cut)
        || (book.taken, book.worked, book.went_on) != (size as u64, size as u64, u64::from(last))
        || (book.found, book.waiting, book.handed_on) != (u64::from(last), 0, received)
        || (book.refused, book.results_dropped) != (refused, cut)
        || (book.free, book.handing_on, book.works_ended) != (1, 0, 1)
    {
        return Err(Refusal::new(
            "wrong final disposition",
            format!("{exit:?}, {s:?}, {:?}", *book),
        ));
    }
    assert_dequeued_is_conserved(s);
    let mut seen = Seen::nothing();
    seen.mark(received == u64::from(last), "both sends resume");
    seen.mark(refused == 2, "both queues close");
    seen.mark(
        steps == [Close, Take] && scrape_first,
        "peers after refusal",
    );
    seen.mark(
        steps == [Close, Take] && !scrape_first,
        "scrape after refusal",
    );
    seen.mark(cut == 2, "two still held");
    seen.mark(cut == 1 && refused == 1, "one refused then stop");
    Ok(seen)
}

async fn bounded(cap: u8, first: bool, extra: u8, steps: &[Next]) -> Result<Seen, Refusal> {
    tokio::time::timeout(Duration::from_secs(2), check(cap, first, extra, steps))
        .await
        .map_err(|_| Refusal::new("handoff did not finish", format!("{steps:?}")))?
}

#[tokio::test]
async fn closing_one_route_preserves_its_prefix_and_the_other_route() {
    for actions in [[Close, Take], [Take, Cut]] {
        if let Err(why) = bounded(1, false, 1, &actions).await {
            panic!("{actions:?}: {why}");
        }
    }
}

#[test]
#[ignore = "the release job runs generated crawler histories"]
fn every_handoff_to_a_full_route_is_counted_once() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    let cfg = Config::default()
        .name("triage_handoffs")
        .seed(20_261_228)
        .tests(256)
        .no_regressions();
    let inputs = (
        gens::int(1..=2u8),
        gens::bool(),
        gens::int(1..=3u8),
        gens::int(0..STEPS.len()),
    );
    let report = run(&cfg, inputs, |(cap, first, extra, i)| {
        runtime.block_on(bounded(cap, first, extra, STEPS[i]))
    });
    let cases = [
        "both sends resume",
        "both queues close",
        "peers after refusal",
        "scrape after refusal",
        "two still held",
        "one refused then stop",
    ];
    assert_seen(&report, cases.map(|what| (what, 1)));
    assert_eq!((report.tests, report.iterations), (256, 256));
    assert!(!report.stopped_by_budget && report.discarded == 0);
}
