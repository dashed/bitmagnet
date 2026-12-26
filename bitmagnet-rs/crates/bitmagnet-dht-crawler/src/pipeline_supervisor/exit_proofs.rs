//! The frame gets the pipeline's answer, or none if the task was dropped or panicked.
//! The course proves the clean flag. Here both values are possible, independently of
//! the final counts. A write abandoned at shutdown stays uncertain even after a clean stop.

use super::*;

fn total(a: u64, b: u64, c: u64, d: u64) -> u128 {
    let count = u128::from(a) + u128::from(b) + u128::from(c) + u128::from(d);
    count.min(u128::from(u64::MAX))
}

#[kani::proof]
fn a_clean_exit_requires_a_complete_drain() {
    let [a, b, c, d, torrents_unsure, e, f, g, h, scrapes_unsure]: [u64; 10] = kani::any();
    let mut last = DhtCrawlerPipelineDownstreamObservabilitySnapshot::default();
    last.request_meta_info.persist_closed_dropped = a;
    last.request_meta_info.shutdown_persist_requests_dropped = b;
    last.persist_torrent.shutdown_queued_dropped = c;
    last.persist_torrent.shutdown_preplan_dropped = d;
    last.persist_torrent.shutdown_write_abandoned = torrents_unsure;
    last.scrape.persist_source_closed_dropped = e;
    last.scrape.shutdown_persist_source_dropped = f;
    last.persist_source.shutdown_queued_dropped = g;
    last.persist_source.shutdown_batch_dropped = h;
    last.persist_source.shutdown_write_abandoned = scrapes_unsure;

    let (returned, clean): (bool, bool) = kani::any();
    let exit = DhtCrawlerPipelineExit::ShutdownBeforeStart {
        runtime: Ok(DhtRuntimeExit::Shutdown),
        is_clean: clean,
    };
    let verdict = last.check_exit(returned.then_some(&exit));

    let torrents = total(a, b, c, d);
    let scrapes = total(e, f, g, h);
    let complete = torrents == 0 && scrapes == 0 && torrents_unsure == 0 && scrapes_unsure == 0;
    assert!(
        verdict.is_ok() == (returned && clean && complete),
        "only a complete drain succeeds"
    );
    if let Err(left) = verdict {
        assert!(
            u128::from(left.torrents) == torrents,
            "count every dropped torrent"
        );
        assert!(
            u128::from(left.scrapes) == scrapes,
            "count every dropped scrape"
        );
        assert!(
            left.torrents_unsure == torrents_unsure,
            "keep uncertain torrents separate"
        );
        assert!(
            left.scrapes_unsure == scrapes_unsure,
            "keep uncertain scrapes separate"
        );
    }

    kani::cover!(verdict.is_ok(), "an external stop with nothing lost");
    kani::cover!(!returned && complete, "a missing exit");
    kani::cover!(
        returned && !clean && complete,
        "a failure without outstanding writes"
    );
    kani::cover!(
        returned
            && clean
            && torrents_unsure != 0
            && scrapes_unsure == 0
            && torrents == 0
            && scrapes == 0,
        "only an uncertain torrent"
    );
    kani::cover!(
        returned
            && clean
            && scrapes_unsure != 0
            && torrents_unsure == 0
            && torrents == 0
            && scrapes == 0,
        "only an uncertain scrape"
    );
    kani::cover!(a == u64::MAX && b > 0, "more drops than the count can hold");
}
