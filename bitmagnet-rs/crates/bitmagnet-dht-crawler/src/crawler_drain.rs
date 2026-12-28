//! Interrupt a split torrent save while the source writer also has a batch.
//! Spock follows the six hashes. The chart follows the two outstanding writes,
//! both queues behind them and the verdict the application gets at the end.

use bitmagnet_campaign::everystate::Model;
use std::path::Path;

use super::*;

/// Offer six hashes in pairs. A node gives counts for the first two saved
/// torrents and for hash 5, a rescrape. Leave the other writers unanswered.
fn fill() -> Result<Run, Refusal> {
    let mut run = Run::new(true, None);
    for first in [0, 2, 4] {
        for _ in 0..2 {
            if !run.offer_the_next()? {
                return Err(Refusal::new("an empty input refuses a hash", first));
            }
        }
        let mut answer = |stage, item| run.answer(Question { stage, item }, How::Well);
        answer("Triage", first)?;
        for item in first..first + 2 {
            if item == 5 {
                answer("Scrape", item)?;
            } else {
                answer("GetPeers", item)?;
                answer("MetaInfo", item)?;
            }
        }
        if first == 0 {
            answer("SaveTorrent", 0)?;
            answer("Scrape", 0)?;
            answer("Scrape", 1)?;
        }
    }
    Ok(run)
}

/// Read the actual desks and completed tasks. A writer can be answering
/// about a single torrent while its other half is still in doubt.
fn observe(c: &Crawler) -> Value {
    let last = c.snapshot();
    let t = last.persist_torrent;
    let s = last.persist_source;
    let (exit, left) = match &c.exit {
        None => ("Running", DhtCrawlerUnsaved::default()),
        Some(outcome) => match last.check_exit(Some(outcome.as_ref().expect("supervisor"))) {
            Ok(()) => ("Clean", DhtCrawlerUnsaved::default()),
            Err(left) => ("Failed", left),
        },
    };
    let trigger = match c.trigger {
        None => "None",
        Some(DhtCrawlerPipelineTrigger::ExternalShutdown) => "Signal",
        Some(DhtCrawlerPipelineTrigger::Runtime) => "Network",
        Some(DhtCrawlerPipelineTrigger::Maintenance) => "Maintenance",
        other => panic!("a stage ended early: {other:?}"),
    };
    json!({
        "split": t.writer_halvings == 1, "trigger": trigger,
        "saved": t.projected_persisted, "unheard": t.writer_outcome_unknown_projected,
        "sources": s.sources_persisted, "cut": c.is_cut_off,
        "torrentAsk": c.torrents_asked_about(),
        "sourceAsk": c.database.source_writes.desk.asked().concat().len(),
        "over": c.over.lock().unwrap().len(), "timeRuns": c.clock_runs.load(Ordering::Relaxed),
        "exit": exit,
        "torrentsLost": left.torrents, "torrentsUnsure": left.torrents_unsure,
        "scrapesLost": left.scrapes, "scrapesUnsure": left.scrapes_unsure
    })
}

fn chart(steps: &[Value]) -> Result<(), Refusal> {
    Model {
        name: "crawler-drain",
        module: Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../../docs/dev/rust-rewrite/spec/crawler_drain/Drain.tla"),
        config: "INIT Init\nNEXT Next\nCONSTANT Fault = \"Ordinary\"\nINVARIANT Accounted\n".into(),
        files: Vec::new(),
        hidden: 0,
    }
    .allows(steps)
}

// The source pair can finish before, during or after the three torrent
// answers. Hash 5 waits for the last torrent to close the route to scrape.
fn drain(
    models: &Models,
    (trigger, source_at, answers, refused): (usize, usize, usize, u8),
) -> Result<(Seen, Vec<Value>), Refusal> {
    let mut run = fill()?;
    let mut trace = vec![json!({"state": observe(&run.crawler)})];
    run.answer(
        Question {
            stage: "SaveTorrent",
            item: 2,
        },
        How::Otherwise,
    )?;
    trace.push(json!({"action": "LoseReply", "state": observe(&run.crawler)}));
    run.make(Move::Stop(trigger), &BTreeSet::new())?;
    trace.push(
        json!({"action": "Stop", "params": [TRIGGERS[trigger]], "state": observe(&run.crawler)}),
    );

    let mut order = vec![2, 3, 4, 5];
    order.insert(source_at, 0);
    for item in order.into_iter().take(answers) {
        let mut event = if item == 0 || item == 5 {
            run.answer(
                Question {
                    stage: "SaveSource",
                    item,
                },
                How::Well,
            )?;
            json!({"action":"Source"})
        } else {
            let ok = refused & (1 << (item - 2)) == 0;
            let how = if ok { How::Well } else { How::Badly };
            run.answer(
                Question {
                    stage: "SaveTorrent",
                    item,
                },
                how,
            )?;
            json!({"action":"Torrent", "params":[ok]})
        };
        event["state"] = observe(&run.crawler);
        trace.push(event);
    }
    if answers < 5 {
        run.make(Move::Cut, &BTreeSet::new())?;
        trace.push(json!({"action":"Cut", "state":observe(&run.crawler)}));
    }
    // A matching prefix does not count. The driver must not supply a
    // further database reply in finish to make the stop succeed.
    if run.crawler.exit.is_none() {
        return Err(Refusal::new("the two writers did not finish", json!(trace)));
    }
    let end = &trace.last().unwrap()["state"];
    let mut seen = Seen::nothing();
    seen.mark(end["exit"] == "Clean", "clean signal");
    seen.mark(
        end["exit"] == "Failed" && end["cut"] == false,
        "internal drain",
    );
    seen.mark(
        end["torrentsUnsure"] == 2 && end["scrapesUnsure"] == 2,
        "both pairs in doubt",
    );
    seen.mark(end["scrapesUnsure"] == 1, "last source in doubt");
    seen.mark(end["unheard"] == 1, "one final unknown");
    seen.mark(
        run.crawler
            .snapshot()
            .persist_torrent
            .shutdown_scrape_abandoned
            == 1,
        "saved half awaiting scrape",
    );
    run.finish()?;
    models.check(run)?;
    chart(&trace)?;
    Ok((seen, trace))
}

#[test]
#[ignore = "the release job runs generated crawler histories with Everystate"]
fn each_writer_accounts_for_its_batch_and_queue_at_a_stop() {
    let models = Models::open();
    let inputs = (
        gens::int(0..=2usize),
        gens::int(0..=3usize),
        gens::int(0..=5usize),
        gens::int(0..=3u8),
    );
    let report = bitmagnet_campaign::run(&config("crawler_drain", 96), inputs, |plan| {
        drain(&models, plan).map(|(seen, _)| seen)
    });
    let cases = [
        "clean signal",
        "internal drain",
        "both pairs in doubt",
        "last source in doubt",
        "one final unknown",
        "saved half awaiting scrape",
    ];
    assert_seen(&report, cases.map(|what| (what, 1)));
    assert_eq!((report.tests, report.iterations), (96, 96));
    assert!(!report.stopped_by_budget && report.discarded == 0);

    // Keep the total but call a torrent in flight a definite drop.
    let (_, mut trace) = drain(&models, (0, 0, 0, 0)).expect("cut before either reply");
    assert_eq!(trace.len(), 4);
    trace[3]["state"]["torrentsLost"] = json!(2);
    trace[3]["state"]["torrentsUnsure"] = json!(1);
    let why = chart(&trace).expect_err("the current try is not the whole batch");
    assert_eq!(why.reason(), "the model refuses Cut", "{why}");
    assert!(why.shown().contains("line 4 (observation"), "{why}");
}
