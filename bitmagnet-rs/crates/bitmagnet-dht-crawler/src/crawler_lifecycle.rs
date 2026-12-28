//! Stop before readiness or at any step of a serial run at capacity one.
//! Spock judges the stage work from Ready. Everystate also sees the
//! announcement, the clock during a second input and the actual exit.
use bitmagnet_campaign::everystate::Model;
use std::path::Path;

use super::*;

fn allows(steps: &[Value]) -> Result<(), Refusal> {
    Model {
        name: "crawler-lifecycle",
        module: Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../../docs/dev/rust-rewrite/spec/crawler_lifecycle/Lifecycle.tla"),
        config: "INIT Init\nNEXT Next\nCONSTANT Fault = \"Ordinary\"\nINVARIANT Accounted\nINVARIANT Ordered\n".into(),
        files: Vec::new(),
        hidden: 0,
    }
    .allows(steps)
}

/// The only active occurrence is either at a desk or has ended. Stages
/// are numbered 1 to 6. With no desk, use an item outside the input.
fn observe(c: &Crawler) -> Value {
    let state = c.state();
    let mut desk = 0;
    let mut item = json!(ITEMS);
    for (number, stage) in STAGES.iter().enumerate() {
        for asked in by_name(&state["asks"], stage).as_array().unwrap() {
            assert_eq!(desk, 0, "two questions for one occurrence");
            desk = number + 1;
            item = asked.clone();
        }
    }
    let counts = |field: &str| STAGES.map(|s| by_name(&state[field], s).as_u64().unwrap());
    assert_eq!(counts("sent"), counts("taken"), "one occurrence at a time");
    let lost_at = |field: &str| {
        let n = counts(field);
        assert!(n.iter().sum::<u64>() <= 1, "two losses of one occurrence");
        n.iter().position(|v| *v == 1).map_or(0, |i| i + 1)
    };
    let finished: u64 = state["ended"]
        .as_array()
        .unwrap()
        .iter()
        .map(|p| p[1].as_u64().unwrap())
        .sum();
    let over = c.over.lock().unwrap();
    assert!(
        STAGES[..over.len()]
            .iter()
            .all(|stage| over.contains(stage)),
        "out of order: {over:?}"
    );
    let (trigger, result, left) = match &c.exit {
        None => (c.trigger, "Running", DhtCrawlerUnsaved::default()),
        Some(exit) => {
            let end = exit.as_ref().expect("supervisor");
            let DhtCrawlerPipelineExit::Completed(done) = end else {
                panic!("maintenance entered its run future");
            };
            let (result, left) = match c.snapshot().check_exit(Some(end)) {
                Ok(()) => ("Clean", DhtCrawlerUnsaved::default()),
                Err(left) => ("Failed", left),
            };
            (Some(done.first_trigger), result, left)
        }
    };
    let cause = match trigger {
        None => "None",
        Some(DhtCrawlerPipelineTrigger::ExternalShutdown) => "Signal",
        Some(DhtCrawlerPipelineTrigger::Runtime) => "Network",
        Some(DhtCrawlerPipelineTrigger::Maintenance) => "Maintenance",
        other => panic!("a stage ended early: {other:?}"),
    };
    json!({
        "phase":format!("{:?}", c.lifecycle.observed()), "cause":cause,
        "clock":state["clock_runs"], "budget":c.time_is_up.as_ref().is_some_and(|s| !s.is_closed()),
        "producer":c.maintenance.lock().unwrap().is_some(), "closed":over.len(),
        "later":c.triggers.len()==1, "result":result,
        "report":[left.torrents,left.torrents_unsure,left.scrapes,left.scrapes_unsure],
        "offered":c.offered.len(),"desk":desk,"item":item,"visits":counts("taken"),
        "finished":finished,"lost":lost_at("dropped"),"unsure":lost_at("unsure"),
        "saved":state["saved"], "sources":by_name(&state["ended"], "SourceSaved"),
    })
}

/// A second input can arrive while a database call is still pending. If
/// the network was the trigger, send the signal, otherwise end the network.
fn another(c: &mut Crawler, trigger: usize) {
    let second = if TRIGGERS[trigger] == "Network" {
        "Signal"
    } else {
        "Network"
    };
    c.triggers.remove(second).unwrap().send(()).unwrap();
    c.settle();
}

fn through_stop(
    r: &mut Run,
    events: &mut Vec<Value>,
    point: usize,
    trigger: usize,
    cut: bool,
) -> Result<(), Refusal> {
    // Blocked, known, due for a scrape, new.
    let mut offers = [7, 6, 5, 0].into_iter();
    for _ in 1..point {
        let mut step = if let Some(q) = r.questions().first() {
            r.answer(*q, How::Well)?;
            json!({"action":"Reply"})
        } else {
            let item = offers
                .next()
                .ok_or_else(|| Refusal::new("an occurrence ended early", point))?;
            if !r.take("offer", &json!([item]))? {
                return Err(Refusal::new("the crawler refused an offer", item));
            }
            json!({"action":"Offer","params":[item]})
        };
        step["state"] = observe(&r.crawler);
        events.push(step);
    }
    r.make(Move::Stop(trigger), &BTreeSet::new())?;
    assert!(!r.crawler.offer(1), "the producer still admits hashes");
    events.push(json!({"action":"Stop","params":[TRIGGERS[trigger]],"state":observe(&r.crawler)}));
    if r.crawler.exit.is_none() {
        another(&mut r.crawler, trigger);
        events.push(json!({"action":"Again","state":observe(&r.crawler)}));
        if events.last().unwrap()["state"]["budget"] != true {
            allows(events)?;
            return Err(Refusal::new("the original clock is gone", point));
        }
        let action = if cut {
            r.make(Move::Cut, &BTreeSet::new())?;
            "Cut"
        } else {
            let Some(&q) = r.questions().first() else {
                return Err(Refusal::new("there is no question to answer", point));
            };
            r.answer(q, How::Well)?;
            "Reply"
        };
        events.push(json!({"action":action,"state":observe(&r.crawler)}));
    }
    Ok(())
}

fn exercise(
    models: &Models,
    (point, trigger, cut): (usize, usize, bool),
) -> Result<(Seen, Vec<Value>), Refusal> {
    let (release, ready) = oneshot::channel::<()>();
    let (enter, mut waiting) = oneshot::channel();
    let started = Box::pin(async {
        enter.send(()).unwrap();
        ready.await.is_ok()
    });
    let mut c = Crawler::starting(Run::setup(false, None), started);
    waiting
        .try_recv()
        .expect("the supervisor is awaiting readiness");
    let mut events = vec![json!({"state":observe(&c)})];
    if point == 0 {
        assert!(c.attempt("stop", &[json!(TRIGGERS[trigger])]));
        assert!(!c.offer(1), "the producer still admits hashes");
        events.push(json!({"action":"Stop","params":[TRIGGERS[trigger]],"state":observe(&c)}));
        allows(&events)?;
    } else {
        release.send(()).unwrap();
        c.settle();
        events.push(json!({"action":"Ready","state":observe(&c)}));
        let mut r = Run::from_ready(c);
        through_stop(&mut r, &mut events, point, trigger, cut)?;
        allows(&events)?;
        // Do not let finish supply an extra response to a stalled run.
        if r.crawler.exit.is_none() {
            return Err(Refusal::new("unfinished drain", json!(events)));
        }
        r.finish()?;
        models.check(r)?;
    }
    let end = &events.last().unwrap()["state"];
    if end["phase"] != "Stopped" {
        return Err(Refusal::new("the supervisor did not stop", end));
    }
    let mut seen = Seen::nothing();
    seen.mark(
        events[1]["state"]["phase"] == "Stopped" && end["offered"] == 0 && end["closed"] == 6,
        "stop before ready",
    );
    seen.mark(end["result"] == "Clean", "clean signal");
    seen.mark(
        end["cause"] != "Signal" && end["result"] == "Failed",
        "internal trigger",
    );
    seen.mark(
        end["visits"] == json!([4, 1, 1, 1, 2, 2]) && end["sources"] == 2,
        "all six stages",
    );
    seen.mark(end["lost"] == 1, "interrupted lookup");
    seen.mark(end["report"][1] == 1, "uncertain torrent");
    seen.mark(end["report"][3] == 1, "uncertain source");
    seen.mark(
        end["later"] == true && end["result"] == "Clean",
        "signal survives another input",
    );
    Ok((seen, events))
}

#[test]
#[ignore = "the release job runs generated crawler histories with Spock and Everystate"]
fn every_stop_from_startup_to_the_last_source_keeps_its_deadline() {
    let models = Models::open();
    let inputs = (gens::int(0..=15usize), gens::int(0..=2usize), gens::bool());
    let report = bitmagnet_campaign::run(&config("crawler_lifecycle", 96), inputs, |plan| {
        exercise(&models, plan).map(|(seen, _)| seen)
    });
    let required = [
        "stop before ready",
        "clean signal",
        "internal trigger",
        "all six stages",
        "interrupted lookup",
        "uncertain torrent",
        "uncertain source",
        "signal survives another input",
    ];
    assert_seen(&report, required.map(|what| (what, 1)));
    assert_eq!((report.tests, report.iterations), (96, 96));
    assert!(!report.stopped_by_budget && report.discarded == 0);

    let (_, mut trace) = exercise(&models, (12, 0, true)).expect("a held torrent save");
    assert_eq!(trace[14]["action"], "Again");
    trace[14]["state"]["budget"] = json!(false);
    let why = allows(&trace).expect_err("the network cannot replace a running clock");
    assert_eq!(why.reason(), "the model refuses Again", "{why}");
    assert!(why.shown().contains("line 15 (observation"), "{why}");
    assert!(
        why.shown()
            .contains("budget is true in the spec, false in the trace"),
        "{why}"
    );
}
