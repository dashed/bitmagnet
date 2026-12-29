//! One already polled request. No second item can make up for a missing ending.
use super::*;
use bitmagnet_stage_ledger::Counts;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum End {
    Silent,
    Stopped,
    Panicked,
}

fn asking(end: End) -> Crawler {
    let mut setup = Setup::parse("items=1 queue=1 inflight=1 batch=1 peers=1");
    if end == End::Panicked {
        setup.bug = Some("get-peers-panics".to_owned());
    }
    let mut c = Crawler::start(setup);
    c.takes("offer", json!([0]));
    c.takes("looked_up", json!([true]));
    assert_eq!(c.get_peers.asked(), [(0, address(1_000))]);
    assert_eq!(
        c.stats.get_peers.item_counts(),
        Counts {
            taken: 1,
            at_work: 1,
            working: 1,
            ..Counts::default()
        }
    );
    assert!(c.exit.is_none());
    c
}

fn check_item(c: &Crawler, end: End) {
    let (worked, gave_up, failed) = match end {
        End::Silent => (1, 0, 0),
        End::Stopped => (0, 1, 0),
        End::Panicked => (0, 0, 1),
    };
    let counts = c.stats.get_peers.item_counts();
    assert_eq!(
        (counts.worked, counts.gave_up, counts.failed),
        (worked, gave_up, failed),
        "the running question ended {end:?}"
    );
    assert_eq!(c.stats.get_peers.endings(), (worked, 0, 0));
    assert_eq!(counts.left.iter().sum::<u64>(), worked);
    assert_eq!(
        counts,
        Counts {
            taken: 1,
            free: 1,
            works_ended: 1,
            worked,
            gave_up,
            failed,
            left: counts.left,
            ..Counts::default()
        }
    );
    assert_eq!(
        c.snapshot().get_peers,
        DhtGetPeersWorkerStats {
            dequeued: 1,
            queries_started: 1,
            tasks_completed: worked,
            queries_failed: worked,
            drop_addr_commands: worked,
            queries_stopped: gave_up,
            ..DhtGetPeersWorkerStats::default()
        },
        "reported question ending {end:?}"
    );
    let state = c.state();
    assert_eq!(by_name(&state["ended"], "NoNode"), worked);
    assert_eq!(by_name(&state["dropped"], "GetPeers"), gave_up);
    assert!(c.get_peers.asked().is_empty());
    assert_eq!(c.places().map(|p| p.works_ended), [1, 1, 0, 0, 0, 0]);
    assert!(c.places().iter().all(|p| p.free == 1 && p.in_queue == 0));
}

#[test]
fn one_active_question_has_one_ending() {
    let panic = DhtCrawlerPipelineTrigger::Downstream(Stage::GetPeers);
    for end in [End::Silent, End::Stopped, End::Panicked] {
        let mut c = asking(end);
        if end == End::Panicked {
            c.trigger = Some(panic); // What the driver expects the supervisor to report.
        }
        if end != End::Stopped {
            c.takes("no_answer", json!(["GetPeers", 0]));
        }
        if end != End::Panicked {
            c.takes("stop", json!(["Signal"]));
        }
        check_item(&c, end);
        let exit = c.exit.take().expect("drained").expect("supervisor");
        let answer = c.snapshot().check_exit(Some(&exit));
        let DhtCrawlerPipelineExit::Completed(done) = exit else {
            panic!("the crawler had started")
        };
        let joins = done.downstream;
        assert!(joins.triage.is_ok() && joins.request_meta_info.is_ok());
        assert!(
            joins.persist_torrent.is_ok() && joins.scrape.is_ok() && joins.persist_source.is_ok()
        );
        if end == End::Panicked {
            assert_eq!(answer, Err(DhtCrawlerUnsaved::default()));
            assert_eq!(done.first_trigger, panic);
            let cause = joins.get_peers.unwrap_err().into_panic();
            assert_eq!(cause.downcast_ref(), Some(&"on purpose"));
        } else {
            assert_eq!(answer, Ok(()));
            assert_eq!(
                done.first_trigger,
                DhtCrawlerPipelineTrigger::ExternalShutdown
            );
            assert!(matches!(
                joins.get_peers,
                Ok(DhtGetPeersWorkerExit::InputClosed)
            ));
        }
    }
}
