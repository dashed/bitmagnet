//! Between a worker's typed result and the event the supervisor hears.
//! Gate the replies independently of scheduling. All siblings drain normally,
//! so another failed stage cannot hide a missed failure.
use std::time::Duration;

use tokio::sync::oneshot;
use tokio::time::timeout;

use super::*;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum End {
    Closed,
    Shutdown(usize),
    Panicked,
    Cancelled,
}

// Each stage has its own exit type. Supply a typed result and read it back
// independently from the corresponding field after all the joins.
macro_rules! children {
    ($($stage:ident, $field:ident, $ty:ident { $($zero:ident),+ });+ $(;)?) => {
        const STAGES: [DhtCrawlerPipelineDownstreamChild; 6] = [
            $(DhtCrawlerPipelineDownstreamChild::$stage),+
        ];

        fn output(stage: DhtCrawlerPipelineDownstreamChild, end: End) -> TaskOutput {
            match stage {
                $(DhtCrawlerPipelineDownstreamChild::$stage => TaskOutput::$stage(match end {
                    End::Closed => $ty::InputClosed,
                    End::Shutdown(queued_dropped) => $ty::Shutdown { queued_dropped, $($zero: 0),+ },
                    End::Panicked => panic!("a failed child"),
                    End::Cancelled => unreachable!("aborted before release"),
                })),+
            }
        }

        fn retained(ends: DhtCrawlerPipelineDownstreamExits, failed: Option<Id>) -> [End; 6] {
            [$(match ends.$field {
                Ok($ty::InputClosed) => End::Closed,
                Ok($ty::Shutdown { queued_dropped, $($zero: 0),+ }) => End::Shutdown(queued_dropped),
                Ok(remaining) => panic!("unexpected losses: {remaining:?}"),
                Err(error) => {
                    assert_eq!(Some(error.id()), failed);
                    if error.is_cancelled() {
                        End::Cancelled
                    } else {
                        assert_eq!(error.into_panic().downcast_ref::<&str>(), Some(&"a failed child"));
                        End::Panicked
                    }
                }
            }),+]
        }
    };
}

children! {
    Triage, triage, DhtInfoHashTriageWorkerExit { batch_dropped };
    GetPeers, get_peers, DhtGetPeersWorkerExit {
        tasks_cancelled, recursive_nodes_dropped, meta_info_requests_dropped
    };
    RequestMetaInfo, request_meta_info, DhtRequestMetaInfoWorkerExit {
        tasks_cancelled, peer_occurrences_dropped, request_attempts_cancelled,
        block_calls_cancelled, persist_requests_dropped
    };
    PersistTorrent, persist_torrent, DhtPersistTorrentWorkerExit {
        preplan_dropped, write_abandoned, scrape_abandoned
    };
    Scrape, scrape, DhtScrapeWorkerExit {
        tasks_cancelled, recursive_nodes_dropped, persist_source_requests_dropped
    };
    PersistSource, persist_source, DhtPersistSourceWorkerExit { batch_dropped, write_abandoned };
}

async fn check(first: usize, chosen: DhtCrawlerPipelineDownstreamChild, outcome: End) {
    let mut tasks = Tasks::new();
    let mut course = Course::new();
    let mut gates = STAGES.map(|stage| {
        let (send, receive) = oneshot::channel();
        let task = tasks.spawn(Part::Stage(stage), async move {
            output(stage, receive.await.unwrap())
        });
        (stage, send, task)
    });
    let _ = tasks.spawn(Part::Maintenance, async {
        TaskOutput::Maintenance(DhtCrawlerMaintenanceSupervisorExit::ShutdownBeforeStart)
    });
    assert!(course.after(Happened::StopAsked).begin);
    assert!(course.after(tasks.end().await).close_first_queue);
    let mut failed = None;
    let supplied = |stage| {
        if stage == chosen {
            outcome
        } else {
            End::Closed
        }
    };
    gates.rotate_left(first);
    for (i, (stage, send, task)) in gates.into_iter().enumerate() {
        let end = supplied(stage);
        let cut = matches!(end, End::Shutdown(_));
        if cut {
            assert!(course.after(Happened::TimeIsUp).stop_stages);
        }
        if end == End::Cancelled {
            task.abort();
        } else {
            send.send(end).unwrap();
        }
        let event = tasks.end().await;
        let badly = end != End::Closed;
        if badly {
            failed = Some(task.id());
        }
        assert_eq!(
            event,
            Happened::Ended {
                part: Part::Stage(stage),
                badly
            },
            "wrong join for {stage:?} {end:?}"
        );
        let orders = course.after(event);
        let last = i + 1 == STAGES.len();
        assert_eq!(orders.stop_stages, badly && !cut && !last);
        assert_eq!(orders.stop_runtime, last);
        assert!(!course.is_over());
    }

    let (maintenance, results) = tasks.ended.finish();
    assert!(maintenance.unwrap().is_clean_shutdown());
    let saved = retained(results, failed);
    assert_eq!(saved, STAGES.map(supplied), "the joined results changed");
    let _ = course.after(Happened::RuntimeEnded { badly: false });
    assert!(course.is_over());
    assert_eq!(
        course.trigger(),
        Some(DhtCrawlerPipelineTrigger::ExternalShutdown)
    );
    assert_eq!(
        course.is_clean(),
        outcome == End::Closed,
        "the only bad join"
    );
}

#[tokio::test(start_paused = true)]
async fn every_stage_keeps_its_own_exit() {
    timeout(Duration::from_secs(5), async {
        for (first, head) in STAGES.into_iter().enumerate() {
            check(first, head, End::Closed).await;
            for end in [
                End::Shutdown(0),
                End::Shutdown(1),
                End::Panicked,
                End::Cancelled,
            ] {
                for stage in STAGES {
                    check(first, stage, end).await;
                }
            }
        }
    })
    .await
    .expect("every child joins");
}
