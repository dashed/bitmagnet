//! Two reasons have already been counted when the lookup starts. Only
//! the remaining hash can be charged to what happens during the lookup.
use super::*;
use crate::stage::Reason as _;
use bitmagnet_stage_ledger::Counts;
use tokio::sync::oneshot;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum End {
    Known,
    Unusable,
    Stop,
    Panic,
}

struct Lookup {
    asked: Mutex<Option<oneshot::Sender<Vec<InfoHash>>>>,
    release: Notify,
    end: End,
}

#[async_trait]
impl DhtTorrentTriageLookup for Lookup {
    async fn lookup(
        &self,
        hashes: &[InfoHash],
    ) -> Result<Vec<DhtTorrentTriageRow>, DhtLookupError> {
        self.asked
            .lock()
            .unwrap()
            .take()
            .unwrap()
            .send(hashes.to_vec())
            .unwrap();
        self.release.notified().await;
        match self.end {
            End::Known => Ok(vec![row(
                52,
                FilesStatus::Single,
                None,
                Some(1),
                Some(1),
                1_000,
            )]),
            End::Unusable => Err(DhtLookupError::unusable("no usable row")),
            End::Stop => unreachable!("the lookup stays pending until the stop"),
            End::Panic => panic!("panic during lookup"),
        }
    }

    async fn saved_under_other_hash(
        &self,
        _: &[InfoHash],
    ) -> Result<HashSet<InfoHash>, DhtLookupError> {
        unreachable!("no successful answer is missing a row")
    }
}

async fn check(end: End) {
    // The filter returns only the eligible hash, 52.
    let filter = ScriptFilter::new([Step::Ok(vec![id(52)])]);
    let (asked, question) = oneshot::channel();
    let lookup = Arc::new(Lookup {
        asked: Mutex::new(Some(asked)),
        release: Notify::new(),
        end,
    });
    let (input, receiver) = dht_info_hash_triage_channel(NonZeroUsize::new(3).unwrap());
    let (get_peers, _peers) = dht_get_peers_channel();
    let (scrape, _scrapes) = dht_scrape_channel();
    let (worker, stats) = DhtInfoHashTriageWorker::with_config(
        receiver,
        get_peers,
        scrape,
        filter.clone(),
        lookup.clone(),
        FixedClock::new(1_000),
        config(3),
    );
    for request in [request(51, 1), request(51, 2), request(52, 3)] {
        input.send(request).await.unwrap();
    }
    drop(input);
    let (stop, stopped) = oneshot::channel();
    let task = tokio::spawn(worker.run(crate::stage::test_stage_stop(async move {
        let _ = stopped.await;
    })));

    assert_eq!(
        question.await.unwrap(),
        [id(52)],
        "the lookup receives the eligible hash"
    );
    assert_eq!(filter.calls(), [vec![id(51), id(52)]]);
    assert!(!task.is_finished());
    let mut snapshot = DhtInfoHashTriageStats {
        dequeued: 3,
        batches: 1,
        input_duplicates_dropped: 1,
        filter_calls: 1,
        filter_hashes_returned: 1,
        blocked: 1,
        lookup_calls: 1,
        ..DhtInfoHashTriageStats::default()
    };
    let mut books = Counts {
        taken: 3,
        worked: 2,
        at_work: 1,
        working: 1,
        ..Counts::default()
    };
    books.left[Why::Double.index()] = 1;
    books.left[Why::Blocked.index()] = 1;
    assert_eq!(stats.snapshot(), snapshot);
    assert_eq!(*stats.items.counts(), books);

    if end == End::Stop {
        stop.send(()).unwrap();
    } else {
        lookup.release.notify_one();
    }
    let result = task.await;
    books.working = 0;
    books.at_work = 0;
    books.free = 1;
    books.works_ended = 1;
    match end {
        End::Known | End::Unusable => {
            assert_eq!(result.unwrap(), DhtInfoHashTriageWorkerExit::InputClosed);
            books.worked = 3;
            if end == End::Known {
                snapshot.known = 1;
                books.left[Why::Known.index()] = 1;
            } else {
                snapshot.lookup_failures = 1;
                snapshot.lookup_failure_dropped = 1;
                books.left[Why::LookupFailed.index()] = 1;
            }
        }
        End::Stop => {
            assert_eq!(
                result.unwrap(),
                DhtInfoHashTriageWorkerExit::Shutdown {
                    queued_dropped: 0,
                    batch_dropped: 1,
                }
            );
            snapshot.shutdown_batch_dropped = 1;
            books.dropped = 1;
        }
        End::Panic => {
            let panic = result.unwrap_err().into_panic();
            assert_eq!(panic.downcast_ref(), Some(&"panic during lookup"));
            books.failed = 1;
        }
    }
    let observed = *stats.items.counts();
    assert_eq!(
        observed, books,
        "remaining hash after {end:?} (dropped {}, failed {})",
        observed.dropped, observed.failed
    );
    // Only the ledger has the failed count after a panic.
    assert_eq!(stats.snapshot(), snapshot);
}

#[tokio::test(start_paused = true)]
async fn a_failed_task_accounts_only_for_the_remaining_hash() {
    for end in [End::Known, End::Unusable, End::Stop, End::Panic] {
        tokio::time::timeout(Duration::from_secs(5), check(end))
            .await
            .expect("the lookup and its task finish");
    }
}
