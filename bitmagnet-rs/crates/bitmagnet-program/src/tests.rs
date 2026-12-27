//! What the model leaves out: a real runtime with threads, panics, and the numbers of the limit.

#![expect(
    clippy::disallowed_types,
    reason = "the frame gets the listener itself"
)]

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;
use std::time::{Duration, Instant};

use axum::routing::get;

use super::*;
use crate::frame::Ears;
use crate::http::HttpEnd;
use crate::order::WorkEnd;
use crate::stop::Reason;
use bitmagnet_common::signals::Signal;

/// Much longer than a test may take.
const LONG: Duration = Duration::from_secs(60);
const UNHURRIED: StopLimit = StopLimit::Whole(LONG);
const WITHIN_1: StopLimit = StopLimit::Whole(Duration::from_secs(1));
const WITHIN_20: StopLimit = StopLimit::Whole(Duration::from_secs(20));

#[test]
fn a_stop_shares_out_its_whole_limit() {
    let seconds = |limit| {
        let times = Times::new(Duration::ZERO, StopLimit::Whole(limit));
        [times.finish, times.count, times.last, times.http].map(|time| time.as_secs_f64())
    };
    assert_eq!(
        seconds(Duration::from_secs(20)),
        [15.0, 2.5, 2.5, 1.25],
        "the limit of both DHT programs, unless somebody sets another"
    );
    assert_eq!(seconds(Duration::from_secs(300)), [295.0, 2.5, 2.5, 1.25]);
    assert_eq!(seconds(Duration::from_secs(10)), [7.5, 1.25, 1.25, 0.625]);
    assert_eq!(
        seconds(Duration::from_secs(1)),
        [0.75, 0.125, 0.125, 0.0625]
    );
    assert_eq!(seconds(Duration::ZERO), [0.0; 4]);

    let most = Times::new(Duration::MAX, StopLimit::Whole(Duration::MAX));
    let now = tokio::time::Instant::now();
    let _none_of_this_overflows = now + most.start + most.finish + most.count + most.last;
}

#[test]
fn work_can_have_a_time_of_its_own_for_a_stop() {
    let of_the_work = |time| {
        let times = Times::new(Duration::ZERO, StopLimit::OfTheWork(time));
        [times.finish, times.count, times.last, times.http].map(|time| time.as_secs_f64())
    };
    for seconds in [0_u32, 1, 8, 20, 3_600] {
        let finish = f64::from(seconds);
        let time = Duration::from_secs(seconds.into());
        assert_eq!(of_the_work(time), [finish, 2.5, 2.5, 1.25]);
    }
    assert_eq!(of_the_work(Duration::MAX), [86_400.0, 2.5, 2.5, 1.25]);
}

#[test]
fn a_program_whose_requests_outlast_its_stop_does_not_start() {
    let limit = Duration::from_secs(22);
    let run = |stop| {
        run_with(Duration::from_secs(1), stop, async move |_| {
            Ok(Work::http_only(Router::new(), limit))
        })
    };
    let of_the_work = |seconds| StopLimit::OfTheWork(Duration::from_secs(seconds));
    let whole = |seconds| StopLimit::Whole(Duration::from_secs(seconds));
    for fits in [StopLimit::for_requests_within(limit), whole(28)] {
        let report = run(fits);
        assert!(report.is_clean(), "{report:?}");
    }
    for too_short in [of_the_work(22), whole(27)] {
        assert_eq!(run(too_short).reason, Reason::StartFailed);
    }
}

#[tokio::test(start_paused = true)]
async fn streaming_requests_hear_both_notices_of_the_same_stop() {
    assert!(Start::default().shutdown().is_none());
    let stop = Stop::new(Times::new(LONG, WITHIN_20));
    let start = Start {
        stop: Some(stop.clone()),
        ..Start::default()
    };
    let (asked, up) = start.shutdown().expect("a running program");
    tokio::pin!(asked, up);
    let tick = Duration::from_millis(1);
    assert!(tokio::time::timeout(tick, &mut asked).await.is_err());
    assert!(tokio::time::timeout(tick, &mut up).await.is_err());
    stop.hear(Signal::Terminate);
    tokio::time::timeout(tick, &mut asked)
        .await
        .expect("the first signal ends intake");
    assert!(tokio::time::timeout(tick, &mut up).await.is_err());
    stop.hear(Signal::Terminate);
    tokio::time::timeout(tick, &mut up)
        .await
        .expect("the second signal ends the grace period");
}

#[test]
fn a_long_stop_needs_a_longer_grace_period_than_kubernetes_gives() {
    let needs = |stop| Times::new(LONG, stop).grace_period();
    let whole = |millis| StopLimit::Whole(Duration::from_millis(millis));
    assert_eq!(needs(whole(28_000)), None);
    assert_eq!(needs(whole(28_001)), Some(31));
    let requests = |seconds| StopLimit::for_requests_within(Duration::from_secs(seconds));
    assert_eq!(needs(requests(22)), None);
    assert_eq!(needs(requests(30)), Some(38));
    assert_eq!(needs(StopLimit::Whole(Duration::MAX)), Some(86_402));
}

#[test]
fn a_second_signal_can_only_shorten_the_time_to_finish() {
    let times = Times::new(Duration::ZERO, WITHIN_20);
    let after = |hurried: Option<u64>| {
        times
            .finish_ends_after(hurried.map(Duration::from_secs))
            .as_secs()
    };
    assert_eq!(after(None), 15);
    assert_eq!(after(Some(0)), 0);
    assert_eq!(after(Some(14)), 14);
    assert_eq!(after(Some(15)), 15);
    assert_eq!(after(Some(16)), 15);
}

#[tokio::test(start_paused = true)]
async fn whoever_begins_a_stop_gets_its_one_clock() {
    let stop = Stop::new(Times::new(LONG, WITHIN_20));
    let began = tokio::time::Instant::now();
    let first = stop.begin("a part has ended");
    tokio::time::sleep(Duration::from_secs(5)).await;
    // A clock that nobody has started would never come to its end.
    tokio::time::timeout(LONG, stop.begin("another part has ended"))
        .await
        .expect("its time comes");
    assert_eq!(began.elapsed(), Duration::from_secs(15));
    first.await;
    assert_eq!(began.elapsed(), Duration::from_secs(15));
    assert_eq!(stop.reason(), Some(Reason::Asked("a part has ended")));
}

/// Hears one signal once `at` is over, and then nothing.
struct Once(Option<Duration>);

impl Ears for Once {
    async fn next(&mut self) -> Signal {
        match self.0.take() {
            Some(at) => tokio::time::sleep(at).await,
            None => std::future::pending().await,
        }
        Signal::Terminate
    }
}

/// On a runtime with threads and with the real clock.
fn run_with<F>(signal_after: Duration, stop: StopLimit, start: F) -> Report
where
    F: AsyncFnOnce(&mut Start) -> anyhow::Result<Work>,
{
    run_on(an_address(), signal_after, stop, start)
}

fn an_address() -> std::net::TcpListener {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    listener
}

fn run_on<F>(
    listener: std::net::TcpListener,
    signal_after: Duration,
    stop: StopLimit,
    start: F,
) -> Report
where
    F: AsyncFnOnce(&mut Start) -> anyhow::Result<Work>,
{
    let runtime = ImpatientRuntime::new().unwrap();
    runtime.get().block_on(async {
        let listener = TcpListener::from_std(listener).unwrap();
        let outside = Outside {
            name: "a program",
            signals: Once(Some(signal_after)),
            http: Some(Connections::new("http", listener)),
            metrics: None,
            measures: Measures::default(),
        };
        let stop = Stop::new(Times::new(LONG, stop));
        tokio::time::timeout(LONG, frame::run(stop, outside, start))
            .await
            .expect("the program ends")
    })
}

fn waits_for_its_stop() -> Work {
    Work::new(
        Router::new(),
        |stop| async move { stop.asked().await },
        |_| Ok(()),
    )
}

#[tokio::test(start_paused = true)]
async fn the_frame_closes_only_the_resource_it_acquired() {
    #[derive(Clone, Copy)]
    enum Case {
        NoPool,
        LaterFailure,
        SignalDuringStart,
        Running,
    }

    for case in [
        Case::NoPool,
        Case::LaterFailure,
        Case::SignalDuringStart,
        Case::Running,
    ] {
        let pool = Arc::new(());
        let handle = Arc::clone(&pool);
        let (closed, observed) = mpsc::channel();
        let outside = Outside {
            name: "a program",
            signals: Once(Some(Duration::from_secs(1))),
            http: None,
            metrics: None,
            measures: Measures::default(),
        };
        let report = frame::run(
            Stop::new(Times::new(LONG, UNHURRIED)),
            outside,
            async move |start| {
                let opened = match case {
                    Case::NoPool => Err(anyhow::anyhow!("no pool")),
                    _ => Ok(handle),
                };
                let acquired = start.register_acquired("pool", opened, |pool| async move {
                    closed.send(pool).unwrap();
                });
                if matches!(case, Case::NoPool) {
                    assert!(
                        start.closers.is_empty(),
                        "no closer after a failed acquisition"
                    );
                } else {
                    assert!(
                        !start.closers.is_empty(),
                        "an acquired resource needs a closer"
                    );
                    assert!(
                        start.closers.len() <= 1,
                        "an acquired resource gets just one closer"
                    );
                }
                let _pool = acquired?;
                match case {
                    Case::NoPool => panic!("a failed acquisition was accepted"),
                    Case::LaterFailure => anyhow::bail!("a later part could not start"),
                    Case::SignalDuringStart => std::future::pending().await,
                    Case::Running => Ok(waits_for_its_stop()),
                }
            },
        )
        .await;

        assert!(report.not_closed.is_empty(), "{report:?}");
        let external = Reason::Signal(Signal::Terminate);
        let expected = match case {
            Case::NoPool | Case::LaterFailure => (Reason::StartFailed, WorkEnd::NeverBegan, false),
            Case::SignalDuringStart => (external, WorkEnd::NeverBegan, true),
            Case::Running => (external, WorkEnd::Ended, true),
        };
        assert_eq!((report.reason, report.work, report.is_clean()), expected);
        if !matches!(case, Case::NoPool) {
            assert!(Arc::ptr_eq(
                &observed.try_recv().expect("the pool was closed"),
                &pool
            ));
        }
        assert!(observed.try_recv().is_err(), "no other resource was closed");
    }
}

#[test]
fn a_program_without_metrics_ends_well() {
    let report = run_with(Duration::ZERO, UNHURRIED, async |start| {
        start.close_at_the_end("nothing", async {});
        Ok(waits_for_its_stop())
    });
    assert!(report.is_clean(), "{report:?}");
}

/// Nobody can interrupt this. The program ends all the same, and closes nothing that the work may
/// still use.
#[test]
fn work_that_blocks_its_thread_does_not_keep_the_program() {
    let (release, released) = mpsc::channel::<()>();
    let closed = Arc::new(AtomicBool::new(false));
    let closes = Arc::clone(&closed);
    let began = Instant::now();
    let report = run_with(Duration::from_millis(50), WITHIN_1, async move |start| {
        start.close_at_the_end("what the work uses", async move {
            closes.store(true, Ordering::Relaxed);
        });
        Ok(Work::new(
            Router::new(),
            move |_stop| async move {
                let _ = released.recv();
            },
            |exit| {
                assert!(exit.is_none(), "it has not ended");
                Ok(())
            },
        ))
    });
    let took = began.elapsed();
    drop(release);
    assert!(!report.work_is_gone, "{report:?}");
    assert_eq!(report.not_closed, ["what the work uses"]);
    assert!(!closed.load(Ordering::Relaxed));
    assert!(!report.is_clean());
    assert!(took >= Duration::from_secs(1), "{took:?}");
    assert!(took < Duration::from_secs(20), "{took:?}");
}

#[test]
fn a_start_that_waits_for_a_blocked_thread_is_given_up() {
    let (release, released) = mpsc::channel::<()>();
    let report = run_with(Duration::from_millis(50), UNHURRIED, async move |_| {
        tokio::task::spawn_blocking(move || released.recv())
            .await?
            .ok();
        anyhow::bail!("nobody gets here")
    });
    drop(release);
    assert!(matches!(report.work, WorkEnd::NeverBegan), "{report:?}");
    assert_eq!(report.reason, Reason::Signal(Signal::Terminate));
    assert!(report.is_clean());
}

#[test]
fn a_panic_of_the_work_ends_the_program_and_closes_the_rest() {
    let closed = Arc::new(AtomicBool::new(false));
    let closes = Arc::clone(&closed);
    let report = run_with(LONG, UNHURRIED, async move |start| {
        start.close_at_the_end("the rest", async move {
            closes.store(true, Ordering::Relaxed);
        });
        Ok(Work::new(
            Router::new(),
            |_stop| async { panic!("on purpose") },
            |_: Option<&()>| Ok(()),
        ))
    });
    assert!(matches!(report.work, WorkEnd::Panicked), "{report:?}");
    assert_eq!(report.reason, Reason::WorkEnded);
    assert_eq!(report.http, HttpEnd::Closed);
    assert!(closed.load(Ordering::Relaxed));
    assert!(!report.is_clean());
}

/// The connection stays open for as long as the result lives.
fn asks_for(address: SocketAddr, path: &str) -> std::net::TcpStream {
    let mut client = std::net::TcpStream::connect(address).unwrap();
    write!(client, "GET {path} HTTP/1.1\r\nhost: a program\r\n\r\n").unwrap();
    client
}

async fn panics() {
    panic!("on purpose")
}

/// No handler is left then, so nobody uses what the closers close.
#[test]
fn a_panic_of_a_handler_ends_the_program_and_closes_the_rest() {
    let listener = an_address();
    let address = listener.local_addr().unwrap();
    let closed = Arc::new(AtomicBool::new(false));
    let closes = Arc::clone(&closed);
    let report = run_on(listener, LONG, UNHURRIED, async move |start| {
        start.close_at_the_end("the rest", async move {
            closes.store(true, Ordering::Relaxed);
        });
        Ok(Work::new(
            Router::new().route("/panics", get(panics)),
            move |stop| async move {
                let _client = asks_for(address, "/panics");
                stop.asked().await;
            },
            |_| Ok(()),
        ))
    });
    assert_eq!(report.reason, Reason::HttpEnded);
    assert!(closed.load(Ordering::Relaxed), "{report:?}");
    assert!(report.not_closed.is_empty(), "{report:?}");
    assert_eq!(report.http, HttpEnd::Broken);
    assert!(!report.is_clean());
}

/// Another handler has panicked, which is the reason to stop. This one may still use what the
/// closers would close.
#[test]
fn a_handler_that_blocks_its_thread_does_not_keep_the_program() {
    let listener = an_address();
    let address = listener.local_addr().unwrap();
    let (release, released) = mpsc::channel::<()>();
    let released = Arc::new(Mutex::new(released));
    let (blocks, blocked) = mpsc::channel();
    let report = run_on(listener, LONG, WITHIN_1, async move |start| {
        start.close_at_the_end("the rest", async {});
        let block = move || {
            blocks.send(()).unwrap();
            let _ = released.lock().unwrap().recv();
        };
        Ok(Work::new(
            Router::new()
                .route("/blocks", get(move || async move { block() }))
                .route("/panics", get(panics)),
            move |stop| async move {
                let _client = asks_for(address, "/blocks");
                blocked.recv().unwrap();
                let _other = asks_for(address, "/panics");
                stop.asked().await;
            },
            |_| Ok(()),
        ))
    });
    drop(release);
    assert_eq!(report.reason, Reason::HttpEnded);
    assert_eq!(report.not_closed, ["the rest"]);
    assert_eq!(report.http, HttpEnd::StillThere);
    assert!(!report.is_clean());
}

/// A frame that gets this wrong begins the closer and drops it at once. Whether it has done anything
/// by then is chance, so this tries often.
#[test]
fn nothing_closes_beside_what_is_still_there() {
    for is_handler in [false, true] {
        for _ in 0..300 {
            let listener = an_address();
            let address = listener.local_addr().unwrap();
            let begun = Arc::new(AtomicBool::new(false));
            let begins = Arc::clone(&begun);
            let (release, released) = mpsc::channel::<()>();
            let released = Arc::new(Mutex::new(released));
            let (blocks, blocked) = mpsc::channel();
            let stop = StopLimit::Whole(Duration::from_millis(8));
            let report = run_on(listener, LONG, stop, async move |start| {
                start.close_at_the_end("the rest", async move {
                    begins.store(true, Ordering::Relaxed);
                });
                let block = move || {
                    blocks.send(()).unwrap();
                    let _ = released.lock().unwrap().recv();
                };
                let blocks_too = block.clone();
                let router =
                    Router::new().route("/blocks", get(move || async move { blocks_too() }));
                Ok(Work::new(
                    router,
                    move |stop| async move {
                        let _client = is_handler.then(|| asks_for(address, "/blocks"));
                        if is_handler {
                            blocked.recv().unwrap();
                        }
                        stop.begin("on purpose");
                        if !is_handler {
                            block();
                        }
                    },
                    |_| Ok(()),
                ))
            });
            let begun = begun.load(Ordering::Relaxed);
            drop(release);
            assert!(!begun, "a handler: {is_handler}, {report:?}");
            assert_eq!(report.not_closed, ["the rest"]);
        }
    }
}

/// `None` for a part that has to be dropped at the stop.
#[test]
fn a_part_beside_the_work_ends_with_it_and_not_before() {
    async fn panics() {
        panic!("on purpose")
    }
    for (signal_after, part, reason) in [
        (LONG, Some(Box::pin(async {}) as BoxFuture<()>), "PartEnded"),
        (LONG, Some(Box::pin(panics())), "PartEnded"),
        (Duration::ZERO, None, "Signal"),
    ] {
        let used = Arc::new(());
        let uses = Arc::clone(&used);
        let report = run_with(signal_after, UNHURRIED, async |start| {
            start.close_at_the_end("what it uses", async move {
                assert_eq!(Arc::strong_count(&used), 1, "nobody else has it");
            });
            let part = async move {
                let _uses = uses;
                part.unwrap_or_else(|| Box::pin(std::future::pending()))
                    .await;
            };
            Ok(waits_for_its_stop().beside("the part", Some(part)))
        });
        assert!(
            format!("{:?}", report.reason).starts_with(reason),
            "{report:?}"
        );
        assert!(matches!(report.work, WorkEnd::Ended), "{report:?}");
        assert!(report.not_closed.is_empty(), "{report:?}");
        assert_eq!(report.is_clean(), reason == "Signal");
    }
}

/// Blocks the thread of its task, and says so from another one. A task that it wakes from its own
/// thread would have to wait for that.
fn blocks_its_thread(released: &mpsc::Receiver<()>, says_so: impl FnOnce() + Send + 'static) {
    std::thread::spawn(says_so);
    let _ = released.recv_timeout(LONG);
}

#[test]
fn a_part_that_blocks_its_thread_is_not_gone() {
    let (release, released) = mpsc::channel();
    let report = run_with(LONG, WITHIN_1, async move |start| {
        start.close_at_the_end("what it uses", async {});
        let (gives, given) = tokio::sync::oneshot::channel::<Stop>();
        let waits = |stop: Stop| {
            let _ = gives.send(stop.clone());
            async move { stop.asked().await }
        };
        let part = async move {
            let stop = given.await.unwrap();
            blocks_its_thread(&released, move || drop(stop.begin("on purpose")));
        };
        let work = Work::new(Router::new(), waits, |_| Ok(()));
        Ok(work.beside("the part", Some(part)))
    });
    drop(release);
    assert!(!report.work_is_gone, "{report:?}");
    assert_eq!(report.not_closed, ["what it uses"]);
}

#[test]
fn a_client_that_is_cut_does_not_hide_a_part_that_is_still_there() {
    let listener = an_address();
    let _client = asks_for(listener.local_addr().unwrap(), "/never");
    let (release, released) = mpsc::channel();
    // Three quarters of it are for a request, and each needs a second to send its answer.
    let stop = StopLimit::Whole(Duration::from_secs(2));
    let report = run_on(listener, LONG, stop, async move |start| {
        start.close_at_the_end("what it uses", async {});
        let (asks, mut asked) = tokio::sync::mpsc::channel(1);
        let never = get(move || async move {
            asks.send(()).await.unwrap();
            std::future::pending::<()>().await;
        });
        let (ends, ended) = tokio::sync::oneshot::channel::<()>();
        let blocks = async move {
            asked.recv().await;
            blocks_its_thread(&released, move || drop(ends));
        };
        let ends_after_that = async move {
            let _ = ended.await;
        };
        let work = Work::http_only(Router::new().route("/never", never), Duration::ZERO);
        Ok(work
            .beside("one", Some(ends_after_that))
            .beside("another", Some(blocks)))
    });
    drop(release);
    assert_eq!(report.http, HttpEnd::Cut, "{report:?}");
    assert!(!report.work_is_gone, "{report:?}");
    assert_eq!(report.not_closed, ["what it uses"]);
}

#[test]
fn nothing_is_gathered_for_the_metrics_while_the_rest_closes() {
    let report = run_with(Duration::ZERO, UNHURRIED, async |start| {
        let used = Arc::new(());
        let gathers = Arc::clone(&used);
        start.measure(move || {
            let _uses = Arc::clone(&gathers);
            async { Ok(Vec::new()) }
        });
        start.close_at_the_end("what it uses", async move {
            assert_eq!(Arc::strong_count(&used), 1, "nobody else has it");
        });
        Ok(waits_for_its_stop())
    });
    assert!(report.is_clean(), "{report:?}");
}

#[test]
fn a_closer_that_panics_does_not_keep_the_next_from_closing() {
    let closed = Arc::new(AtomicBool::new(false));
    let closes = Arc::clone(&closed);
    let report = run_with(Duration::ZERO, UNHURRIED, async move |start| {
        start.close_at_the_end("the first", async move {
            closes.store(true, Ordering::Relaxed);
        });
        start.close_at_the_end("the second", async { panic!("on purpose") });
        Ok(waits_for_its_stop())
    });
    assert_eq!(report.not_closed, ["the second"]);
    assert!(closed.load(Ordering::Relaxed));
    assert!(!report.is_clean());
}

#[test]
fn the_end_of_the_runtime_waits_for_no_thread_also_while_a_panic_unwinds() {
    for panics in [false, true] {
        let (release, released) = mpsc::channel::<()>();
        let (started, has_started) = mpsc::channel();
        let began = Instant::now();
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let runtime = ImpatientRuntime::new().unwrap();
            runtime.get().spawn_blocking(move || {
                started.send(()).unwrap();
                let _ = released.recv_timeout(LONG);
            });
            has_started.recv_timeout(LONG).unwrap();
            runtime
                .get()
                .block_on(async { assert!(!panics, "on purpose") });
        }));
        let took = began.elapsed();
        drop(release);
        assert_eq!(result.is_err(), panics);
        assert!(took < LONG / 2, "{took:?}");
    }
}
