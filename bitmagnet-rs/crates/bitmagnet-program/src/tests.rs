//! What the model leaves out: a real runtime with threads, panics, and the numbers of the limit.

use std::io::Write as _;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;
use std::time::{Duration, Instant};

use axum::routing::get;

use super::*;
use crate::frame::{Ears, WorkEnd};
use crate::http::HttpEnd;
use crate::stop::Reason;
use bitmagnet_common::signals::Signal;

/// Much longer than a test may take.
const LONG: Duration = Duration::from_secs(60);

#[test]
fn a_stop_shares_out_its_whole_limit() {
    let seconds = |limit| {
        let times = Times::new(Duration::ZERO, limit);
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

    let most = Times::new(Duration::MAX, Duration::MAX);
    let now = tokio::time::Instant::now();
    let _none_of_this_overflows = now + most.start + most.finish + most.count + most.last;
}

#[test]
fn a_stop_can_leave_requests_their_whole_limit() {
    let seconds = Duration::from_secs;
    assert_eq!(Program::stop_for_requests_within(seconds(22)), seconds(28));
    for limit in [0, 1, 2, 3, 1_000, 13_999, 14_000, 14_001, 22_000, 3_600_000] {
        let limit = Duration::from_millis(limit);
        let fits = |stop_within| {
            Work::http_only(Router::new(), limit)
                .that_fits(&Times::new(LONG, stop_within))
                .is_ok()
        };
        let stop_within = Program::stop_for_requests_within(limit);
        assert!(fits(stop_within), "{limit:?}");
        assert!(!fits(stop_within - Duration::from_millis(1)), "{limit:?}");
    }
    let endless = Work::http_only(Router::new(), Duration::MAX);
    let stop_within = Program::stop_for_requests_within(Duration::MAX);
    assert!(endless.that_fits(&Times::new(LONG, stop_within)).is_err());
}

#[test]
fn a_program_whose_requests_outlast_its_stop_does_not_start() {
    let limit = Duration::from_secs(22);
    let run = |stop_within| {
        run_with(Duration::from_secs(1), stop_within, async move |_| {
            Ok(Work::http_only(Router::new(), limit))
        })
    };
    let report = run(Duration::from_secs(28));
    assert!(report.is_clean(), "{report:?}");
    let report = run(Duration::from_secs(27));
    assert_eq!(report.reason, Reason::StartFailed);
}

#[test]
fn a_long_stop_needs_a_longer_grace_period_than_kubernetes_gives() {
    let needs = |stop_within| {
        let program = Program {
            name: "a program",
            http: SocketAddr::from(([127, 0, 0, 1], 0)),
            start_within: LONG,
            stop_within,
        };
        program.needs_a_grace_period_of()
    };
    assert_eq!(needs(Duration::from_secs(28)), None);
    assert_eq!(needs(Duration::from_millis(28_001)), Some(31));
    assert_eq!(needs(Duration::from_secs(36)), Some(38));
    assert_eq!(needs(Duration::MAX), Some(u64::MAX));
}

#[test]
fn a_second_signal_can_only_shorten_the_time_to_finish() {
    let times = Times::new(Duration::ZERO, Duration::from_secs(20));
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
    let stop = Stop::new(Times::new(LONG, Duration::from_secs(20)));
    let began = tokio::time::Instant::now();
    let first = stop.begin("a part has ended");
    tokio::time::sleep(Duration::from_secs(5)).await;
    stop.begin("another part has ended").await;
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
fn run_with<F>(signal_after: Duration, stop_within: Duration, start: F) -> Report
where
    F: AsyncFnOnce(&mut Start) -> anyhow::Result<Work>,
{
    run_on(an_address(), signal_after, stop_within, start)
}

fn an_address() -> std::net::TcpListener {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    listener
}

fn run_on<F>(
    listener: std::net::TcpListener,
    signal_after: Duration,
    stop_within: Duration,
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
            http: Connections::new("http", listener),
            metrics: None,
        };
        let stop = Stop::new(Times::new(LONG, stop_within));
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

#[test]
fn a_program_without_metrics_ends_well() {
    let report = run_with(Duration::ZERO, LONG, async |start| {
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
    let report = run_with(
        Duration::from_millis(50),
        Duration::from_secs(1),
        async move |start| {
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
        },
    );
    let took = began.elapsed();
    drop(release);
    assert!(matches!(report.work, WorkEnd::StillThere), "{report:?}");
    assert_eq!(report.not_closed, ["what the work uses"]);
    assert!(!closed.load(Ordering::Relaxed));
    assert!(!report.is_clean());
    assert!(took >= Duration::from_secs(1), "{took:?}");
    assert!(took < Duration::from_secs(20), "{took:?}");
}

#[test]
fn a_start_that_waits_for_a_blocked_thread_is_given_up() {
    let (release, released) = mpsc::channel::<()>();
    let report = run_with(Duration::from_millis(50), LONG, async move |_| {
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
    let report = run_with(LONG, LONG, async move |start| {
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
    let report = run_on(listener, LONG, LONG, async move |start| {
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
    let report = run_on(listener, LONG, Duration::from_secs(1), async move |start| {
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
            let stop_within = Duration::from_millis(8);
            let report = run_on(listener, LONG, stop_within, async move |start| {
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

#[test]
fn a_closer_that_panics_does_not_keep_the_next_from_closing() {
    let closed = Arc::new(AtomicBool::new(false));
    let closes = Arc::clone(&closed);
    let report = run_with(Duration::ZERO, LONG, async move |start| {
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
