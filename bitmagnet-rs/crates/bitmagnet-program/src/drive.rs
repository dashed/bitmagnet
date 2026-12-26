//! Takes the steps `spock test` picks from
//! `docs/dev/rust-rewrite/spec/program_frame.spock` with the real frame.
//! `drive-program-frame.sh` starts it.
//!
//! What is real: everything that `frame::run` does, its clock, and the HTTP server with clients on
//! real sockets. What is not: the start, the work, the closers and the metrics server are only as
//! good or bad as a step says, and signals come from a channel. The clock is tokio's, paused, and
//! only a step moves it.
//!
//! The state is what these see of the frame: when they are called, told, dropped or refused. Only
//! the reason to stop and the start of its clock come from the frame itself.

use std::io::{BufRead as _, ErrorKind, Read as _, Write as _};
use std::net::{SocketAddr, TcpStream};
use std::sync::{Arc, LazyLock, Mutex, MutexGuard};
use std::time::Duration;

use axum::body::Bytes;
use axum::routing::get;
use axum::Router;
use bitmagnet_common::accept::Connections;
use bitmagnet_common::signals::Signal;
use serde_json::{json, Value};
use tokio::runtime::Runtime;
use tokio::sync::{mpsc, oneshot, Notify};
use tokio::task::{JoinHandle, LocalSet};
use tokio::time::Instant;

use crate::address::a_free_address;
use crate::frame::{self, Ears, Outside, Report};
use crate::measures::Measures;
use crate::stop::{Reason, Stop, Times};
use crate::{Start, Work};

const TICK: Duration = Duration::from_secs(1);
/// How often everybody gets a turn before the driver looks. No chain of wake-ups is as long.
const TURNS: usize = 100;

/// How long an answer of the server takes at most, in real time. Only a server that hangs needs it.
const PATIENCE: Duration = Duration::from_secs(60);

/// An answer that the server can't get rid of while nobody reads it. For that it has to be longer
/// than all that the kernel takes for a connection: what the server may have sent (the last number
/// of `tcp_wmem`, often 4 MiB) and what the client may have received (`tcp_rmem`, 6 or 32 MiB).
///
/// A short one is with the kernel as soon as its handler is done. So with that, nobody would see
/// whether the server waits for its clients or only for their handlers.
static LONG: LazyLock<Vec<u8>> = LazyLock::new(|| {
    let most = |name: &str| -> usize {
        let limits = std::fs::read_to_string(format!("/proc/sys/net/ipv4/{name}"));
        let limits = limits.expect("the kernel says how much it takes");
        let most = limits
            .split_whitespace()
            .next_back()
            .expect("three numbers");
        most.parse().expect("a number")
    };
    vec![b'x'; most("tcp_wmem") + most("tcp_rmem") + (1 << 20)]
});

/// The model's constants, and what is wrong on purpose.
#[derive(Clone, Debug)]
struct Setup {
    times: Times,
    horizon: u64,
    closers: usize,
    signals: u64,
    asks: u64,
    clients_are_the_work: bool,
    /// What a client says that it wants after its answer, or the driver changes that.
    connection: Option<String>,
    bug: Option<String>,
}

impl Setup {
    fn parse(words: &str) -> Self {
        let mut setup = Self {
            times: Times {
                start: Duration::ZERO,
                finish: Duration::ZERO,
                count: Duration::ZERO,
                last: Duration::ZERO,
                http: Duration::ZERO,
            },
            horizon: 0,
            closers: 0,
            signals: 0,
            asks: 0,
            clients_are_the_work: false,
            connection: None,
            bug: None,
        };
        for word in words.split_whitespace() {
            let (name, value) = word.split_once('=').expect("NAME=VALUE");
            let number = || value.parse::<u32>().expect("a number");
            match name {
                "start" => setup.times.start = TICK * number(),
                "finish" => setup.times.finish = TICK * number(),
                "count" => setup.times.count = TICK * number(),
                "last" => setup.times.last = TICK * number(),
                "http" => setup.times.http = TICK * number(),
                "horizon" => setup.horizon = number().into(),
                "closers" => setup.closers = number() as usize,
                "signals" => setup.signals = number().into(),
                "asks" => setup.asks = number().into(),
                "clients-are-the-work" => setup.clients_are_the_work = number() == 1,
                "connection" => setup.connection = Some(value.to_owned()),
                "bug" => setup.bug = Some(value.to_owned()),
                _ => panic!("{name} is no setting"),
            }
        }
        assert!(setup.horizon > 0, "{setup:?}");
        setup
    }

    fn has_bug(&self, name: &str) -> bool {
        self.bug.as_deref() == Some(name)
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum WorkSeen {
    #[default]
    NotYet,
    Never,
    Runs,
    Ended {
        ok: bool,
    },
    Dropped,
    Gone,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum CloserSeen {
    Waits,
    Closes,
    Done,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum MetricsSeen {
    #[default]
    Serves,
    Told,
    Over,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum ClientSeen {
    #[default]
    Nobody,
    /// Its handler runs.
    Asks,
    /// The server has the answer, and the client hasn't begun to read it.
    Reads,
}

/// What everybody whom the frame calls has seen.
#[derive(Default)]
struct Seen {
    epoch: Option<Instant>,
    /// The start has returned its work. Whether that runs is up to the frame.
    has_work: bool,
    work: WorkSeen,
    work_dropped: Option<u64>,
    time_is_up: Option<u64>,
    closers: Vec<CloserSeen>,
    metrics: MetricsSeen,
    client: ClientSeen,
    /// The server has dropped a handler that still ran, or an answer that nobody has read.
    a_client_was_cut: bool,
}

impl Seen {
    fn now(&self) -> u64 {
        self.at(Instant::now())
    }

    fn at(&self, at: Instant) -> u64 {
        let since = at - self.epoch.expect("the run has begun");
        assert_eq!(since.subsec_nanos(), 0, "only ticks move the clock");
        since.as_secs() / TICK.as_secs()
    }
}

#[derive(Clone, Default)]
struct Shared(Arc<Mutex<Seen>>);

impl Shared {
    fn see(&self) -> MutexGuard<'_, Seen> {
        self.0.lock().unwrap()
    }
}

/// Does this when the future that it belongs to is dropped.
struct OnDrop(Box<dyn FnMut() + Send>);

impl Drop for OnDrop {
    fn drop(&mut self) {
        (self.0)();
    }
}

/// The answer to a client, from the beginning of its handler to the last byte that the server gives
/// to the kernel.
struct Answer(Shared);

impl AsRef<[u8]> for Answer {
    fn as_ref(&self) -> &[u8] {
        &LONG
    }
}

impl Drop for Answer {
    fn drop(&mut self) {
        let mut seen = self.0.see();
        if std::mem::take(&mut seen.client) != ClientSeen::Nobody {
            seen.a_client_was_cut = true;
        }
    }
}

enum StartStep {
    Open,
    Works,
    Fails,
}

enum WorkStep {
    Asks { by_its_part: bool },
    Ends { ok: bool },
}

struct Heard {
    signals: mpsc::UnboundedReceiver<Signal>,
    /// The bugs lose some of them.
    count: usize,
    loses: Box<dyn Fn(usize) -> bool + Send>,
}

impl Ears for Heard {
    async fn next(&mut self) -> Signal {
        loop {
            let signal = match self.signals.recv().await {
                Some(signal) => signal,
                None => std::future::pending().await,
            };
            self.count += 1;
            if !(self.loses)(self.count) {
                return signal;
            }
        }
    }
}

struct Frame {
    setup: Setup,
    // Before the runtime, so that it is dropped first.
    tasks: LocalSet,
    runtime: Runtime,
    shared: Shared,
    stop: Stop,
    http: SocketAddr,
    signal: mpsc::UnboundedSender<Signal>,
    start: mpsc::UnboundedSender<StartStep>,
    work: mpsc::UnboundedSender<WorkStep>,
    work_goes: Arc<Notify>,
    closers: Vec<Option<oneshot::Sender<()>>>,
    metrics: Option<oneshot::Sender<()>>,
    answers: Arc<Notify>,
    client: Option<TcpStream>,
    panics: Option<TcpStream>,
    task: Option<JoinHandle<Report>>,
    report: Option<Report>,

    // What the steps did.
    now: u64,
    signals: u64,
    asks: u64,
    has_started: bool,
    since: Option<u64>,
    hurried: Option<u64>,
    http_broke: bool,
    draining_since: Option<u64>,
}

impl Frame {
    fn start(setup: Setup) -> Self {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .start_paused(true)
            .build()
            .unwrap();
        let tasks = LocalSet::new();
        let shared = Shared::default();
        let stop = Stop::new(setup.times);
        let (signal, signals) = mpsc::unbounded_channel();
        let (start, start_steps) = mpsc::unbounded_channel();
        let (work, work_steps) = mpsc::unbounded_channel();
        let work_goes = Arc::new(Notify::new());
        let answers = Arc::new(Notify::new());
        let (metrics, metrics_end) = oneshot::channel();
        let mut closers = Vec::new();
        let mut closer_ends = Vec::new();
        for _ in 0..setup.closers {
            let (end, ends) = oneshot::channel();
            closers.push(Some(end));
            closer_ends.push(ends);
        }

        let inside = runtime.enter();
        shared.see().epoch = Some(Instant::now());
        // It keeps the port. Otherwise the system may give that to another program once the frame has
        // closed it, and the probe takes that one for the frame.
        let http = a_free_address();
        #[expect(clippy::disallowed_types, reason = "the frame gets this listener")]
        let listener = std::net::TcpListener::bind(http).unwrap();
        listener.set_nonblocking(true).unwrap();
        let listener = tokio::net::TcpListener::from_std(listener).unwrap();

        let loses: Box<dyn Fn(usize) -> bool + Send> = if setup.has_bug("misses-the-second-signal")
        {
            Box::new(|count| count >= 2)
        } else if setup.has_bug("misses-a-signal-during-the-start") {
            // Only once something is open. Until then the frame has to follow the model.
            let shared = shared.clone();
            Box::new(move |_| {
                let seen = shared.see();
                seen.work == WorkSeen::NotYet && !seen.closers.is_empty()
            })
        } else {
            Box::new(|_| false)
        };
        let outside = Outside {
            name: "the program",
            signals: Heard {
                signals,
                count: 0,
                loses,
            },
            http: Some(Connections::new("http", listener)),
            metrics: Some(metrics_server(shared.clone(), metrics_end)),
            measures: Measures::default(),
        };
        let observer = stop.time_is_up();
        let observed = shared.clone();
        tokio::spawn(async move {
            observer.await;
            let mut seen = observed.see();
            seen.time_is_up = Some(seen.now());
        });
        let start_of_the_program = the_start(
            shared.clone(),
            start_steps,
            closer_ends,
            work_steps,
            Arc::clone(&work_goes),
            router(shared.clone(), Arc::clone(&answers)),
            setup.clients_are_the_work,
        );
        let task = tasks.spawn_local(frame::run(stop.clone(), outside, start_of_the_program));

        drop(inside);
        let mut frame = Self {
            setup,
            runtime,
            tasks,
            shared,
            stop,
            http,
            signal,
            start,
            work,
            work_goes,
            closers,
            metrics: Some(metrics),
            answers,
            client: None,
            panics: None,
            task: Some(task),
            report: None,
            now: 0,
            signals: 0,
            asks: 0,
            has_started: false,
            since: None,
            hurried: None,
            http_broke: false,
            draining_since: None,
        };
        frame.settle();
        frame
    }

    /// Gives everybody one turn. Time stands still, as this never waits.
    fn turn(&self) {
        self.runtime
            .block_on(self.tasks.run_until(tokio::task::yield_now()));
    }

    /// Lets the frame go on until all of it waits.
    fn settle(&mut self) {
        for _ in 0..TURNS {
            self.turn();
        }
        if self.task.as_ref().is_some_and(JoinHandle::is_finished) {
            let task = self.task.take().unwrap();
            let report = self.runtime.block_on(self.tasks.run_until(task));
            self.report = Some(report.expect("the frame does not panic"));
        }
    }

    fn is_over(&self) -> bool {
        self.report.is_some()
    }

    fn request(&self, path: &str, connection: &str) -> Option<TcpStream> {
        let mut stream = match TcpStream::connect(self.http) {
            Ok(stream) => stream,
            Err(error) if error.kind() == ErrorKind::ConnectionRefused => return None,
            Err(error) => panic!("{error}"),
        };
        write!(
            stream,
            "GET {path} HTTP/1.1\r\nhost: frame\r\nconnection: {connection}\r\n\r\n"
        )
        .unwrap();
        stream.set_nonblocking(true).unwrap();
        Some(stream)
    }

    /// What comes before the server closes the connection, or nothing if it does not.
    fn answer(&self, stream: &mut TcpStream) -> Option<String> {
        let mut answer = Vec::new();
        for _ in 0..TURNS {
            self.turn();
            let mut some = [0; 1024];
            loop {
                match stream.read(&mut some) {
                    Ok(0) => return Some(String::from_utf8(answer).unwrap()),
                    Ok(count) => answer.extend_from_slice(&some[..count]),
                    Err(error) if error.kind() == ErrorKind::WouldBlock => break,
                    // The frame has dropped it.
                    Err(_) => return Some(String::new()),
                }
            }
        }
        None
    }

    /// What a client reads until it has the long answer, or until there is no more.
    fn whole_answer(&self, mut stream: TcpStream) -> Vec<u8> {
        let began = std::time::Instant::now();
        let mut answer = Vec::with_capacity(LONG.len() + 1024);
        while began.elapsed() < PATIENCE {
            // The kernel has room again, so the server can go on.
            self.turn();
            let read = stream.read_to_end(&mut answer);
            match read {
                _ if answer.ends_with(&LONG) => return answer,
                Ok(_) => return answer,
                Err(error) if error.kind() == ErrorKind::WouldBlock => {}
                Err(error) => panic!("after {} bytes: {error}", answer.len()),
            }
        }
        panic!("the server hangs after {} bytes", answer.len());
    }

    fn http(&mut self) -> Value {
        if let Some(mut probe) = self.request("/probe", "close") {
            return match self.answer(&mut probe) {
                Some(answer) => {
                    assert!(answer.starts_with("HTTP/1.1 200"), "{answer:?}");
                    json!("Open")
                }
                None => json!("Bound"),
            };
        }
        if self.shared.see().client != ClientSeen::Nobody {
            let since = *self.draining_since.get_or_insert(self.now);
            json!({ "Draining": { "since": since } })
        } else if self.http_broke {
            json!("Broken")
        } else if self.shared.see().a_client_was_cut {
            json!("Cut")
        } else {
            json!("Closed")
        }
    }

    fn state(&mut self) -> Value {
        let http = self.http();
        let is_over = self.is_over();
        let seen = self.shared.see();
        let closers: Vec<Value> = (0..self.setup.closers)
            .map(|closer| {
                let closing = match seen.closers.get(closer) {
                    None => "Unknown",
                    Some(CloserSeen::Done) => "Done",
                    Some(_) if is_over => "Left",
                    Some(CloserSeen::Closes) => "Closes",
                    Some(CloserSeen::Waits) => "Waits",
                };
                json!([closer, closing])
            })
            .collect();
        json!({
            "now": self.now,
            "signals": self.signals,
            "asks": self.asks,
            "work": match seen.work {
                WorkSeen::NotYet => json!("NotYet"),
                WorkSeen::Never => json!("Never"),
                WorkSeen::Runs => json!("Runs"),
                WorkSeen::Ended { ok } => json!({ "Ended": { "ok": ok } }),
                WorkSeen::Dropped => json!("Dropped"),
                WorkSeen::Gone => json!("Gone"),
            },
            "http": http,
            "client": format!("{:?}", seen.client),
            "closers": closers,
            "metrics": match seen.metrics {
                MetricsSeen::Over => "Over",
                _ if is_over => "Abandoned",
                MetricsSeen::Told => "Told",
                MetricsSeen::Serves => "Serves",
            },
            "stop": self.stop.reason().map(|reason| match reason {
                Reason::Signal(_) => "Signal",
                Reason::StartFailed => "StartFailed",
                Reason::StartTookTooLong => "StartTooLong",
                Reason::Asked(_) | Reason::PartEnded(_) => "WorkAsked",
                Reason::WorkEnded => "WorkEnded",
                Reason::HttpEnded => "HttpEnded",
                Reason::MetricsEnded => "MetricsEnded",
            }),
            "clock": self.stop.began().map(|began| seen.at(began)),
            "up": seen.time_is_up,
            "over": self.report.as_ref().map(Report::is_clean),
            "started": self.has_started,
            "since": self.since,
            "hurried": self.hurried,
            "dropped": seen.work_dropped,
        })
    }

    /// Does what the step says, or refuses it if there is nobody to do it.
    fn step(&mut self, action: &str, args: &[Value]) -> bool {
        if self.is_over() || self.setup.has_bug("refuses-everything") {
            return false;
        }
        let now = self.now;
        let work = self.shared.see().work;
        let took = match action {
            "tick" => {
                if self.now == self.setup.horizon {
                    return false;
                }
                self.runtime
                    .block_on(self.tasks.run_until(tokio::time::advance(TICK)));
                self.now += 1;
                let start_within = self.setup.times.start.as_secs() / TICK.as_secs();
                if work == WorkSeen::NotYet && self.now >= start_within {
                    self.since.get_or_insert(self.now);
                }
                true
            }
            "signal" => {
                if self.signals == self.setup.signals {
                    return false;
                }
                self.signals += 1;
                if self.signals == 2 {
                    self.hurried = Some(now);
                }
                self.since.get_or_insert(now);
                self.signal.send(Signal::Terminate).unwrap();
                true
            }
            "open" => {
                work == WorkSeen::NotYet
                    && self.shared.see().closers.len() < self.setup.closers
                    && self.start.send(StartStep::Open).is_ok()
            }
            "start_works" => {
                if work != WorkSeen::NotYet || self.start.send(StartStep::Works).is_err() {
                    return false;
                }
                self.has_started = true;
                true
            }
            "start_fails" => {
                if work != WorkSeen::NotYet || self.start.send(StartStep::Fails).is_err() {
                    return false;
                }
                self.since.get_or_insert(now);
                true
            }
            "work_asks_for_a_stop" => {
                if work != WorkSeen::Runs
                    || self.asks == self.setup.asks
                    || self.setup.clients_are_the_work
                {
                    return false;
                }
                self.asks += 1;
                self.since.get_or_insert(now);
                // For the model both are the same.
                let by_its_part = self.now % 2 == 1;
                self.work.send(WorkStep::Asks { by_its_part }).is_ok()
            }
            "work_ends" => {
                if work != WorkSeen::Runs || self.setup.clients_are_the_work {
                    return false;
                }
                let ok = args[0].as_bool().unwrap();
                self.since.get_or_insert(now);
                self.work.send(WorkStep::Ends { ok }).is_ok()
            }
            "dropped_work_goes" => {
                if work != WorkSeen::Dropped {
                    return false;
                }
                self.shared.see().work = WorkSeen::Gone;
                self.work_goes.notify_one();
                true
            }
            "client_begins" => {
                if self.http() != json!("Open") || self.shared.see().client != ClientSeen::Nobody {
                    return false;
                }
                // For the model both are the same. For hyper they are not.
                let connection = match &self.setup.connection {
                    Some(connection) => connection,
                    None if self.now.is_multiple_of(2) => "close",
                    None => "keep-alive",
                };
                self.client = self.request("/slow", connection);
                self.settle();
                assert_eq!(self.shared.see().client, ClientSeen::Asks);
                true
            }
            "handler_answers" => {
                if self.shared.see().client != ClientSeen::Asks {
                    return false;
                }
                self.answers.notify_one();
                true
            }
            "client_reads" => {
                if self.shared.see().client != ClientSeen::Reads {
                    return false;
                }
                // From now on the server may be through with it at any time.
                self.shared.see().client = ClientSeen::Nobody;
                let client = self.client.take().unwrap();
                let answer = self.whole_answer(client);
                assert!(answer.starts_with(b"HTTP/1.1 200"));
                assert!(answer.ends_with(&LONG), "only {} bytes", answer.len());
                true
            }
            "a_handler_panics" => {
                if self.http() != json!("Open") {
                    return false;
                }
                let mut panics = self.request("/panic", "close").expect("it is open");
                if self.setup.clients_are_the_work {
                    let answer = self.answer(&mut panics);
                    assert_eq!(answer.as_deref(), Some(""), "its connection is closed");
                } else {
                    self.http_broke = true;
                    self.since.get_or_insert(now);
                    self.panics = Some(panics);
                }
                true
            }
            "closer_ends" => {
                let running = self
                    .shared
                    .see()
                    .closers
                    .iter()
                    .position(|closer| *closer == CloserSeen::Closes);
                running.is_some_and(|closer| {
                    let end = self.closers[closer].take().expect("it closes once");
                    end.send(()).is_ok()
                })
            }
            "metrics_end" => {
                let Some(end) = self.metrics.take() else {
                    return false;
                };
                self.since.get_or_insert(now);
                end.send(()).is_ok()
            }
            _ => panic!("{action} is no step"),
        };
        self.settle();
        took
    }
}

fn the_start(
    shared: Shared,
    mut steps: mpsc::UnboundedReceiver<StartStep>,
    closer_ends: Vec<oneshot::Receiver<()>>,
    work_steps: mpsc::UnboundedReceiver<WorkStep>,
    work_goes: Arc<Notify>,
    router: Router,
    clients_are_the_work: bool,
) -> impl AsyncFnOnce(&mut Start) -> anyhow::Result<Work> {
    async move |start: &mut Start| {
        let given_up = shared.clone();
        let mut closer_ends = closer_ends.into_iter();
        let _end = OnDrop(Box::new(move || {
            let mut seen = given_up.see();
            if !seen.has_work {
                seen.work = WorkSeen::Never;
            }
        }));
        loop {
            match steps.recv().await.expect("the driver is there") {
                StartStep::Open => {
                    let mut seen = shared.see();
                    let closer = seen.closers.len();
                    seen.closers.push(CloserSeen::Waits);
                    let ends = closer_ends.next().expect("a closer is left");
                    start.close_at_the_end("a closer", close(shared.clone(), closer, ends));
                }
                StartStep::Fails => anyhow::bail!("on purpose"),
                StartStep::Works => {
                    shared.see().has_work = true;
                    if clients_are_the_work {
                        return Ok(the_clients(shared, router));
                    }
                    return Ok(the_work(shared, router, work_steps, work_goes));
                }
            }
        }
    }
}

/// The work of `Work::http_only`, and what this sees of its beginning and its end.
fn the_clients(shared: Shared, router: Router) -> Work {
    let work = Work::http_only(router, Duration::ZERO);
    let begin = work.begin;
    Work {
        begin: Box::new(|stop| {
            shared.see().work = WorkSeen::Runs;
            begin(stop).that_lingers(async move {
                shared.see().work = WorkSeen::Ended { ok: true };
            })
        }),
        ..work
    }
}

fn the_work(
    shared: Shared,
    router: Router,
    mut steps: mpsc::UnboundedReceiver<WorkStep>,
    goes: Arc<Notify>,
) -> Work {
    let in_work = shared.clone();
    let (end_part, part_ends) = oneshot::channel::<()>();
    let mut end_part = Some(end_part);
    let work = Work::new(
        router,
        move |stop| async move {
            in_work.see().work = WorkSeen::Runs;
            let dropped = in_work.clone();
            let _end = OnDrop(Box::new(move || {
                let mut seen = dropped.see();
                if seen.work == WorkSeen::Runs {
                    seen.work = WorkSeen::Dropped;
                    seen.work_dropped = Some(seen.now());
                }
            }));
            loop {
                match steps.recv().await.expect("the driver is there") {
                    // The end of a part beside the work asks for a stop, too. It can end only once.
                    WorkStep::Asks { by_its_part } => match end_part.take_if(|_| by_its_part) {
                        // After a stop nobody has the other half any more.
                        Some(end_part) => drop(end_part.send(())),
                        None => drop(stop.begin("the work asks")),
                    },
                    WorkStep::Ends { ok } => {
                        in_work.see().work = WorkSeen::Ended { ok };
                        return ok;
                    }
                }
            }
        },
        // This says nothing about work that was dropped. So the frame has to know that by itself.
        |ok| {
            anyhow::ensure!(ok != Some(&false), "the work ended as it should not");
            Ok(())
        },
    )
    .beside(
        "a part",
        Some(async {
            // The work has the other half. If that ends first, this goes on until the stop.
            if part_ends.await.is_err() {
                std::future::pending::<()>().await;
            }
        }),
    );
    // A task that is dropped may be in the middle of something. This one is until a step says so.
    let begin = work.begin;
    Work {
        begin: Box::new(|stop| {
            begin(stop).that_lingers(async move {
                if shared.see().work == WorkSeen::Dropped {
                    goes.notified().await;
                }
            })
        }),
        ..work
    }
}

async fn close(shared: Shared, closer: usize, ends: oneshot::Receiver<()>) {
    shared.see().closers[closer] = CloserSeen::Closes;
    ends.await.expect("the driver is there");
    shared.see().closers[closer] = CloserSeen::Done;
}

fn metrics_server(shared: Shared, mut end: oneshot::Receiver<()>) -> frame::MetricsServer {
    Box::new(|told| {
        Box::pin(async move {
            tokio::select! {
                biased;
                _ = &mut end => {}
                _ = told => {
                    shared.see().metrics = MetricsSeen::Told;
                    let _ = end.await;
                }
            }
            shared.see().metrics = MetricsSeen::Over;
        })
    })
}

fn router(shared: Shared, answers: Arc<Notify>) -> Router {
    let slow = move || {
        let shared = shared.clone();
        let answers = Arc::clone(&answers);
        async move {
            shared.see().client = ClientSeen::Asks;
            let answer = Answer(shared.clone());
            answers.notified().await;
            shared.see().client = ClientSeen::Reads;
            Bytes::from_owner(answer)
        }
    };
    Router::new()
        .route("/probe", get(|| async { "here" }))
        .route("/slow", get(slow))
        .route("/panic", get(panics))
}

async fn panics() {
    panic!("on purpose")
}

const REPLIES: &str = "SPOCK_DRIVE_REPLIES";
const SETUP: &str = "SPOCK_DRIVE_PROGRAM_FRAME";

/// Without this, a run fails now and then, because the closed server looks open.
#[test]
fn nobody_else_gets_the_port_that_the_frame_has_closed() {
    let mut frame = Frame::start(Setup::parse("start=1 horizon=1 signals=1"));
    assert_eq!(frame.http(), json!("Bound"));
    assert!(frame.step("signal", &[]));
    assert_eq!(frame.http(), json!("Closed"));

    // Only whoever allows it, as servers do, may have the port as well.
    let other = tokio::net::TcpSocket::new_v4().unwrap();
    let refused = other.bind(frame.http).unwrap_err();
    assert_eq!(refused.kind(), ErrorKind::AddrInUse);
}

/// Answers `spock test`. Without it there is nothing to do here.
#[test]
fn drive() {
    let Some(replies) = std::env::var_os(REPLIES) else {
        println!("{REPLIES} is not set, run by spock test");
        return;
    };
    let mut replies = std::fs::OpenOptions::new()
        .write(true)
        .open(replies)
        .expect("open the way back to spock");
    let setup = Setup::parse(&std::env::var(SETUP).expect("the model's constants"));
    let mut frame = None;
    for line in std::io::stdin().lock().lines() {
        let request: Value = serde_json::from_str(&line.unwrap()).expect("a request");
        let reply = match request["op"].as_str().unwrap() {
            "reset" => {
                frame = None;
                let frame = frame.insert(Frame::start(setup.clone()));
                json!({ "state": frame.state() })
            }
            "step" => {
                let frame = frame.as_mut().expect("a reset");
                let action = request["action"].as_str().unwrap();
                let action = action.rsplit("::").next().unwrap();
                let took = frame.step(action, request["args"].as_array().unwrap());
                let outcome = if took { "took" } else { "refused" };
                json!({ "outcome": outcome, "state": frame.state() })
            }
            "quit" => break,
            op => panic!("{op} is no request"),
        };
        writeln!(replies, "{reply}").unwrap();
    }
}
