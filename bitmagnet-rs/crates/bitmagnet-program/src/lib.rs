//! How a long-running program starts, runs and ends.
//!
//! A program gives [`run`] its start, which returns its [`Work`]. The rest is the same for every
//! program and is done here, in this order:
//!
//! 1. Signals are caught, and the HTTP and the metrics address are bound. A program that can't have
//!    its addresses starts nothing.
//! 2. The start runs. It has a limit, and a signal ends it.
//! 3. The work runs, and the HTTP server answers.
//! 4. Something asks for a stop: a signal, the work itself, or a part of the program that has ended.
//!    The only clock of the stop begins then. A second signal means that the time to finish is up.
//! 5. The work ends, or is dropped when its time is over. Then the HTTP server ends, and then
//!    everything that the start has registered to be closed, the last one first. The metrics server
//!    is last.
//! 6. The process ends. Its exit code is 0 only if a signal stopped it and nothing was lost or left.
//!
//! The program ends within its limit whatever its work, a client or a closer does. There is one
//! bound to that: tokio must get to run. If the work blocks every thread of it, nobody hears a
//! signal either.
//!
//! A command that does one thing and then ends by itself has [`run_command`] instead.

mod acquisition;
mod frame;
mod grpc;
mod http;
mod measures;
mod order;
mod stop;
mod task;

use std::future::Future;
use std::io::Write as _;
use std::net::SocketAddr;
use std::process::{ExitCode, Termination};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use anyhow::Context as _;
use axum::Router;
use bitmagnet_common::accept::Connections;
use bitmagnet_common::metrics::maybe_spawn_metrics_server_with_async_gatherer;
use bitmagnet_common::signals::Signals;
use prometheus::proto::MetricFamily;
use tokio::net::TcpListener;
use tokio::runtime::Runtime;

pub use stop::{Stop, TimeIsUp};

use frame::{MetricsServer, Outside, Report};
use measures::Measures;
use stop::Times;
use task::{BoxFuture, Task};

/// Where a program answers HTTP requests: an address, or `()` if it has no HTTP server. The metrics
/// server doesn't count, as every program has one.
pub trait Http: sealed::Http {
    /// What the program's work brings for it.
    type Routes: sealed::Routes;
}

impl Http for SocketAddr {
    type Routes = Router;
}

impl Http for () {
    type Routes = ();
}

mod sealed {
    use super::{Router, SocketAddr};

    pub trait Http {
        fn address(self) -> Option<SocketAddr>;
    }

    impl Http for SocketAddr {
        fn address(self) -> Option<SocketAddr> {
            Some(self)
        }
    }

    impl Http for () {
        fn address(self) -> Option<SocketAddr> {
            None
        }
    }

    pub trait Routes {
        fn router(self) -> Option<Router>;
    }

    impl Routes for Router {
        fn router(self) -> Option<Router> {
            Some(self)
        }
    }

    impl Routes for () {
        fn router(self) -> Option<Router> {
            None
        }
    }
}

/// What differs from program to program before its start.
#[derive(Clone, Copy, Debug)]
pub struct Program<H = SocketAddr> {
    /// For the log. It says "`name` started" when the work begins, and "`name` stopped cleanly" at a
    /// good end.
    pub name: &'static str,
    /// Where the work's HTTP router answers, or `()` for a program without one.
    pub http: H,
    /// The start is given up after this time.
    pub start_within: Duration,
    pub stop: StopLimit,
}

/// How long a stop may take, from its first reason to the end of the process.
#[derive(Clone, Copy, Debug)]
pub enum StopLimit {
    /// This long at most. The work has three quarters of it, or all but five seconds if that is more.
    Whole(Duration),
    /// The work has this long, and what comes after it another five seconds at most.
    OfTheWork(Duration),
}

impl StopLimit {
    /// For [`Work::http_only`], if a request has its answer within `limit`, which is less than a day.
    #[must_use]
    pub fn for_requests_within(limit: Duration) -> Self {
        Self::OfTheWork(limit.saturating_add(TO_SEND_AN_ANSWER))
    }
}

/// The client gets its answer after the router has made it.
const TO_SEND_AN_ANSWER: Duration = Duration::from_secs(1);

/// What a program does between its start and its end.
///
/// The work gets the program's [`Stop`]. There is no way to run any without it:
///
/// ```compile_fail
/// use bitmagnet_program::Work;
/// Work::new(axum::Router::new(), || async {}, |_| Ok(()));
/// ```
///
/// ```
/// use bitmagnet_program::Work;
/// Work::new(axum::Router::new(), |stop| async move { stop.asked().await }, |_| Ok(()));
/// ```
///
/// A program with an address needs a router, and one without an address can't have any:
///
/// ```compile_fail
/// use bitmagnet_program::{run, Program, StopLimit, Work};
/// # use std::time::Duration;
/// let program = Program {
///     name: "example",
///     http: (),
///     start_within: Duration::ZERO,
///     stop: StopLimit::Whole(Duration::ZERO),
/// };
/// run(program, async |_| Ok(Work::new(axum::Router::new(), |_| async {}, |_| Ok(()))));
/// ```
///
/// ```no_run
/// use bitmagnet_program::{run, Program, StopLimit, Work};
/// # use std::time::Duration;
/// let program = Program {
///     name: "example",
///     http: (),
///     start_within: Duration::ZERO,
///     stop: StopLimit::Whole(Duration::ZERO),
/// };
/// run(program, async |_| Ok(Work::new((), |_| async {}, |_| Ok(()))));
/// ```
#[must_use]
pub struct Work<R = Router> {
    http: R,
    clients: Clients,
    parts: Vec<(&'static str, BoxFuture<()>)>,
    begin: Box<dyn FnOnce(Stop) -> Task<()> + Send>,
    judge: Box<dyn FnOnce() -> anyhow::Result<()> + Send>,
}

/// What the clients of the HTTP server are to the program.
#[derive(Clone, Copy, Debug)]
enum Clients {
    /// They ask how the work is. They have a small part of the limit once that is over, and it is no
    /// loss to cut them.
    AfterTheWork,
    /// There is no other work, so they have its time to finish, and to cut them is a loss. Each of
    /// them has its answer within `limit`.
    AreTheWork { limit: Duration },
}

impl Work {
    /// For a program that does nothing but answer its clients. After a stop it takes no new request,
    /// and those that are under way have the time to finish that other work has. A handler that
    /// panics costs only its own connection.
    ///
    /// `limit` is the longest time that the router takes for any request. If a stop leaves less, the
    /// program doesn't start. [`StopLimit::for_requests_within`] gives one that fits, for a limit of
    /// less than a day.
    pub fn http_only(router: Router, limit: Duration) -> Self {
        let waits = |stop: Stop| async move { stop.asked().await };
        Self {
            clients: Clients::AreTheWork { limit },
            ..Self::new(router, waits, |_| Ok(()))
        }
    }
}

impl<R: sealed::Routes> Work<R> {
    /// Requests that are allowed to run must not be cut by a stop.
    fn that_fits(self, times: &Times) -> anyhow::Result<Work<Option<Router>>> {
        if let Clients::AreTheWork { limit } = self.clients {
            anyhow::ensure!(
                limit.saturating_add(TO_SEND_AN_ANSWER) <= times.finish,
                "a request may take {limit:?}, but a stop leaves only {:?} to requests",
                times.finish
            );
        }
        Ok(Work {
            http: self.http.router(),
            clients: self.clients,
            parts: self.parts,
            begin: self.begin,
            judge: self.judge,
        })
    }

    /// Runs `part` too, if there is one, from when the work begins until a stop is asked for. It is
    /// dropped then.
    ///
    /// If it ends by itself, also by a panic, that is a reason to stop. So nobody goes on with an old
    /// index because what keeps it up to date is gone. `what` names it in the log.
    pub fn beside(
        mut self,
        what: &'static str,
        part: Option<impl Future<Output = ()> + Send + 'static>,
    ) -> Self {
        if let Some(part) = part {
            self.parts.push((what, Box::pin(part)));
        }
        self
    }

    /// `http` answers while the work runs, also during its stop.
    ///
    /// `run` has to end soon after [`Stop::asked`]. If it doesn't, it is dropped a little after
    /// [`TimeIsUp`].
    ///
    /// `judge` gets what `run` returned, or nothing if it was dropped or panicked. It says whether
    /// the work ended as it should after a signal, and may log what was lost. The program's exit
    /// code depends on it.
    pub fn new<E, W>(
        http: R,
        run: impl FnOnce(Stop) -> W + Send + 'static,
        judge: impl FnOnce(Option<&E>) -> anyhow::Result<()> + Send + 'static,
    ) -> Self
    where
        E: Send + 'static,
        W: Future<Output = E> + Send + 'static,
    {
        let exit = Arc::new(Mutex::new(None));
        let returned = Arc::clone(&exit);
        Self {
            http,
            clients: Clients::AfterTheWork,
            parts: Vec::new(),
            begin: Box::new(|stop| {
                Task::spawn(async move {
                    let exit = run(stop).await;
                    *returned.lock().unwrap_or_else(PoisonError::into_inner) = Some(exit);
                })
            }),
            judge: Box::new(move || {
                let exit = exit.lock().unwrap_or_else(PoisonError::into_inner);
                judge(exit.as_ref())
            }),
        }
    }
}

/// What the start of a program can ask for.
#[derive(Default)]
pub struct Start {
    stop: Option<Stop>,
    closers: acquisition::Closers,
    measures: Measures,
}

impl Start {
    /// The program has been asked to stop, and the time it leaves has run out, in that order.
    /// A streaming request needs the same two notices as the work, also after its client has gone.
    /// A standalone `Start::default()` has no program and no clock.
    #[must_use]
    pub fn shutdown(&self) -> Option<(impl Future<Output = ()> + Send + 'static, TimeIsUp)> {
        self.stop
            .as_ref()
            .map(|stop| (stop.asked(), stop.time_is_up()))
    }

    /// Runs `close` when the work and the HTTP server are over, also if the start fails later on.
    /// What was registered last runs first. `what` names it in the log.
    ///
    /// Call this as soon as there is something to close. Whoever keeps the frame's part of the
    /// limit in mind keeps `close` short: all of them share a few seconds.
    pub fn close_at_the_end(
        &mut self,
        what: &'static str,
        close: impl Future<Output = ()> + Send + 'static,
    ) {
        acquisition::add(&mut self.closers, what, close);
    }

    /// Runs something that blocks its thread, such as opening an index. The start needs this for it.
    /// Without, neither a signal nor the limit of the start could end the program meanwhile.
    ///
    /// # Errors
    /// Returns the error of `block`, or says that it panicked.
    pub async fn blocking<T: Send + 'static>(
        &self,
        block: impl FnOnce() -> anyhow::Result<T> + Send + 'static,
    ) -> anyhow::Result<T> {
        let ended = tokio::task::spawn_blocking(block).await;
        ended.context("a part of the start panicked")?
    }

    /// Shows what `gather` returns on the page of the metrics, beside the metrics of the process.
    /// It runs for each request, and not any more when the closers run.
    pub fn measure<F>(&mut self, gather: impl Fn() -> F + Send + Sync + 'static)
    where
        F: Future<Output = anyhow::Result<Vec<MetricFamily>>> + Send + 'static,
    {
        self.measures.begin(Arc::new(move || Box::pin(gather())));
    }
}

/// The end of a program. `main` returns it, and the process gets its exit code from it.
///
/// [`run`] makes one, and [`Ended::after_printing`] for a command that doesn't run the program. Nobody
/// else can:
///
/// ```compile_fail
/// fn main() -> bitmagnet_program::Ended {
///     bitmagnet_program::Ended { is_clean: true }
/// }
/// ```
#[derive(Debug)]
#[must_use = "`main` has to return it, or the process says that all went well"]
pub struct Ended {
    is_clean: bool,
}

impl Ended {
    /// For a command that only prints something about the program. All went well if somebody got it.
    pub fn after_printing(text: &str) -> Self {
        let mut output = std::io::stdout().lock();
        let printed = writeln!(output, "{text}").and_then(|()| output.flush());
        if let Err(error) = &printed {
            eprintln!("could not print it: {error}");
        }
        Self {
            is_clean: printed.is_ok(),
        }
    }
}

impl Termination for Ended {
    fn report(self) -> ExitCode {
        if self.is_clean {
            ExitCode::SUCCESS
        } else {
            ExitCode::FAILURE
        }
    }
}

/// Runs a program from its start to its end. See the [crate] for what happens when.
///
/// `start` connects to what the work needs, and returns the work.
///
/// ```no_run
/// use bitmagnet_program::{run, Ended, Program, StopLimit, Work};
///
/// fn main() -> anyhow::Result<Ended> {
///     let program = Program {
///         name: "example",
///         http: std::net::SocketAddr::from(([127, 0, 0, 1], 3333)),
///         start_within: std::time::Duration::from_secs(20),
///         stop: StopLimit::Whole(std::time::Duration::from_secs(20)),
///     };
///     Ok(run(program, async |start| {
///         let (sender, mut receiver) = tokio::sync::mpsc::channel::<u32>(1);
///         start.close_at_the_end("the sender", async move { drop(sender) });
///         Ok(Work::new(
///             axum::Router::new(),
///             |stop| async move {
///                 tokio::select! {
///                     () = stop.asked() => {}
///                     _ = receiver.recv() => {}
///                 }
///             },
///             |_| Ok(()),
///         ))
///     }))
/// }
/// ```
pub fn run<H, F>(program: Program<H>, start: F) -> Ended
where
    H: Http,
    F: AsyncFnOnce(&mut Start) -> anyhow::Result<Work<H::Routes>>,
{
    let name = program.name;
    let is_clean = match try_run(program, start) {
        Ok((report, tasks_left)) => {
            report.log(name, tasks_left);
            report.is_clean()
        }
        Err(error) => {
            tracing::error!(error = format!("{error:#}"), "{name} could not start");
            false
        }
    };
    Ended { is_clean }
}

/// Runs a command that does one thing and then ends by itself, such as an import.
///
/// `work` has to end soon after [`Stop::asked`]. At [`Stop::time_is_up`] it has to say what it has not
/// done. If it is still there a little later, it is dropped, and that is an error. The time of `limit`
/// begins with the first signal, and a second one means that it is over.
///
/// `work` runs in a task of its own. So the limit holds also if it blocks its thread, as when nobody
/// reads what it prints.
///
/// # Errors
///
/// What `work` returns, or that it was dropped or panicked. Or the command could not start, because
/// it would hear no signal.
///
/// ```no_run
/// use bitmagnet_program::{run_command, StopLimit};
///
/// fn main() -> anyhow::Result<()> {
///     let limit = StopLimit::Whole(std::time::Duration::from_secs(20));
///     let counted = run_command(limit, |stop| async move {
///         let mut asked = Box::pin(stop.asked());
///         let mut counted = 0_u64;
///         loop {
///             tokio::select! {
///                 () = &mut asked => return Ok(counted),
///                 () = tokio::task::yield_now() => counted += 1,
///             }
///         }
///     })?;
///     println!("{counted}");
///     Ok(())
/// }
/// ```
pub fn run_command<T, W>(limit: StopLimit, work: impl FnOnce(Stop) -> W) -> anyhow::Result<T>
where
    T: Send + 'static,
    W: Future<Output = anyhow::Result<T>> + Send + 'static,
{
    let runtime = ImpatientRuntime::new()?;
    runtime.get().block_on(async {
        let signals = Signals::install().context("could not install the signal handlers")?;
        let stop = Stop::new(Times::new(Duration::ZERO, limit));
        let _hears_signals = frame::hear(signals, &stop);
        let mut work = Task::spawn(work(stop.clone()));
        let ended = work.ends_before(stop.time_to_drop()).await;
        ended
            .context("the command did not end in time after a signal, and was dropped")?
            .context("the command panicked")?
    })
}

fn try_run<H, F>(program: Program<H>, start: F) -> anyhow::Result<(Report, usize)>
where
    H: Http,
    F: AsyncFnOnce(&mut Start) -> anyhow::Result<Work<H::Routes>>,
{
    let runtime = ImpatientRuntime::new()?;
    let report = runtime.get().block_on(async {
        let signals = Signals::install().context("could not install the signal handlers")?;
        let listener = match program.http.address() {
            Some(address) => Some(
                TcpListener::bind(address)
                    .await
                    .with_context(|| format!("could not listen on {address} for HTTP"))?,
            ),
            None => None,
        };
        let http = listener.as_ref().map(TcpListener::local_addr).transpose()?;
        let measures = Measures::default();
        let gathers = measures.clone();
        let metrics = maybe_spawn_metrics_server_with_async_gatherer(move || gathers.gather())
            .await
            .context("could not start the metrics server")?;
        let metrics_address = metrics.as_ref().map(|(_, address)| *address);
        tracing::info!(?http, metrics = ?metrics_address, "{} is starting", program.name);
        let times = Times::new(program.start_within, program.stop);
        if let Some(seconds) = times.grace_period() {
            tracing::warn!(
                "a stop may take {:?}, so a pod needs a terminationGracePeriodSeconds of {seconds}",
                times.stop()
            );
        }
        let outside = Outside {
            name: program.name,
            signals,
            http: listener.map(|listener| Connections::new("http", listener)),
            metrics: metrics.map(|(server, _)| until_told(Task::of(server))),
            measures,
        };
        anyhow::Ok(frame::run(Stop::new(times), outside, start).await)
    })?;
    // What the work has spawned and left behind. Nobody waits for it.
    let tasks_left = runtime.get().metrics().num_alive_tasks();
    Ok((report, tasks_left))
}

fn until_told(mut server: Task<()>) -> MetricsServer {
    Box::new(|told| {
        Box::pin(async move {
            let told = async {
                let _ = told.await;
            };
            if server.ends_before(told).await.is_none() {
                server.abort();
                server.ends_before(std::future::pending()).await;
            }
        })
    })
}

/// A runtime whose end waits for nobody. A thread that looks up a name can't be interrupted, and
/// tokio would wait for it without a limit, also while a panic unwinds.
struct ImpatientRuntime(Option<Runtime>);

impl ImpatientRuntime {
    fn new() -> anyhow::Result<Self> {
        // With a single thread, work that blocks it would stop the clock too.
        let threads = std::thread::available_parallelism().map_or(2, |cpus| cpus.get().max(2));
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(threads)
            .enable_all()
            .build()
            .map(|runtime| Self(Some(runtime)))
            .context("could not start tokio")
    }

    fn get(&self) -> &Runtime {
        self.0.as_ref().expect("only the drop takes it")
    }
}

impl Drop for ImpatientRuntime {
    fn drop(&mut self) {
        if let Some(runtime) = self.0.take() {
            runtime.shutdown_background();
        }
    }
}

#[cfg(test)]
#[path = "../../bitmagnet-common/tests/support/address.rs"]
mod address;
#[cfg(test)]
mod drive;
#[cfg(test)]
mod tests;
