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

mod frame;
mod http;
mod stop;
mod task;

use std::future::Future;
use std::net::SocketAddr;
use std::process::{ExitCode, Termination};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use anyhow::Context as _;
use axum::Router;
use bitmagnet_common::accept::Connections;
use bitmagnet_common::metrics::maybe_spawn_metrics_server;
use bitmagnet_common::signals::Signals;
use tokio::net::TcpListener;
use tokio::runtime::Runtime;

pub use stop::{Stop, TimeIsUp};

use frame::{MetricsServer, Outside, Report};
use stop::Times;
use task::{BoxFuture, Task};

/// What differs from program to program before its start.
#[derive(Clone, Copy, Debug)]
pub struct Program {
    /// For the log. It says "`name` started" when the work begins, and "`name` stopped cleanly" at a
    /// good end.
    pub name: &'static str,
    /// Where the work's HTTP router answers.
    pub http: SocketAddr,
    /// The start is given up after this time.
    pub start_within: Duration,
    /// From the first reason to stop to the end of the process. The work has three quarters of it,
    /// or all but five seconds if that is more.
    pub stop_within: Duration,
}

impl Program {
    /// The shortest [`Self::stop_within`] that lets every request end which may take `limit`, for
    /// [`Work::http_only`].
    #[must_use]
    pub fn stop_for_requests_within(limit: Duration) -> Duration {
        Times::stop_that_leaves(limit.saturating_add(TO_SEND_AN_ANSWER))
    }

    /// The grace period in seconds that Kubernetes has to give, if its default of 30 is too short.
    /// It counts from before the signal arrives, which is what the two seconds are for.
    fn needs_a_grace_period_of(&self) -> Option<u64> {
        let needed = self.stop_within.saturating_add(Duration::from_secs(2));
        let seconds = needed
            .as_secs()
            .saturating_add((needed.subsec_nanos() > 0).into());
        (seconds > 30).then_some(seconds)
    }
}

/// A request has its answer after its limit at the latest, and the client gets it after that.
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
#[must_use]
pub struct Work {
    http: Router,
    clients: Clients,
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
    /// program doesn't start. [`Program::stop_for_requests_within`] gives a stop that fits.
    pub fn http_only(router: Router, limit: Duration) -> Self {
        let waits = |stop: Stop| async move { stop.asked().await };
        Self {
            clients: Clients::AreTheWork { limit },
            ..Self::new(router, waits, |_| Ok(()))
        }
    }

    /// Requests that are allowed to run must not be cut by a stop.
    fn that_fits(self, times: &Times) -> anyhow::Result<Self> {
        if let Clients::AreTheWork { limit } = self.clients {
            anyhow::ensure!(
                limit.saturating_add(TO_SEND_AN_ANSWER) <= times.finish,
                "a request may take {limit:?}, but a stop leaves only {:?} to requests",
                times.finish
            );
        }
        Ok(self)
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
        http: Router,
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
    closers: Vec<(&'static str, BoxFuture<()>)>,
}

impl Start {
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
        self.closers.push((what, Box::pin(close)));
    }
}

/// The end of a program. `main` returns it, and the process gets its exit code from it.
///
/// Only [`run`] makes one:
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
/// use bitmagnet_program::{run, Ended, Program, Work};
///
/// fn main() -> anyhow::Result<Ended> {
///     let program = Program {
///         name: "example",
///         http: "127.0.0.1:3333".parse()?,
///         start_within: std::time::Duration::from_secs(20),
///         stop_within: std::time::Duration::from_secs(20),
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
pub fn run<F>(program: Program, start: F) -> Ended
where
    F: AsyncFnOnce(&mut Start) -> anyhow::Result<Work>,
{
    let name = program.name;
    let is_clean = match try_run(program, start) {
        Ok((report, tasks_left)) => {
            let is_clean = report.is_clean();
            if report.http == http::HttpEnd::Cut {
                tracing::warn!("a client did not end its request in time and was dropped");
            }
            if is_clean {
                tracing::info!(?report, tasks_left, "{name} stopped cleanly");
            } else {
                tracing::error!(?report, tasks_left, "{name} did not stop cleanly");
            }
            is_clean
        }
        Err(error) => {
            tracing::error!(error = format!("{error:#}"), "{name} could not start");
            false
        }
    };
    Ended { is_clean }
}

fn try_run<F>(program: Program, start: F) -> anyhow::Result<(Report, usize)>
where
    F: AsyncFnOnce(&mut Start) -> anyhow::Result<Work>,
{
    let runtime = ImpatientRuntime::new()?;
    let report = runtime.get().block_on(async {
        let signals = Signals::install().context("could not install the signal handlers")?;
        let listener = TcpListener::bind(program.http)
            .await
            .with_context(|| format!("could not listen on {} for HTTP", program.http))?;
        let http = listener.local_addr()?;
        let metrics = maybe_spawn_metrics_server()
            .await
            .context("could not start the metrics server")?;
        let metrics_address = metrics.as_ref().map(|(_, address)| *address);
        tracing::info!(%http, metrics = ?metrics_address, "{} is starting", program.name);
        if let Some(seconds) = program.needs_a_grace_period_of() {
            tracing::warn!(
                "a stop may take {:?}, so a pod needs a terminationGracePeriodSeconds of {seconds}",
                program.stop_within
            );
        }
        let outside = Outside {
            name: program.name,
            signals,
            http: Connections::new("http", listener),
            metrics: metrics.map(|(server, _)| until_told(Task::of(server))),
        };
        let times = Times::new(program.start_within, program.stop_within);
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
mod drive;
#[cfg(test)]
mod tests;
