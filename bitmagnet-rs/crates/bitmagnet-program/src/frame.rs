//! What happens from the start of a program to its end, in order.
//!
//! `docs/dev/rust-rewrite/spec/program_frame.spock` is the model of this file.

use std::future::Future;

use axum::Router;
use bitmagnet_common::accept::Connections;
use bitmagnet_common::signals::{Signal, Signals};
use tokio::sync::oneshot;

use crate::http::{serve, HttpEnd};
use crate::measures::Measures;
use crate::order::{Closed, Next, WorkEnd, Working};
use crate::sealed::Routes;
use crate::stop::{Reason, Stop};
use crate::task::{BoxFuture, SaysThatItEnded, Task};
use crate::{Clients, Start, Work};

/// What the frame gets from outside before it starts anything.
pub(crate) struct Outside<S> {
    /// For the log.
    pub(crate) name: &'static str,
    pub(crate) signals: S,
    /// Nothing, if the program has no HTTP server.
    pub(crate) http: Option<Connections>,
    pub(crate) metrics: Option<MetricsServer>,
    pub(crate) measures: Measures,
}

/// Whoever hears the signals.
pub(crate) trait Ears: Send + 'static {
    fn next(&mut self) -> impl Future<Output = Signal> + Send;
}

impl Ears for Signals {
    fn next(&mut self) -> impl Future<Output = Signal> + Send {
        Self::next(self)
    }
}

/// Serves until it is told to stop, and a little longer.
pub(crate) type MetricsServer =
    Box<dyn FnOnce(oneshot::Receiver<()>) -> BoxFuture<()> + Send + 'static>;

/// How the program ended.
#[derive(Debug)]
pub(crate) struct Report {
    pub(crate) reason: Reason,
    pub(crate) work: WorkEnd,
    /// Whether nothing of it was left, also none of the parts beside it.
    pub(crate) work_is_gone: bool,
    /// What the program says about its work, if there was any.
    pub(crate) judged: anyhow::Result<()>,
    pub(crate) http: HttpEnd,
    /// What was still there when the time was over, or panicked.
    pub(crate) not_closed: Vec<&'static str>,
    pub(crate) metrics_ended: bool,
    is_clean: bool,
}

impl Report {
    /// See [`Over::is_clean`](crate::order::Over::is_clean).
    pub(crate) fn is_clean(&self) -> bool {
        self.is_clean
    }

    /// The last line of the program in the log. If it stopped cleanly, there is little to say.
    pub(crate) fn log(&self, name: &str, tasks_left: usize) {
        let Self {
            reason,
            work,
            work_is_gone,
            judged,
            http,
            not_closed,
            metrics_ended,
            is_clean,
        } = self;
        if *http == HttpEnd::Cut {
            tracing::warn!("a client did not end its request in time and was dropped");
        }
        if *is_clean {
            tracing::info!(%reason, ?work, tasks_left, "{name} stopped cleanly");
        } else {
            let error = judged.as_ref().err().map(|error| format!("{error:#}"));
            tracing::error!(
                %reason, ?work, work_is_gone, error, ?http, ?not_closed, metrics_ended, tasks_left,
                "{name} did not stop cleanly"
            );
        }
    }
}

/// Tells `stop` of every signal for as long as the task is there.
pub(crate) fn hear(mut signals: impl Ears, stop: &Stop) -> Task<()> {
    let stop = stop.clone();
    Task::spawn(async move {
        loop {
            stop.hear(signals.next().await);
        }
    })
}

/// Runs a program from its start to its end, which comes in time whatever the rest does.
///
/// The caller must be able to poll this while every task of the program is stuck.
pub(crate) async fn run<S: Ears, R: Routes, F>(stop: Stop, outside: Outside<S>, start: F) -> Report
where
    F: AsyncFnOnce(&mut Start) -> anyhow::Result<Work<R>>,
{
    let _hears_signals = hear(outside.signals, &stop);
    let metrics = outside.metrics.map(|serve| {
        let (tell, told) = oneshot::channel();
        let server = Task::spawn_part(&stop, Reason::MetricsEnded, serve(told));
        (tell, server)
    });

    let mut at_the_end = Start {
        stop: Some(stop.clone()),
        closers: Vec::new(),
        measures: outside.measures,
    };
    #[expect(clippy::disallowed_methods, reason = "a time limit")]
    let start_took_too_long = tokio::time::sleep(stop.times().start);
    let started = tokio::select! {
        biased;
        () = stop.asked() => None,
        () = start_took_too_long => {
            stop.begin_for(Reason::StartTookTooLong);
            None
        }
        work = start(&mut at_the_end) => match work.and_then(|work| work.that_fits(&stop.times())) {
            Ok(work) => Some(work),
            Err(error) => {
                tracing::error!(error = format!("{error:#}"), "could not start");
                stop.begin_for(Reason::StartFailed);
                None
            }
        }
    };

    let closers = at_the_end.closers.into_iter();
    let (mut next, judge) = match started {
        Some(work) => {
            let working = Working::begins(closers);
            let (next, judge) = run_work(outside.name, &stop, outside.http, work, working).await;
            (next, Some(judge))
        }
        None => {
            drop(outside.http);
            (Next::without_work(closers), None)
        }
    };

    at_the_end.measures.end();
    let mut not_closed = Vec::new();
    let (watched, left_open) = loop {
        next = match next {
            Next::Close((what, close), closing) => {
                let closed = match Task::spawn(close).ends_before(stop.end()).await {
                    Some(Ok(())) => Closed::Well,
                    Some(Err(_)) => Closed::Panicked,
                    None => Closed::NotInTime,
                };
                if closed != Closed::Well {
                    not_closed.push(what);
                }
                closing.over(closed)
            }
            Next::Metrics(watched, left_open) => break (watched, left_open),
        }
    };
    not_closed.extend(left_open.rev().map(|(what, _)| what));

    let metrics_ended = match metrics {
        Some((tell, mut server)) => {
            let _ = tell.send(());
            server.ends_before(stop.end()).await.is_some()
        }
        None => true,
    };
    let over = watched.over(metrics_ended);
    let reason = stop.reason().expect("only a reason to stop gets here");
    let judged = judge.map_or(Ok(()), |judge| judge());
    Report {
        reason,
        work: over.work(),
        work_is_gone: over.work_is_gone(),
        http: over.http(),
        is_clean: over.is_clean(matches!(reason, Reason::Signal(_)), judged.is_ok()),
        judged,
        not_closed,
        metrics_ended,
    }
}

type Judge = Box<dyn FnOnce() -> anyhow::Result<()> + Send>;

/// Runs the work until it ends or is dropped, and the HTTP server for as long as the work.
async fn run_work<C: DoubleEndedIterator>(
    name: &'static str,
    stop: &Stop,
    connections: Option<Connections>,
    work: Work<Option<Router>>,
    working: Working<C>,
) -> (Next<C>, Judge) {
    let (tell_http, told) = oneshot::channel();
    tracing::info!("{name} started");
    let (clients, judge) = (work.clients, work.judge);
    let mut http = connections.zip(work.http).map(|(connections, router)| {
        let says = SaysThatItEnded::new(stop, Reason::HttpEnded);
        Task::spawn(serve(connections, clients, router, told, says))
    });
    let parts = work.parts.into_iter().map(|(what, part)| {
        let asked = stop.asked();
        Task::spawn_part(stop, Reason::PartEnded(what), async move {
            tokio::select! {
                biased;
                () = asked => {}
                () = part => {}
            }
        })
    });
    let mut parts: Vec<_> = parts.collect();
    let mut work = (work.begin)(stop.clone());

    let in_time = work.ends_before(stop.time_to_drop()).await;
    // Before the rest: this is a reason to stop, if nobody had one.
    stop.begin_for(Reason::WorkEnded);
    let leaving = working.over(match in_time {
        Some(Ok(())) => WorkEnd::Ended,
        Some(Err(_)) => WorkEnd::Panicked,
        None => {
            work.abort();
            WorkEnd::Dropped
        }
    });
    // It has answered until now, so that whoever asks for the program's health sees the stop.
    #[expect(clippy::disallowed_methods, reason = "a time limit")]
    let _ = tell_http.send(match clients {
        Clients::AfterTheWork => Box::pin(tokio::time::sleep(stop.times().http)),
        Clients::AreTheWork { .. } => Box::pin(stop.time_is_up()),
    });
    // One after the other, as all have the same end, and none needs this to go on.
    let mut is_gone = in_time.is_some() || work.ends_before(stop.end()).await.is_some();
    for part in &mut parts {
        is_gone &= part.ends_before(stop.end()).await.is_some();
    }
    let http = match &mut http {
        // If the server itself has panicked, nobody has waited for its handlers.
        Some(http) => (http.ends_before(stop.end()).await)
            .and_then(Result::ok)
            .unwrap_or(HttpEnd::StillThere),
        None => HttpEnd::Closed,
    };
    let clients_are_the_work = matches!(clients, Clients::AreTheWork { .. });
    (leaving.over(is_gone, http, clients_are_the_work), judge)
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use bitmagnet_common::signals::Signal;
    use tokio::sync::mpsc;

    use super::*;
    use crate::stop::Times;
    use crate::StopLimit;

    struct ChannelEars(mpsc::UnboundedReceiver<Signal>);

    impl Ears for ChannelEars {
        async fn next(&mut self) -> Signal {
            match self.0.recv().await {
                Some(signal) => signal,
                None => std::future::pending().await,
            }
        }
    }

    fn silent_outside(signals: mpsc::UnboundedReceiver<Signal>) -> Outside<ChannelEars> {
        Outside {
            name: "test-api",
            signals: ChannelEars(signals),
            http: None,
            metrics: None,
            measures: Measures::default(),
        }
    }

    #[tokio::test(start_paused = true)]
    async fn signal_before_startup_deadline_stops_cleanly() {
        let (tx, rx) = mpsc::unbounded_channel();
        let stop = Stop::new(Times::new(
            Duration::from_secs(30),
            StopLimit::for_requests_within(Duration::from_secs(30)),
        ));
        let (entered_tx, entered_rx) = oneshot::channel();
        let mut entered = Some(entered_tx);
        let frame = tokio::spawn(async move {
            run(stop, silent_outside(rx), async move |_start| {
                if let Some(tx) = entered.take() {
                    let _ = tx.send(());
                }
                std::future::pending::<anyhow::Result<Work<()>>>().await
            })
            .await
        });
        entered_rx.await.expect("start entered");
        tokio::time::advance(Duration::from_secs(10)).await;
        tx.send(Signal::Terminate).expect("send SIGTERM");
        let report = frame.await.expect("frame joined");
        assert!(
            report.is_clean(),
            "signal before deadline must be clean: {report:?}"
        );
        assert_eq!(report.reason, Reason::Signal(Signal::Terminate));
    }

    #[tokio::test(start_paused = true)]
    async fn startup_deadline_without_signal_stops_uncleanly() {
        let (_tx, rx) = mpsc::unbounded_channel();
        let stop = Stop::new(Times::new(
            Duration::from_secs(30),
            StopLimit::for_requests_within(Duration::from_secs(30)),
        ));
        let (entered_tx, entered_rx) = oneshot::channel();
        let mut entered = Some(entered_tx);
        let frame = tokio::spawn(async move {
            run(stop, silent_outside(rx), async move |_start| {
                if let Some(tx) = entered.take() {
                    let _ = tx.send(());
                }
                std::future::pending::<anyhow::Result<Work<()>>>().await
            })
            .await
        });
        entered_rx.await.expect("start entered");
        tokio::time::advance(Duration::from_secs(31)).await;
        let report = frame.await.expect("frame joined");
        assert!(
            !report.is_clean(),
            "startup deadline without signal must not be clean: {report:?}"
        );
        assert_eq!(report.reason, Reason::StartTookTooLong);
    }
}
