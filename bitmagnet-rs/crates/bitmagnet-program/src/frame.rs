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
    pub(crate) http: HttpEnd,
    /// What was still there when the time was over, or panicked.
    pub(crate) not_closed: Vec<&'static str>,
    pub(crate) metrics_ended: bool,
}

#[derive(Debug)]
pub(crate) enum WorkEnd {
    /// The start did not come to its end, so nothing was done.
    NeverBegan,
    Ended(anyhow::Result<()>),
    Panicked,
    /// Its time was up, and it was dropped.
    Dropped,
    /// It was dropped, and did not even take notice of that.
    StillThere,
}

impl Report {
    /// Whether a signal stopped the program, and nothing was lost or left behind. A client that
    /// asks how the work is and does not end its request does not count: it is not in the program's
    /// hands.
    pub(crate) fn is_clean(&self) -> bool {
        matches!(self.reason, Reason::Signal(_))
            && matches!(self.work, WorkEnd::NeverBegan | WorkEnd::Ended(Ok(())))
            && matches!(self.http, HttpEnd::Closed | HttpEnd::Cut)
            && self.not_closed.is_empty()
            && self.metrics_ended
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

    let (work, http, judge) = match started {
        Some(work) => {
            let (work, http, judge) = run_work(outside.name, &stop, outside.http, work).await;
            (work, http, Some(judge))
        }
        None => {
            drop(outside.http);
            (WorkEnd::NeverBegan, HttpEnd::Closed, None)
        }
    };

    at_the_end.measures.end();
    // Work that is still there, or a handler, may use what they close.
    let nobody_uses_it = !work.may_still_run() && !http.may_still_run();
    let mut not_closed = Vec::new();
    let mut is_time_left = nobody_uses_it;
    for (what, close) in at_the_end.closers.into_iter().rev() {
        let closed = if is_time_left {
            Task::spawn(close).ends_before(stop.end()).await
        } else {
            None
        };
        is_time_left = closed.is_some();
        if !matches!(closed, Some(Ok(()))) {
            not_closed.push(what);
        }
    }

    // Whoever watches the program sees its whole stop.
    let metrics_ended = match metrics {
        Some((tell, mut server)) => {
            let _ = tell.send(());
            server.ends_before(stop.end()).await.is_some()
        }
        None => true,
    };
    Report {
        reason: stop.reason().expect("only a reason to stop gets here"),
        work: judge.map_or(WorkEnd::NeverBegan, |judge| work.judged(judge)),
        http,
        not_closed,
        metrics_ended,
    }
}

type Judge = Box<dyn FnOnce() -> anyhow::Result<()> + Send>;

/// Runs the work until it ends or is dropped, and the HTTP server for as long as the work.
async fn run_work(
    name: &'static str,
    stop: &Stop,
    connections: Option<Connections>,
    work: Work<Option<Router>>,
) -> (WorkEnd, HttpEnd, Judge) {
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
    if in_time.is_none() {
        work.abort();
    }
    // It has answered until now, so that whoever asks for the program's health sees the stop.
    #[expect(clippy::disallowed_methods, reason = "a time limit")]
    let _ = tell_http.send(match clients {
        Clients::AfterTheWork => Box::pin(tokio::time::sleep(stop.times().http)),
        Clients::AreTheWork { .. } => Box::pin(stop.time_is_up()),
    });
    let (work, http) = tokio::join!(
        async {
            let work = match in_time {
                Some(Ok(())) => WorkEnd::Ended(Ok(())),
                Some(Err(_)) => WorkEnd::Panicked,
                None => match work.ends_before(stop.end()).await {
                    Some(_) => WorkEnd::Dropped,
                    None => WorkEnd::StillThere,
                },
            };
            for part in &mut parts {
                if part.ends_before(stop.end()).await.is_none() {
                    return WorkEnd::StillThere;
                }
            }
            work
        },
        async {
            match &mut http {
                // If the server itself has panicked, nobody has waited for its handlers.
                Some(http) => (http.ends_before(stop.end()).await)
                    .and_then(Result::ok)
                    .unwrap_or(HttpEnd::StillThere),
                None => HttpEnd::Closed,
            }
        },
    );
    let work = match (clients, http) {
        (Clients::AreTheWork { .. }, HttpEnd::Cut) if !work.may_still_run() => WorkEnd::Dropped,
        _ => work,
    };
    (work, http, judge)
}

impl WorkEnd {
    /// Whether it may still use what the program closes at its end.
    fn may_still_run(&self) -> bool {
        match self {
            Self::StillThere => true,
            Self::NeverBegan | Self::Ended(_) | Self::Panicked | Self::Dropped => false,
        }
    }

    /// The program says itself whether its work ended as it should.
    fn judged(self, judge: Judge) -> Self {
        let verdict = judge();
        match self {
            Self::Ended(_) => Self::Ended(verdict),
            other => {
                if let Err(error) = verdict {
                    tracing::error!(error = format!("{error:#}"), "the work did not end");
                }
                other
            }
        }
    }
}
