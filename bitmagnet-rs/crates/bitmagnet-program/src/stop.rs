//! The one clock of a stop.

use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use bitmagnet_common::signals::Signal;
use tokio::sync::watch;
use tokio::time::Instant;

use crate::StopLimit;

#[cfg(kani)]
mod proofs;

/// Why a program stops. The first reason counts.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Reason {
    Signal(Signal),
    StartFailed,
    StartTookTooLong,
    /// The work asked for it, and said why.
    Asked(&'static str),
    WorkEnded,
    /// Something that [`Work::beside`](crate::Work::beside) runs has ended, or panicked.
    PartEnded(&'static str),
    HttpEnded,
    MetricsEnded,
}

impl fmt::Display for Reason {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Signal(signal) => signal.fmt(formatter),
            Self::StartFailed => formatter.write_str("the start failed"),
            Self::StartTookTooLong => formatter.write_str("the start took too long"),
            Self::Asked(why) => formatter.write_str(why),
            Self::WorkEnded => formatter.write_str("the work ended by itself"),
            Self::PartEnded(what) => write!(formatter, "{what} ended by itself"),
            Self::HttpEnded => formatter.write_str("the HTTP server ended by itself"),
            Self::MetricsEnded => formatter.write_str("the metrics server ended by itself"),
        }
    }
}

/// How the time of a start and of a stop is shared out.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Times {
    pub(crate) start: Duration,
    /// From the reason to stop until the work hears that its time is up.
    pub(crate) finish: Duration,
    /// From then until the work is dropped as it is.
    pub(crate) count: Duration,
    /// From then until the program ends, whatever is left.
    pub(crate) last: Duration,
    /// How much of `last` a client can take that does not end its request.
    pub(crate) http: Duration,
}

impl Times {
    /// Of a stop within 20 seconds the work has 15, and 2.5 more to count what is left.
    pub(crate) fn new(start_within: Duration, stop: StopLimit) -> Self {
        // An `Instant` can't be moved by any number of seconds. Nobody waits longer than this.
        const DAY: Duration = Duration::from_secs(24 * 60 * 60);
        /// For what comes after the work, unless the whole stop is short.
        const RESERVE: Duration = Duration::from_secs(5);
        let (finish, reserve) = match stop {
            StopLimit::Whole(stop) => {
                let stop = stop.min(DAY);
                let reserve = (stop / 4).min(RESERVE);
                (stop - reserve, reserve)
            }
            StopLimit::OfTheWork(finish) => (finish.min(DAY), RESERVE),
        };
        let count = reserve / 2;
        let last = reserve - count;
        Self {
            start: start_within.min(DAY),
            finish,
            count,
            last,
            http: last / 2,
        }
    }

    /// The longest that a stop takes.
    pub(crate) fn stop(&self) -> Duration {
        self.finish + self.count + self.last
    }

    /// The grace period in seconds that a pod needs, if the 30 that Kubernetes gives by default are
    /// too short. It counts from before the signal arrives, which is what the two seconds are for.
    pub(crate) fn grace_period(&self) -> Option<u64> {
        let needed = self.stop() + Duration::from_secs(2);
        let seconds = needed.as_secs() + u64::from(needed.subsec_nanos() > 0);
        (seconds > 30).then_some(seconds)
    }

    /// How long after the reason to stop the time to finish is up. `hurried` is how long after it
    /// the second signal came.
    pub(crate) fn finish_ends_after(&self, hurried: Option<Duration>) -> Duration {
        hurried.map_or(self.finish, |hurried| hurried.min(self.finish))
    }
}

#[derive(Clone, Copy, Debug, Default)]
struct Asked {
    first: Option<(Reason, Instant)>,
    signals: u32,
    /// When the second signal came.
    hurried: Option<Instant>,
}

/// Tells the work when to stop.
///
/// Only [`run`](crate::run) makes one, so whoever has one is in a program that listens to signals
/// and ends in time:
///
/// ```compile_fail
/// let stop = bitmagnet_program::Stop {};
/// ```
#[derive(Clone, Debug)]
pub struct Stop {
    asked: watch::Sender<Asked>,
    times: Times,
}

/// Resolves when the time to finish is up: at the end of its limit, or at the second signal.
///
/// The work then drops what it still has, counts that, and ends. It has a little time for that, and
/// is then dropped itself. [`Stop::begin`] is the only way to one.
pub struct TimeIsUp(Pin<Box<dyn Future<Output = ()> + Send>>);

impl Future for TimeIsUp {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<()> {
        self.0.as_mut().poll(context)
    }
}

impl Stop {
    pub(crate) fn new(times: Times) -> Self {
        let (asked, _) = watch::channel(Asked::default());
        Self { asked, times }
    }

    /// For a test of some work without its program. The time to finish is as long as the test says.
    #[cfg(feature = "test-support")]
    #[must_use]
    pub fn for_a_test(finish: Duration) -> Self {
        Self::new(Times::new(finish, StopLimit::OfTheWork(finish)))
    }

    /// Resolves when the program has to stop: at a signal, because a part of the program has ended,
    /// or because somebody called [`Self::begin`]. From then on the work takes nothing new and
    /// finishes what it has.
    pub fn asked(&self) -> impl Future<Output = ()> + Send + 'static {
        let mut asked = self.asked.subscribe();
        async move {
            // It fails if nobody is left who could ask. The program is over then.
            let _ = asked.wait_for(|asked| asked.first.is_some()).await;
        }
    }

    /// Asks the whole program to stop, if nothing has yet. Its time begins now, and `why` is in the
    /// log. If the program is stopping already, this changes nothing.
    ///
    /// Whoever waits for a clock of their own gets it only here, so nobody can wait for one that
    /// was never started.
    pub fn begin(&self, why: &'static str) -> TimeIsUp {
        self.begin_for(Reason::Asked(why));
        self.time_is_up()
    }

    /// Resolves when the time that a stop leaves is over, and never before [`Self::asked`].
    pub fn time_is_up(&self) -> TimeIsUp {
        let stop = self.clone();
        TimeIsUp(Box::pin(stop.after_the_time_to_finish(Duration::ZERO)))
    }

    pub(crate) fn begin_for(&self, reason: Reason) {
        let now = Instant::now();
        let is_first = self.asked.send_if_modified(|asked| {
            let is_first = asked.first.is_none();
            asked.first.get_or_insert((reason, now));
            is_first
        });
        if is_first {
            tracing::info!(%reason, "stopping");
        }
    }

    pub(crate) fn hear(&self, signal: Signal) {
        self.begin_for(Reason::Signal(signal));
        let now = Instant::now();
        let is_second = self.asked.send_if_modified(|asked| {
            asked.signals = asked.signals.saturating_add(1);
            let is_second = asked.signals == 2;
            if is_second {
                asked.hurried = Some(now);
            }
            is_second
        });
        if is_second {
            tracing::warn!(%signal, "a second signal: the time to finish is up");
        }
    }

    pub(crate) fn times(&self) -> Times {
        self.times
    }

    pub(crate) fn reason(&self) -> Option<Reason> {
        self.asked.borrow().first.map(|(reason, _)| reason)
    }

    /// Resolves when work that is still there is dropped.
    pub(crate) fn time_to_drop(&self) -> impl Future<Output = ()> + Send + 'static {
        self.clone().after_the_time_to_finish(self.times.count)
    }

    /// Resolves when the program ends, whatever is still there.
    pub(crate) fn end(&self) -> impl Future<Output = ()> + Send + 'static {
        self.clone()
            .after_the_time_to_finish(self.times.count + self.times.last)
    }

    async fn after_the_time_to_finish(self, more: Duration) {
        let mut asked = self.asked.subscribe();
        loop {
            let up = self.time_to_finish_ends(&asked.borrow_and_update());
            #[expect(clippy::disallowed_methods, reason = "a time limit")]
            let wait = async {
                match up {
                    Some(up) => tokio::time::sleep_until(up + more).await,
                    None => std::future::pending().await,
                }
            };
            tokio::select! {
                biased;
                () = wait => return,
                changed = asked.changed() => changed.expect("this holds a sender itself"),
            }
        }
    }

    fn time_to_finish_ends(&self, asked: &Asked) -> Option<Instant> {
        let (_, began) = asked.first?;
        let hurried = asked.hurried.map(|hurried| hurried.duration_since(began));
        Some(began + self.times.finish_ends_after(hurried))
    }
}

#[cfg(test)]
impl Stop {
    /// When the clock of the stop began.
    pub(crate) fn began(&self) -> Option<Instant> {
        self.asked.borrow().first.map(|(_, began)| began)
    }
}
