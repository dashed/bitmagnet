//! What a program does after what, from the end of its start to its own end.
//!
//! [`run`](crate::frame::run) does what these say, and answers. Each can be answered only once, and the
//! answer is the only way on. So `run` can't leave out a step, repeat one or change their order.
//! There is no clock, no task and no text in here, so all of it can be proven, for every answer.

use crate::http::HttpEnd;

/// How the work ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum WorkEnd {
    /// The start did not come to its end, so nothing was done.
    NeverBegan,
    /// By itself. Whether that was as it should be is for the program to say.
    Ended,
    Panicked,
    /// Its time was up, and it was dropped.
    Dropped,
}

/// Now the work runs, until it ends or has to be dropped.
#[must_use]
pub(crate) struct Working<C> {
    closers: C,
}

impl<C: DoubleEndedIterator> Working<C> {
    pub(crate) fn begins(closers: C) -> Self {
        Self { closers }
    }

    /// `work` is how it ended, or [`WorkEnd::Dropped`] if it has to be dropped now.
    pub(crate) fn over(self, work: WorkEnd) -> Leaving<C> {
        let Self { closers } = self;
        Leaving { closers, work }
    }
}

/// Now the HTTP server is told that it is over, and the program waits for it, for work that it has
/// dropped, and for the parts beside the work. Until now the server has answered, so that whoever
/// asks for the program's health sees the stop.
#[must_use]
pub(crate) struct Leaving<C> {
    closers: C,
    work: WorkEnd,
}

impl<C: DoubleEndedIterator> Leaving<C> {
    /// `is_gone` says whether the work and every part beside it are.
    pub(crate) fn over(self, is_gone: bool, http: HttpEnd, clients_are_the_work: bool) -> Next<C> {
        let so_far = SoFar {
            work: self.work,
            is_gone,
            http,
            clients_are_the_work,
            closed_well: true,
        };
        Closing::begins(self.closers, so_far)
    }
}

/// What comes after the work.
#[must_use]
pub(crate) enum Next<C: Iterator> {
    /// Close this one.
    Close(C::Item, Closing<C>),
    /// Tell the metrics server that it is over, and wait for it. What is left over here stays as it
    /// is: the time is over, or somebody may still use it.
    Metrics(Watched, C),
}

impl<C: DoubleEndedIterator> Next<C> {
    /// After a start that did not come to its end.
    pub(crate) fn without_work(closers: C) -> Self {
        let so_far = SoFar {
            work: WorkEnd::NeverBegan,
            is_gone: true,
            http: HttpEnd::Closed,
            clients_are_the_work: false,
            closed_well: true,
        };
        Closing::begins(closers, so_far)
    }
}

/// How a closer ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Closed {
    Well,
    Panicked,
    /// The time was over, and it was dropped.
    NotInTime,
}

/// Now what the start has registered is closed, the last one first. What is closed later may be used
/// by what is closed before it.
#[must_use]
pub(crate) struct Closing<C> {
    left: C,
    so_far: SoFar,
}

/// How everything has ended until now. Each has a place of its own, so nothing that comes later can
/// hide it.
#[derive(Clone, Copy)]
struct SoFar {
    work: WorkEnd,
    /// The work and every part beside it.
    is_gone: bool,
    http: HttpEnd,
    clients_are_the_work: bool,
    /// All that was to be closed.
    closed_well: bool,
}

impl<C: DoubleEndedIterator> Closing<C> {
    fn begins(left: C, so_far: SoFar) -> Next<C> {
        // Work that is still there, or a handler, may use what they close.
        let nobody_uses_it = so_far.is_gone && so_far.http != HttpEnd::StillThere;
        Self { left, so_far }.next(nobody_uses_it)
    }

    pub(crate) fn over(mut self, closed: Closed) -> Next<C> {
        self.so_far.closed_well &= closed == Closed::Well;
        self.next(closed != Closed::NotInTime)
    }

    fn next(mut self, may_go_on: bool) -> Next<C> {
        let next = if may_go_on {
            self.left.next_back()
        } else {
            None
        };
        match next {
            Some(closer) => Next::Close(closer, self),
            None => Next::Metrics(Watched(self.so_far), self.left),
        }
    }
}

/// Now the metrics server is told that it is over. It comes last, so that whoever watches the
/// program sees its whole stop.
#[must_use]
pub(crate) struct Watched(SoFar);

impl Watched {
    pub(crate) fn over(self, metrics_ended: bool) -> Over {
        Over {
            so_far: self.0,
            metrics_ended,
        }
    }
}

/// The program is over.
pub(crate) struct Over {
    so_far: SoFar,
    metrics_ended: bool,
}

impl Over {
    pub(crate) fn work(&self) -> WorkEnd {
        self.so_far.work
    }

    /// Whether nothing of the work was left when the time was over.
    pub(crate) fn work_is_gone(&self) -> bool {
        self.so_far.is_gone
    }

    pub(crate) fn http(&self) -> HttpEnd {
        self.so_far.http
    }

    /// Whether a signal stopped the program, and nothing was lost or left behind.
    ///
    /// `was_well` is what the program says about its work. A client that was cut is lost work if the
    /// clients are the work. If it only asks how the work is, it does not count: it is not in the
    /// program's hands.
    pub(crate) fn is_clean(&self, by_a_signal: bool, was_well: bool) -> bool {
        let so_far = self.so_far;
        let served_well = match so_far.http {
            HttpEnd::Closed => true,
            HttpEnd::Cut => !so_far.clients_are_the_work,
            HttpEnd::Broken | HttpEnd::StillThere => false,
        };
        by_a_signal
            && was_well
            && matches!(so_far.work, WorkEnd::NeverBegan | WorkEnd::Ended)
            && so_far.is_gone
            && served_well
            && so_far.closed_well
            && self.metrics_ended
    }
}

#[cfg(kani)]
mod proofs;
