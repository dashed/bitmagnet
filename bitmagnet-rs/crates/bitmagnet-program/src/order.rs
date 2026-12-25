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
    /// It was dropped, and did not even take notice of that. Or a part beside it did not.
    StillThere,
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
        let work = match self.work {
            _ if !is_gone => WorkEnd::StillThere,
            _ if clients_are_the_work && http == HttpEnd::Cut => WorkEnd::Dropped,
            work => work,
        };
        Closing::begins(self.closers, work, http)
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
        Closing::begins(closers, WorkEnd::NeverBegan, HttpEnd::Closed)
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

/// How everything has ended until now.
#[derive(Clone, Copy)]
struct SoFar {
    work: WorkEnd,
    http: HttpEnd,
    /// All that was to be closed.
    closed_well: bool,
}

impl<C: DoubleEndedIterator> Closing<C> {
    fn begins(closers: C, work: WorkEnd, http: HttpEnd) -> Next<C> {
        let begins = Self {
            left: closers,
            so_far: SoFar {
                work,
                http,
                closed_well: true,
            },
        };
        // Work that is still there, or a handler, may use what they close.
        let nobody_uses_it = work != WorkEnd::StillThere && http != HttpEnd::StillThere;
        begins.next(nobody_uses_it)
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

    pub(crate) fn http(&self) -> HttpEnd {
        self.so_far.http
    }

    /// Whether a signal stopped the program, and nothing was lost or left behind.
    ///
    /// `was_well` is what the program says about its work. A client that asks how the work is and
    /// does not end its request does not count: it is not in the program's hands.
    pub(crate) fn is_clean(&self, by_a_signal: bool, was_well: bool) -> bool {
        let SoFar {
            work,
            http,
            closed_well,
        } = self.so_far;
        by_a_signal
            && was_well
            && matches!(work, WorkEnd::NeverBegan | WorkEnd::Ended)
            && matches!(http, HttpEnd::Closed | HttpEnd::Cut)
            && closed_well
            && self.metrics_ended
    }
}
