//! What the loop that takes every datagram does about each thing that happens to it.
//!
//! [`run`](super::DhtConcurrentSupervisor::run) says here what has happened, and does what it is told.
//! There is no socket, no task, no clock and no message in here. So all of it can be proven, for
//! everything that can happen and in any order.

use std::time::Duration;

use crate::failed_receive::wait_after;

/// Something that has happened to the loop. What a peer sends can only bring about a [`Received`], and a
/// reply that can't be sent is no event at all: it is counted where it is sent.
///
/// [`Received`]: Event::Received
pub(super) enum Event<E, F> {
    /// Somebody wants the loop to stop.
    Stop,
    /// A query has its answer, or its answer could not be sent.
    Answered,
    /// A bug in this program: a task has panicked, or ended without being asked.
    Fault(F),
    /// A datagram, whatever is in it.
    Received,
    ReceiveFailed(E),
}

/// What the loop does next.
pub(super) enum Next<E, F> {
    GoOn,
    /// Goes on, but receives nothing for so long.
    Pause(Duration, E),
    End(Ending<E, F>),
}

/// Why the loop ends. Before it does, it stops all of its tasks and waits for them.
pub(super) enum Ending<E, F> {
    Stopped,
    Fault(F),
    /// So many receives in a row have failed that the socket must be gone. This is the last error.
    SocketGone(E),
}

/// What the loop has to remember from one event to the next.
#[derive(Default)]
pub(super) struct Memory {
    failed_in_a_row: u32,
}

impl Memory {
    pub(super) fn after<E, F>(&mut self, event: Event<E, F>) -> Next<E, F> {
        match event {
            Event::Stop => Next::End(Ending::Stopped),
            Event::Fault(fault) => Next::End(Ending::Fault(fault)),
            Event::Answered => Next::GoOn,
            Event::Received => {
                self.failed_in_a_row = 0;
                Next::GoOn
            }
            Event::ReceiveFailed(error) => {
                self.failed_in_a_row = self.failed_in_a_row.saturating_add(1);
                match wait_after(self.failed_in_a_row) {
                    Some(wait) => Next::Pause(wait, error),
                    None => Next::End(Ending::SocketGone(error)),
                }
            }
        }
    }
}

/// What becomes of a query. Neither ends the loop.
pub(super) enum Taken<P, D> {
    /// Its answer keeps this place until it has been sent, or could not be.
    Answer(P),
    /// `None` if there was no place for it.
    Refuse(Option<D>),
}

/// Whoever finds no place is refused without asking `admit`, so that this uses up nothing of what the
/// peer may still ask. Whoever isn't admitted gives the place back at once.
pub(super) fn take<P, D>(place: Option<P>, admit: impl FnOnce() -> Result<(), D>) -> Taken<P, D> {
    let Some(place) = place else {
        return Taken::Refuse(None);
    };
    match admit() {
        Ok(()) => Taken::Answer(place),
        Err(denial) => Taken::Refuse(Some(denial)),
    }
}

#[cfg(kani)]
mod proofs;
