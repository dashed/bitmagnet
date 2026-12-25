//! Which query has which transaction ID. There is one slot for each ID, and no second list that has to
//! agree with it.
//!
//! No lock, no channel and no clock are in here, so that Kani can prove what it does (`table/proofs.rs`).
//! `now` is the time since any fixed moment. `N` is the address of a node: all that matters here is whether
//! two of them are the same. `W` is the way to whoever waits for an answer.

use std::time::Duration;

#[cfg(kani)]
mod proofs;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Slot<N, W> {
    Free,
    Open {
        asked: N,
        /// The way to whoever waits for the answer, until the first answer takes it.
        way: Option<W>,
    },
    /// Its query has ended. Until then an answer can still come.
    Resting {
        asked: N,
        until: Duration,
    },
}

impl<N, W> Slot<N, W> {
    const fn is_open(&self) -> bool {
        matches!(self, Self::Open { .. })
    }

    /// No query has the ID, and it doesn't rest.
    fn is_free(&self, now: Duration) -> bool {
        match self {
            Self::Free => true,
            Self::Open { .. } => false,
            Self::Resting { until, .. } => *until <= now,
        }
    }
}

/// The only way to end one open query. [`Table::open`] makes it, and the end takes it.
#[derive(Debug)]
pub(super) struct Ticket {
    id: u16,
}

impl Ticket {
    pub(super) const fn id(&self) -> u16 {
        self.id
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum NotOpened<E> {
    /// Every ID belongs to an open query.
    AllAreOpen,
    /// As many tries as there are IDs, and each one was taken, although not all of them are.
    OnlyTakenIds,
    NoId(E),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Answer<N, W> {
    /// The first one from the node that was asked, and the way to whoever waits for it.
    First(W),
    Second,
    /// Its query has ended.
    Late,
    /// Another node was asked.
    Mismatch {
        asked: N,
    },
    Unknown,
}

#[derive(Debug)]
pub(super) struct Table<N, W> {
    slots: Vec<Slot<N, W>>,
}

impl<N: Copy + PartialEq, W> Table<N, W> {
    pub(super) fn new(ids: usize) -> Self {
        Self {
            slots: std::iter::repeat_with(|| Slot::Free).take(ids).collect(),
        }
    }

    /// Opens a query under the first ID from `draw` that is free. If none is, the one whose rest ends first
    /// goes to this query. An open one never does.
    pub(super) fn open<E>(
        &mut self,
        now: Duration,
        asked: N,
        way: W,
        mut draw: impl FnMut() -> Result<u16, E>,
    ) -> Result<Ticket, NotOpened<E>> {
        let id = match draw() {
            Ok(id) if self.is_free(id, now) => id,
            Ok(_) if self.slots.iter().any(|slot| slot.is_free(now)) => {
                self.draw_a_free_one(now, draw)?
            }
            Ok(_) => self.first_to_wake().ok_or(NotOpened::AllAreOpen)?,
            Err(_) if self.slots.iter().all(Slot::is_open) => return Err(NotOpened::AllAreOpen),
            Err(error) => return Err(NotOpened::NoId(error)),
        };
        self.slots[usize::from(id)] = Slot::Open {
            asked,
            way: Some(way),
        };
        Ok(Ticket { id })
    }

    fn is_free(&self, id: u16, now: Duration) -> bool {
        let slot = self.slots.get(usize::from(id));
        slot.is_some_and(|slot| slot.is_free(now))
    }

    fn draw_a_free_one<E>(
        &self,
        now: Duration,
        mut draw: impl FnMut() -> Result<u16, E>,
    ) -> Result<u16, NotOpened<E>> {
        for _ in 1..self.slots.len() {
            let id = draw().map_err(NotOpened::NoId)?;
            if self.is_free(id, now) {
                return Ok(id);
            }
        }
        Err(NotOpened::OnlyTakenIds)
    }

    /// The one whose rest ends first.
    fn first_to_wake(&self) -> Option<u16> {
        let ids = (0..=u16::MAX).zip(&self.slots);
        let resting = ids.filter_map(|(id, slot)| match slot {
            Slot::Resting { until, .. } => Some((id, until)),
            Slot::Free | Slot::Open { .. } => None,
        });
        let first = resting.min_by_key(|(_, until)| *until);
        first.map(|(id, _)| id)
    }

    pub(super) fn answer(&mut self, now: Duration, id: u16, from: N) -> Answer<N, W> {
        match self.slots.get_mut(usize::from(id)) {
            Some(Slot::Open { asked, way }) if *asked == from => {
                way.take().map_or(Answer::Second, Answer::First)
            }
            Some(Slot::Open { asked, .. }) => Answer::Mismatch { asked: *asked },
            Some(Slot::Resting { asked, until }) if *asked == from && now < *until => Answer::Late,
            _ => Answer::Unknown,
        }
    }

    /// Ends a query that was sent. An answer can still come, so its ID rests.
    pub(super) fn rest(&mut self, ticket: Ticket, until: Duration) {
        let slot = &mut self.slots[usize::from(ticket.id)];
        if let Slot::Open { asked, .. } = *slot {
            *slot = Slot::Resting { asked, until };
        }
    }

    /// Ends a query that was never sent. No answer can come, so its ID is free.
    pub(super) fn free(&mut self, ticket: Ticket) {
        self.slots[usize::from(ticket.id)] = Slot::Free;
    }

    pub(super) fn is_open(&self, id: u16) -> bool {
        self.slots.get(usize::from(id)).is_some_and(Slot::is_open)
    }

    #[cfg(test)]
    pub(super) fn is_resting(&self, id: u16, now: Duration) -> bool {
        let slot = self.slots.get(usize::from(id));
        slot.is_some_and(|slot| matches!(slot, Slot::Resting { .. }) && !slot.is_free(now))
    }

    pub(super) fn count_open(&self) -> usize {
        self.slots.iter().filter(|slot| slot.is_open()).count()
    }
}
