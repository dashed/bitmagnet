//! Which open query has which transaction ID.
//!
//! A query to a node gets an ID of two bytes, and the answer brings it back. All that
//! is known of an answer is its ID and where it comes from. So an ID belongs to one
//! query at a time, and after the end of a query that was sent it rests, until no
//! answer to that query can come any more.
//!
//! There is one slot for each ID, and no second list that has to agree with it. No
//! lock, no channel and no clock are in here: `transaction.rs` of `bitmagnet-dht` has
//! those. `now` is the time since any fixed moment, in any unit. `N` is the address of
//! a node, and all that matters here is whether two of them are the same. `W` is the
//! way to whoever waits for the answer.
//!
//! ```
//! use bitmagnet_query_ids::{Answer, QueryIds};
//! let mut ids = QueryIds::new(9);
//! let ticket = ids.open(0, "node", "me", 7).expect("no ID is taken");
//! assert_eq!(ticket.id(), 7);
//! assert!(matches!(ids.answer(1, 7, "stranger"), Answer::Mismatch { .. }));
//! assert!(matches!(ids.answer(1, 7, "node"), Answer::First("me")));
//! ids.end(ticket, Some(20)); // until then, a second answer can still come
//! assert!(ids.is_taken(19, 7) && !ids.is_taken(20, 7));
//! ```
//!
//! Only [`QueryIds::open`] makes a [`Ticket`], and [`QueryIds::end`] uses it up. So a
//! query that ends twice, or one that ends without its ticket, doesn't compile:
//!
//! ```compile_fail,E0382
//! # use bitmagnet_query_ids::QueryIds;
//! # let mut ids = QueryIds::new(9);
//! # let ticket = ids.open(0, "node", "me", 7).expect("no ID is taken");
//! ids.end(ticket, None);
//! ids.end(ticket, None);
//! ```
//!
//! ```compile_fail,E0451
//! # use bitmagnet_query_ids::{QueryIds, Ticket};
//! # let mut ids = QueryIds::<&str, &str>::new(9);
//! ids.end(Ticket { id: 7 }, None);
//! ```
//!
//! What holds for every history of calls is in `bitmagnet-proofs/QueryIds`.
//!
//! **Not checked here:** a ticket has to go back to where it is from. Whoever has two
//! of these has to see to that.

#![cfg_attr(not(test), no_std)]
#![forbid(unsafe_code)]

extern crate alloc;

use alloc::vec::Vec;

#[derive(Debug)]
enum Slot<N, W> {
    Free,
    /// Its query is open, and nobody has answered yet.
    Waiting {
        asked: N,
        way: W,
    },
    /// Its query is open, and has its answer.
    Answered {
        asked: N,
    },
    /// Its query has ended. Until then an answer can still come.
    Resting {
        asked: N,
        until: u64,
    },
}

/// The only way to end one open query. [`QueryIds::open`] makes it, and
/// [`QueryIds::end`] takes it.
#[derive(Debug)]
#[must_use]
pub struct Ticket {
    id: u16,
}

impl Ticket {
    #[must_use]
    pub const fn id(&self) -> u16 {
        self.id
    }
}

/// What an answer is, going by its ID and where it comes from.
#[derive(Debug)]
pub enum Answer<N, W> {
    /// The first one from the node that was asked, and the way to whoever waits for it.
    First(W),
    /// That node has answered before.
    Second,
    /// Its query has ended.
    Late,
    /// Another node was asked.
    Mismatch { asked: N },
    /// No query has this ID.
    Unknown,
}

#[derive(Debug)]
pub struct QueryIds<N, W> {
    slots: Vec<Slot<N, W>>,
}

impl<N: Copy + PartialEq, W> QueryIds<N, W> {
    /// It gives out the IDs from 0 to `last`.
    #[must_use]
    pub fn new(last: u16) -> Self {
        let ids = last as usize + 1;
        let mut slots = Vec::new();
        while slots.len() < ids {
            slots.push(Slot::Free);
        }
        Self { slots }
    }

    /// Opens a query to `asked`, under the first ID from `first` on that is not taken.
    /// After the last ID comes 0.
    ///
    /// Nothing is opened if each ID belongs to an open query or still rests.
    pub fn open(&mut self, now: u64, asked: N, way: W, first: u16) -> Option<Ticket> {
        let place = self.untaken(now, first as usize);
        if place < self.slots.len() {
            self.slots[place] = Slot::Waiting { asked, way };
            Some(Ticket { id: place as u16 })
        } else {
            None
        }
    }

    /// The first place from `first` on that is not taken, or one behind the last.
    fn untaken(&self, now: u64, first: usize) -> usize {
        let places = self.slots.len();
        let mut place = if first < places { first } else { 0 };
        let mut left = places;
        while left > 0 && self.has_taken(place, now) {
            place = if place + 1 < places { place + 1 } else { 0 };
            left -= 1;
        }
        if left > 0 {
            place
        } else {
            places
        }
    }

    fn has_taken(&self, place: usize, now: u64) -> bool {
        match &self.slots[place] {
            Slot::Free => false,
            Slot::Waiting { .. } | Slot::Answered { .. } => true,
            Slot::Resting { until, .. } => now < *until,
        }
    }

    /// An answer has come from `from`.
    pub fn answer(&mut self, now: u64, id: u16, from: N) -> Answer<N, W> {
        let place = id as usize;
        if place >= self.slots.len() {
            return Answer::Unknown;
        }
        match core::mem::replace(&mut self.slots[place], Slot::Free) {
            Slot::Free => Answer::Unknown,
            Slot::Waiting { asked, way } => {
                if asked == from {
                    self.slots[place] = Slot::Answered { asked };
                    Answer::First(way)
                } else {
                    self.slots[place] = Slot::Waiting { asked, way };
                    Answer::Mismatch { asked }
                }
            }
            Slot::Answered { asked } => {
                self.slots[place] = Slot::Answered { asked };
                if asked == from {
                    Answer::Second
                } else {
                    Answer::Mismatch { asked }
                }
            }
            Slot::Resting { asked, until } => {
                self.slots[place] = Slot::Resting { asked, until };
                if now < until && asked == from {
                    Answer::Late
                } else {
                    Answer::Unknown
                }
            }
        }
    }

    /// Ends a query. From then on no answer is the first one of this query, so what has
    /// come before is all that there will be.
    ///
    /// Until `until` an answer can still come, so the ID rests. If the query was never
    /// sent, none can come, and `until` is `None`.
    pub fn end(&mut self, ticket: Ticket, until: Option<u64>) {
        let place = ticket.id as usize;
        if place >= self.slots.len() {
            return; // The ticket is not from here.
        }
        self.slots[place] = match core::mem::replace(&mut self.slots[place], Slot::Free) {
            Slot::Waiting { asked, .. } | Slot::Answered { asked } => match until {
                Some(until) => Slot::Resting { asked, until },
                None => Slot::Free,
            },
            other => other, // The ticket is not from here.
        };
    }

    /// Whether no query can get this ID now: it belongs to an open one, or still rests.
    #[must_use]
    pub fn is_taken(&self, now: u64, id: u16) -> bool {
        let place = id as usize;
        place < self.slots.len() && self.has_taken(place, now)
    }

    /// Whether an open query has this ID.
    #[must_use]
    pub fn is_open(&self, id: u16) -> bool {
        let place = id as usize;
        place < self.slots.len() && self.has_open(place)
    }

    fn has_open(&self, place: usize) -> bool {
        match &self.slots[place] {
            Slot::Free | Slot::Resting { .. } => false,
            Slot::Waiting { .. } | Slot::Answered { .. } => true,
        }
    }

    #[must_use]
    pub fn count_open(&self) -> usize {
        let mut open = 0;
        let mut place = 0;
        while place < self.slots.len() {
            if self.has_open(place) {
                open += 1;
            }
            place += 1;
        }
        open
    }
}
