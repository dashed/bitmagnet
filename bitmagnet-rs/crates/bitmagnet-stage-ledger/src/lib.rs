//! The books of a stage: what it holds, and what became of everything else.
//!
//! This is arithmetic only. It has no queue, no task and no clock, and as it does
//! without the standard library, it can't have them. The loop of a stage has those
//! (`stage.rs` in `bitmagnet-dht-crawler`). It says what happens, and can't change a
//! number in any other way.
//!
//! A batch that is at work is a value, [`Entry`]. Only [`Ledger::start`] makes one,
//! and [`Ledger::end`] uses it up. So a batch that ends twice, or that works without
//! a place, doesn't compile.
//!
//! ```
//! # use bitmagnet_stage_ledger::{Ending, Ledger};
//! # let mut ledger = Ledger::new(core::num::NonZeroU64::MIN);
//! assert!(ledger.take());
//! let batch = ledger.start().expect("there is room");
//! ledger.end(batch, Ending::Worked);
//! assert_eq!((ledger.counts().taken, ledger.counts().worked), (1, 1));
//! ```
//!
//! ```compile_fail,E0382
//! # use bitmagnet_stage_ledger::{Ending, Ledger};
//! # let mut ledger = Ledger::new(core::num::NonZeroU64::MIN);
//! # assert!(ledger.take());
//! # let batch = ledger.start().expect("there is room");
//! ledger.end(batch, Ending::Worked);
//! ledger.end(batch, Ending::Worked);
//! ```
//!
//! ```compile_fail,E0451
//! # use bitmagnet_stage_ledger::{Ending, Entry, Ledger};
//! # let mut ledger = Ledger::new(core::num::NonZeroU64::MIN);
//! ledger.end(Entry { items: 1, waiting: 0, acts: false }, Ending::Worked);
//! ```
//!
//! After every step, for any number of items and in any order:
//!
//! ```text
//! taken = filling + at_work + worked + gave_up + dropped + unsure + failed
//! found = waiting + handed_on + refused + results_dropped
//! ```
//!
//! No more batches than the limit are at work, and once the ledger is closed, nothing
//! goes to work any more. The model is `stage_ledger.spock`: each function here is one
//! of its actions.
//!
//! **Overflow.** Only what comes in makes a sum larger: `taken`, `found` and
//! `queue_dropped`. Every other number is a part of one of these. So all of this holds
//! for fewer than 2^64 items and results. A stage that takes a million a second needs
//! 584,000 years for that.
//!
//! **Not checked here:** an entry has to go back to the ledger that made it. Whoever
//! has two ledgers has to see to that.

#![cfg_attr(not(test), no_std)]
#![forbid(unsafe_code)]

#[cfg(test)]
mod drive;

use core::num::NonZeroU64;

/// What a stage holds, and what became of the rest. A copy shows one moment.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Counts {
    pub taken: u64,
    /// In the batch that fills up.
    pub filling: u64,
    /// In the batches that are at work.
    pub at_work: u64,
    /// Worked on, and every result handed on or refused.
    pub worked: u64,
    /// Given up by the stage itself, as the crawler stops.
    pub gave_up: u64,
    /// Dropped by somebody else: the time was up, or another batch panicked.
    pub dropped: u64,
    /// A side effect about them was dropped. It may have taken place or not.
    pub unsure: u64,
    /// Their batch panicked. If a side effect about them was running then, it may have
    /// taken place all the same.
    pub failed: u64,
    /// Never taken: they were still in the queue at the end.
    pub queue_dropped: u64,

    pub found: u64,
    /// The results of batches at work that are not in the next queue yet.
    pub waiting: u64,
    pub handed_on: u64,
    /// The next queue was closed.
    pub refused: u64,
    pub results_dropped: u64,

    /// The side effects that were dropped, those that `unsure` is about.
    pub acts_dropped: u64,
}

#[derive(Debug)]
pub struct Ledger {
    counts: Counts,
    batches: u64,
    limit: u64,
    is_closed: bool,
}

/// A batch at work. Whoever has it must give it back to [`Ledger::end`]. If that is
/// forgotten, its items stay `at_work` and its place stays taken.
#[derive(Debug)]
#[must_use]
pub struct Entry {
    /// Those that are not done yet.
    items: u64,
    waiting: u64,
    /// A side effect about all of them runs.
    acts: bool,
}

/// Whether the next stage took a result.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HandedOn {
    Taken,
    /// Its queue is closed. The result is lost, and the stage goes on.
    Refused,
}

/// How the work on a batch ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Ending {
    Worked,
    GaveUp,
    /// Somebody else ended it.
    Dropped,
    Panicked,
}

impl Ledger {
    /// For a stage that works on no more than so many batches at once.
    pub fn new(limit: NonZeroU64) -> Self {
        Self::with_limit(limit.get())
    }

    /// `bitmagnet-proofs` starts here and not at [`Self::new`], since the translator
    /// does not know `NonZeroU64`. With a limit of 0 nothing would ever go to work.
    fn with_limit(limit: u64) -> Self {
        Self {
            counts: Counts::default(),
            batches: 0,
            limit,
            is_closed: false,
        }
    }

    pub const fn counts(&self) -> Counts {
        self.counts
    }

    pub const fn limit(&self) -> u64 {
        self.limit
    }

    /// Whether one more batch may go to work.
    pub const fn has_room(&self) -> bool {
        !self.is_closed && self.batches < self.limit
    }

    /// An item came out of the queue. `true`: it is in the batch that fills up now.
    /// `false`: the stage is closed, the item is counted, and the caller has to drop it.
    #[must_use]
    pub fn take(&mut self) -> bool {
        if self.is_closed {
            self.counts.queue_dropped += 1;
            return false;
        }
        self.counts.taken += 1;
        self.counts.filling += 1;
        true
    }

    /// The batch that fills up goes to work, if it may ([`Self::has_room`]).
    pub fn start(&mut self) -> Option<Entry> {
        if !self.has_room() {
            return None;
        }
        let items = self.counts.filling;
        self.counts.filling = 0;
        self.counts.at_work += items;
        self.batches += 1;
        Some(Entry {
            items,
            waiting: 0,
            acts: false,
        })
    }

    /// The work on a batch has a result for the next stage.
    pub fn find(&mut self, entry: &mut Entry) {
        entry.waiting += 1;
        self.counts.waiting += 1;
        self.counts.found += 1;
    }

    /// A result has left the batch. `false`: none was waiting, so the caller has made a
    /// mistake. Nothing has changed then.
    #[must_use]
    pub fn hand_on(&mut self, entry: &mut Entry, how: HandedOn) -> bool {
        if entry.waiting == 0 {
            return false;
        }
        entry.waiting -= 1;
        self.counts.waiting -= 1;
        match how {
            HandedOn::Taken => self.counts.handed_on += 1,
            HandedOn::Refused => self.counts.refused += 1,
        }
        true
    }

    /// The batch is through with so many of its items, and the others stay at work.
    /// `false`: it has fewer, so the caller has made a mistake. Nothing has changed then.
    #[must_use]
    pub fn done(&mut self, entry: &mut Entry, items: u64) -> bool {
        if items > entry.items {
            return false;
        }
        entry.items -= items;
        self.counts.at_work -= items;
        self.counts.worked += items;
        true
    }

    /// The work on a batch has ended, and its place is free. The results that still
    /// wait are dropped with it.
    ///
    /// A side effect that still runs is dropped too. The items are `unsure` then,
    /// whatever `how` says, unless the batch panicked.
    pub fn end(&mut self, entry: Entry, how: Ending) {
        self.batches -= 1;
        self.counts.at_work -= entry.items;
        self.counts.waiting -= entry.waiting;
        self.counts.results_dropped += entry.waiting;
        match how {
            Ending::Panicked => self.counts.failed += entry.items,
            _ if entry.acts => {
                self.counts.unsure += entry.items;
                self.counts.acts_dropped += 1;
            }
            Ending::Worked => self.counts.worked += entry.items,
            Ending::GaveUp => self.counts.gave_up += entry.items,
            Ending::Dropped => self.counts.dropped += entry.items,
        }
    }

    /// The stage ends. The batch that fills up is dropped, and nothing goes to work any
    /// more. The batches at work end one by one.
    pub fn close(&mut self) {
        self.is_closed = true;
        self.counts.dropped += self.counts.filling;
        self.counts.filling = 0;
    }
}

impl Entry {
    /// How many are not done yet.
    pub const fn items(&self) -> u64 {
        self.items
    }

    /// A side effect about all items that are left begins. The others have to be
    /// [`Ledger::done`] before.
    pub fn act(&mut self) {
        self.acts = true;
    }

    /// The side effect has ended.
    pub fn has_acted(&mut self) {
        self.acts = false;
    }
}
