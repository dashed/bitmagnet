//! The books of a stage: what it holds, what became of everything else, and what its loop
//! does next.
//!
//! This is arithmetic only. It has no queue, no task and no clock, and as it does
//! without the standard library, it can't have them. The loop of a stage has those
//! (`stage.rs` in `bitmagnet-dht-crawler`). It says what happens, and can't change a
//! number in any other way. What it does then is up to [`Ledger::next`].
//!
//! A batch that is at work is a value, [`Entry`]. Only [`Ledger::start`] makes one,
//! and [`Ledger::end`] uses it up. So a batch that ends twice, or that works without
//! a place, doesn't compile.
//!
//! ```
//! # use bitmagnet_stage_ledger::{Ending, Ledger};
//! # let one = core::num::NonZeroU64::MIN;
//! # let mut ledger = Ledger::new(one, one);
//! assert!(ledger.take());
//! let batch = ledger.start().expect("there is room");
//! ledger.end(batch, Ending::WentOn);
//! assert_eq!((ledger.counts().taken, ledger.counts().went_on), (1, 1));
//! ```
//!
//! ```compile_fail,E0382
//! # use bitmagnet_stage_ledger::{Ending, Ledger};
//! # let one = core::num::NonZeroU64::MIN;
//! # let mut ledger = Ledger::new(one, one);
//! # assert!(ledger.take());
//! # let batch = ledger.start().expect("there is room");
//! ledger.end(batch, Ending::WentOn);
//! ledger.end(batch, Ending::WentOn);
//! ```
//!
//! ```compile_fail,E0451
//! # use bitmagnet_stage_ledger::{Ending, Entry, Ledger};
//! # let one = core::num::NonZeroU64::MIN;
//! # let mut ledger = Ledger::new(one, one); let batch = ledger.start().unwrap();
//! ledger.end(Entry { items: 1, ..batch }, Ending::WentOn);
//! ```
//!
//! After every step, for any number of items and in any order:
//!
//! ```text
//! taken = filling + at_work + worked + gave_up + dropped + unsure + failed
//! worked = went_on + the sum of left + unexplained
//! found = waiting + handed_on + refused + results_dropped
//! limit = free + working + held_back + handing_on
//! ```
//!
//! The last one is about the places. Each batch at work has one, and it does one thing at a
//! time. So a stage that is held up, by others or by a limit of its own, looks
//! different from one that has too few places.
//!
//! Once the ledger is closed, nothing goes to work any more. The model is
//! `stage_ledger.spock`: each function here is one of its actions.
//!
//! **Overflow.** Only what comes in makes a sum larger: `taken`, `found`,
//! `queue_dropped` and the batches. Every other number is a part of one of these. So all
//! of this holds for fewer than 2^64 items, results and batches. A stage that takes a
//! million a second needs 584,000 years for that.
//!
//! **Not checked here:** an entry has to go back to the ledger that made it. Whoever
//! has two ledgers has to see to that.

#![cfg_attr(not(test), no_std)]
#![forbid(unsafe_code)]

#[cfg(test)]
mod drive;

use core::num::NonZeroU64;

/// How many different reasons a stage can have.
pub const REASONS: usize = 8;

/// What a stage holds, and what became of the rest. A copy shows one moment.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Counts {
    /// The places for more batches.
    pub free: u64,
    /// The places by what they do. The batch is worked on.
    pub working: u64,
    pub held_back: u64,
    pub handing_on: u64,
    /// How many batches are through with their work, whichever way it ended.
    pub works_ended: u64,

    pub taken: u64,
    /// In the batch that fills up.
    pub filling: u64,
    /// In the batches that are at work.
    pub at_work: u64,
    /// Worked on until the end, and out of the stage for a reason that is known.
    pub worked: u64,
    /// Those of them for which something went to the next stage.
    pub went_on: u64,
    /// Those that left without that, by the reason. What each number means is up to the
    /// stage.
    pub left: [u64; REASONS],
    /// Those that left for a reason with a number that is too large.
    pub unexplained: u64,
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
    /// How many batches may be at work at once.
    limit: u64,
    /// How many items a batch has at most.
    size: u64,
    /// The tasks that have begun and that nobody has joined yet. Each has one batch.
    tasks: u64,
    /// The queue is closed and empty.
    nobody_sends: bool,
    /// The batch that fills up has waited long enough.
    is_due: bool,
    is_time_up: bool,
    has_panicked: bool,
    is_closed: bool,
}

/// What the loop of a stage does next.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Next {
    /// The batch that fills up goes to work: [`Ledger::start`], and a task for it.
    Start,
    /// The loop closes the queue, drops the tasks and calls [`Ledger::close`].
    Close,
    /// It waits until one of these happens, or until the time is up, and says so.
    Wait(Wait),
    /// Nothing is left.
    End(Ended),
}

/// What can happen to a stage, by what it has. No other combination comes up.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Wait {
    /// An item comes ([`Ledger::take`]), or nobody can send any more
    /// ([`Ledger::nobody_sends`]).
    Item,
    /// Or a task ends ([`Ledger::task_ended`]).
    ItemOrTask,
    /// Or the batch that fills up has waited long enough ([`Ledger::is_due`]).
    ItemOrDue,
    ItemOrDueOrTask,
    Task,
}

impl Wait {
    pub const fn is_for_an_item(self) -> bool {
        match self {
            Self::Item | Self::ItemOrTask | Self::ItemOrDue | Self::ItemOrDueOrTask => true,
            Self::Task => false,
        }
    }

    pub const fn is_for_a_task(self) -> bool {
        match self {
            Self::ItemOrTask | Self::ItemOrDueOrTask | Self::Task => true,
            Self::Item | Self::ItemOrDue => false,
        }
    }

    pub const fn is_until_due(self) -> bool {
        match self {
            Self::ItemOrDue | Self::ItemOrDueOrTask => true,
            Self::Item | Self::ItemOrTask | Self::Task => false,
        }
    }
}

/// How a stage ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Ended {
    /// Nobody can send to it any more, and it has nothing left. It was never closed.
    Done,
    TimeIsUp,
    /// A batch panicked, also if the time was up as well.
    Panicked,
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
    place: Place,
}

/// What the place of a batch does.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Place {
    /// The batch is worked on. That takes as long with more places as with fewer.
    Works,
    /// The work waits for a limit that the program has set itself, and goes on after that.
    HeldBack,
    /// The work is through, and only waits for somebody else to have room. That is mostly
    /// the next stage.
    HandsOn,
}

/// Whether the next stage took a result.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HandedOn {
    Taken,
    /// Its queue is closed. The result is lost, and the stage goes on.
    Refused,
}

/// How the work on a batch ended, and what becomes of the items that have not left it one by
/// one ([`Ledger::leave`], [`Ledger::pass`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Ending {
    /// They leave, for this reason.
    Left(usize),
    /// Something goes to the next stage for them.
    WentOn,
    GaveUp,
    /// Somebody else ended it.
    Dropped,
    Panicked,
}

impl Ledger {
    /// For a stage that works on no more than `limit` batches at once, of up to `size` items.
    pub fn new(limit: NonZeroU64, size: NonZeroU64) -> Self {
        Self::with_limit(limit.get(), size.get())
    }

    /// `bitmagnet-proofs` starts here and not at [`Self::new`], since the translator
    /// does not know `NonZeroU64`. With a limit of 0 nothing would ever go to work.
    fn with_limit(limit: u64, size: u64) -> Self {
        Self {
            counts: Counts {
                free: limit,
                working: 0,
                held_back: 0,
                handing_on: 0,
                works_ended: 0,
                taken: 0,
                filling: 0,
                at_work: 0,
                worked: 0,
                went_on: 0,
                left: [0; REASONS],
                unexplained: 0,
                gave_up: 0,
                dropped: 0,
                unsure: 0,
                failed: 0,
                queue_dropped: 0,
                found: 0,
                waiting: 0,
                handed_on: 0,
                refused: 0,
                results_dropped: 0,
                acts_dropped: 0,
            },
            limit,
            size,
            tasks: 0,
            nobody_sends: false,
            is_due: false,
            is_time_up: false,
            has_panicked: false,
            is_closed: false,
        }
    }

    pub const fn counts(&self) -> Counts {
        self.counts
    }

    pub const fn limit(&self) -> u64 {
        self.limit
    }

    /// What the loop of the stage does next. It asks after everything that has happened.
    ///
    /// While all places are taken, it takes nothing from the queue. So whoever sends has to
    /// wait too.
    pub const fn next(&self) -> Next {
        if self.has_nothing_left() {
            return Next::End(self.how_it_ended());
        }
        if !self.is_closed {
            if self.is_time_up || self.has_panicked {
                return Next::Close;
            }
            if self.counts.free == 0 {
                return Next::Wait(Wait::Task);
            }
            if self.is_ready() {
                return Next::Start;
            }
        }
        Next::Wait(self.what_can_happen())
    }

    const fn has_nothing_left(&self) -> bool {
        self.nobody_sends && self.counts.filling == 0 && self.tasks == 0
    }

    const fn how_it_ended(&self) -> Ended {
        if self.has_panicked {
            Ended::Panicked
        } else if self.is_time_up || self.is_closed {
            Ended::TimeIsUp
        } else {
            Ended::Done
        }
    }

    /// Whether the batch that fills up can go to work: it is full, it has waited long enough,
    /// or nobody sends any more. An empty one can't.
    const fn is_ready(&self) -> bool {
        self.counts.filling > 0
            && (self.counts.filling >= self.size || self.is_due || self.nobody_sends)
    }

    const fn what_can_happen(&self) -> Wait {
        if self.nobody_sends {
            Wait::Task
        } else if self.counts.filling > 0 {
            if self.tasks > 0 {
                Wait::ItemOrDueOrTask
            } else {
                Wait::ItemOrDue
            }
        } else if self.tasks > 0 {
            Wait::ItemOrTask
        } else {
            Wait::Item
        }
    }

    /// The queue is closed and empty.
    pub fn nobody_sends(&mut self) {
        self.nobody_sends = true;
    }

    /// The batch that fills up has waited long enough. Nothing happens if there is none.
    pub fn is_due(&mut self) {
        if self.counts.filling > 0 {
            self.is_due = true;
        }
    }

    /// The stage has to end now, whatever it still has.
    pub fn time_is_up(&mut self) {
        self.is_time_up = true;
    }

    /// A task has been joined, whose batch has gone to [`Self::end`]. `false`: every task that
    /// is left has its batch still at work, so the caller has made a mistake. Nothing has
    /// changed then.
    #[must_use]
    pub fn task_ended(&mut self, has_panicked: bool) -> bool {
        if self.tasks <= self.limit - self.counts.free {
            return false;
        }
        self.tasks -= 1;
        if has_panicked {
            self.has_panicked = true;
        }
        true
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

    /// The batch that fills up goes to work, in a task of its own. `None`: it is not time for
    /// that ([`Self::next`]).
    pub fn start(&mut self) -> Option<Entry> {
        match self.next() {
            Next::Start => {}
            Next::Close | Next::Wait(_) | Next::End(_) => return None,
        }
        let items = self.counts.filling;
        self.counts.filling = 0;
        self.is_due = false;
        self.tasks += 1;
        self.counts.at_work += items;
        self.counts.free -= 1;
        self.counts.working += 1;
        Some(Entry {
            items,
            waiting: 0,
            acts: false,
            place: Place::Works,
        })
    }

    /// The work on a batch has a result for the next stage.
    pub fn find(&mut self, entry: &mut Entry) {
        entry.waiting += 1;
        self.counts.waiting += 1;
        self.counts.found += 1;
    }

    /// The work on a batch has to wait for a limit. It may say so more than once. Nothing
    /// happens if the work is through.
    pub fn hold_back(&mut self, entry: &mut Entry) {
        if let Place::Works = entry.place {
            entry.place = Place::HeldBack;
            self.counts.working -= 1;
            self.counts.held_back += 1;
        }
    }

    /// The wait is over, and the work goes on. Nothing happens if there was none.
    pub fn go_on(&mut self, entry: &mut Entry) {
        if let Place::HeldBack = entry.place {
            entry.place = Place::Works;
            self.counts.held_back -= 1;
            self.counts.working += 1;
        }
    }

    /// The work on a batch is through, and from now on it only waits for somebody else. It
    /// may say so more than once.
    pub fn only_hands_on(&mut self, entry: &mut Entry) {
        self.go_on(entry);
        if let Place::Works = entry.place {
            entry.place = Place::HandsOn;
            self.counts.working -= 1;
            self.counts.works_ended += 1;
            self.counts.handing_on += 1;
        }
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

    /// So many items leave the batch for this reason, and the others stay at work. `false`: it
    /// has fewer, or there is no such reason, so the caller has made a mistake. Nothing has
    /// changed then.
    #[must_use]
    pub fn leave(&mut self, entry: &mut Entry, items: u64, reason: usize) -> bool {
        if items > entry.items || reason >= REASONS {
            return false;
        }
        entry.items -= items;
        self.counts.at_work -= items;
        self.counts.worked += items;
        self.counts.left[reason] += items;
        true
    }

    /// The batch is through with one of its items, and something goes to the next stage for
    /// it. `false`: it has none, so the caller has made a mistake. Nothing has changed then.
    #[must_use]
    pub fn pass(&mut self, entry: &mut Entry) -> bool {
        if entry.items == 0 {
            return false;
        }
        entry.items -= 1;
        self.counts.at_work -= 1;
        self.counts.worked += 1;
        self.counts.went_on += 1;
        true
    }

    /// The work on a batch has ended, and its place is free. The results that still
    /// wait are dropped with it.
    ///
    /// A side effect that still runs is dropped too. The items are `unsure` then,
    /// whatever `how` says, unless the batch panicked.
    pub fn end(&mut self, mut entry: Entry, how: Ending) {
        self.only_hands_on(&mut entry);
        self.counts.handing_on -= 1;
        self.counts.free += 1;
        self.counts.at_work -= entry.items;
        self.counts.waiting -= entry.waiting;
        self.counts.results_dropped += entry.waiting;
        match how {
            Ending::Panicked => self.counts.failed += entry.items,
            _ if entry.acts => {
                self.counts.unsure += entry.items;
                self.counts.acts_dropped += 1;
            }
            Ending::Left(reason) => {
                self.counts.worked += entry.items;
                if reason < REASONS {
                    self.counts.left[reason] += entry.items;
                } else {
                    self.counts.unexplained += entry.items;
                }
            }
            Ending::WentOn => {
                self.counts.worked += entry.items;
                self.counts.went_on += entry.items;
            }
            Ending::GaveUp => self.counts.gave_up += entry.items,
            Ending::Dropped => self.counts.dropped += entry.items,
        }
    }

    /// The stage ends. The batch that fills up is dropped, and nothing goes to work any
    /// more. The batches at work end one by one.
    pub fn close(&mut self) {
        self.is_closed = true;
        self.is_due = false;
        self.counts.dropped += self.counts.filling;
        self.counts.filling = 0;
    }

    /// The next step, and whether to listen for the deadline if that step is to wait.
    pub const fn turn(&self) -> (Next, bool) {
        (self.next(), !self.is_time_up)
    }
}

impl Entry {
    /// How many are not done yet.
    pub const fn items(&self) -> u64 {
        self.items
    }

    /// A side effect about all items that are left begins. The others have to
    /// [`Ledger::leave`] before.
    pub fn act(&mut self) {
        self.acts = true;
    }

    /// The side effect has ended.
    pub fn has_acted(&mut self) {
        self.acts = false;
    }
}
