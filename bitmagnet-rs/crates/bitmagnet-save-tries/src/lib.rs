//! What becomes of a batch that the crawler has the database save: the decision alone.
//!
//! This has no batch, no database and no clock, and as it does without the standard library, it can't
//! have them. Whoever has those (`batch_write.rs` in `bitmagnet-dht-crawler`) makes one try at a time, says
//! how it went, and does what the answer says.
//!
//! - **The database is busy:** the same part again, for as long as that takes.
//! - **The part is to blame**, and maybe only one item in it: it is halved, down to one item. So no item is
//!   lost because of another one.
//! - **Nobody knows:** the same part again. After [`TRIES`] such answers the part is to blame.
//!
//! Before an item is given up that the database has not refused, the database has to save something else.
//! If it can't, that was the reason, and the item stays. A part that may be saved already is not halved,
//! and is never said to be not saved.
//!
//! A try is a value. It can be answered once:
//!
//! ```
//! # use bitmagnet_save_tries::{Answer, End, Next, Step, Trying};
//! let Step::Go(Next::Halve { trying, first: 1 }) = Trying::new(3, true).answered(Answer::Rejected) else {
//!     panic!("one of the three is refused");
//! };
//! let Step::Go(Next::Ended { end: End::Rejected, next: Some(trying) }) = trying.answered(Answer::Rejected)
//! else {
//!     panic!("it is the first one");
//! };
//! assert_eq!(trying.items(), 2);
//! let Step::Go(Next::Ended { end: End::Saved, next: None }) = trying.answered(Answer::Saved) else {
//!     panic!("the other two are saved, and nothing is left");
//! };
//! ```
//!
//! ```compile_fail,E0382
//! # use bitmagnet_save_tries::{Answer, Trying};
//! let trying = Trying::new(3, true);
//! let _ = trying.answered(Answer::Unknown);
//! let _ = trying.answered(Answer::Saved);
//! ```
//!
//! **How long it takes.** A batch of `n` items gets at most `TRIES * (2 * n - 1)` answers other than
//! [`Answer::Busy`], and [`TRIES`] if it is empty. There is no limit for busy answers: a database that is
//! busy for ever holds the batch for ever, on purpose. Only a stop ends that, as giving up would lose
//! every batch until somebody looks.

#![cfg_attr(not(test), no_std)]
#![forbid(unsafe_code)]

mod maybe_saved;
#[cfg(test)]
mod tests;

use maybe_saved::MaybeSaved;

/// How often the same part is tried before it is to blame.
pub const TRIES: u32 = 3;

/// Each halving leaves one more part open, and no `u64` can be halved more than 63 times.
const OPEN: usize = 65;

/// How a try went, as far as the writer can tell.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Answer {
    Saved,
    /// Nothing is saved, and the part is not to blame. The next one would fail as well.
    Busy,
    /// Nothing is saved: the database refuses something in it.
    Rejected,
    /// Nothing is saved: it needs more time or memory than it gets.
    TooMuch,
    /// Nothing is saved, and why says little about the part.
    Failed,
    /// All of it is saved, or nothing.
    Unknown,
}

/// What became of the items of a part.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum End {
    Saved,
    /// Not saved: the database refuses it, or each try has failed.
    Rejected,
    /// Not saved: one item took too long by itself, while the database could save something else.
    TooSlow,
    /// Saved or not.
    Unknown,
}

/// The part that is tried now.
#[derive(Debug)]
struct Current {
    items: u64,
    maybe_saved: MaybeSaved,
    /// The tries that have failed while the database could save something else.
    failed: u32,
}

impl Current {
    fn new(items: u64) -> Self {
        Self {
            items,
            maybe_saved: MaybeSaved::no(),
            failed: 0,
        }
    }
}

/// A batch with its parts, before a try of the current one.
#[derive(Debug)]
#[must_use]
pub struct Trying {
    current: Current,
    /// The sizes of the parts that come after it, the next one last. What follows them is not used.
    open: [u64; OPEN],
    are_open: usize,
    may_be_saved_twice: bool,
}

/// The last try has failed, and it isn't clear whether the part is to blame.
#[derive(Debug)]
#[must_use]
pub struct Asking {
    trying: Trying,
    /// It was too much, and is one item.
    was_too_much: bool,
}

/// What to do after an answer.
#[derive(Debug)]
#[must_use]
pub enum Step {
    /// Find out whether the database can save anything at all, and say so. Then there is a [`Next`].
    Ask(Asking),
    Go(Next),
}

/// What to do next.
#[derive(Debug)]
#[must_use]
pub enum Next {
    /// Try the same part again, after a pause.
    Again { trying: Trying, is_busy: bool },
    /// Cut the part after so many items. The first half is the current part now, and the second one comes
    /// after it.
    Halve { trying: Trying, first: u64 },
    /// The part has ended. The next one is the current part now, if there is one.
    Ended { end: End, next: Option<Trying> },
}

impl Trying {
    /// A batch of so many items, before its first try, and whether it makes no difference if it is saved
    /// twice.
    pub fn new(items: u64, may_be_saved_twice: bool) -> Self {
        Self {
            current: Current::new(items),
            open: [0; OPEN],
            are_open: 0,
            may_be_saved_twice,
        }
    }

    /// The items of the current part.
    pub const fn items(&self) -> u64 {
        self.current.items
    }

    /// Whether the current part may be saved already.
    pub const fn maybe_saved(&self) -> bool {
        self.current.maybe_saved.get()
    }

    /// How the try of the current part went.
    pub fn answered(mut self, answer: Answer) -> Step {
        self.current.maybe_saved = self.current.maybe_saved.after(answer);
        if self.maybe_saved() {
            self.answered_in_doubt(answer)
        } else {
            self.answered_for_sure(answer)
        }
    }

    /// This try may have saved the part, or an earlier one.
    fn answered_in_doubt(self, answer: Answer) -> Step {
        match answer {
            Answer::Saved => Step::Go(self.ended(End::Saved)),
            Answer::Busy => {
                if self.may_be_saved_twice {
                    Step::Go(self.waits())
                } else {
                    Step::Go(self.ended(End::Unknown))
                }
            }
            Answer::Rejected | Answer::TooMuch | Answer::Failed | Answer::Unknown => {
                if self.may_be_saved_twice {
                    self.asks(false)
                } else {
                    Step::Go(self.ended(End::Unknown))
                }
            }
        }
    }

    /// If this try has not saved the part, no other one has.
    fn answered_for_sure(self, answer: Answer) -> Step {
        match answer {
            Answer::Saved => Step::Go(self.ended(End::Saved)),
            Answer::Busy => Step::Go(self.waits()),
            Answer::Rejected => Step::Go(self.is_to_blame()),
            Answer::TooMuch => {
                if self.current.items > 1 {
                    Step::Go(self.is_to_blame())
                } else {
                    self.asks(true)
                }
            }
            Answer::Failed | Answer::Unknown => self.asks(false),
        }
    }

    fn waits(self) -> Next {
        Next::Again {
            trying: self,
            is_busy: true,
        }
    }

    fn asks(self, was_too_much: bool) -> Step {
        Step::Ask(Asking {
            trying: self,
            was_too_much,
        })
    }

    /// Nothing of the current part is saved, and that is its own fault.
    fn is_to_blame(mut self) -> Next {
        let items = self.current.items;
        if items <= 1 {
            return self.ended(End::Rejected);
        }
        let first = items / 2;
        self.open[self.are_open] = items - first;
        self.are_open += 1;
        self.current = Current::new(first);
        Next::Halve {
            trying: self,
            first,
        }
    }

    fn ended(mut self, end: End) -> Next {
        if self.are_open == 0 {
            return Next::Ended { end, next: None };
        }
        self.are_open -= 1;
        self.current = Current::new(self.open[self.are_open]);
        Next::Ended {
            end,
            next: Some(self),
        }
    }
}

impl Asking {
    /// Whether the current part may be saved already.
    pub const fn maybe_saved(&self) -> bool {
        self.trying.maybe_saved()
    }

    /// Whether the database could save something that has nothing to do with the batch.
    pub fn answered(self, can_save: bool) -> Next {
        let Self {
            mut trying,
            was_too_much,
        } = self;
        if !can_save {
            return trying.waits();
        }
        if was_too_much {
            return trying.ended(End::TooSlow);
        }
        trying.current.failed += 1;
        if trying.current.failed < TRIES {
            return Next::Again {
                trying,
                is_busy: false,
            };
        }
        if trying.maybe_saved() {
            trying.ended(End::Unknown)
        } else {
            trying.is_to_blame()
        }
    }
}
