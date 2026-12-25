//! How much of a budget each part of it gets, and who may wait for more.
//!
//! The crawler holds what peers send until a torrent is saved. All of that comes out of one
//! budget, and each request has a [`Part`] of it. [`Books::take`] decides who gets more. Locks,
//! time and waking up whoever waits are left to the caller.
//!
//! What is proven about it is in `bitmagnet-proofs/MemoryBudget`. The crate has no dependency and
//! is written plainly, so that it can be translated for that.

#![cfg_attr(not(test), no_std)]
#![forbid(unsafe_code)]

/// All in the same unit, such as bytes.
#[derive(Clone, Copy, Debug)]
pub struct Limits {
    /// For all parts together.
    pub all: u64,
    /// How much all may have together after a large part has grown.
    pub growing: u64,
    /// For each of them.
    pub part: u64,
    /// Up to here a part is not a large one.
    pub small: u64,
}

/// What one request has. Only [`Books`] makes one or changes it, and it can't be copied. So the
/// books know what all of them have together.
#[derive(Debug)]
pub struct Part {
    number: u64,
    has: u64,
}

impl Part {
    #[must_use]
    pub fn has(&self) -> u64 {
        self.has
    }
}

/// What [`Books::take`] says.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Answer {
    /// The part is as large as it should be.
    Taken,
    /// There is no room now. The part may wait for it, and ask again when another one has given something back.
    Waits,
    /// There is no room, and somebody else waits already. Whoever has the part should give it back.
    NoRoom,
    /// No part ever gets this much.
    NeverFits,
}

/// What all parts have together, and which of them waits although it has something: a small one, and a large one.
/// No part has the number 0, so that stands for nobody.
#[derive(Debug)]
pub struct Books {
    limits: Limits,
    has: u64,
    parts: u64,
    small_waits: u64,
    large_waits: u64,
}

impl Books {
    #[must_use]
    pub fn new(limits: Limits) -> Self {
        Self {
            limits,
            has: 0,
            parts: 0,
            small_waits: 0,
            large_waits: 0,
        }
    }

    /// How much all parts have together.
    #[must_use]
    pub fn has(&self) -> u64 {
        self.has
    }

    /// A part with nothing in it.
    #[must_use]
    pub fn part(&mut self) -> Part {
        self.parts += 1;
        Part {
            number: self.parts,
            has: 0,
        }
    }

    /// Makes the part this large, if there is room. It always gets smaller.
    pub fn take(&mut self, part: &mut Part, size: u64) -> Answer {
        if size <= part.has {
            self.now_has(part, size);
            return Answer::Taken;
        }
        if size > self.limits.part {
            return Answer::NeverFits;
        }
        let is_small = size <= self.limits.small;
        let limit = if is_small {
            self.limits.all
        } else {
            self.limits.growing
        };
        let others = self.has - part.has;
        if others <= limit && size <= limit - others {
            self.now_has(part, size);
            return Answer::Taken;
        }
        if part.has == 0 {
            return Answer::Waits;
        }
        let waits = if is_small {
            self.small_waits
        } else {
            self.large_waits
        };
        if waits != 0 && waits != part.number {
            return Answer::NoRoom;
        }
        // It may have waited for the other kind of size until now.
        self.stops_waiting(part);
        if is_small {
            self.small_waits = part.number;
        } else {
            self.large_waits = part.number;
        }
        Answer::Waits
    }

    /// Lets another part wait in place of this one.
    pub fn stops_waiting(&mut self, part: &Part) {
        if self.small_waits == part.number {
            self.small_waits = 0;
        }
        if self.large_waits == part.number {
            self.large_waits = 0;
        }
    }

    fn now_has(&mut self, part: &mut Part, size: u64) {
        self.has = self.has - part.has + size;
        part.has = size;
        self.stops_waiting(part);
    }
}
