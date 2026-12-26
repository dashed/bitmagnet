//! How the bytes of an import become lines, and what has become of each.
//!
//! An import can have any size, and its bytes arrive in pieces of any size. [`Cutter`] takes one byte
//! at a time, so where a piece ends can't make a difference. It never holds more than one line, and
//! of that no more than the limit.
//!
//! ```
//! # use bitmagnet_import_lines::{Cutter, Line};
//! let mut cutter = Cutter::new(3);
//! let mut lines = vec![];
//! for byte in *b"one\n\nthree\ntwo" {
//!     lines.extend(cutter.push(byte));
//! }
//! lines.extend(cutter.end());
//! assert_eq!(
//!     lines,
//!     [
//!         Line::Whole(b"one".to_vec()),
//!         Line::Whole(vec![]),
//!         Line::TooLong,
//!         Line::Whole(b"two".to_vec()),
//!     ]
//! );
//! ```
//!
//! - Each newline ends a line, also an empty one, so the lines have the numbers that an editor shows.
//! - What comes after the last newline is a line too, unless it is empty.
//! - A line that is too long is one line, and the next one begins after its newline.
//!
//! [`Books`] then has what became of the lines.
//!
//! This has no I/O and no dependencies, so that it can be translated into Lean and proven. The
//! theorems are in `bitmagnet-proofs/ImportLines`.

#![forbid(unsafe_code)]
#![cfg_attr(not(test), no_std)]

extern crate alloc;

use alloc::vec::Vec;

pub use books::{Books, End, Read};

mod books;

/// One line, without its newline.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Line {
    Whole(Vec<u8>),
    /// It has more bytes than the limit. They are gone.
    TooLong,
}

/// Cuts bytes into lines.
#[derive(Debug)]
pub struct Cutter {
    longest: usize,
    /// The first bytes of the line that has not ended, up to the limit.
    held: Vec<u8>,
    is_too_long: bool,
}

impl Cutter {
    /// For lines of at most `longest` bytes, not counting the newline.
    #[must_use]
    pub fn new(longest: usize) -> Self {
        Self {
            longest,
            held: Vec::new(),
            is_too_long: false,
        }
    }

    /// Takes the next byte. If that is a newline, the line that it ends comes out.
    pub fn push(&mut self, byte: u8) -> Option<Line> {
        if byte == b'\n' {
            let next = Self::new(self.longest);
            let ended = core::mem::replace(self, next);
            return Some(ended.line());
        }
        if self.held.len() < self.longest {
            self.held.push(byte);
        } else {
            self.is_too_long = true;
        }
        None
    }

    /// No more bytes come. Gives out the last line, if it has not ended with a newline.
    #[must_use]
    pub fn end(self) -> Option<Line> {
        if self.is_too_long || !self.held.is_empty() {
            Some(self.line())
        } else {
            None
        }
    }

    fn line(self) -> Line {
        if self.is_too_long {
            Line::TooLong
        } else {
            Line::Whole(self.held)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// What the lines are, by the standard library.
    fn by_the_rules(bytes: &[u8], longest: usize) -> Vec<Line> {
        let mut lines: Vec<&[u8]> = bytes.split(|byte| *byte == b'\n').collect();
        if lines.last().is_some_and(|last| last.is_empty()) {
            lines.pop();
        }
        lines
            .into_iter()
            .map(|line| {
                if line.len() <= longest {
                    Line::Whole(line.to_vec())
                } else {
                    Line::TooLong
                }
            })
            .collect()
    }

    /// Every text of up to seven bytes that are a newline or one of two others, with each limit up to
    /// four.
    #[test]
    fn every_short_text_is_cut_by_the_rules() {
        let mut texts = 0;
        for length in 0..=7 {
            for number in 0..3_usize.pow(length) {
                let mut left = number;
                let text: Vec<u8> = (0..length)
                    .map(|_| {
                        let byte = b"\nab"[left % 3];
                        left /= 3;
                        byte
                    })
                    .collect();
                for longest in 0..=4 {
                    let mut cutter = Cutter::new(longest);
                    let mut lines = vec![];
                    for byte in &text {
                        lines.extend(cutter.push(*byte));
                        assert!(cutter.held.len() <= longest, "{text:?} with {longest}");
                    }
                    lines.extend(cutter.end());
                    assert_eq!(
                        lines,
                        by_the_rules(&text, longest),
                        "{text:?} with {longest}"
                    );
                    texts += 1;
                }
            }
        }
        assert_eq!(texts, 5 * (3_usize.pow(8) - 1) / 2);
    }
}
