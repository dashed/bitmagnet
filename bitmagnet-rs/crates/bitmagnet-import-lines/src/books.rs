use alloc::vec::Vec;

/// What a line is once it has been read.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Read {
    /// Nothing to save: it is empty, or the import begins after it.
    Nothing,
    /// It can't be saved, whatever the database says.
    Refused,
    /// It is to be saved.
    Waits,
}

/// What becomes of a line that waits.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum End {
    Saved,
    /// Not saved: the database refuses it.
    Refused,
    /// Saved or not: no reply came to the commit.
    Unknown,
}

/// What has become of each line, and where to go on after an interruption.
///
/// The lines that wait end in the order in which they were read.
#[derive(Debug)]
pub struct Books {
    /// The number of the next line. The first line is line 1.
    next: u64,
    /// The numbers of lines that were to be saved. The first `ended` of them have ended.
    waiting: Vec<u64>,
    ended: usize,
    first_unknown: Option<u64>,
    saved: u64,
    refused: u64,
    unknown: u64,
}

impl Books {
    #[must_use]
    pub fn new() -> Self {
        Self {
            next: 1,
            waiting: Vec::new(),
            ended: 0,
            first_unknown: None,
            saved: 0,
            refused: 0,
            unknown: 0,
        }
    }

    /// The next line has been read. This gives out its number.
    pub fn read(&mut self, line: Read) -> u64 {
        let number = self.next;
        self.next = number + 1;
        match line {
            Read::Nothing => {}
            Read::Refused => self.refused += 1,
            Read::Waits => self.waiting.push(number),
        }
        number
    }

    /// The first `lines` of those that wait have ended. No more of them can than there are.
    pub fn end(&mut self, lines: usize, end: End) {
        match end {
            End::Saved => self.saved += lines as u64,
            End::Refused => self.refused += lines as u64,
            End::Unknown => {
                if lines > 0 {
                    // The first of them, unless there was one before.
                    self.first_unknown = Some(self.goes_on_from());
                }
                self.unknown += lines as u64;
            }
        }
        self.ended += lines;
        if self.ended == self.waiting.len() {
            self.waiting = Vec::new();
            self.ended = 0;
        }
    }

    /// The first line that waits or that is unknown, and the next one if there is none.
    pub fn goes_on_from(&self) -> u64 {
        match self.first_unknown {
            Some(line) => line,
            None => {
                if self.ended < self.waiting.len() {
                    self.waiting[self.ended]
                } else {
                    self.next
                }
            }
        }
    }

    /// The number that the next line gets.
    pub fn next_line(&self) -> u64 {
        self.next
    }

    pub fn saved(&self) -> u64 {
        self.saved
    }

    pub fn refused(&self) -> u64 {
        self.refused
    }

    pub fn unknown(&self) -> u64 {
        self.unknown
    }
}

impl Default for Books {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Clone, Copy, PartialEq)]
    enum Fate {
        Nothing,
        Refused,
        Waits,
        Saved,
        Unknown,
    }

    /// What the books have to say of these lines.
    fn agree(books: &Books, lines: &[Fate]) {
        let count = |fate| lines.iter().filter(|line| **line == fate).count() as u64;
        assert_eq!(books.saved(), count(Fate::Saved));
        assert_eq!(books.refused(), count(Fate::Refused));
        assert_eq!(books.unknown(), count(Fate::Unknown));
        let is_open = |line: &Fate| matches!(line, Fate::Waits | Fate::Unknown);
        let open = lines.iter().position(is_open).unwrap_or(lines.len());
        assert_eq!(books.goes_on_from(), open as u64 + 1);
        assert_eq!(books.next_line(), lines.len() as u64 + 1);
    }

    /// Every history of a few steps: what is read, and how the lines that wait end.
    fn go_on(books: &dyn Fn() -> Books, lines: &[Fate], steps: usize) {
        agree(&books(), lines);
        if steps == 0 {
            return;
        }
        for (read, fate) in [
            (Read::Nothing, Fate::Nothing),
            (Read::Refused, Fate::Refused),
            (Read::Waits, Fate::Waits),
        ] {
            let after = || {
                let mut books = books();
                assert_eq!(books.read(read), lines.len() as u64 + 1);
                books
            };
            go_on(&after, &[lines, &[fate]].concat(), steps - 1);
        }
        let waiting = lines.iter().filter(|line| **line == Fate::Waits).count();
        for (end, fate) in [
            (End::Saved, Fate::Saved),
            (End::Refused, Fate::Refused),
            (End::Unknown, Fate::Unknown),
        ] {
            for ended in 0..=waiting {
                let mut lines = lines.to_vec();
                let waits = lines.iter_mut().filter(|line| **line == Fate::Waits);
                waits.take(ended).for_each(|line| *line = fate);
                let after = || {
                    let mut books = books();
                    books.end(ended, end);
                    books
                };
                go_on(&after, &lines, steps - 1);
            }
        }
    }

    #[test]
    fn every_short_history_is_in_the_books() {
        go_on(&Books::new, &[], 5);
    }
}
