//! Generated histories beside a list of all parts that were ever made, as in
//! `bitmagnet-proofs/MemoryBudget/Spec.lean`. The proof is about every history. This finds
//! the wrong answer of a planted bug, since a proof would also stop at right code that
//! is written in another way.

use bitmagnet_memory_budget::{Answer, Books, Limits, Part};

/// Xorshift: small, and the same everywhere.
struct Numbers(u64);

impl Numbers {
    fn below(&mut self, end: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 >> 11) % end
    }
}

struct One {
    part: Part,
    has: u64,
    /// How much it waits for although it has something.
    waits_for: Option<u64>,
}

struct Both {
    limits: Limits,
    books: Books,
    all: Vec<One>,
}

impl Both {
    fn sum(&self) -> u64 {
        self.all.iter().map(|one| one.has).sum()
    }

    fn fits(&self, place: usize, size: u64) -> bool {
        let has = self.all[place].has;
        let limit = if size <= self.limits.small {
            self.limits.all
        } else {
            self.limits.growing
        };
        size <= has || size <= self.limits.part && self.sum() - has + size <= limit
    }

    fn another_waits(&self, place: usize, size: u64) -> bool {
        let small = self.limits.small;
        self.all.iter().enumerate().any(|(other, one)| {
            other != place
                && one
                    .waits_for
                    .is_some_and(|its| (its <= small) == (size <= small))
        })
    }

    /// Returns which answer it was.
    fn take(&mut self, place: usize, size: u64) -> usize {
        let fits = self.fits(place, size);
        let has = self.all[place].has;
        let expected = if fits {
            Answer::Taken
        } else if size > self.limits.part {
            Answer::NeverFits
        } else if has > 0 && self.another_waits(place, size) {
            Answer::NoRoom
        } else {
            Answer::Waits
        };
        let one = &mut self.all[place];
        let answer = self.books.take(&mut one.part, size);
        assert_eq!(answer, expected, "{has} to {size}");
        match answer {
            Answer::Taken => {
                one.has = size;
                one.waits_for = None;
                0
            }
            Answer::Waits => {
                if has > 0 {
                    one.waits_for = Some(size);
                }
                1
            }
            Answer::NoRoom => 2,
            Answer::NeverFits => 3,
        }
    }

    fn compare(&self) {
        for one in &self.all {
            assert_eq!(one.part.has(), one.has, "what a part has");
        }
        assert_eq!(self.books.has(), self.sum(), "what all have together");
    }
}

#[test]
fn each_answer_is_that_of_the_specification() {
    let mut numbers = Numbers(0x9e37_79b9_7f4a_7c15);
    let mut answers = [0; 4];
    for _ in 0..400 {
        let small = numbers.below(3);
        let part = small + numbers.below(6);
        let growing = small + part + numbers.below(4);
        let limits = Limits {
            all: growing + numbers.below(6),
            growing,
            part,
            small,
        };
        let mut both = Both {
            limits,
            books: Books::new(limits),
            all: Vec::new(),
        };
        for _ in 0..200 {
            let parts = both.all.len();
            if parts == 0 || parts < 8 && numbers.below(4) == 0 {
                let part = both.books.part();
                both.all.push(One {
                    part,
                    has: 0,
                    waits_for: None,
                });
                continue;
            }
            let place = numbers.below(parts as u64) as usize;
            match numbers.below(8) {
                0 => {
                    let one = &mut both.all[place];
                    both.books.stops_waiting(&one.part);
                    one.waits_for = None;
                }
                1 | 2 => answers[both.take(place, 0)] += 1,
                _ => {
                    let size = numbers.below(part + 2);
                    answers[both.take(place, size)] += 1;
                }
            }
            both.compare();
        }
    }
    assert!(answers.iter().all(|&times| times > 100), "{answers:?}");
}

/// No number is so large that a sum of them goes over the end.
#[test]
fn the_largest_numbers_are_numbers_like_others() {
    let most = u64::MAX;
    let mut books = Books::new(Limits {
        all: most,
        growing: most,
        part: most,
        small: 0,
    });
    let (mut a, mut b) = (books.part(), books.part());
    assert_eq!(books.take(&mut a, most - 1), Answer::Taken);
    assert_eq!(books.take(&mut b, 1), Answer::Taken);
    assert_eq!(books.take(&mut b, 2), Answer::Waits);
    assert_eq!(books.has(), most);
}
