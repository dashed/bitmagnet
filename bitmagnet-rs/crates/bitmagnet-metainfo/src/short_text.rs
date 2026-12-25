//! Text for an error to which a stranger may have written.

use std::fmt::{self, Write as _};

const LIMIT: usize = 80;
const CUT: &str = "…";

/// A text of 80 bytes at most. What is longer is cut.
///
/// An error can live longer than the memory that was set aside for what a peer has sent, and it ends up in logs. So
/// nothing in it may be as long as a peer likes. This text can't be made any longer, and it has no memory of its own.
/// An error that has only such texts can be `Copy`, and then nobody can add a `String` to it.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct ShortText {
    length: usize,
    bytes: [u8; LIMIT],
}

impl ShortText {
    #[must_use]
    pub fn of(text: impl fmt::Display) -> Self {
        let mut short = Self {
            length: 0,
            bytes: [0; LIMIT],
        };
        // It is an error that the text is cut, so that nobody writes the rest.
        let _ = write!(short, "{text}");
        short
    }

    #[must_use]
    pub fn as_str(&self) -> &str {
        std::str::from_utf8(&self.bytes[..self.length]).unwrap_or_default()
    }

    /// Adds as much of the text as fits.
    fn push(&mut self, text: &str) -> bool {
        let fits = text.floor_char_boundary(LIMIT - self.length);
        let end = self.length + fits;
        self.bytes[self.length..end].copy_from_slice(&text.as_bytes()[..fits]);
        self.length = end;
        fits == text.len()
    }
}

impl fmt::Write for ShortText {
    fn write_str(&mut self, text: &str) -> fmt::Result {
        if self.push(text) {
            return Ok(());
        }
        self.length = self.as_str().floor_char_boundary(LIMIT - CUT.len());
        self.push(CUT);
        Err(fmt::Error)
    }
}

impl fmt::Display for ShortText {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

impl fmt::Debug for ShortText {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(self.as_str(), formatter)
    }
}

#[cfg(test)]
mod tests {
    use bitmagnet_campaign::prelude::*;
    use bitmagnet_campaign::{assert_seen, run, Refusal, Seen};

    use super::*;

    /// The parts of a text, each written by itself.
    #[derive(Clone, Debug)]
    enum Part {
        Text(String),
        Bytes(Vec<u8>),
    }

    #[derive(Clone, Debug)]
    struct Parts {
        parts: Vec<Part>,
        /// Whether it goes on after an error, which it should not.
        goes_on: bool,
    }

    impl fmt::Display for Parts {
        fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            for part in &self.parts {
                let written = match part {
                    Part::Text(text) => formatter.write_str(text),
                    Part::Bytes(bytes) => write!(formatter, "{}", bytes.escape_ascii()),
                };
                if !self.goes_on {
                    written?;
                }
            }
            Ok(())
        }
    }

    fn parts(g: &mut Source) -> Parts {
        const CHARACTERS: [&str; 6] = ["x", "\n", "é", "…", "\u{fffd}", "🖖"];
        let count = g.int(0..=4usize);
        let parts = (0..count).map(|_| {
            let length = g.int(0..=90usize);
            if g.int(0..=2u8) == 0 {
                Part::Bytes((0..length).map(|_| g.int(0..=255u8)).collect())
            } else {
                Part::Text((0..length).map(|_| *g.pick(&CHARACTERS)).collect())
            }
        });
        Parts {
            parts: parts.collect(),
            goes_on: g.int(0..=4u8) == 0,
        }
    }

    /// It is the whole text, or as many whole characters of it as fit before the cut.
    fn is_all_that_fits(parts: &Parts) -> bool {
        let (whole, short) = (parts.to_string(), ShortText::of(parts));
        if whole.len() <= LIMIT {
            return short.as_str() == whole;
        }
        if parts.goes_on {
            return short.as_str().contains(CUT) && short.as_str().len() <= LIMIT;
        }
        let Some(kept) = short.as_str().strip_suffix(CUT) else {
            return false;
        };
        let next = whole[kept.len()..].chars().next().unwrap();
        whole.starts_with(kept)
            && short.as_str().len() <= LIMIT
            && short.as_str().len() + next.len_utf8() > LIMIT
    }

    #[test]
    fn a_text_is_cut_only_if_it_is_too_long_and_never_inside_of_a_character() {
        let config = Config::default()
            .name("short_text")
            .seed(20_261_225)
            .tests(20_000)
            .no_regressions();
        let report = run(&config, parts, |parts: Parts| {
            let (whole, short) = (parts.to_string(), ShortText::of(&parts));
            if !is_all_that_fits(&parts) {
                return Err(Refusal::new(
                    "not all that fits",
                    format!("{short:?} of {whole:?}"),
                ));
            }
            let mut seen = Seen::nothing();
            seen.mark(short.as_str() == whole, "a text stays whole");
            seen.mark(short.as_str() != whole, "a text is cut");
            Ok(seen)
        });
        assert_seen(
            &report,
            [("a text stays whole", 100), ("a text is cut", 100)],
        );
    }

    #[test]
    fn a_long_text_is_cut_too() {
        for length in [LIMIT - 1, LIMIT, LIMIT + 1, 1_000_000] {
            let text = Part::Text("x".repeat(length));
            let parts = Parts {
                parts: vec![text],
                goes_on: false,
            };
            assert!(is_all_that_fits(&parts), "{length}");
        }
    }
}
