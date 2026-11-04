//! Port of Go `internal/database/fts/tsvector.go` — the in-memory `tsvector`
//! builder the ingest path uses to populate the `content.tsv` / `torrent.tsv`
//! columns.
//!
//! Only the write side is ported here (the B′-0 seam needs
//! `model.Content.UpdateTsv`): the map representation, [`Tsvector::add_text`],
//! [`Tsvector::add_text_bounded`], and the `String()` rendering.
//! `ParseTsvector` and the GORM `Value()` glue have no Rust consumer yet.

use std::collections::BTreeMap;
use std::fmt;

use serde::{Deserialize, Serialize};

use crate::tokenize_flat;

/// The largest single lexeme PostgreSQL accepts in a `tsvector` (Go
/// `fts.MaxLexemeBytes`). Longer lexemes are silently dropped rather than
/// failing the whole insert.
pub const MAX_LEXEME_BYTES: usize = 2046;

/// A conservative serialized-size ceiling below PostgreSQL's 1,048,575-byte
/// `tsvector` limit (Go `fts.MaxTsvectorBytes`). Callers use the remaining
/// budget with [`Tsvector::add_text_bounded`] for unbounded, low-priority text.
pub const MAX_TSVECTOR_BYTES: usize = 900_000;

/// A lexeme's position label weight (Go `fts.TsvectorWeight`, a rune).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum TsvectorWeight {
    A,
    B,
    C,
    D,
}

impl TsvectorWeight {
    /// The PostgreSQL label character.
    #[must_use]
    pub fn as_char(self) -> char {
        match self {
            TsvectorWeight::A => 'A',
            TsvectorWeight::B => 'B',
            TsvectorWeight::C => 'C',
            TsvectorWeight::D => 'D',
        }
    }
}

/// Go `fts.Tsvector` — `map[lexeme]map[position]weight`.
///
/// Go's map iteration order is randomised, but every observable output
/// (`String()`) sorts by lexeme then position, so a [`BTreeMap`] is
/// order-equivalent *and* makes the Rust rendering deterministic by
/// construction.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Tsvector(BTreeMap<String, BTreeMap<i32, TsvectorWeight>>);

impl Tsvector {
    /// An empty vector.
    #[must_use]
    pub fn new() -> Self {
        Tsvector(BTreeMap::new())
    }

    /// Whether the vector holds no lexemes.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Number of distinct lexemes.
    #[must_use]
    pub fn len(&self) -> usize {
        self.0.len()
    }

    /// The raw lexeme → (position → weight) map.
    #[must_use]
    pub fn labels(&self) -> &BTreeMap<String, BTreeMap<i32, TsvectorWeight>> {
        &self.0
    }

    /// Go `Tsvector.AddText` — tokenize `text` and append its lexemes at
    /// increasing positions with `weight`.
    ///
    /// The position rule is copied verbatim: `next_pos` starts one past the
    /// highest position already present, and when the vector is non-empty an
    /// **extra** position is skipped, leaving a one-slot gap between texts so a
    /// phrase (`<->`) match cannot straddle two different fields.
    pub fn add_text(&mut self, text: &str, weight: TsvectorWeight) {
        let mut next_pos = 1;
        for labels in self.0.values() {
            for pos in labels.keys() {
                if *pos >= next_pos {
                    next_pos = *pos + 1;
                }
            }
        }
        if next_pos > 1 {
            next_pos += 1;
        }

        for lexeme in tokenize_flat(text) {
            if lexeme.len() > MAX_LEXEME_BYTES {
                continue;
            }
            self.0.entry(lexeme).or_default().insert(next_pos, weight);
            next_pos += 1;
        }
    }

    /// Go `Tsvector.AddTextBounded` — append tokenized lexemes while a signed
    /// conservative byte budget can pay for them, returning the remainder.
    ///
    /// A non-positive budget leaves the vector untouched. Lexemes exceeding
    /// [`MAX_LEXEME_BYTES`] are skipped without consuming budget or stopping the
    /// scan. Every other lexeme costs its byte length plus 12 before insertion;
    /// the first such lexeme that does not fit stops the scan. Position and
    /// repeated-lexeme behavior is otherwise identical to [`Self::add_text`].
    #[must_use]
    pub fn add_text_bounded(&mut self, text: &str, weight: TsvectorWeight, budget: isize) -> isize {
        self.add_texts_bounded([text], weight, budget)
    }

    /// [`Self::add_text_bounded`] for each of `texts` in turn, threading the
    /// remaining budget through, and returning what is left.
    ///
    /// Each call to Go's `AddTextBounded` rescans every position in the vector
    /// for its starting position, so adding a torrent's file paths one at a
    /// time is quadratic in their number. Here the highest position is found
    /// once and kept current, which gives each text the same start. Texts after
    /// the budget runs out would leave the vector unchanged, so they are not
    /// tokenized.
    #[must_use]
    pub fn add_texts_bounded<'t>(
        &mut self,
        texts: impl IntoIterator<Item = &'t str>,
        weight: TsvectorWeight,
        mut budget: isize,
    ) -> isize {
        let mut max_pos = self.0.values().flat_map(BTreeMap::keys).copied().max();
        for text in texts {
            if budget <= 0 {
                break;
            }
            // Go's `nextPos`: one past the highest position of at least 1,
            // plus the gap when there is one.
            let mut next_pos = match max_pos {
                Some(max) if max >= 1 => max + 2,
                _ => 1,
            };
            for lexeme in tokenize_flat(text) {
                if lexeme.len() > MAX_LEXEME_BYTES {
                    continue;
                }

                let cost = tsvector_lexeme_cost(&lexeme);
                if cost > budget {
                    break;
                }
                budget -= cost;

                self.0.entry(lexeme).or_default().insert(next_pos, weight);
                max_pos = Some(next_pos);
                next_pos += 1;
            }
        }
        budget
    }
}

/// Conservative serialized cost of one lexeme: force quotes plus room for its
/// position label, weight, and separator. Mirrors Go `tsvectorLexemeCost`.
fn tsvector_lexeme_cost(lexeme: &str) -> isize {
    isize::try_from(lexeme.len()).expect("an accepted lexeme length fits isize") + 12
}

impl fmt::Display for Tsvector {
    /// Go `Tsvector.String()`: lexemes sorted ascending, each rendered as a
    /// force-quoted literal followed by its `:`-joined position labels. Position
    /// `0` labels are dropped, and a `D` weight is left implicit (PostgreSQL's
    /// default), exactly as Go does.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut first = true;
        for (lexeme, labels_map) in &self.0 {
            if !first {
                f.write_str(" ")?;
            }
            first = false;

            f.write_str(&quote_lexeme(lexeme))?;

            // BTreeMap iterates positions ascending, matching Go's explicit
            // sort by position.
            let mut label_first = true;
            for (pos, weight) in labels_map {
                if *pos == 0 {
                    continue;
                }
                f.write_str(if label_first { ":" } else { "," })?;
                label_first = false;
                write!(f, "{pos}")?;
                if *weight != TsvectorWeight::D {
                    f.write_str(&weight.as_char().to_string())?;
                }
            }
        }
        Ok(())
    }
}

/// Go `quoteLexeme(str, true)` — always quote, doubling embedded `'`.
fn quote_lexeme(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    out.push('\'');
    for c in s.chars() {
        if c == '\'' {
            out.push('\'');
        }
        out.push(c);
    }
    out.push('\'');
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn add_text_assigns_ascending_positions() {
        let mut tsv = Tsvector::new();
        tsv.add_text("The Matrix", TsvectorWeight::A);
        assert_eq!(tsv.to_string(), "'matrix':2A 'the':1A");
    }

    /// The gap rule: a second `add_text` starts at `max + 2`, not `max + 1`.
    #[test]
    fn add_text_leaves_a_positional_gap_between_texts() {
        let mut tsv = Tsvector::new();
        tsv.add_text("matrix", TsvectorWeight::A);
        tsv.add_text("1999", TsvectorWeight::B);
        assert_eq!(tsv.to_string(), "'1999':3B 'matrix':1A");
    }

    /// A `D` weight renders bare (PostgreSQL's implicit default).
    #[test]
    fn weight_d_label_is_implicit() {
        let mut tsv = Tsvector::new();
        tsv.add_text("action", TsvectorWeight::D);
        assert_eq!(tsv.to_string(), "'action':1");
    }

    #[test]
    fn repeated_lexeme_accumulates_positions() {
        let mut tsv = Tsvector::new();
        tsv.add_text("matrix", TsvectorWeight::A);
        tsv.add_text("matrix", TsvectorWeight::D);
        assert_eq!(tsv.to_string(), "'matrix':1A,3");
    }

    #[test]
    fn oversized_lexemes_are_dropped() {
        let mut tsv = Tsvector::new();
        let oversized = "a".repeat(MAX_LEXEME_BYTES + 1);
        tsv.add_text(&oversized, TsvectorWeight::A);
        assert!(tsv.is_empty(), "oversized lexeme must be skipped");

        let at_limit = "b".repeat(MAX_LEXEME_BYTES);
        tsv.add_text(&at_limit, TsvectorWeight::A);
        assert_eq!(tsv.len(), 1, "a lexeme exactly at the limit is kept");
    }

    #[test]
    fn add_text_bounded_non_positive_budget_is_unchanged() {
        for budget in [-1, 0] {
            let mut tsv = Tsvector::new();
            tsv.add_text("existing", TsvectorWeight::A);
            let before = tsv.clone();

            let remaining = tsv.add_text_bounded("alpha bravo", TsvectorWeight::D, budget);

            assert_eq!(remaining, budget);
            assert_eq!(tsv, before);
        }
    }

    #[test]
    fn add_text_bounded_exact_fit_inserts_and_one_byte_short_stops() {
        // "alpha" costs len + 12 = 17 bytes.
        let mut exact = Tsvector::new();
        assert_eq!(exact.add_text_bounded("alpha", TsvectorWeight::D, 17), 0);
        assert_eq!(exact.to_string(), "'alpha':1");

        let mut short = Tsvector::new();
        assert_eq!(
            short.add_text_bounded("alpha bravo", TsvectorWeight::D, 16),
            16
        );
        assert!(short.is_empty());
    }

    #[test]
    fn add_text_bounded_skips_overlong_lexeme_then_keeps_normal_one() {
        let oversized = "a".repeat(MAX_LEXEME_BYTES + 1);
        let mut tsv = Tsvector::new();

        let remaining = tsv.add_text_bounded(&format!("{oversized} keep"), TsvectorWeight::D, 16);

        assert_eq!(remaining, 0);
        assert_eq!(tsv.to_string(), "'keep':1");
    }

    #[test]
    fn add_text_bounded_preserves_positional_gap() {
        let mut tsv = Tsvector::new();
        tsv.add_text("matrix", TsvectorWeight::A);

        let remaining = tsv.add_text_bounded("1999", TsvectorWeight::D, 16);

        assert_eq!(remaining, 0);
        assert_eq!(tsv.to_string(), "'1999':3 'matrix':1A");
    }

    #[test]
    fn add_text_bounded_charges_repeated_lexemes() {
        let mut tsv = Tsvector::new();
        tsv.add_text("matrix", TsvectorWeight::A);

        // Each occurrence costs 18 bytes. The first is inserted at the normal
        // cross-field gap; the second cannot fit and stops the scan.
        let remaining = tsv.add_text_bounded("matrix matrix", TsvectorWeight::D, 35);

        assert_eq!(remaining, 17);
        assert_eq!(tsv.to_string(), "'matrix':1A,3");
    }

    /// Go's `AddTextBounded` as it was ported, rescanning every position on
    /// each call: the oracle for [`Tsvector::add_texts_bounded`].
    fn go_add_text_bounded(
        tsv: &mut Tsvector,
        text: &str,
        weight: TsvectorWeight,
        mut budget: isize,
    ) -> isize {
        if budget <= 0 {
            return budget;
        }
        let mut next_pos = 1;
        for labels in tsv.0.values() {
            for pos in labels.keys() {
                if *pos >= next_pos {
                    next_pos = *pos + 1;
                }
            }
        }
        if next_pos > 1 {
            next_pos += 1;
        }
        for lexeme in tokenize_flat(text) {
            if lexeme.len() > MAX_LEXEME_BYTES {
                continue;
            }
            let cost = tsvector_lexeme_cost(&lexeme);
            if cost > budget {
                break;
            }
            budget -= cost;
            tsv.0.entry(lexeme).or_default().insert(next_pos, weight);
            next_pos += 1;
        }
        budget
    }

    /// Over empty, punctuation-only, oversized, repeated and non-ASCII texts,
    /// from vectors that are empty, hold positions, or hold only position 0,
    /// at budgets from none to plenty: the same vector and remaining budget as
    /// one Go call per text.
    #[test]
    fn add_texts_bounded_is_one_add_text_bounded_per_text() {
        let oversized = "x".repeat(MAX_LEXEME_BYTES + 1);
        let texts = [
            "alpha bravo".to_owned(),
            String::new(),
            "  !!! ".to_owned(),
            "alpha".to_owned(),
            oversized.clone(),
            format!("{oversized} keep"),
            "charlie delta echo foxtrot".to_owned(),
            "É été 日本語 Ñandú".to_owned(),
            "matrix matrix matrix".to_owned(),
            "Show/Season 01/Show.S01E01.1080p.mkv".to_owned(),
            "it's".to_owned(),
        ];
        let mut matrix = Tsvector::new();
        matrix.add_text("The Matrix 1999", TsvectorWeight::A);
        let position_zero = Tsvector(BTreeMap::from([(
            "zero".to_owned(),
            BTreeMap::from([(0, TsvectorWeight::D)]),
        )]));
        let orders: [Vec<&str>; 3] = [
            texts.iter().map(String::as_str).collect(),
            texts.iter().rev().map(String::as_str).collect(),
            texts
                .iter()
                .chain(&texts)
                .map(String::as_str)
                .filter(|text| !text.is_empty())
                .collect(),
        ];
        for base in [Tsvector::new(), matrix, position_zero] {
            for budget in [-1, 0, 1, 16, 17, 18, 35, 60, 120, 400, 100_000] {
                for order in &orders {
                    let mut want = base.clone();
                    let mut want_budget = budget;
                    for text in order {
                        want_budget =
                            go_add_text_bounded(&mut want, text, TsvectorWeight::D, want_budget);
                    }
                    let mut got = base.clone();
                    let got_budget =
                        got.add_texts_bounded(order.iter().copied(), TsvectorWeight::D, budget);
                    assert_eq!((got_budget, &got), (want_budget, &want), "budget {budget}");

                    let mut one_by_one = base.clone();
                    let mut one_by_one_budget = budget;
                    for text in order {
                        one_by_one_budget =
                            one_by_one.add_text_bounded(text, TsvectorWeight::D, one_by_one_budget);
                    }
                    assert_eq!((one_by_one_budget, &one_by_one), (want_budget, &want));
                }
            }
        }
    }

    /// Review (heavy-review-20261104): random texts, bases and budgets,
    /// including bases with zero and negative positions and lexemes right
    /// at the size limit: the same vector and remaining budget as one Go call
    /// per text, over `rounds` rounds.
    fn add_texts_bounded_matches_go_on_random_inputs(rounds: usize) {
        let mut state = 0x2026_1104_u64;
        let mut next = move |n: usize| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            usize::try_from(state % u64::try_from(n).unwrap()).unwrap()
        };
        let edge = "y".repeat(MAX_LEXEME_BYTES);
        let over = "z".repeat(MAX_LEXEME_BYTES + 1);
        let words = [
            "alpha",
            "beta",
            "gamma",
            "δέλτα",
            "日本",
            "x",
            "it's",
            "a-b",
            "S01E02",
            "1080p",
            edge.as_str(),
            over.as_str(),
            "",
            "  ",
            "...",
        ];
        for round in 0..rounds {
            let mut base = Tsvector::new();
            for _ in 0..next(4) {
                let position = i32::try_from(next(12)).unwrap() - 2;
                base.0
                    .entry(words[next(10)].to_lowercase())
                    .or_default()
                    .insert(position, TsvectorWeight::A);
            }
            let texts = (0..next(8))
                .map(|_| {
                    (0..next(6))
                        .map(|_| words[next(words.len())])
                        .collect::<Vec<_>>()
                        .join([" ", "/", ".", " - "][next(4)])
                })
                .collect::<Vec<_>>();
            let budget = isize::try_from(next(3_000)).unwrap() - 100;
            let mut want = base.clone();
            let mut want_budget = budget;
            for text in &texts {
                want_budget = go_add_text_bounded(&mut want, text, TsvectorWeight::D, want_budget);
            }
            let mut got = base.clone();
            let got_budget =
                got.add_texts_bounded(texts.iter().map(String::as_str), TsvectorWeight::D, budget);
            assert_eq!(
                (got_budget, &got),
                (want_budget, &want),
                "round {round}: {texts:?} from {budget}"
            );
        }
    }

    #[test]
    fn review_add_texts_bounded_matches_go_on_random_inputs() {
        add_texts_bounded_matches_go_on_random_inputs(1_500);
    }

    #[test]
    #[ignore = "20,000 rounds, about 2 s in release; run with --release --ignored"]
    fn review_add_texts_bounded_matches_go_on_random_inputs_at_length() {
        add_texts_bounded_matches_go_on_random_inputs(20_000);
    }

    #[test]
    fn apostrophes_are_doubled_in_the_rendering() {
        assert_eq!(quote_lexeme("dD'Dd'"), "'dD''Dd'''");
    }
}
