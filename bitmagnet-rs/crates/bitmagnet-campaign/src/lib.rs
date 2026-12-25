//! Generated campaigns with Ephyra, run in the one way that makes their end evidence.
//!
//! `docs/dev/rust-rewrite/spec/campaigns.txt` has the end of each campaign, with the labels that its
//! runs have to get. That says something only if
//!
//! - **a label is about what the code did.** One that counts what was generated comes up as well if
//!   the code does nothing. So a judge gives its labels together with its verdict, once the code has run.
//! - **a smaller case fails for the same reason.** Ephyra shrinks through any failure of the same kind,
//!   so a rare bug can turn into a common one that is known already, and is then never seen. So a
//!   refusal has a reason, and only cases with the reason of the first one are taken.
//!
//! Both need that nobody runs a campaign past [`run`]. So no other crate has Ephyra: [`prelude`] has what
//! a generator is made of, and not how to run one.

pub mod everystate;

use std::collections::BTreeMap;
use std::fmt::{self, Debug, Display};

use ephyra::{check, label, Config, Gen, Report, TestResult};

/// What a campaign needs of Ephyra: generators, and how often to run them with which seed.
pub mod prelude {
    pub use ephyra::{gens, BoxGen, Config, Gen, GenExt, Report, Source};
}

/// What the code was seen to do in one run: the labels that the run gets, and how often.
#[derive(Debug, Default)]
pub struct Seen(BTreeMap<String, u64>);

impl Seen {
    pub fn nothing() -> Self {
        Self::default()
    }

    /// Adds `what` if it happened, once for the whole run. That has to come from the code's answer, from
    /// what it wrote or from what it asked for, and not from the input alone.
    pub fn mark(&mut self, happened: bool, what: impl Into<String>) {
        if happened {
            self.0.entry(what.into()).or_insert(1);
        }
    }

    /// The same for a run of many parts: `what` counts each time.
    pub fn count(&mut self, happened: bool, what: impl Into<String>) {
        if happened {
            *self.0.entry(what.into()).or_default() += 1;
        }
    }
}

impl<T: Into<String>> FromIterator<T> for Seen {
    fn from_iter<I: IntoIterator<Item = T>>(labels: I) -> Self {
        let mut seen = Self::nothing();
        for label in labels {
            seen.mark(true, label);
        }
        seen
    }
}

/// Why a run is wrong.
#[derive(Debug, PartialEq, Eq)]
pub struct Refusal {
    reason: String,
    shown: String,
}

impl Refusal {
    /// `reason` is one line that is the same for each case with this bug, so without anything that
    /// depends on the case, such as a number or a hash. `shown` is all the rest that helps to find it.
    pub fn new(reason: impl Into<String>, shown: impl Display) -> Self {
        let reason = reason.into();
        assert!(!reason.contains('\n'), "a reason is one line: {reason:?}");
        Self {
            reason,
            shown: shown.to_string(),
        }
    }

    /// For a message that was not made for this. The reason is its first line, without what depends on
    /// the case: words with a digit, and what is in brackets or in quotes.
    pub fn from_message(message: impl Display) -> Self {
        let message = message.to_string();
        Self::new(
            without_details(message.lines().next().unwrap_or_default()),
            message,
        )
    }

    pub fn reason(&self) -> &str {
        &self.reason
    }

    /// The rest, for a test of one fixed case. The lists in `spec/planted` name parts of it.
    pub fn shown(&self) -> &str {
        &self.shown
    }

    /// The same with more to show.
    #[must_use]
    pub fn with(mut self, more: impl Display) -> Self {
        self.shown += &format!("\n{more}");
        self
    }

    /// Everything that is wrong with one run, if anything is. The first gives the reason, so whoever
    /// looks at a run has to look in the same order each time.
    pub fn of(wrong: impl IntoIterator<Item = Self>) -> Result<(), Self> {
        let mut wrong = wrong.into_iter();
        let Some(mut first) = wrong.next() else {
            return Ok(());
        };
        for other in wrong {
            first = first.with(other);
        }
        Err(first)
    }
}

fn without_details(line: &str) -> String {
    let (mut text, mut word) = (String::new(), String::new());
    // What closes the brackets and quotes that are open.
    let mut open: Vec<char> = Vec::new();
    for c in line.chars().chain([' ']) {
        if open.last() == Some(&c) {
            open.pop();
            if !open.is_empty() {
                continue;
            }
        } else if let Some(at) = "([{\"`".find(c).filter(|_| open.last() != Some(&'"')) {
            open.push([')', ']', '}', '"', '`'][at]);
            if open.len() > 1 {
                continue;
            }
        } else if !open.is_empty() {
            continue;
        } else if c.is_alphanumeric() || c == '_' {
            word.push(c);
            continue;
        }
        let has_digit = word.contains(|c: char| c.is_ascii_digit());
        text += if has_digit { "N" } else { &word };
        word.clear();
        text.push(c);
    }
    text.trim_end().to_owned()
}

impl Display for Refusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}\n{}", self.reason, self.shown)
    }
}

/// Runs `judge` on generated inputs. The first refusal is made smaller, as long as its reason stays. The
/// message of the failure begins with that reason, on a line of its own.
pub fn run<G>(
    config: &Config,
    inputs: G,
    judge: impl FnMut(G::Value) -> Result<Seen, Refusal>,
) -> Report
where
    G: Gen,
    G::Value: Clone + Debug,
{
    search(config, inputs, None, judge)
}

/// The same for a program that is broken on purpose: looks for the first run that is refused for this
/// reason. One bug can have several, depending on the case, and those that come up before count as passed.
pub fn run_for<G>(
    reason: &str,
    config: &Config,
    inputs: G,
    judge: impl FnMut(G::Value) -> Result<Seen, Refusal>,
) -> Report
where
    G: Gen,
    G::Value: Clone + Debug,
{
    search(config, inputs, Some(reason.to_owned()), judge)
}

fn search<G>(
    config: &Config,
    inputs: G,
    mut wanted: Option<String>,
    mut judge: impl FnMut(G::Value) -> Result<Seen, Refusal>,
) -> Report
where
    G: Gen,
    G::Value: Clone + Debug,
{
    assert_eq!(
        config.failures, 1,
        "after the first failure all runs shrink it"
    );
    check(config, inputs, |input| match judge(input) {
        Ok(seen) => {
            for (what, times) in &seen.0 {
                (0..*times).for_each(|_| label(what.clone()));
            }
            TestResult::Pass
        }
        Err(refusal) => {
            if *wanted.get_or_insert_with(|| refusal.reason.clone()) == refusal.reason {
                TestResult::fail(refusal.to_string())
            } else {
                TestResult::Pass
            }
        }
    })
}

/// The reason of the failure, if a judge gave one. A panic has none.
pub fn reason_of(report: &Report) -> Option<&str> {
    let failure = report.failure.as_ref()?;
    let message = failure.message.as_deref()?;
    // Ephyra gives its kinds no name outside.
    let is_refused = format!("{:?}", failure.kind) == "Error";
    message.lines().next().filter(|_| is_refused)
}

/// Prints the report, and panics unless all runs passed and enough of them got each label. Without a
/// label, or with one that no run needs, the campaign would hold even if the code did nothing.
pub fn assert_seen<L: AsRef<str>>(report: &Report, wanted: impl IntoIterator<Item = (L, u64)>) {
    println!("{report}");
    report.assert_passed();
    let mut too_few = Vec::new();
    let mut wanted = wanted.into_iter().peekable();
    assert!(wanted.peek().is_some(), "no label is wanted");
    for (label, at_least) in wanted {
        let label = label.as_ref();
        assert!(at_least > 0, "no run needs {label:?}");
        let runs = report.labels.get(label).copied().unwrap_or_default();
        println!(
            "{runs:6} of {} runs, at least {at_least}: {label}",
            report.tests
        );
        if runs < at_least {
            too_few.push(label.to_owned());
        }
    }
    assert!(too_few.is_empty(), "too few runs with {too_few:?}");
}

#[cfg(test)]
mod tests {
    use super::*;
    use ephyra::prelude::*;
    use ephyra::Status;

    const RARE: &str = "a number is too large";
    const COMMON: &str = "there is a number";

    /// Two bugs. A case with the rare one has the common one as well, also once it is small.
    fn two_bugs(numbers: &[u8]) -> Result<Seen, Refusal> {
        let shown = format!("{numbers:?}");
        if numbers.iter().any(|number| *number > 200) {
            Err(Refusal::new(RARE, shown))
        } else if numbers.is_empty() {
            Ok(Seen::nothing())
        } else {
            Err(Refusal::new(COMMON, shown))
        }
    }

    fn numbers() -> impl Gen<Value = Vec<u8>> {
        gens::vec(gens::int(0_u8..=255)).len(0..=12)
    }

    fn message(report: &Report) -> &str {
        assert_eq!(report.status, Status::Failed);
        let failure = report.failure.as_ref().expect("a failure");
        failure.message.as_deref().expect("a message")
    }

    /// Seeds of which the first case that fails has the rare bug.
    fn seeds() -> impl Iterator<Item = Config> {
        let config = |seed| Config::default().name("two_bugs").seed(seed);
        let seeds = (0..100).map(move |seed| config(seed).no_regressions());
        seeds.filter(|config| {
            let report = check(&config.clone().no_shrink(), numbers(), |numbers| {
                two_bugs(&numbers)
                    .map(drop)
                    .map_err(|refusal| refusal.reason)
            });
            message(&report).contains(RARE)
        })
    }

    #[test]
    fn a_smaller_case_keeps_the_reason_of_the_first() {
        let mut turned = 0;
        for config in seeds() {
            let report = run(&config, numbers(), |numbers| two_bugs(&numbers));
            assert_eq!(message(&report), format!("{RARE}\n[201]"), "{report}");
            assert_eq!(reason_of(&report), Some(RARE));
            // Ephyra alone ends at the other bug.
            let alone = check(&config, numbers(), |numbers| match two_bugs(&numbers) {
                Ok(_) => TestResult::Pass,
                Err(refusal) => TestResult::fail(refusal.reason),
            });
            turned += u32::from(message(&alone) == COMMON);
        }
        assert!(
            turned > 10,
            "{turned} rare failures turned into the common one"
        );
    }

    #[test]
    fn a_control_looks_for_its_own_reason() {
        let config = seeds().next().expect("a seed that fails with the rare bug");
        let look_for = |reason| run_for(reason, &config, numbers(), |numbers| two_bugs(&numbers));
        assert_eq!(message(&look_for(RARE)), format!("{RARE}\n[201]"));
        let common = look_for(COMMON);
        assert_eq!(message(&common), format!("{COMMON}\n[0]"));
        assert!(
            common.tests > 0,
            "the first case has the other bug: {common}"
        );
        assert_eq!(look_for("nothing gives this").status, Status::Passed);
    }

    #[test]
    fn a_message_without_its_details() {
        for (message, reason) in [
            ("nobody deletes [\"a/b\", \"c\"]\nmore", "nobody deletes []"),
            (
                "[\"seal\"] ended with exit status: 101",
                "[] ended with exit status: N",
            ),
            (
                "the hash ab12 is a tree's, (1, [2]) too",
                "the hash N is a tree's, () too",
            ),
            ("a quote \"with ( in it\" ends", "a quote \"\" ends"),
        ] {
            assert_eq!(Refusal::from_message(message).reason(), reason);
        }
    }

    #[test]
    fn the_first_of_several_gives_the_reason() {
        assert!(Refusal::of([]).is_ok());
        let several = [Refusal::new("one", "1 of them"), Refusal::new("two", 2)];
        let refusal = Refusal::of(several).expect_err("something is wrong");
        assert_eq!(refusal.reason, "one");
        assert_eq!(refusal.to_string(), "one\n1 of them\ntwo\n2");
    }

    #[test]
    fn labels_come_from_the_runs_that_passed() {
        let config = Config::default().name("labels").seed(1).tests(200);
        let config = config.no_regressions();
        let judge = |numbers: Vec<u8>| {
            let sum: u32 = numbers.iter().copied().map(u32::from).sum();
            let mut seen = Seen::nothing();
            seen.mark(sum > 255, "more than a byte");
            seen.mark(sum > 12 * 255, "more than there can be");
            Ok(seen)
        };
        let report = run(&config, numbers(), judge);
        assert_seen(&report, [("more than a byte", 50)]);
        assert_eq!(report.labels.len(), 1, "{:?}", report.labels);

        let refused = |wanted: &[(&str, u64)]| {
            let seen = || assert_seen(&report, wanted.iter().copied());
            let why = std::panic::catch_unwind(seen).expect_err("that is no evidence");
            let text = why.downcast_ref::<String>().cloned();
            text.or_else(|| why.downcast_ref::<&str>().map(ToString::to_string))
        };
        for (wanted, why) in [
            (
                &[("more than there can be", 1)][..],
                r#"too few runs with ["more than there can be"]"#,
            ),
            (&[], "no label is wanted"),
            (
                &[("more than a byte", 50), ("more than there can be", 0)],
                r#"no run needs "more than there can be""#,
            ),
        ] {
            assert_eq!(refused(wanted).as_deref(), Some(why));
        }
    }
}
