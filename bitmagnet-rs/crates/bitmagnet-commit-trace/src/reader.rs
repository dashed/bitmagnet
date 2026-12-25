//! Asks Spock whether a model allows a recorded run, and says why not.
//!
//! [`spock_trace`] decides. For a trace that it turns down it has only a text, so the same
//! version of its engine is asked for the reason, which keeps a trace that nobody can read, or
//! a checker that failed, apart from a run that the model refuses.

use std::collections::BTreeSet;
use std::fmt;

use serde_json::Value;
use spock_engine::trace::{Options, Outcome, Session};
use spock_engine::Backend;
use spock_ir::{Event, Program, Seen, Trace};
use spock_trace::{CoverageSuite, Matched};

/// One run in the terms of a model.
#[derive(Debug, Clone, PartialEq)]
pub struct Recording {
    /// The trace, a JSON object for each line, as `spock trace` reads it.
    pub lines: Vec<String>,
    /// The state that an independent read of the database found after the run, in the same
    /// terms as the last line's. `None` if a transaction was still open, so that the run had
    /// no last state yet.
    pub end: Option<Value>,
}

/// What came of reading a [`Recording`].
#[derive(Debug)]
pub enum Verdict {
    /// The model allows every line, and the last one is what the database holds.
    Conforms(Matched),
    /// The trace is well-formed, and the model does not allow it.
    Refused(Refusal),
    /// The model allows every line, but the database ended elsewhere: a commit is missing from
    /// the end of the trace.
    EndsElsewhere { trace: Value, database: Value },
    /// Not a trace of this model. That says nothing about the run.
    Malformed { line: Option<u32>, message: String },
    /// A transaction was still open at the end, so the outcome is unknown.
    Undecided,
    /// The checker itself failed, or could not read the model.
    Broken(String),
}

/// The first line that the model does not allow.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Refusal {
    /// From 1.
    pub line: u32,
    pub reason: Reason,
    /// Spock's own explanation.
    pub report: String,
}

/// What it takes for the model to allow the line. Spock's report explains only a few of the
/// states that the run could be in, so this is found by asking again with less in the line.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Reason {
    /// The step can't be taken there, whatever comes of it.
    NotEnabled,
    /// Other arguments.
    Arguments,
    /// Other values of these fields. None of them can stay as it is while the others change.
    Fields(BTreeSet<String>),
    /// Nothing does: something was committed that is no step, and changes nothing that the
    /// model knows of.
    Unexplained,
    /// The line is a step, and leads to a state that breaks this rule.
    Rule(String),
}

impl Reason {
    /// [`Reason::Fields`] of `names`.
    pub fn fields<const N: usize>(names: [&str; N]) -> Self {
        Self::Fields(names.map(str::to_owned).into())
    }
}

impl fmt::Display for Verdict {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Conforms(matched) => write!(f, "the model allows all {} lines", matched.lines),
            Self::Refused(refusal) => write!(
                f,
                "refused at line {} ({:?})\n{}",
                refusal.line, refusal.reason, refusal.report
            ),
            Self::EndsElsewhere { trace, database } => write!(
                f,
                "the trace ends before the run did\nits last state: {trace}\nthe database:   {database}"
            ),
            Self::Malformed { line, message } => {
                write!(f, "malformed trace (line {line:?}): {message}")
            }
            Self::Undecided => write!(f, "a transaction was still open at the end"),
            Self::Broken(message) => write!(f, "the check itself failed: {message}"),
        }
    }
}

/// A model, and what every line of its traces has to say.
#[derive(Debug, Clone, Copy)]
pub struct Reader {
    /// The spec, relative to the repository.
    pub spec: &'static str,
    pub model: &'static str,
    /// The fields that every line gives. A field that a line leaves out can have any value, so
    /// a recorder that forgets one would check less and still pass.
    pub fields: &'static [&'static str],
}

impl Reader {
    /// Checks `recording` against the model, and its last line against the database.
    #[must_use]
    pub fn read(&self, recording: &Recording) -> Verdict {
        let last = match self.last_state(&recording.lines) {
            Ok(last) => last,
            Err((line, message)) => {
                return Verdict::Malformed {
                    line: Some(line),
                    message,
                }
            }
        };
        let text = recording.lines.join("\n");
        let matched = match spock_trace::check_str(self.spec, Some(self.model), &text) {
            Ok(matched) if matched.stutters == 0 => matched,
            Ok(_) => return self.why_not(&text, "a line that changes nothing is no step"),
            Err(rejected) => return self.why_not(&text, &rejected.to_string()),
        };
        match &recording.end {
            None => Verdict::Undecided,
            Some(end) if *end == last => Verdict::Conforms(matched),
            Some(end) => Verdict::EndsElsewhere {
                trace: last,
                database: end.clone(),
            },
        }
    }

    /// Makes the model ready to check many runs.
    ///
    /// # Errors
    ///
    /// If the model cannot be read.
    pub fn open(self) -> Result<Checker, String> {
        let program = self.program()?;
        let session = Session::open(&program, &Options::default())
            .map_err(|outcome| format!("{outcome:?}"))?;
        Ok(Checker {
            reader: self,
            program,
            session,
        })
    }

    /// The declared fields of the last line, once every line has been found to have them all.
    fn last_state(&self, lines: &[String]) -> Result<Value, (u32, String)> {
        let mut last = Err((1, "the trace has no lines".to_owned()));
        for (number, line) in (1..).zip(lines) {
            let line: Value =
                serde_json::from_str(line).map_err(|error| (number, error.to_string()))?;
            let mut state = serde_json::Map::new();
            for field in self.fields {
                let value = line["state"]
                    .get(field)
                    .ok_or_else(|| (number, format!("the line does not give `{field}`")))?;
                state.insert((*field).to_owned(), value.clone());
            }
            last = Ok(Value::Object(state));
        }
        last
    }

    /// Why `spock_trace` did not take `text`, for which it gave `report`.
    fn why_not(&self, text: &str, report: &str) -> Verdict {
        let program = match self.program() {
            Ok(program) => program,
            Err(message) => return Verdict::Broken(message),
        };
        let trace = match spock_types::trace(&program, "the trace", text) {
            Ok(trace) => trace,
            Err(errors) => {
                return Verdict::Malformed {
                    line: errors.first().map(|error| {
                        let before = &text[..error.span.lo as usize];
                        u32::try_from(before.matches('\n').count() + 1).expect("a line number")
                    }),
                    message: report.to_owned(),
                }
            }
        };
        match explain(&program, &trace) {
            Ok(Some((at, reason))) => Verdict::Refused(Refusal {
                line: trace.events[at].line,
                reason,
                report: report.to_owned(),
            }),
            Ok(None) => Verdict::Broken(format!(
                "Spock takes the trace now, and did not before: {report}"
            )),
            Err(message) => Verdict::Broken(message),
        }
    }

    fn program(&self) -> Result<Program, String> {
        let manifest = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
        let path = manifest
            .ancestors()
            .map(|dir| dir.join(self.spec))
            .find(|path| path.exists())
            .ok_or_else(|| format!("no {} above {}", self.spec, manifest.display()))?;
        let source = std::fs::read_to_string(&path).map_err(|error| error.to_string())?;
        spock_types::load_all(&path.display().to_string(), &source, Some(self.model))
            .map_err(|errors| format!("{errors:?}"))
    }
}

/// A [`Reader`] whose model is compiled once, where [`Reader::read`] does it for every run. That
/// takes most of its time, so a campaign of many runs needs this.
pub struct Checker {
    reader: Reader,
    program: Program,
    session: Session,
}

impl Checker {
    /// As [`Reader::read`], which is asked itself about any run that is not simply taken.
    #[must_use]
    pub fn read(&mut self, recording: &Recording) -> Verdict {
        let text = recording.lines.join("\n");
        let taken = spock_types::trace(&self.program, "the trace", &text)
            .ok()
            .and_then(|trace| self.matched(&trace))
            .filter(|matched| matched.stutters == 0);
        let last = self.reader.last_state(&recording.lines).ok();
        match (taken, last) {
            (Some(matched), Some(last)) if recording.end.as_ref() == Some(&last) => {
                Verdict::Conforms(matched)
            }
            (taken, _) => match self.reader.read(recording) {
                Verdict::Conforms(_) => {
                    Verdict::Broken(format!("two answers to one run: not {taken:?}"))
                }
                verdict => verdict,
            },
        }
    }

    /// The first line that the model does not allow, and why, or `None` if [`Self::read`]
    /// finds that the run conforms.
    ///
    /// This leaves out Spock's own report, for which `read` compiles the model again. With a
    /// large model that takes seconds, too many for a campaign that shrinks a refused run.
    ///
    /// # Errors
    ///
    /// If `read` finds neither.
    pub fn refusal(&mut self, recording: &Recording) -> Result<Option<(u32, Reason)>, String> {
        let last = (self.reader.last_state(&recording.lines))
            .map_err(|(line, message)| format!("malformed trace (line {line}): {message}"))?;
        let text = recording.lines.join("\n");
        let trace = spock_types::trace(&self.program, "the trace", &text)
            .map_err(|errors| format!("malformed trace: {errors:?}"))?;
        let matched = self.matched(&trace);
        if matched.is_none_or(|matched| matched.stutters > 0) {
            return match explain(&self.program, &trace)? {
                Some((at, reason)) => Ok(Some((trace.events[at].line, reason))),
                None => Err("two answers to one run".to_owned()),
            };
        }
        match &recording.end {
            Some(end) if *end == last => Ok(None),
            Some(_) => Err("the trace ends before the run did".to_owned()),
            None => Err("a transaction was still open at the end".to_owned()),
        }
    }

    /// What [`spock_trace`] makes of a trace that the model allows.
    fn matched(&mut self, trace: &Trace) -> Option<Matched> {
        let report = self.session.validate(trace);
        let Outcome::Matches { behavior } = &report.outcome else {
            return None;
        };
        let name = |action: &spock_ir::Action| action.name.clone();
        let taken = behavior.iter().filter_map(|step| step.state.action);
        let fields = self.program.state_fields().iter().map(|field| &field.name);
        let observed = trace.events.iter().flat_map(|event| match &event.state {
            Seen::Fields(seen) => (fields.clone().zip(seen))
                .filter(|(_, seen)| !matches!(seen, Seen::Unknown))
                .map(|(field, _)| field.clone())
                .collect(),
            _ => Vec::new(),
        });
        Some(Matched {
            lines: trace.events.len(),
            most: report.most,
            stutters: (behavior.iter().skip(1))
                .filter(|step| step.state.action.is_none() && step.event.is_some())
                .count(),
            actions: taken
                .map(|action| name(&self.program.actions[action.index()]))
                .collect(),
            spec_actions: self.program.actions.iter().map(name).collect(),
            leaf_actions: spock_engine::trace::step_actions(&self.program),
            observed_fields: observed.collect(),
            spec_fields: fields.clone().cloned().collect(),
        })
    }
}

/// The first event of `trace` that the model does not allow, or that is no step, and why.
fn explain(program: &Program, trace: &Trace) -> Result<Option<(usize, Reason)>, String> {
    let failed = |outcome: Outcome| format!("{outcome:?}");
    // There are few states to look at, so the VM is faster than making machine code.
    let mut session =
        Session::open_on(program, &Options::default(), Backend::Vm).map_err(failed)?;
    for event in &trace.events {
        let Err(report) = session.push(event) else {
            continue;
        };
        return match report.outcome {
            Outcome::Diverges { at, .. } => Ok(Some((at, reason(program, &mut session, event)))),
            Outcome::InvariantViolated { name, at, .. }
            | Outcome::PropertyViolated { name, at, .. } => {
                Ok(Some((at, Reason::Rule(short(&name).to_owned()))))
            }
            other => Err(failed(other)),
        };
    }
    let behavior = session.behavior().map_err(failed)?;
    let stutter = behavior
        .iter()
        .skip(1)
        .find(|step| step.state.action.is_none())
        .and_then(|step| step.event);
    Ok(stutter.map(|at| (at, Reason::Unexplained)))
}

/// What has to go from `event` for `session`, which has turned it down, to take it.
fn reason(program: &Program, session: &mut Session, event: &Event) -> Reason {
    let mut takes = |event: &Event| {
        let before = session.mark();
        let taken = session.push(event).is_ok();
        session.rewind(before);
        taken
    };
    let mut less = event.clone();
    if let Some((_, arguments)) = &mut less.action {
        arguments.fill(Seen::Unknown);
    }
    if takes(&less) {
        return Reason::Arguments;
    }
    let mut less = event.clone();
    less.state = Seen::Unknown;
    if !takes(&less) {
        return Reason::NotEnabled;
    }
    let Seen::Fields(seen) = &event.state else {
        unreachable!("the event says something of the state, or it would have been taken");
    };
    let mut fields = BTreeSet::new();
    let mut kept = vec![Seen::Unknown; seen.len()];
    for (index, field) in seen.iter().enumerate() {
        kept[index] = field.clone();
        less.state = Seen::Fields(kept.clone());
        if !takes(&less) {
            kept[index] = Seen::Unknown;
            fields.insert(program.state_fields()[index].name.clone());
        }
    }
    Reason::Fields(fields)
}

/// What the runs of one campaign have shown together. One run seldom takes every step.
#[derive(Debug, Default)]
pub struct Campaign {
    suite: CoverageSuite,
}

/// Every step and field of the model, by what the campaign has to do with it. A step or field
/// that is added to the model belongs to none of these until somebody decides.
#[derive(Debug, Clone, Copy)]
pub struct Expected<'a> {
    /// Steps that lines of the traces are.
    pub seen: &'a [&'a str],
    /// Steps that write nothing: Spock put them between the lines where they fit.
    pub inferred: &'a [&'a str],
    pub not_taken: &'a [&'a str],
    /// Fields that no line gives, so that nothing here checks them.
    pub unobserved: &'a [&'a str],
}

impl Campaign {
    /// Adds a run, which has to conform.
    ///
    /// # Panics
    ///
    /// If it doesn't, with the reason.
    #[track_caller]
    pub fn add(&mut self, run: &str, verdict: &Verdict) {
        match verdict {
            Verdict::Conforms(matched) => self.suite.record(matched),
            other => panic!("{run}: {other}"),
        }
    }

    /// Checks what all the runs covered.
    ///
    /// # Panics
    ///
    /// If there was no run, or they covered anything but what is `expected`.
    #[track_caller]
    pub fn finish(self, expected: &Expected<'_>) {
        assert!(self.suite.traces > 0, "the campaign has no runs");
        let missing = self.suite.missing_actions();
        let taken = self.suite.leaf_actions.iter();
        let taken = taken.filter(|action| !missing.contains(action));
        assert_eq!(
            taken.map(|action| short(action)).collect::<BTreeSet<_>>(),
            expected
                .seen
                .iter()
                .chain(expected.inferred)
                .copied()
                .collect(),
            "the steps taken"
        );
        assert_eq!(
            missing
                .iter()
                .map(|action| short(action))
                .collect::<BTreeSet<_>>(),
            expected.not_taken.iter().copied().collect(),
            "the steps not taken"
        );
        let unobserved = self.suite.missing_fields();
        assert_eq!(
            unobserved
                .iter()
                .map(String::as_str)
                .collect::<BTreeSet<_>>(),
            expected.unobserved.iter().copied().collect(),
            "the fields that no line gives"
        );
    }
}

/// An action's name without its type.
fn short(action: &str) -> &str {
    action.rsplit("::").next().unwrap_or(action)
}
