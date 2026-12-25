//! What happens beside a call of `hold_unchanged`, and in which order.

use std::collections::BTreeSet;
use std::ops::ControlFlow;

use ephyra::Source;
use serde_json::{json, Value};

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Part {
    Torrent,
    Hint,
    Content(u8),
    Source,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct Key {
    pub(super) torrent: u8,
    pub(super) part: Part,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Verb {
    Locks(&'static str),
    Writes,
    Adds,
    Deletes,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Step {
    Reads,
    /// [`UnchangedTorrents::begin`], or `hold_unchanged` for a flush, which only
    /// deletes and waits for others.
    Calls {
        saves: Vec<u8>,
        deletes: Vec<u8>,
        flush: bool,
    },
    /// The next statement begins, and stops before its first lock.
    Snapshot,
    /// The statement goes on to its end, or until it has to wait.
    Next,
    /// Everybody else is done. Go on to the end, write, and commit.
    Finish,
    /// Another transaction does something.
    Does(u64, Verb, Key),
    Commits(u64),
    RollsBack(u64),
}

#[derive(Debug, Clone)]
pub(super) struct Case {
    /// Whoever adds an association has locked the torrent. Go's worker does not.
    pub(super) contents_under_lock: bool,
    pub(super) rows: Vec<Key>,
    pub(super) steps: Vec<Step>,
}

impl Case {
    /// With the end: everybody commits, and then the code goes on alone.
    pub(super) fn all_steps(&self) -> Vec<Step> {
        let mut steps = self.steps.clone();
        let mut open = BTreeSet::new();
        for step in &self.steps {
            match step {
                Step::Does(by, ..) => _ = open.insert(*by),
                Step::Commits(by) | Step::RollsBack(by) => _ = open.remove(by),
                _ => {}
            }
        }
        steps.extend(open.into_iter().map(Step::Commits));
        steps.push(Step::Finish);
        steps
    }

    pub(super) fn torrents(&self) -> BTreeSet<u8> {
        let does = self.steps.iter().filter_map(|step| match step {
            Step::Does(_, _, key) => Some(key.torrent),
            _ => None,
        });
        self.rows
            .iter()
            .map(|key| key.torrent)
            .chain(does)
            .collect()
    }
}

/// In the words of the Lean program.
impl Key {
    pub(super) fn json(self) -> Value {
        let (part, id) = match self.part {
            Part::Torrent => ("torrent", 0),
            Part::Hint => ("hint", 0),
            Part::Content(id) => ("content", id),
            Part::Source => ("other", 1),
        };
        json!([self.torrent, part, id])
    }
}

impl Step {
    pub(super) fn json(&self) -> Value {
        match self {
            Self::Reads => json!(["reads"]),
            Self::Calls {
                saves,
                deletes,
                flush: false,
            } => json!(["calls", [["save", saves], ["delete", deletes]]]),
            Self::Calls { deletes, .. } => json!(["calls", [["deleteOnceFree", deletes]]]),
            Self::Snapshot => json!(["snapshot"]),
            Self::Next => json!(["next"]),
            Self::Finish => json!(["finish"]),
            Self::Does(by, Verb::Locks(how), key) => json!([by, "locks", key.json(), how]),
            Self::Does(by, Verb::Writes, key) => json!([by, "writes", key.json()]),
            Self::Does(by, Verb::Adds, key) => json!([by, "adds", key.json()]),
            Self::Does(by, Verb::Deletes, key) => json!([by, "deletes", key.json()]),
            Self::Commits(by) => json!([by, "commits"]),
            Self::RollsBack(by) => json!([by, "rollsBack"]),
        }
    }
}

const STRENGTHS: [&str; 4] = ["KEY SHARE", "SHARE", "NO KEY UPDATE", "UPDATE"];

/// The other transactions of a history. A number is never used twice.
struct Others {
    open: Vec<u64>,
    last: u64,
}

impl Others {
    fn act(&mut self, g: &mut Source, steps: &mut Vec<Step>) {
        // Many are short, so that much is committed between two statements.
        let short = g.bool_with(0.5);
        let by = if short || self.open.is_empty() || (self.open.len() < 3 && g.bool_with(0.3)) {
            self.last += 1;
            self.last
        } else {
            *g.pick(&self.open)
        };
        let is_new = by == self.last && !self.open.contains(&by);
        if !is_new && g.bool_with(0.4) {
            self.open.retain(|open| *open != by);
            steps.push(if g.bool_with(0.8) {
                Step::Commits(by)
            } else {
                Step::RollsBack(by)
            });
            return;
        }
        let key = Key {
            torrent: *g.pick(&[1, 1, 2, 2, 3]),
            part: *g.pick(&[
                Part::Torrent,
                Part::Torrent,
                Part::Hint,
                Part::Content(1),
                Part::Content(1),
                Part::Content(2),
                Part::Source,
            ]),
        };
        let verb = match g.int(0..=9) {
            0 | 1 => Verb::Locks(g.pick(&STRENGTHS)),
            2..=4 => Verb::Writes,
            5..=7 => Verb::Adds,
            _ => Verb::Deletes,
        };
        if verb == Verb::Adds && matches!(key.part, Part::Content(_)) && g.bool_with(0.8) {
            let torrent = Key {
                part: Part::Torrent,
                ..key
            };
            steps.push(Step::Does(by, Verb::Locks("NO KEY UPDATE"), torrent));
        }
        steps.push(Step::Does(by, verb, key));
        if short {
            steps.push(Step::Commits(by));
        } else if is_new {
            self.open.push(by);
        }
    }
}

pub(super) fn case(g: &mut Source) -> Case {
    let mut rows = Vec::new();
    for torrent in 1..=3 {
        if g.bool_with(0.95) {
            let parts = [
                (Part::Torrent, 1.0),
                (Part::Hint, 0.4),
                (Part::Content(1), 0.6),
                (Part::Content(2), 0.3),
                (Part::Source, 0.5),
            ];
            for (part, likely) in parts {
                if g.bool_with(likely) {
                    rows.push(Key { torrent, part });
                }
            }
        }
    }
    let mut others = Others {
        open: Vec::new(),
        last: 1,
    };
    let mut steps = Vec::new();
    if g.bool_with(0.2) {
        others.act(g, &mut steps);
    }
    steps.push(Step::Reads);
    for _ in 0..g.int(0..=2) {
        others.act(g, &mut steps);
    }
    let flush = g.bool_with(0.35);
    let (mut saves, mut deletes) = (Vec::new(), Vec::new());
    for torrent in 1..=3 {
        match g.int(0..=4) {
            0 => {}
            1 | 2 if !flush => saves.push(torrent),
            _ => deletes.push(torrent),
        }
    }
    let asked = [saves.as_slice(), &deletes].concat();
    steps.push(Step::Calls {
        saves,
        deletes,
        flush,
    });
    for _ in 0..g.int(3..=14) {
        match g.int(0..=9) {
            0..=4 => steps.push(Step::Next),
            5 => steps.push(Step::Snapshot),
            _ => others.act(g, &mut steps),
        }
    }
    if !asked.is_empty() && g.bool_with(0.8) {
        // While a torrent is held, most of what others do has to wait. This may not.
        steps.extend(std::iter::repeat_n(Step::Next, 6));
        let (verb, part) = *g.pick(&[
            (Verb::Adds, Part::Hint),
            (Verb::Adds, Part::Hint),
            (Verb::Adds, Part::Content(2)),
            (Verb::Adds, Part::Content(2)),
            (Verb::Writes, Part::Source),
        ]);
        let torrent = *g.pick(&asked);
        steps.push(Step::Does(others.last + 1, verb, Key { torrent, part }));
    }
    Case {
        contents_under_lock: g.bool_with(0.6),
        rows,
        steps,
    }
}

pub(super) fn shrink(
    from: &Case,
    visit: &mut dyn FnMut(Case) -> ControlFlow<()>,
) -> ControlFlow<()> {
    for at in 0..from.steps.len() {
        if !matches!(from.steps[at], Step::Reads | Step::Calls { .. }) {
            let mut fewer = from.clone();
            fewer.steps.remove(at);
            visit(fewer)?;
        }
    }
    for at in 0..from.rows.len() {
        let mut fewer = from.clone();
        fewer.rows.remove(at);
        // Nothing refers to a torrent that isn't there.
        let there = |key: &Key| {
            fewer
                .rows
                .iter()
                .any(|row| row.torrent == key.torrent && row.part == Part::Torrent)
        };
        if fewer.rows.iter().all(there) {
            visit(fewer.clone())?;
        }
    }
    ControlFlow::Continue(())
}

/// The runs of the theorems `without_..` and `known_limit_..`: what happens, whether
/// the last of it can be done, and what becomes of the torrent. The others are
/// transaction 2, unless a step says 3. After them come more runs, for what the code
/// must not do and no theorem says. `both` is with a torrent that nobody touches.
pub(super) const RUNS: [(&str, &str, &str); 19] = [
    // Without a second read, or with one before the locks, this would be missed.
    (
        "reads, save, next, locks torrent, adds second, commits, next, next",
        "yes",
        "changed",
    ),
    // Without a lock on the associations, nobody would wait here.
    (
        "reads, save, next, next, next, writes first",
        "waits",
        "saved",
    ),
    // The second read finds the old association. Only what was locked shows it.
    (
        "reads, writes first, save, next, next, next, commits",
        "yes",
        "changed",
    ),
    (
        "reads, writes torrent, commits, save, next, next, next",
        "yes",
        "changed",
    ),
    // With `FOR NO KEY UPDATE` the hint would get in, and go with the torrent.
    (
        "reads, delete, next, next, next, next, adds hint",
        "waits",
        "deleted",
    ),
    (
        "reads, delete, next, next, adds hint, commits, next, next",
        "yes",
        "changed",
    ),
    ("reads, save, next, next, next, adds hint", "yes", "saved"),
    (
        "reads, delete, next, next, next, next, writes source",
        "yes",
        "deleted",
    ),
    (
        "reads, deletes torrent, commits, save, next, next, next",
        "yes",
        "gone",
    ),
    // As Go's worker does it, without a lock on the torrent.
    ("reads, save, next, next, next, adds second", "yes", "saved"),
    // A flush waits for a writer. That one commits while a third transaction holds
    // the torrent through a foreign key, so the flush waits on, for the third one.
    (
        "reads, writes torrent, flush, next, next, next, 3 adds hint, commits",
        "yes",
        "changed",
    ),
    // Whoever holds the torrent `FOR SHARE` is in the way as well.
    (
        "reads, shares torrent, save, next, next, next",
        "yes",
        "changed",
    ),
    // Nobody writes what is held.
    (
        "reads, save, next, next, next, writes torrent",
        "waits",
        "saved",
    ),
    (
        "reads, delete, next, next, next, next, writes first",
        "waits",
        "deleted",
    ),
    (
        "adds hint, commits, reads, delete, next, next, next, next, 3 writes hint",
        "waits",
        "deleted",
    ),
    // A round that finds a change gives up its locks. The next one is for the rest.
    (
        "reads, writes torrent, commits, save, next, next, next, 3 writes first",
        "yes",
        "changed",
    ),
    (
        "reads, writes torrent, commits, save both, next, next, next, next",
        "yes",
        "changed",
    ),
    // Nobody is in the way, so none is passed over.
    ("reads, save both, next, next, next", "yes", "saved"),
    (
        "reads, flush both, next, next, next, next",
        "yes",
        "deleted",
    ),
];

/// The torrent of the fixed runs, and the one that nobody touches.
pub(super) const TORRENT: u8 = 7;
pub(super) const UNTOUCHED: u8 = 8;

pub(super) fn step_of(words: &str) -> Step {
    let (by, words) = match words.split_once(' ') {
        Some(("3", words)) => (3, words),
        _ => (2, words),
    };
    let (verb, part) = words.split_once(' ').unwrap_or((words, ""));
    let asked = match part {
        "both" => vec![TORRENT, UNTOUCHED],
        _ => vec![TORRENT],
    };
    let calls = |saves, deletes, flush| Step::Calls {
        saves,
        deletes,
        flush,
    };
    let part = match part {
        "torrent" => Part::Torrent,
        "hint" => Part::Hint,
        "first" => Part::Content(1),
        "second" => Part::Content(2),
        _ => Part::Source,
    };
    let does = |verb| {
        Step::Does(
            by,
            verb,
            Key {
                torrent: TORRENT,
                part,
            },
        )
    };
    match verb {
        "reads" => Step::Reads,
        "save" => calls(asked, vec![], false),
        "delete" => calls(vec![], asked, false),
        "flush" => calls(vec![], asked, true),
        "next" => Step::Next,
        "commits" => Step::Commits(by),
        "locks" => does(Verb::Locks("NO KEY UPDATE")),
        "shares" => does(Verb::Locks("SHARE")),
        "writes" => does(Verb::Writes),
        "adds" => does(Verb::Adds),
        "deletes" => does(Verb::Deletes),
        _ => panic!("no step is called {words}"),
    }
}
