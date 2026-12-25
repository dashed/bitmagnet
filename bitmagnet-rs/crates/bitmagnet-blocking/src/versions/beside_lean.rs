//! [`hold_unchanged`] takes each step as its Lean definition does.
//!
//! `bitmagnet-lean/Bitmagnet/Blocking/Versions.lean` proves that a torrent which
//! it holds stays as it was read, whatever others do meanwhile. Here that
//! definition runs as a program beside the real code on PostgreSQL. Between the
//! code and the server stands a [gate](Gate), which stops each statement that
//! locks or reads. Then other connections act, and the statement goes on.
//!
//! After each step both must agree: whether the step was possible or had to
//! wait, which statement comes next, how many rows the last one has locked, and
//! which transaction wrote each committed row. In the end they must agree on
//! which torrents are held, changed and gone.
//!
//! ```sh
//! (cd bitmagnet-lean && lake build)
//! BITMAGNET_LEAN_VERSIONS=$PWD/bitmagnet-lean/.lake/build/bin/versions \
//! BITMAGNET_BLOCKING_TEST_DATABASE_URL=postgres://... \
//!   cargo test -p bitmagnet-blocking beside_lean -- --ignored
//! ```

mod gate;
mod histories;
#[path = "../../../bitmagnet-queue/tests/lean_program/mod.rs"]
mod lean_program;
mod session;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::Ordering;
use std::sync::{Mutex, PoisonError};

use bitmagnet_campaign::{Refusal, Seen};
use ephyra::prelude::*;
use histories::{case, shrink, step_of, Case, Key, Part, Step, Verb, RUNS, TORRENT, UNTOUCHED};
use lean_program::{assert_agreed, config, Definition};
use serde_json::{json, Value};
use session::{hash, run, Answers, Database, Session, TABLES};
use sqlx::{AssertSqlSafe, PgPool};

use super::{input_versions, UnchangedTorrents};

/// How a history went, as both agree.
#[derive(Debug)]
struct Went {
    /// For each step what Lean says: whether it could be done, and where the code was then.
    steps: Vec<(Step, String, String)>,
    answers: Answers,
}

fn expected_rows(rows: &Value) -> BTreeSet<(String, u64)> {
    let rows = rows.as_array().expect("rows").iter();
    rows.map(|row| {
        let version = row[3].as_u64().expect("a number");
        (json!([row[0], row[1], row[2]]).to_string(), version)
    })
    .collect()
}

fn numbers(list: &Value) -> Vec<u8> {
    let list = list.as_array().expect("a list").iter();
    list.map(|number| u8::try_from(number.as_u64().expect("a number")).expect("a torrent"))
        .collect()
}

impl Session {
    async fn follow(&mut self, lean: &Definition, case: &Case) -> Result<Went, Refusal> {
        let steps = case.all_steps();
        let expected = lean.ask(&json!({
            "contentsUnderLock": case.contents_under_lock,
            "rows": case.rows.iter().map(|key| key.json()).collect::<Vec<_>>(),
            "steps": steps.iter().map(Step::json).collect::<Vec<_>>(),
        }));
        let failed = |error: sqlx::Error| Refusal::new("a statement of the test fails", error);
        let stuck = |why: String| Refusal::new("the code does not go on", why);
        self.begin(&case.rows).await.map_err(failed)?;
        let mut went = Went {
            steps: Vec::new(),
            answers: Answers::default(),
        };
        for (at, step) in steps.into_iter().enumerate() {
            let expected = &expected["steps"][at];
            let possible = expected["did"].as_str().expect("an answer");
            let mut did = possible;
            if possible != "cannot" {
                match &step {
                    Step::Reads => {
                        let torrents: Vec<_> = case.torrents().into_iter().map(hash).collect();
                        self.read = input_versions(&mut self.observer, &torrents)
                            .await
                            .map_err(failed)?;
                    }
                    Step::Calls {
                        saves,
                        deletes,
                        flush,
                    } => {
                        self.call(saves, deletes, *flush);
                        self.settle().await.map_err(stuck)?;
                    }
                    Step::Snapshot => self.snapshot().await.map_err(stuck)?,
                    Step::Next => self.next().await.map_err(stuck)?,
                    Step::Finish => went.answers = self.finish().await.map_err(stuck)?,
                    Step::Does(by, verb, key) => {
                        let does = self.does(*by, key.sql(*verb), possible == "waits");
                        did = does.await.map_err(stuck)?;
                    }
                    Step::Commits(by) => self.ends(*by, "COMMIT").await.map_err(failed)?,
                    Step::RollsBack(by) => self.ends(*by, "ROLLBACK").await.map_err(failed)?,
                }
            }
            // Whoever has ended may have been in the way.
            if self.at == "waits" {
                self.settle().await.map_err(stuck)?;
            }
            let rows: BTreeSet<_> = (self.rows().await.map_err(failed)?.into_iter())
                .map(|(key, version)| (key.json().to_string(), version))
                .collect();
            // A statement that waits has sent none of its rows yet.
            let got = match self.at {
                "waits" => expected["got"].clone(),
                _ => json!(self.gate.got.load(Ordering::SeqCst)),
            };
            let differs = [
                (did != possible, "whether it can be done"),
                (expected["at"] != self.at, "where the code is then"),
                (got != expected["got"], "how many rows it has then"),
                (rows != expected_rows(&expected["rows"]), "the rows"),
            ];
            if let Some((_, what)) = differs.into_iter().find(|(differs, _)| *differs) {
                let shown = format!(
                    "step {at}, {step:?}\n  real: {did}, {}, {got} rows, {rows:?}\n  lean: {expected}",
                    self.at
                );
                let step = format!("{step:?}");
                let step = step.split(|c: char| !c.is_alphanumeric()).next();
                let step = step.expect("a name");
                let reason = format!("at {step} Lean and the code differ in {what}");
                return Err(Refusal::new(reason, shown));
            }
            went.steps.push((step, did.to_owned(), self.at.to_owned()));
        }
        let expected = Answers {
            saves: numbers(&expected["saves"]),
            deletes: numbers(&expected["deletes"]),
            changed: numbers(&expected["changed"]),
            gone: numbers(&expected["gone"]),
        };
        if went.answers != expected {
            let shown = format!("real: {:?}\n  lean: {expected:?}", went.answers);
            return Err(Refusal::new(
                "Lean and the code differ in the answer",
                shown,
            ));
        }
        Ok(went)
    }
}

/// Both, for as many histories as a test has.
struct Beside {
    lean: Definition,
    database: Database,
    session: Mutex<Option<Session>>,
}

impl Beside {
    fn start(test: &str) -> Self {
        Self {
            lean: Definition::start("BITMAGNET_LEAN_VERSIONS"),
            database: Database::copy(test),
            session: Mutex::new(None),
        }
    }

    fn follow(&self, case: &Case) -> Result<Went, Refusal> {
        let mut kept = self.session.lock().unwrap_or_else(PoisonError::into_inner);
        self.database.runtime.block_on(async {
            let mut session = match kept.take() {
                Some(session) => session,
                None => Session::open(&self.database).await,
            };
            let went = session.follow(&self.lean, case).await;
            // After a disagreement nobody knows what is still open.
            if went.is_ok() {
                *kept = Some(session);
            }
            went
        })
    }

    fn end(self) {
        let session = self
            .session
            .into_inner()
            .unwrap_or_else(PoisonError::into_inner);
        self.database.runtime.block_on(async { drop(session) });
        self.database.drop();
    }
}

const KINDS: [&str; 17] = [
    "a torrent is saved",
    "a torrent is deleted",
    "a torrent is deleted by a flush",
    "a torrent has changed",
    "a torrent is gone",
    "another round, without the one that has changed",
    "all are held",
    "none is held",
    "somebody acts between two statements",
    "somebody commits between the snapshot of a statement and its locks",
    "a flush waits",
    "a flush goes on after it has waited",
    "somebody has to wait while a torrent is held",
    "a hint gets into a save",
    "an association gets into a save",
    "a source is written while its torrent is held to delete it",
    "a step has to wait before anything is held",
];

fn kinds_of(went: &Went) -> BTreeSet<&'static str> {
    let mut kinds = BTreeSet::new();
    let mut when = |is: bool, kind| {
        if is {
            kinds.insert(kind);
        }
    };
    let Answers {
        saves,
        deletes,
        changed,
        gone,
    } = &went.answers;
    let calls = |step: &Step| matches!(step, Step::Calls { .. });
    let begun = went.steps.iter().position(|(step, ..)| calls(step));
    let begun = begun.expect("each history has a call");
    let flush = matches!(went.steps[begun].0, Step::Calls { flush: true, .. });
    let held = !saves.is_empty() || !deletes.is_empty();
    when(!saves.is_empty(), "a torrent is saved");
    when(!deletes.is_empty() && !flush, "a torrent is deleted");
    when(
        !deletes.is_empty() && flush,
        "a torrent is deleted by a flush",
    );
    when(!changed.is_empty(), "a torrent has changed");
    when(!gone.is_empty(), "a torrent is gone");
    let again = flush && held && !changed.is_empty();
    when(again, "another round, without the one that has changed");
    when(
        held && changed.is_empty() && gone.is_empty(),
        "all are held",
    );
    when(!held && !changed.is_empty(), "none is held");
    let mut before = went.steps[begun].2.as_str();
    for (step, did, at) in &went.steps[begun + 1..] {
        let commits = matches!(step, Step::Commits(_)) && did == "yes";
        let acts = matches!(step, Step::Does(..)) && did == "yes";
        let holds = before == "returned" && held;
        when(
            commits && ["contents", "hint", "torrent", "read"].contains(&before),
            "somebody acts between two statements",
        );
        when(
            commits && before == "snapshot",
            "somebody commits between the snapshot of a statement and its locks",
        );
        when(at == "waits", "a flush waits");
        when(
            before == "waits" && at != "waits",
            "a flush goes on after it has waited",
        );
        when(
            did == "waits" && holds,
            "somebody has to wait while a torrent is held",
        );
        when(
            did == "waits" && before != "returned",
            "a step has to wait before anything is held",
        );
        if let Step::Does(_, verb, key) = step {
            let saved = saves.contains(&key.torrent);
            let deleted = deletes.contains(&key.torrent);
            when(
                acts && holds && saved && (*verb, key.part) == (Verb::Adds, Part::Hint),
                "a hint gets into a save",
            );
            when(
                acts && holds
                    && saved
                    && *verb == Verb::Adds
                    && matches!(key.part, Part::Content(_)),
                "an association gets into a save",
            );
            when(
                acts && holds && deleted && (*verb, key.part) == (Verb::Writes, Part::Source),
                "a source is written while its torrent is held to delete it",
            );
        }
        before = at;
    }
    kinds
}

#[test]
#[ignore = "needs BITMAGNET_LEAN_VERSIONS and BITMAGNET_BLOCKING_TEST_DATABASE_URL"]
fn each_step_is_as_in_the_lean_definition() {
    let beside = Beside::start("steps");
    let report = bitmagnet_campaign::run(
        &config("versions", 1_500),
        case.with_shrink(shrink),
        |case: Case| {
            let went = beside.follow(&case)?;
            Ok(Seen::from_iter(kinds_of(&went)))
        },
    );
    beside.end();
    assert_agreed(&report, &KINDS);
}

#[test]
#[ignore = "needs BITMAGNET_LEAN_VERSIONS and BITMAGNET_BLOCKING_TEST_DATABASE_URL"]
fn the_runs_that_a_weaker_rule_misses() {
    let beside = Beside::start("runs");
    let mut wrong = Vec::new();
    for (words, last, answer) in RUNS {
        let both = words.contains("both");
        let steps: Vec<_> = words.split(", ").map(step_of).collect();
        let row = |part| Key {
            torrent: TORRENT,
            part,
        };
        let mut rows = [Part::Torrent, Part::Content(1), Part::Source]
            .map(row)
            .to_vec();
        let mut expected = Answers::default();
        let answered = match answer {
            "saved" => &mut expected.saves,
            "deleted" => &mut expected.deletes,
            "changed" => &mut expected.changed,
            _ => &mut expected.gone,
        };
        answered.push(TORRENT);
        if both {
            rows.push(Key {
                torrent: UNTOUCHED,
                part: Part::Torrent,
            });
            let flush = |step: &Step| matches!(step, Step::Calls { flush: true, .. });
            let held = match steps.iter().any(flush) {
                true => &mut expected.deletes,
                false => &mut expected.saves,
            };
            held.push(UNTOUCHED);
        }
        let go = Step::Does(2, Verb::Adds, row(Part::Content(2)));
        let case = Case {
            contents_under_lock: steps.last() != Some(&go),
            rows,
            steps,
        };
        match beside.follow(&case) {
            Ok(went) if went.steps[case.steps.len() - 1].1 == last && went.answers == expected => {}
            Ok(went) => wrong.push(format!("{words}: not {last}, {answer}, but {went:?}")),
            Err(refusal) => wrong.push(format!("{words}: {}", refusal.shown())),
        }
    }
    beside.end();
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// The version is `xmin`. That a vacuum freezes a row must not look like a
/// change, and a change must show also if no value is another one.
#[test]
#[ignore = "needs BITMAGNET_BLOCKING_TEST_DATABASE_URL"]
fn a_freeze_is_no_change_and_every_update_is() {
    let database = Database::copy("freeze");
    let hashes = [hash(7)];
    database.runtime.block_on(async {
        let mut connection = database.connect(&database.name).await;
        for part in [Part::Torrent, Part::Hint, Part::Content(1)] {
            let add = Key { torrent: 7, part }.insert();
            run(&mut connection, add).await.expect("add a row");
        }
        let read = input_versions(&mut connection, &hashes)
            .await
            .expect("read");
        assert_eq!(read.len(), 1);
        let pool = PgPool::connect_with(database.server.clone().database(&database.name))
            .await
            .expect("connect");
        let answer = async |what: &str| {
            let none = BTreeMap::new();
            let held = UnchangedTorrents::begin(&pool, &read, &none).await;
            let held = held.expect(what);
            let saves = held.to_save().len();
            held.transaction.rollback().await.expect(what);
            let held = UnchangedTorrents::begin(&pool, &none, &read).await;
            let held = held.expect(what);
            let deletes = held.deletes.len();
            held.transaction.rollback().await.expect(what);
            (saves, deletes)
        };
        assert_eq!(answer("before").await, (1, 1));
        for vacuum in ["VACUUM (FREEZE)", "VACUUM (FULL, FREEZE)"] {
            for table in &TABLES[..3] {
                run(&mut connection, format!("{vacuum} {table}"))
                    .await
                    .expect(vacuum);
                // Otherwise it has frozen nothing, and this would show nothing.
                let frozen: bool = sqlx::query_scalar(AssertSqlSafe(format!(
                    "SELECT bool_and(age({table}.xmin) > age(relfrozenxid)) \
                     FROM {table}, pg_class WHERE pg_class.oid = '{table}'::regclass"
                )))
                .fetch_one(&mut connection)
                .await
                .expect("the oldest number that isn't frozen");
                assert!(frozen, "{vacuum} {table}");
            }
            assert_eq!(answer(vacuum).await, (1, 1), "{vacuum}");
        }
        for part in [Part::Torrent, Part::Hint, Part::Content(1)] {
            let before = input_versions(&mut connection, &hashes)
                .await
                .expect("read");
            let write = Key { torrent: 7, part }.sql(Verb::Writes);
            assert_eq!(run(&mut connection, write).await.expect("update"), 1);
            let after = input_versions(&mut connection, &hashes)
                .await
                .expect("read");
            assert_ne!(before, after, "{part:?}");
        }
        assert_eq!(answer("after an update").await, (0, 0));
        pool.close().await;
    });
    database.drop();
}
