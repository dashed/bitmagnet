//! Histories that Ephyra picks and shrinks, on the same crawler as the driver.
//!
//! A history says who answers what, and when: nodes and peers that give, lie,
//! vanish or never say a word, a database that saves, refuses, or saves and is not
//! heard, time that passes, and a stop. The model did not pick it, and judges it
//! afterwards. What the model does not need to know is checked here: without a
//! stop every hash gets through, and after one the database is all that the
//! crawler waits for.

use std::ops::ControlFlow;

use bitmagnet_campaign::prelude::gens;
use bitmagnet_campaign::prelude::*;
use bitmagnet_campaign::{assert_seen, reason_of, Refusal, Seen};
use bitmagnet_commit_trace::reader::{Checker, Reader, Recording};

use super::*;

#[path = "crawler_drain.rs"]
mod drain;
#[path = "crawler_flow.rs"]
mod flow;
#[path = "crawler_lifecycle.rs"]
mod lifecycle;

const ITEMS: usize = 8;
const FIELDS: &[&str] = &[
    "asks",
    "failed_peers",
    "back",
    "returned",
    "not_returned",
    "offered",
    "sent",
    "taken",
    "dropped",
    "ended",
    "routed",
    "working",
    "handing_on",
    "unsure",
    "saved",
    "torrents",
    "sources",
    "stopped",
    "over",
    "clock_runs",
    "cut_off",
];
/// Why the crawler stops, in the model's words.
const TRIGGERS: [&str; 3] = ["Signal", "Network", "Maintenance"];
/// More steps than it takes to answer everything about every hash.
const MANY: usize = 200;

#[derive(Clone, Copy, Debug, PartialEq)]
enum How {
    Well,
    /// With another node, if a node is asked.
    WellWithANode,
    /// A node knows no peer, a torrent is banned, and the database is not heard.
    Otherwise,
    Badly,
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Move {
    /// The maintenance finds the next hash.
    Offer,
    /// One of those that are asked answers. The number says which.
    Answer(usize, How),
    TakeANode,
    PassTime,
    /// More than all peers of a hash have together.
    PassMinutes,
    /// The number says which of the `TRIGGERS`.
    Stop(usize),
    Cut,
}

#[derive(Clone, Debug, PartialEq)]
struct History {
    has_room_for_two: bool,
    /// The hashes about which no node and no peer says a word.
    silent: BTreeSet<usize>,
    moves: Vec<Move>,
}

fn history(g: &mut Source) -> History {
    let how = gens::frequency(vec![
        (6, BoxGen::new(gens::constant(How::Well))),
        (3, BoxGen::new(gens::constant(How::WellWithANode))),
        (1, BoxGen::new(gens::constant(How::Otherwise))),
        (1, BoxGen::new(gens::constant(How::Badly))),
    ]);
    let answer = (gens::int(0..=9usize), how).map(|(who, how)| Move::Answer(who, how));
    let moves = gens::vec(gens::frequency(vec![
        (6, BoxGen::new(gens::constant(Move::Offer))),
        (16, BoxGen::new(answer)),
        (2, BoxGen::new(gens::constant(Move::TakeANode))),
        (3, BoxGen::new(gens::constant(Move::PassTime))),
        (1, BoxGen::new(gens::constant(Move::PassMinutes))),
    ]));
    let mut history = History {
        has_room_for_two: g.bool(),
        silent: g
            .draw(&gens::vec(gens::int(0..=ITEMS - 1)).len(0..=2))
            .into_iter()
            .collect(),
        moves: g.draw(&moves.clone().len(5..=50)),
    };
    if g.bool_with(0.8) {
        let trigger = g.draw(&gens::int(0..=TRIGGERS.len() - 1));
        history.moves.push(Move::Stop(trigger));
        // What is still open then. The rest is up to `Run::finish`.
        history.moves.extend(g.draw(&moves.len(0..=6)));
        // Most of them have ended before, so this is seldom as it is.
        if g.bool_with(0.6) {
            history.moves.push(Move::Cut);
        }
    }
    history
}

/// Fewer moves first, whole stretches before single ones, then simpler ones.
fn shrink(history: &History, visit: &mut dyn FnMut(History) -> ControlFlow<()>) -> ControlFlow<()> {
    let moves = history.moves.len();
    let mut stretch = moves;
    while stretch > 0 {
        for from in (0..moves).step_by(stretch) {
            let mut smaller = history.clone();
            smaller.moves.drain(from..moves.min(from + stretch));
            visit(smaller)?;
        }
        stretch /= 2;
    }
    for item in &history.silent {
        let mut smaller = history.clone();
        smaller.silent.remove(item);
        visit(smaller)?;
    }
    for at in 0..history.moves.len() {
        let simpler = match history.moves[at] {
            Move::Answer(who, how) => vec![Move::Answer(0, how), Move::Answer(who, How::Well)],
            Move::Stop(_) => vec![Move::Stop(0)],
            _ => vec![],
        };
        for simpler in simpler {
            let mut smaller = history.clone();
            smaller.moves[at] = simpler;
            if smaller != *history {
                visit(smaller)?;
            }
        }
    }
    if history.has_room_for_two {
        let mut smaller = history.clone();
        smaller.has_room_for_two = false;
        visit(smaller)?;
    }
    ControlFlow::Continue(())
}

/// Somebody who is asked: the database about a batch, or a node or a peer about
/// the hash.
#[derive(Clone, Copy, Debug, PartialEq)]
struct Question {
    stage: &'static str,
    item: usize,
}

impl Question {
    fn is_for_the_database(self) -> bool {
        matches!(self.stage, "Triage" | "SaveTorrent" | "SaveSource")
    }

    /// The model's step in which it is answered so.
    fn answer(self, how: How) -> (&'static str, Value) {
        let Self { stage, item } = self;
        match (stage, how) {
            ("Triage", _) => ("looked_up", json!([how != How::Badly])),
            ("GetPeers" | "Scrape", How::Badly) => ("no_answer", json!([stage, item])),
            ("GetPeers", How::Otherwise) => ("answered", json!([stage, item, false, false])),
            ("GetPeers" | "Scrape", _) => {
                let has_a_node = how == How::WellWithANode;
                ("answered", json!([stage, item, true, has_a_node]))
            }
            ("MetaInfo", How::Badly) => ("peer_failed", json!([item])),
            ("MetaInfo", _) => ("got_torrent", json!([item, how == How::Otherwise])),
            (_, How::Badly) => ("wrote", json!([stage, "Refused"])),
            (_, How::Otherwise) => ("wrote", json!([stage, "Unheard"])),
            (_, _) => ("wrote", json!([stage, "Saved"])),
        }
    }
}

impl Crawler {
    /// How many torrents SaveTorrent has taken, and has not sent to the database yet.
    fn torrents_in_a_batch_that_fills(&self) -> u64 {
        let torrents = self.stats.persist_torrent.snapshot();
        let being_saved = self.asks("SaveTorrent").as_array().unwrap().len() as u64;
        torrents.dequeued
            - torrents.projected_persisted
            - torrents.writer_rejected_projected
            - torrents.writer_outcome_unknown_projected
            - being_saved
    }
}

struct Run {
    crawler: Crawler,
    lines: Vec<String>,
    /// How many hashes triage has asked the database about, and got an answer.
    looked_up: usize,
    /// The torrents that peers gave, without the banned ones, and those of them
    /// that the database refused.
    given: BTreeSet<usize>,
    refused: BTreeSet<usize>,
    seen: Seen,
}

impl Run {
    fn new(has_room_for_two: bool, bug: Option<&str>) -> Self {
        Self::from_ready(Crawler::start(Self::setup(has_room_for_two, bug)))
    }

    fn play(mut self, history: &History) -> Result<Self, Refusal> {
        for step in &history.moves {
            self.make(*step, &history.silent)?;
        }
        self.finish()?;
        Ok(self)
    }

    fn setup(has_room_for_two: bool, bug: Option<&str>) -> Setup {
        let room = if has_room_for_two { 2 } else { 1 };
        let mut setup = Setup::parse(&format!(
            "items={ITEMS} rescrape=5 known=6 blocked=7 queue=1 back=1 inflight={room} batch={room} peers={room}"
        ));
        setup.bug = bug.map(str::to_owned);
        setup
    }

    fn from_ready(crawler: Crawler) -> Self {
        let first = json!({ "state": crawler.state() });
        Self {
            crawler,
            lines: vec![first.to_string()],
            looked_up: 0,
            given: BTreeSet::new(),
            refused: BTreeSet::new(),
            seen: Seen::nothing(),
        }
    }

    /// The first hash of a batch stands for all of it.
    fn questions(&self) -> Vec<Question> {
        let state = self.crawler.state();
        let mut questions = Vec::new();
        for stage in STAGES {
            for item in by_name(&state["asks"], stage).as_array().unwrap() {
                let item = usize::try_from(item.as_u64().unwrap()).unwrap();
                let question = Question { stage, item };
                questions.push(question);
                if question.is_for_the_database() {
                    break;
                }
            }
        }
        questions
    }

    /// Takes the step if it is one now.
    fn take(&mut self, action: &str, args: &Value) -> Result<bool, Refusal> {
        let before = self.crawler.state();
        let took = self.crawler.attempt(action, args.as_array().unwrap());
        let state = self.crawler.state();
        if !took {
            return if state == before {
                Ok(false)
            } else {
                let reason = format!("{action} is no step, and changes something");
                let shown = format!("{args}: from {before} to {state}");
                Err(Refusal::new(reason, shown))
            };
        }
        self.lines
            .push(json!({ "action": action, "args": args, "state": state }).to_string());
        Ok(true)
    }

    fn answer(&mut self, question: Question, how: How) -> Result<(), Refusal> {
        let (mut action, mut args) = question.answer(how);
        let batch = self.crawler.asks(question.stage);
        let are_several = batch.as_array().unwrap().len() > 1;
        if are_several && (question.stage, how) == ("SaveTorrent", How::Otherwise) {
            (action, args) = ("halves", json!([]));
        }
        if !self.take(action, &args)? {
            let reason = format!("a question of {} takes no answer", question.stage);
            return Err(Refusal::new(reason, format!("{question:?}")));
        }
        if action == "halves" {
            let asked = self.crawler.asks("SaveTorrent");
            self.seen.mark(
                asked.as_array().unwrap().len() == 1,
                "torrents in doubt are halved",
            );
        }
        let batch = batch.as_array().unwrap();
        if question.stage == "Triage" {
            self.looked_up += batch.len();
        }
        if (question.stage, action, how) == ("SaveTorrent", "wrote", How::Badly) {
            let batch = batch.iter();
            self.refused
                .extend(batch.map(|item| usize::try_from(item.as_u64().unwrap()).unwrap()));
        }
        if action == "got_torrent" && args[1] == false {
            self.given.insert(question.item);
        }
        Ok(())
    }

    /// The crawler has to take the next hash unless it stops, if triage has asked about all
    /// before. The filter and the database know that, so no counter of the crawler has a say in it.
    /// Otherwise one that takes nothing would lose nothing either.
    fn offer_the_next(&mut self) -> Result<bool, Refusal> {
        let Some(next) = (0..ITEMS).find(|item| !self.crawler.offered.contains(item)) else {
            return Ok(false);
        };
        let asked = self.crawler.asks("Triage").as_array().unwrap().len();
        let turned_away = self.crawler.database.turned_away.load(Ordering::Relaxed);
        let has_room = self.crawler.offered.len() == turned_away + self.looked_up + asked;
        let has_to = has_room && !self.crawler.is_stopped();
        let took = self.take("offer", &json!([next]))?;
        if has_to && !took {
            let reason = "the crawler has room, and refuses a hash";
            return Err(Refusal::new(reason, next));
        }
        Ok(took)
    }

    fn make(&mut self, step: Move, silent: &BTreeSet<usize>) -> Result<(), Refusal> {
        match step {
            Move::Offer => {
                self.offer_the_next()?;
            }
            Move::Answer(who, how) => {
                let mut questions = self.questions();
                questions.retain(|question| {
                    question.is_for_the_database() || !silent.contains(&question.item)
                });
                if !questions.is_empty() {
                    self.answer(questions[who % questions.len()], how)?;
                }
            }
            Move::TakeANode => {
                self.take("took_a_node", &json!([]))?;
            }
            Move::PassTime => {
                self.take("time_passes", &json!([]))?;
            }
            Move::PassMinutes => {
                let took = self.take("five_minutes_pass", &json!([]))?;
                self.seen.mark(took, "peers that take too long");
            }
            Move::Stop(trigger) => {
                let questions = self.questions();
                let waits = self.crawler.torrents_in_a_batch_that_fills() > 0;
                if self.take("stop", &json!([TRIGGERS[trigger]]))? {
                    self.seen.mark(
                        questions.iter().any(|q| !q.is_for_the_database()),
                        "a stop while a node or a peer is asked",
                    );
                    self.seen
                        .mark(waits, "a stop while a torrent waits for its timer");
                    self.seen.mark(trigger != 0, "a stop from inside");
                }
            }
            Move::Cut => {
                let questions = self.questions();
                if self.take("cut", &json!([]))? {
                    self.seen.mark(true, "the time is up");
                    self.seen.mark(
                        questions.iter().any(|q| q.stage.starts_with("Save")),
                        "the time is up while the database writes",
                    );
                }
            }
        }
        Ok(())
    }

    /// Offers the other hashes, if nobody has stopped the crawler, and answers whatever is
    /// still asked. Then nothing may be left.
    fn finish(&mut self) -> Result<(), Refusal> {
        if !self.crawler.is_stopped() {
            let mut steps = 0;
            loop {
                if let Some(question) = self.questions().first() {
                    self.answer(*question, How::Well)?;
                } else if !self.take("time_passes", &json!([]))? && !self.offer_the_next()? {
                    break;
                }
                steps += 1;
                if steps > MANY {
                    let reason = "the crawler is never through with its hashes";
                    return Err(Refusal::new(reason, self.crawler.state()));
                }
            }
            if self.crawler.offered.len() < ITEMS {
                let reason = "the crawler has nothing to do, and room for no hash";
                return Err(Refusal::new(reason, self.crawler.state()));
            }
            self.is_counted("without a stop")?;
            self.take("stop", &json!([TRIGGERS[0]]))?;
            self.seen.mark(true, "every hash got through");
        }
        let mut steps = 0;
        while self.crawler.exit.is_none() {
            let questions = self.questions();
            let Some(question) = questions.iter().find(|q| q.is_for_the_database()) else {
                let reason = if questions.is_empty() {
                    "the stop waits, and nobody is asked anything"
                } else {
                    "the stop waits for a node or a peer"
                };
                return Err(Refusal::new(reason, self.crawler.state()));
            };
            self.answer(*question, How::Well)?;
            steps += 1;
            if steps > MANY {
                return Err(Refusal::new("the stop never ends", self.crawler.state()));
            }
        }
        self.is_counted("after the stop")?;
        let saved = self.crawler.database.torrents.lock().unwrap().clone();
        let lost: Vec<_> = (self.given.iter())
            .filter(|item| !saved.contains(item) && !self.refused.contains(item))
            .collect();
        if !lost.is_empty() && !self.crawler.is_cut_off {
            let reason = "a torrent is neither saved nor refused";
            return Err(Refusal::new(reason, format!("{lost:?}")));
        }
        Ok(())
    }

    /// Each hash that was offered has left, for one reason.
    fn is_counted(&self, when: &str) -> Result<(), Refusal> {
        let state = self.crawler.state();
        let sum = |field: &str| -> u64 {
            let pairs = state[field].as_array().unwrap().iter();
            pairs.map(|pair| pair[1].as_u64().unwrap()).sum()
        };
        let counted = sum("ended") + sum("dropped") + sum("unsure");
        let offered = self.crawler.offered.len();
        if counted == u64::try_from(offered).unwrap() {
            Ok(())
        } else {
            let reason = format!("{when}, not each hash is counted once");
            let shown = format!("{counted} of {offered}: {state}");
            Err(Refusal::new(reason, shown))
        }
    }
}

/// The models of a crawler with room for one, and for two.
struct Models([Mutex<Checker>; 2]);

impl Models {
    fn open() -> Self {
        Self(["driven", "driven_with_room_for_two"].map(|model| {
            let reader = Reader {
                spec: "docs/dev/rust-rewrite/spec/crawler_stages.spock",
                model,
                fields: FIELDS,
            };
            Mutex::new(reader.open().expect("crawler_stages.spock"))
        }))
    }

    fn judge(&self, history: &History, bug: Option<&str>) -> Result<Seen, Refusal> {
        self.check(Run::new(history.has_room_for_two, bug).play(history)?)
    }

    fn check(&self, run: Run) -> Result<Seen, Refusal> {
        let mut end = run.crawler.state();
        end.as_object_mut()
            .unwrap()
            .retain(|field, _| FIELDS.contains(&field.as_str()));
        let recording = Recording {
            lines: run.lines,
            end: Some(end),
        };
        let model = &self.0[run.crawler.setup.batch.get() - 1];
        let refusal = model
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .refusal(&recording);
        // `spock trace` says more about these lines.
        let lines = recording.lines.join("\n");
        match refusal {
            Ok(None) => Ok(run.seen),
            Ok(Some((line, reason))) => {
                let line: Value =
                    serde_json::from_str(&recording.lines[line as usize - 1]).unwrap();
                let reason = format!("the model refuses {}, {reason:?}", line["action"]);
                Err(Refusal::new(reason, lines))
            }
            Err(why) => Err(Refusal::from_message(format!("{why}\n{lines}"))),
        }
    }
}

fn config(name: &str, histories: u64) -> Config {
    Config::default()
        .name(name)
        .seed(20_261_224)
        .tests(histories)
        // It takes a minute, but many on a machine that is busy with something else.
        .timeout(Duration::from_secs(1_200))
        .no_regressions()
}

#[test]
#[ignore = "takes a minute without --release"]
fn every_history_of_the_crawler_is_one_of_the_model() {
    let histories = std::env::var("BITMAGNET_CRAWLER_HISTORIES").map_or(1_000, |number| {
        number.parse().expect("a number of histories")
    });
    let models = Models::open();
    let report = bitmagnet_campaign::run(
        &config("crawler_histories", histories),
        history.with_shrink(shrink),
        |history: History| models.judge(&history, None),
    );
    let labels = [
        "every hash got through",
        "a stop while a node or a peer is asked",
        "a stop while a torrent waits for its timer",
        "a stop from inside",
        "the time is up",
        "the time is up while the database writes",
        "torrents in doubt are halved",
    ];
    assert_seen(&report, labels.map(|label| (label, 1)));
}

const GAVE_UP: &str =
    r#"the model refuses "halves", Fields({"asks", "ended", "taken", "working"})"#;

/// Ephyra, seed 20261224, history 62. The model used to end both torrents at once.
/// The same history has to distinguish the two crawlers even if the generator changes.
#[test]
fn a_lost_reply_leaves_two_halves_to_ask_about() {
    use How::{Otherwise, Well};
    use Move::{Answer, Offer};

    let history = History {
        has_room_for_two: true,
        silent: BTreeSet::from([0]),
        moves: vec![
            Offer,
            Offer,
            Offer,
            Answer(0, Well),
            Offer,
            Answer(0, Well),
            Answer(0, Well),
            Answer(0, Well),
            Answer(0, Well),
            Offer,
            Answer(0, Well),
            Answer(0, Well),
            Offer,
            Answer(7, Well),
            Answer(3, Otherwise),
        ],
    };
    let models = Models::open();
    models
        .judge(&history, None)
        .expect("both halves get a turn");
    let refusal = models
        .judge(&history, Some("gives-up-in-doubt"))
        .expect_err("the crawler gave up both torrents");
    assert_eq!(refusal.reason(), GAVE_UP, "{}", refusal.shown());
}

/// The driver can break the crawler on purpose. Each of these is found, and for its own
/// reason. The reasons were written down before the first run, and two of them became others
/// when triage became a stage with routes: "knows-everything" and "drops-the-crawler".
///
/// Two of them are refused for another reason first. If the time is up, a crawler that asks on
/// ends all the same, and the model refuses its stop. And if the maintenance is what ends, and
/// waits, the crawler has not stopped yet, and takes no hash.
#[test]
fn histories_find_each_broken_crawler() {
    let models = Models::open();
    // All of them run, also after one that is not found.
    let mut wrong = Vec::new();
    for (bug, reason) in [
        (
            "refuses-everything",
            "the crawler has room, and refuses a hash",
        ),
        (
            "knows-everything",
            r#"the model refuses "looked_up", Fields({"asks", "ended", "routed", "sent", "taken", "working"})"#,
        ),
        (
            "one-too-many",
            r#"the model refuses "looked_up", Fields({"asks", "taken", "working"})"#,
        ),
        ("asks-on", "the stop waits for a node or a peer"),
        (
            "maintenance-waits",
            "the stop waits, and nobody is asked anything",
        ),
        (
            "drops-the-crawler",
            // Its hash is counted all the same: the books are closed when a stage is dropped.
            r#"the model refuses "cut", Fields({"over"})"#,
        ),
        (
            "only-a-signal-starts-the-clock",
            r#"the model refuses "stop", Fields({"clock_runs"})"#,
        ),
        ("gives-up-in-doubt", GAVE_UP),
    ] {
        let report = bitmagnet_campaign::run_for(
            reason,
            &config(&format!("crawler_histories::{bug}"), 200),
            history.with_shrink(shrink),
            |history: History| models.judge(&history, Some(bug)),
        );
        let Some(failure) = &report.failure else {
            println!("{bug}: not found\n{report}");
            wrong.push(bug);
            continue;
        };
        let why = reason_of(&report).unwrap_or("no reason");
        println!(
            "{bug}, after {} histories and {:?}: {}\n  {}",
            report.tests,
            failure.shrink,
            failure.counterexample().debug,
            why
        );
        if why != reason {
            println!("  wanted: {reason}\n{report}");
            wrong.push(bug);
        }
    }
    assert!(
        wrong.is_empty(),
        "not found, or not for their reasons: {wrong:?}"
    );
}
