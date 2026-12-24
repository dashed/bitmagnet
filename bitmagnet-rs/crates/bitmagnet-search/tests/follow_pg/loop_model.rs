//! Runs of the real follower against the model of its loop,
//! `docs/dev/rust-rewrite/spec/index_follow/IndexFollow.tla`.
//!
//! Ephyra plans a backlog and what goes wrong with it. Each window of the backlog is
//! one second, and each page (a batch, in the code) is one torrent, so what the index was asked to refresh
//! says which page it was. The steps, with the watermark file and the documents read
//! beside the follower, are then a run that Everystate must find in the model.

use std::ops::ControlFlow;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::OnceLock;
use std::time::Duration;

use bitmagnet_model::InfoHash;
use bitmagnet_search::follow::FollowConfig;
use bitmagnet_search::pathsearch::PathSearchServer;
use ephyra::prelude::*;
use ephyra::{gens, TestResult};
use serde_json::{json, Value};

use super::fixture::*;
use super::lane::*;

/// The model's time zero, in epoch seconds. Window `w` ends `w` seconds later.
const BEGIN: i64 = 1_700_000_000;

#[derive(Debug, Clone, Copy, PartialEq)]
enum Act {
    Tick(Trouble),
    /// A kill between two ticks.
    Restart,
    /// An operator stops the process and moves the watermark back this far.
    Rewind(i64),
}

#[derive(Debug, Clone, PartialEq)]
struct Schedule {
    /// How many pages each window has.
    pages: Vec<u32>,
    acts: Vec<Act>,
}

fn schedule(g: &mut Source) -> Schedule {
    let failure = gens::pick_from(vec![
        Failure::BeforeCommit,
        Failure::AtTheRename,
        Failure::AnswerLost,
        Failure::Killed,
    ]);
    let refresh = (gens::int(0..=2u32), failure);
    let act = gens::frequency(vec![
        (4, BoxGen::new(gens::constant(Act::Tick(Trouble::None)))),
        (
            5,
            BoxGen::new(refresh.map(|(at, failure)| Act::Tick(Trouble::Refresh(at, failure)))),
        ),
        (1, BoxGen::new(gens::constant(Act::Tick(Trouble::NoSave)))),
        (
            1,
            BoxGen::new(gens::constant(Act::Tick(Trouble::NoTable("torrents")))),
        ),
        (1, BoxGen::new(gens::constant(Act::Restart))),
        (1, BoxGen::new(gens::int(0..=2i64).map(Act::Rewind))),
    ]);
    Schedule {
        pages: g.draw(&gens::vec(gens::int(0..=3u32)).len(1..=3)),
        acts: g.draw(&gens::vec(act).len(1..=8)),
    }
}

fn shrink(
    schedule: &Schedule,
    visit: &mut dyn FnMut(Schedule) -> ControlFlow<()>,
) -> ControlFlow<()> {
    for at in 0..schedule.acts.len() {
        let mut shorter = schedule.clone();
        shorter.acts.remove(at);
        visit(shorter)?;
    }
    ControlFlow::Continue(())
}

/// The torrent that is page `page` of window `window`.
fn torrent(window: i64, page: u32) -> u32 {
    u32::try_from(window).expect("a window") * 10 + page
}

/// The window and the page of a refreshed torrent.
fn page_of(info_hashes: &[InfoHash]) -> Value {
    assert_eq!(info_hashes.len(), 1, "a page is one torrent");
    let number = u32::from_be_bytes(info_hashes[0].as_slice()[16..].try_into().expect("4 bytes"));
    json!([number / 10, number % 10])
}

/// The first pages of a window are deletions, which the follower reads first.
fn is_deletion(page: u32, pages: u32) -> bool {
    page <= pages / 2
}

struct Recorder {
    schedule: Schedule,
    lane: Lane<PathSearchServer>,
    lines: Vec<Value>,
}

impl Recorder {
    fn saw(&mut self, action: &str, params: Value) {
        let mut line = json!({"action": action, "state": {"seen": self.lines.len()}});
        // Everystate takes parameters only for an action that has some.
        if params != json!([]) {
            line["params"] = params;
        }
        self.lines.push(line);
    }

    /// Add to the last step what the file and a search say after it.
    async fn observe(&mut self) {
        let saved = self.lane.watermark() - BEGIN;
        let found = candidates(self.lane.index(), EVERY_NAME).await;
        let mut indexed = Vec::new();
        for (window, pages) in (1..).zip(&self.schedule.pages) {
            for page in 1..=*pages {
                let is_found = found.contains(&hash(torrent(window, page)));
                if is_found != is_deletion(page, *pages) {
                    indexed.push(json!([window, page]));
                }
            }
        }
        let state = &mut self.lines.last_mut().expect("a line")["state"];
        state["saved"] = json!(saved);
        state["indexed"] = json!(indexed);
    }

    fn start(&mut self) {
        self.lane.start();
        self.saw("SawStart", json!([self.lane.watermark() - BEGIN]));
    }

    async fn tick(&mut self, now: i64, trouble: Trouble) {
        let is_behind = self.lane.watermark() < now - LAG;
        for event in self.lane.tick(now, trouble).await {
            match event {
                Event::Page(page) => self.saw("SawPage", page_of(&page)),
                Event::PageUnanswered(page) => self.saw("SawPageUnanswered", page_of(&page)),
                Event::PageFailed => self.saw("SawPageFail", json!([])),
                Event::Watermark(epoch) => self.saw("SawSave", json!([epoch - BEGIN])),
                Event::Killed => {
                    self.saw("SawKill", json!([]));
                    self.start();
                }
            }
        }
        if trouble == Trouble::NoSave && is_behind {
            self.saw("SawSaveFail", json!([]));
        }
    }
}

async fn record(schedule: &Schedule) -> Vec<Value> {
    let pool = empty_database().await;
    let config = FollowConfig {
        batch_size: 1,
        max_window_secs: 1,
        ..FollowConfig::default()
    };
    let mut lane = Lane::new(&pool, BEGIN - 1, config);
    // The torrents that the backlog deletes are in the index at time zero.
    let windows = || (1_i64..).zip(schedule.pages.iter().copied());
    for (window, pages) in windows() {
        for page in (1..=pages).filter(|page| is_deletion(*page, pages)) {
            put_torrent(&pool, torrent(window, page), "old", BEGIN).await;
        }
    }
    lane.tick(BEGIN + LAG, Trouble::None).await;
    assert_eq!(lane.watermark(), BEGIN);
    for (window, pages) in windows() {
        for page in 1..=pages {
            let number = torrent(window, page);
            if is_deletion(page, pages) {
                delete(&pool, &[number], BEGIN + window).await;
            } else {
                put_torrent(&pool, number, "new", BEGIN + window).await;
            }
        }
    }

    let last = i64::try_from(schedule.pages.len()).expect("a few windows");
    let now = BEGIN + LAG + last;
    let mut recorder = Recorder {
        schedule: schedule.clone(),
        lane,
        lines: vec![json!({"state": {"seen": 0}})],
    };
    recorder.observe().await;
    for act in &schedule.acts {
        match act {
            Act::Tick(trouble) => recorder.tick(now, *trouble).await,
            Act::Restart => {
                recorder.saw("SawKill", json!([]));
                recorder.start();
            }
            Act::Rewind(windows) => {
                recorder.saw("SawKill", json!([]));
                recorder.lane.stop();
                let back = (recorder.lane.watermark() - windows).max(BEGIN);
                set_watermark(recorder.lane.dir.path(), back);
                recorder.saw("SawRewind", json!([back - BEGIN]));
                recorder.start();
            }
        }
        recorder.observe().await;
    }
    recorder.lines
}

fn spec_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../docs/dev/rust-rewrite/spec/index_follow")
}

/// Whether the model allows the run, or why not and where the run was kept.
fn conforms(schedule: &Schedule, run: &[Value]) -> Result<(), String> {
    static RUNS: OnceLock<PathBuf> = OnceLock::new();
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    let runs = RUNS.get_or_init(|| {
        std::env::temp_dir().join(format!("bitmagnet-index-follow-{}", std::process::id()))
    });
    let dir = runs.join(NEXT.fetch_add(1, Ordering::Relaxed).to_string());
    std::fs::create_dir_all(&dir).expect("create the run's directory");

    // A constant that is a sequence needs a name, so the run has a module of its own.
    let pages: Vec<String> = schedule.pages.iter().map(u32::to_string).collect();
    let module = format!(
        "---- MODULE Run ----\nEXTENDS IndexFollowTrace\nBacklog == <<{}>>\n====\n",
        pages.join(", ")
    );
    let config = "INIT TraceInit\nNEXT TraceNext\nCONSTANTS\n Pages <- Backlog\n PageLimit = 0\n \
                  SavesFirst = FALSE\n GoesOn = FALSE\n SkipsSpoiled = FALSE\n\
                  NeverCleansUp = FALSE\n\
                  INVARIANTS TypeOK WatermarkIsTrue SavedIsNotBehind\n";
    let lines: String = run.iter().map(|line| format!("{line}\n")).collect();
    std::fs::write(dir.join("Run.tla"), module).expect("write the run's module");
    std::fs::write(dir.join("Run.cfg"), config).expect("write the run's constants");
    std::fs::write(dir.join("run.jsonl"), lines).expect("write the run");
    for module in ["IndexFollow.tla", "IndexFollowTrace.tla"] {
        std::fs::copy(spec_dir().join(module), dir.join(module)).expect("copy the model");
    }
    let binary = std::env::var_os("EVERYSTATE").unwrap_or_else(|| "everystate".into());
    let output = Command::new(&binary)
        .args(["conform", "-hidden", "6", "-config"])
        .arg(dir.join("Run.cfg"))
        .arg("-trace")
        .arg(dir.join("run.jsonl"))
        .arg(dir.join("Run.tla"))
        .output()
        .unwrap_or_else(|error| {
            panic!("run {binary:?}: {error}. Install it with `npm install -g everystate@0.4.6`.")
        });
    match output.status.code() {
        Some(0) => {
            std::fs::remove_dir_all(&dir).expect("remove the run");
            Ok(())
        }
        // Refused by the model, or a rule broken on the way.
        Some(12 | 13 | 20) => Err(format!(
            "{}\nthe run: {}",
            String::from_utf8_lossy(&output.stdout),
            dir.display()
        )),
        code => panic!(
            "everystate gave no verdict ({code:?}): {}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        ),
    }
}

fn has(run: &[Value], action: &str) -> bool {
    run.iter().any(|line| line["action"] == action)
}

#[test]
#[ignore = "requires BITMAGNET_SEARCH_TEST_DATABASE_URL, a disposable migrated database, and everystate"]
fn the_follower_follows_its_model() {
    let config = Config::default()
        .name("index_follow_loop")
        .seed(20_261_223)
        .tests(60)
        .timeout(Duration::from_secs(300))
        // A refusal is one kind of failure, at whatever step: shrink through them.
        .signature(|_| "refused by the model".to_owned())
        .no_regressions();
    let labels = [
        ("SawPageFail", "a page fails"),
        ("SawPageUnanswered", "a page's answer is lost"),
        ("SawSaveFail", "a save fails"),
        ("SawRewind", "a rewind"),
        ("SawSave", "a window is done"),
    ];
    let report = check(&config, schedule.with_shrink(shrink), |plan: Schedule| {
        let run = block_on(record(&plan));
        for (action, label) in labels {
            classify(has(&run, action), label);
        }
        match conforms(&plan, &run) {
            Ok(()) => TestResult::Pass,
            Err(why) => TestResult::fail(why),
        }
    });
    println!("{report}");
    report.assert_passed();
    for (_, label) in labels {
        assert!(report.labels.contains_key(label), "no run covered: {label}");
    }
}

/// The process ends after the last page's commit and before the save. The check can
/// also say no: a run with a step missing, or one fact changed, is not in the model.
#[test]
#[ignore = "requires BITMAGNET_SEARCH_TEST_DATABASE_URL, a disposable migrated database, and everystate"]
fn a_kill_between_the_commit_and_the_save_and_altered_runs() {
    let plan = Schedule {
        pages: vec![3],
        acts: vec![
            Act::Tick(Trouble::Refresh(2, Failure::Killed)),
            Act::Tick(Trouble::None),
        ],
    };
    let run = block_on(record(&plan));
    let actions: Vec<&str> = run
        .iter()
        .filter_map(|line| line["action"].as_str())
        .collect();
    let page = "SawPage";
    assert_eq!(
        actions,
        [page, page, page, "SawKill", "SawStart", page, page, page, "SawSave"]
    );
    let restarted = 5;
    let last = run.len() - 1;
    assert_eq!(run[restarted]["state"]["saved"], json!(0));
    assert_eq!(
        run[restarted]["state"]["indexed"],
        json!([[1, 1], [1, 2], [1, 3]])
    );
    assert_eq!(run[last]["state"]["saved"], json!(1));
    assert_eq!(conforms(&plan, &run), Ok(()));

    let mut a_page_is_missing = run.clone();
    a_page_is_missing.remove(last - 1);
    a_page_is_missing[last - 1]["state"]["seen"] = json!(last - 1);
    let mut saved_too_early = run.clone();
    saved_too_early[restarted]["state"]["saved"] = json!(1);
    let mut not_in_the_index = run.clone();
    not_in_the_index[last]["state"]["indexed"] = json!([[1, 1], [1, 3]]);
    let mut starts_ahead = run.clone();
    starts_ahead[restarted]["params"] = json!([1]);
    for (name, altered, step) in [
        ("a page is missing", a_page_is_missing, last - 1),
        (
            "the watermark is saved before a kill",
            saved_too_early,
            restarted,
        ),
        ("a page is not in the index", not_in_the_index, last),
        (
            "the restart begins ahead of the file",
            starts_ahead,
            restarted,
        ),
    ] {
        let why = conforms(&plan, &altered).expect_err(name);
        let line = format!("line {} (observation", step + 1);
        assert!(why.contains(&line), "{name}: not at {line}: {why}");
    }
}
