//! The steps of `parquet_publish.spock`, taken with the real program.

use std::collections::{BTreeMap, BTreeSet};
use std::io::{BufRead as _, Write as _};
use std::path::Path;

use anyhow::{bail, ensure, Context as _, Result};
use serde_json::{json, Value};
use sqlx::postgres::PgConnectOptions;

use super::disk::Contents;
use super::traced::{Bug, Op, Stop, Traced};
use super::tree::{self, Files, Layer};
use super::world::{self, time_of, World, BEGIN, UNIT};

/// The model's atoms.
const TORRENTS: [&str; 2] = ["a", "b"];
const RUNNERS: [&str; 2] = ["first", "second"];

pub(crate) fn main(args: &[String]) -> Result<()> {
    let setup = Setup::parse(args)?;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    runtime.block_on(World::with_database(async |database| {
        answer_all(&setup, &database).await
    }))
}

/// What a test block passes in `args`: the model's constants, and a bug.
#[derive(Debug, Clone)]
struct Setup {
    torrents: usize,
    runners: usize,
    changes: i64,
    runs: i64,
    failures: i64,
    bug: Bug,
}

impl Setup {
    fn parse(args: &[String]) -> Result<Self> {
        let mut given = BTreeMap::new();
        for arg in args {
            let (name, value) = arg.split_once('=').context("arguments are name=value")?;
            given.insert(name, value);
        }
        let bug = match given.remove("bug") {
            None => Bug::None,
            Some("syncs-no-files") => Bug::SyncsNoFiles,
            Some("syncs-no-directories") => Bug::SyncsNoDirectories,
            Some("ignores-failures") => Bug::IgnoresFailures,
            Some("names-nothing") => Bug::NamesNothing,
            Some(other) => bail!("no bug {other}"),
        };
        let mut take = |name: &str| -> Result<i64> {
            let value = given.remove(name).with_context(|| format!("no {name}="))?;
            Ok(value.parse()?)
        };
        let setup = Self {
            torrents: usize::try_from(take("torrents")?)?,
            runners: usize::try_from(take("runners")?)?,
            changes: take("changes")?,
            runs: take("runs")?,
            failures: take("failures")?,
            bug,
        };
        ensure!(given.is_empty(), "unknown arguments {given:?}");
        Ok(setup)
    }
}

async fn answer_all(setup: &Setup, database: &PgConnectOptions) -> Result<()> {
    let mut drive: Option<Drive> = None;
    for line in std::io::stdin().lock().lines() {
        let request: Value = serde_json::from_str(&line?)?;
        let took = match request["op"].as_str() {
            Some("quit") => break,
            Some("reset") => {
                drop(drive.take());
                match Drive::start(setup, database).await {
                    Ok(started) => {
                        drive = Some(started);
                        Ok(Some(true))
                    }
                    Err(error) => Err(error),
                }
            }
            Some("step") => {
                let drive = drive.as_mut().context("a step before a reset")?;
                drive.step(&request).await
            }
            _ => bail!("unknown request {request}"),
        };
        let reply = match (took, &drive) {
            (Ok(took), Some(drive)) => drive.state().await.map(|state| {
                let outcome = match took {
                    Some(true) => "took",
                    Some(false) => "refused",
                    None => "unsupported",
                };
                json!({ "outcome": outcome, "state": state })
            }),
            (Err(error), _) => Err(error),
            (Ok(_), None) => bail!("no run"),
        };
        let reply = reply.unwrap_or_else(|error| json!({ "error": format!("{error:#}") }));
        let mut stdout = std::io::stdout().lock();
        writeln!(stdout, "{reply}")?;
        stdout.flush()?;
    }
    Ok(())
}

/// A command, stopped where it would sync, rename or delete something, or at a lock.
struct Run {
    program: Traced,
    stop: Stop,
    /// It has written its files, and began to sync them.
    has_files: bool,
}

struct Drive {
    setup: Setup,
    /// Dropped before the world, so that no command outlives its files.
    runs: BTreeMap<usize, Run>,
    outcomes: Vec<&'static str>,
    world: World,
    now: i64,
    deleted: BTreeMap<usize, i64>,
    started: i64,
    failures: i64,
    /// Steps so far. It varies what the model leaves open.
    steps: usize,
}

/// What can be seen of the files: now, and after two power cuts.
type Seen = [Value; 3];

impl Drive {
    /// A new run: every torrent exists, and a compaction has built the first base.
    async fn start(setup: &Setup, database: &PgConnectOptions) -> Result<Self> {
        let mut world = World::new(database).await?;
        for torrent in 0..setup.torrents {
            world.put(id(torrent), 0).await?;
        }
        let (program, mut stop) = world.start(&["compact"], 0)?;
        let ended = loop {
            match stop {
                Stop::Ended(status) => break status,
                Stop::Locked => bail!("nobody else has a lock"),
                Stop::At(_) => stop = program.run()?,
            }
        };
        ensure!(ended.success(), "the first compaction ended with {ended}");
        world.sync_everything()?;
        world.plant(setup.bug);
        Ok(Self {
            setup: setup.clone(),
            runs: BTreeMap::new(),
            outcomes: vec!["Idle"; setup.runners],
            world,
            now: 0,
            deleted: BTreeMap::new(),
            started: 0,
            failures: 0,
            steps: 0,
        })
    }

    /// Whether the step was taken, or refused, or is unknown.
    async fn step(&mut self, request: &Value) -> Result<Option<bool>> {
        self.steps += 1;
        let action = request["action"].as_str().unwrap_or_default();
        let args = &request["args"];
        let torrent = || position(&TORRENTS[..self.setup.torrents], &args[0]);
        let runner = || position(&RUNNERS[..self.setup.runners], &args[0]);
        Ok(Some(match action.rsplit("::").next().unwrap_or_default() {
            "put" => self.put(torrent()?).await?,
            "delete" => self.delete(torrent()?).await?,
            "start" => {
                let job = args[1].as_str().context("a job")?.to_owned();
                self.start_command(runner()?, &job)?
            }
            "go_on" => self.go_on(runner()?)?,
            "fail" => self.fail(runner()?)?,
            "kill" => self.kill(runner()?)?,
            "cut_power" => {
                let names = args[0].as_array().context("names")?;
                let names = names.iter().map(name_of).collect::<Result<_>>()?;
                self.cut_power(&names)?
            }
            _ => return Ok(None),
        }))
    }

    // --- PostgreSQL

    async fn put(&mut self, torrent: usize) -> Result<bool> {
        if self.now >= self.setup.changes {
            return Ok(false);
        }
        self.now += 1;
        self.world.put(id(torrent), self.now).await?;
        Ok(true)
    }

    async fn delete(&mut self, torrent: usize) -> Result<bool> {
        let there = self.world.torrents().await?;
        if self.now >= self.setup.changes || !there.contains_key(&hash(torrent)) {
            return Ok(false);
        }
        self.now += 1;
        self.world.delete(id(torrent), self.now).await?;
        self.deleted.insert(torrent, self.now);
        Ok(true)
    }

    // --- Commands

    fn start_command(&mut self, runner: usize, job: &str) -> Result<bool> {
        if self.runs.contains_key(&runner) || self.started >= self.setup.runs {
            return Ok(false);
        }
        let arguments: &[&str] = match job {
            "Seal" => &["seal", "--deleted-source", "audit", "--min-torrents", "0"],
            "Delta" => &["delta", "--deleted-source", "audit"],
            "Compact" => &["compact"],
            "Fold" => &["fold", "--tier", "0"],
            "MergeBase" => &["merge-base"],
            "Prune" => {
                self.world.age_the_segments()?;
                &[
                    "prune",
                    "--keep-base",
                    "0",
                    "--keep-delta",
                    "0",
                    "--gc-grace-secs",
                    "0",
                ]
            }
            _ => bail!("unknown job {job}"),
        };
        let (program, stop) = self.world.start(arguments, self.now)?;
        self.started += 1;
        let run = Run {
            has_files: self.has_files(&program, &stop)?,
            program,
            stop,
        };
        self.runs.insert(runner, run);
        self.settle(runner);
        Ok(true)
    }

    /// Goes on until something can be seen, and then to where the command would change
    /// something again. It also stops there when its files are written.
    fn go_on(&mut self, runner: usize) -> Result<bool> {
        if !self.runs.contains_key(&runner) {
            return Ok(false);
        }
        let before = self.seen()?;
        self.go_on_from(runner, &before, Traced::run)?;
        Ok(true)
    }

    fn go_on_from(
        &mut self,
        runner: usize,
        before: &Seen,
        mut next: fn(&Traced) -> Result<Stop>,
    ) -> Result<()> {
        loop {
            let run = &self.runs[&runner];
            let stop = next(&run.program)?;
            next = Traced::run;
            let has_files = self.has_files(&run.program, &stop)?;
            let begins = has_files && !run.has_files;
            let goes_on = matches!(stop, Stop::At(_)) && !begins;
            let run = self.runs.get_mut(&runner).context("a run")?;
            run.has_files |= has_files;
            run.stop = stop;
            if !goes_on || self.seen()? != *before {
                break;
            }
        }
        self.settle(runner);
        Ok(())
    }

    /// Whether the command has written its files, and syncs them. While it has its turn, it may
    /// write an empty delta for others.
    fn has_files(&self, program: &Traced, stop: &Stop) -> Result<bool> {
        Ok(match stop {
            Stop::At(Op::Sync(path)) => {
                world::is_in_a_version(self.world.root(), path) && !program.takes_its_turn()?
            }
            _ => false,
        })
    }

    /// Writes down what the command does now, and forgets one that has ended.
    fn settle(&mut self, runner: usize) {
        self.outcomes[runner] = match self.runs[&runner].stop {
            Stop::At(_) => "Runs",
            Stop::Locked => "Waits",
            Stop::Ended(status) => {
                self.runs.remove(&runner);
                if status.success() {
                    "Fine"
                } else {
                    "Failed"
                }
            }
        };
    }

    /// The syncs of files without a name change nothing that can be seen, so the command may be
    /// at any of them.
    fn go_to_a_later_sync(&mut self, runner: usize) -> Result<()> {
        for _ in 0..self.steps % 5 {
            let run = &self.runs[&runner];
            if !self.has_files(&run.program, &run.stop)? {
                break;
            }
            let stop = run.program.run()?;
            self.runs.get_mut(&runner).context("a run")?.stop = stop;
        }
        Ok(())
    }

    fn fail(&mut self, runner: usize) -> Result<bool> {
        if self.failures >= self.setup.failures || !self.runs.contains_key(&runner) {
            return Ok(false);
        }
        if matches!(self.runs[&runner].stop, Stop::Locked) {
            let stop = self.runs[&runner].program.run()?;
            let is_stuck = matches!(stop, Stop::Locked);
            self.runs.get_mut(&runner).context("a run")?.stop = stop;
            if is_stuck {
                return Ok(false);
            }
        }
        self.failures += 1;
        self.go_to_a_later_sync(runner)?;
        let before = self.seen()?;
        if matches!(self.runs[&runner].stop, Stop::At(_)) {
            self.go_on_from(runner, &before, Traced::fail)?;
        }
        self.settle_if_there(runner);
        Ok(true)
    }

    fn settle_if_there(&mut self, runner: usize) {
        if self.runs.contains_key(&runner) {
            self.settle(runner);
        }
    }

    fn kill(&mut self, runner: usize) -> Result<bool> {
        if self.failures >= self.setup.failures || !self.runs.contains_key(&runner) {
            return Ok(false);
        }
        self.failures += 1;
        self.go_to_a_later_sync(runner)?;
        if let Some(run) = self.runs.remove(&runner) {
            run.program.kill()?;
        }
        self.outcomes[runner] = "Failed";
        Ok(true)
    }

    fn cut_power(&mut self, names: &BTreeSet<&str>) -> Result<bool> {
        let pending = self.world.pending()?;
        if self.failures >= self.setup.failures
            || !names.is_subset(&pending)
            || (pending.is_empty() && self.runs.is_empty())
        {
            return Ok(false);
        }
        self.failures += 1;
        for (runner, run) in std::mem::take(&mut self.runs) {
            run.program.kill()?;
            self.outcomes[runner] = "Failed";
        }
        let contents = self.contents();
        self.world.cut_power(names, contents)?;
        Ok(true)
    }

    fn contents(&self) -> Contents {
        [Contents::Empty, Contents::CutShort, Contents::Zeros][self.steps % 3]
    }

    // --- What can be seen

    fn seen(&self) -> Result<Seen> {
        let contents = self.contents();
        let synced = self.world.left(&BTreeSet::new(), contents)?;
        let kept = self.world.left(&self.world.pending()?, contents)?;
        Ok([
            self.tree(self.world.root())?,
            self.tree(synced.path())?,
            self.tree(kept.path())?,
        ])
    }

    fn tree(&self, root: &Path) -> Result<Value> {
        let everything = |mut rows: Layer| {
            for torrent in 0..self.setup.torrents {
                rows.entry(hash(torrent)).or_insert(None);
            }
            rows
        };
        let manifest = match tree::manifest(root) {
            Ok(Some(found)) => {
                let segments: Result<Vec<Value>> = found
                    .segments
                    .iter()
                    .map(|segment| {
                        Ok(json!({
                            "from": change_at(segment.from)?,
                            "to": change_at(segment.to)?,
                            "tier": segment.tier,
                            "rows": rows(&tree::segment(root, segment)?)?,
                        }))
                    })
                    .collect();
                match segments {
                    Ok(segments) => json!({ "Lists": {
                        "cut": change_at(found.base_cut)?,
                        "segments": segments,
                    }}),
                    Err(_) => json!("TornList"),
                }
            }
            Ok(None) | Err(_) => json!("TornList"),
        };
        let layer = |name: &str, is_base: bool| {
            let read = || -> Result<Value> {
                let dir = tree::current(root, name)?.context("no link")?;
                let layer = tree::layer(&dir, !is_base)?;
                rows(&if is_base { everything(layer) } else { layer })
            };
            read().map_or_else(|_| json!("Torn"), |rows| json!({ "Holds": rows }))
        };
        let watermark = tree::watermark(root)?.context("no watermark")?;
        Ok(json!({
            "base": layer(tree::BASE, true),
            "delta": layer(tree::DELTA, false),
            "delta_until": number_of_the_delta(root)?,
            "manifest": manifest,
            "watermark": change_at(watermark)?,
        }))
    }

    async fn state(&self) -> Result<Value> {
        let torrents = self.world.torrents().await?;
        let mut there = Vec::new();
        for (torrent, name) in TORRENTS.iter().enumerate() {
            if let Some(files) = torrents.get(&hash(torrent)) {
                there.push(json!([name, change_of(files)?]));
            }
        }
        let deleted: Vec<Value> = self
            .deleted
            .iter()
            .map(|(torrent, change)| json!([TORRENTS[*torrent], change]))
            .collect();
        let outcomes: Vec<Value> = RUNNERS
            .iter()
            .zip(&self.outcomes)
            .map(|(runner, outcome)| json!([runner, outcome]))
            .collect();
        let [live, synced, kept] = self.seen()?;
        Ok(json!({
            "now": self.now,
            "torrents": there,
            "deleted": deleted,
            "live": live,
            "synced": synced,
            "kept": kept,
            "outcomes": outcomes,
            "started": self.started,
            "failures": self.failures,
        }))
    }
}

fn id(torrent: usize) -> u8 {
    u8::try_from(torrent + 1).expect("a few torrents")
}

fn hash(torrent: usize) -> String {
    world::hash(id(torrent))
}

fn position(names: &[&str], name: &Value) -> Result<usize> {
    names
        .iter()
        .position(|known| name == known)
        .with_context(|| format!("no {name} here"))
}

fn name_of(name: &Value) -> Result<&'static str> {
    Ok(match name.as_str() {
        Some("TheBase") => tree::BASE,
        Some("TheDelta") => tree::DELTA,
        Some("TheManifest") => tree::MANIFEST,
        Some("TheWatermark") => tree::WATERMARK,
        _ => bail!("no name {name}"),
    })
}

/// Up to which change the delta goes, by the name of its directory. If a number was taken, it is
/// a little higher.
fn number_of_the_delta(root: &Path) -> Result<i64> {
    let dir = tree::current(root, tree::DELTA)?.context("no delta")?;
    let name = dir.file_name().and_then(|name| name.to_str());
    let number = name.and_then(|name| name.strip_prefix('v')?.parse::<i64>().ok());
    let number = number.with_context(|| format!("{} has no number", dir.display()))?;
    Ok((number - BEGIN) / UNIT)
}

fn change_at(time: i64) -> Result<i64> {
    let change = (time - BEGIN) / UNIT;
    ensure!(time_of(change) == time, "{time} is between two changes");
    Ok(change)
}

/// Each torrent has one file, which says which change wrote it.
fn change_of(files: &Files) -> Result<u64> {
    match &files[..] {
        [(path, change)] if *path == format!("change{change}.mkv") => Ok(*change),
        _ => bail!("no such torrent: {files:?}"),
    }
}

fn rows(layer: &Layer) -> Result<Value> {
    let mut rows = Vec::new();
    for (torrent, name) in TORRENTS.iter().enumerate() {
        rows.push(match layer.get(&hash(torrent)) {
            None => continue,
            Some(None) => json!([name, "None"]),
            Some(Some(files)) => json!([name, { "Some": change_of(files)? }]),
        });
    }
    Ok(Value::Array(rows))
}
