//! An upgrade, and the way back. In a history, each command is run by this version of the program
//! or by the one before it. Any of them can be killed, and two can run at the same time.
//!
//! The version before does not sync what it writes. So a power cut is only looked at after this
//! one, as if the machine had been left alone in between.

use std::ops::ControlFlow;
use std::path::PathBuf;
use std::time::Duration;

use anyhow::{bail, ensure, Context as _, Result};
use ephyra::prelude::*;
use ephyra::{gens, TestResult};
use sqlx::postgres::PgConnectOptions;

use super::cases::{COMPACT, DELTA, FOLD, MERGE_BASE, PRUNE, SEAL};
use super::histories::{FOLD_NONE, FOLD_TWO};
use super::seen::Seen;
use super::traced::{Stop, Traced};
use super::tree;
use super::world::{time_of, World};

/// Names the program of the version before.
const BEFORE: &str = "BITMAGNET_PARQUET_BEFORE";

/// Its `fold` and `merge-base` need DuckDB, which takes too long to build here.
const BEFORE_JOBS: [&[&str]; 4] = [SEAL, DELTA, PRUNE, COMPACT];
const JOBS: [&[&str]; 8] = [
    SEAL, FOLD, MERGE_BASE, DELTA, PRUNE, COMPACT, FOLD_TWO, FOLD_NONE,
];
const TORRENTS: u8 = 4;

const UPGRADE: &str = "a command of this version after one of the version before";
const WAY_BACK: &str = "a command of the version before after one of this version";
const BACK_TO_TIERS: &str = "a way back to segments of a higher tier";
const BACK_TO_A_COMPACTION: &str = "a way back to a compaction";
const AT_ONCE: &str = "a command of each version at the same time";

#[derive(Debug, Clone, Copy, PartialEq)]
enum Version {
    Before,
    This,
}

#[derive(Debug, Clone, PartialEq)]
enum Op {
    Put(u8),
    Delete(u8),
    /// It is killed after this many syncs, renames and deletions, if there is a number.
    Run(Version, usize, Option<usize>),
    /// The version before and this one, each with a job. The first goes on where there is `true`.
    Both(usize, usize, Vec<bool>),
}

fn version() -> impl Gen<Value = Version> + 'static {
    gens::pick_from(vec![Version::Before, Version::This])
}

fn history(g: &mut Source) -> (Version, Vec<Op>) {
    let torrent = || gens::int(1..=TORRENTS);
    let job = || {
        gens::frequency(vec![
            (2, BoxGen::new(gens::constant(0_usize))),
            (3, BoxGen::new(gens::int(0..JOBS.len()))),
        ])
    };
    let killed = gens::frequency(vec![
        (3, BoxGen::new(gens::constant(None))),
        (1, BoxGen::new(gens::int(0..=20_usize).map(Some))),
    ]);
    let run = (version(), job(), killed);
    let both = (job(), job(), gens::vec(gens::bool()).len(0..=40));
    let op = gens::frequency(vec![
        (4, BoxGen::new(torrent().map(Op::Put))),
        (1, BoxGen::new(torrent().map(Op::Delete))),
        (
            6,
            BoxGen::new(run.map(|(version, job, killed)| Op::Run(version, job, killed))),
        ),
        (
            2,
            BoxGen::new(both.map(|(before, this, turns)| Op::Both(before, this, turns))),
        ),
    ]);
    (g.draw(&version()), g.draw(&gens::vec(op).len(6..=20)))
}

/// Drops one operation, or lets one command end.
fn shrink(
    (first, ops): &(Version, Vec<Op>),
    visit: &mut dyn FnMut((Version, Vec<Op>)) -> ControlFlow<()>,
) -> ControlFlow<()> {
    for at in 0..ops.len() {
        let mut shorter = ops.clone();
        shorter.remove(at);
        visit((*first, shorter))?;
        if let Op::Run(version, job, Some(_)) = &ops[at] {
            let mut calmer = ops.clone();
            calmer[at] = Op::Run(*version, *job, None);
            visit((*first, calmer))?;
        }
    }
    ControlFlow::Continue(())
}

struct Run<'a> {
    world: World,
    before: PathBuf,
    /// The time, in changes. It passes between two commands, too.
    now: i64,
    there: [bool; TORRENTS as usize + 1],
    /// What ran last, if it ran alone.
    last: Option<(Version, bool)>,
    seen: &'a mut Seen,
}

impl Run<'_> {
    async fn step(&mut self, op: &Op) -> Result<()> {
        self.now += 1;
        match op {
            Op::Put(torrent) => {
                self.there[usize::from(*torrent)] = true;
                self.world.put(*torrent, self.now).await
            }
            Op::Delete(torrent) => {
                if std::mem::take(&mut self.there[usize::from(*torrent)]) {
                    self.world.delete(*torrent, self.now).await?;
                }
                Ok(())
            }
            Op::Run(Version::Before, job, killed) => {
                let job = BEFORE_JOBS[job % BEFORE_JOBS.len()];
                // Until it has ended, there is no complete tree.
                let killed = killed.filter(|_| job != COMPACT);
                self.run(Version::Before, job, killed).await
            }
            Op::Run(Version::This, job, killed) => {
                self.run(Version::This, JOBS[*job], *killed).await
            }
            Op::Both(before, this, turns) => {
                let jobs = [BEFORE_JOBS[before % BEFORE_JOBS.len()], JOBS[*this]];
                // What the version before writes has its last name from the start, and only its
                // age keeps a prune away from it. Here nothing is old.
                if jobs.contains(&PRUNE) || jobs[0] == COMPACT {
                    return Ok(());
                }
                self.run_both(jobs, turns)?;
                self.last = None;
                self.seen.count(AT_ONCE, true);
                // A delta of the version before can come too late, and be older than a segment.
                self.now += 1;
                self.run(Version::This, DELTA, None).await
            }
        }
    }

    /// One of them may be refused, if the other was faster.
    fn run_both(&mut self, [before, this]: [&[&str]; 2], turns: &[bool]) -> Result<()> {
        let mut programs = [
            self.world.start_other(&self.before, before, self.now)?,
            self.world.start(this, self.now)?,
        ];
        let mut turns = turns.iter().map(|first| usize::from(!first));
        let mut next = 0;
        while programs
            .iter()
            .any(|(_, stop)| !matches!(stop, Stop::Ended(_)))
        {
            next = turns.next().unwrap_or(1 - next);
            let (program, stop) = &mut programs[next];
            if !matches!(stop, Stop::Ended(_)) {
                *stop = program.run()?;
            }
            let is_stuck = |(_, stop): &(Traced, Stop)| matches!(stop, Stop::Locked);
            ensure!(!programs.iter().all(is_stuck), "both wait for a lock");
        }
        self.world.sync_everything()
    }

    async fn run(&mut self, version: Version, job: &[&str], killed: Option<usize>) -> Result<()> {
        if job == PRUNE {
            self.world.age_the_segments()?;
        }
        if let Some((last, compacted)) = self.last.replace((version, job == COMPACT)) {
            let is_way_back = (last, version) == (Version::This, Version::Before);
            let found = tree::manifest(self.world.root())?;
            let has_tiers = found.is_some_and(|it| it.segments.iter().any(|one| one.tier > 0));
            self.seen.count(WAY_BACK, is_way_back);
            self.seen.count(BACK_TO_TIERS, is_way_back && has_tiers);
            self.seen
                .count(BACK_TO_A_COMPACTION, is_way_back && compacted);
            self.seen
                .count(UPGRADE, (last, version) == (Version::Before, Version::This));
        }
        // This one does not know the manifest, and leaves an old one as it is.
        let manifest = self.world.root().join(tree::MANIFEST);
        if (version, job) == (Version::Before, COMPACT) && manifest.exists() {
            std::fs::remove_file(manifest)?;
        }
        let (program, mut stop) = match version {
            Version::Before => self.world.start_other(&self.before, job, self.now)?,
            Version::This => self.world.start(job, self.now)?,
        };
        let mut left = killed.unwrap_or(usize::MAX);
        loop {
            match stop {
                Stop::At(_) if left == 0 => break,
                Stop::At(_) => {
                    left -= 1;
                    stop = program.run()?;
                }
                Stop::Locked => bail!("nobody else has a lock"),
                Stop::Ended(status) => {
                    ensure!(status.success(), "{job:?} ended with {status}");
                    break;
                }
            }
        }
        let has_ended = matches!(stop, Stop::Ended(_));
        program.kill()?;
        // A seal of the version before leaves an older delta on top of its segment, until the next
        // delta. Every command of this one looks after that.
        if has_ended && (version == Version::This || job == DELTA) {
            self.world.check_what_a_reader_sees().await?;
        }
        if version == Version::Before {
            self.world.sync_everything()?;
        }
        self.world.check().await
    }
}

async fn run(
    database: &PgConnectOptions,
    first: Version,
    ops: &[Op],
    seen: &mut Seen,
) -> Result<()> {
    let before = std::env::var_os(BEFORE).with_context(|| format!("{BEFORE} names no program"))?;
    let mut run = Run {
        world: World::new(database).await?,
        before: before.into(),
        now: 0,
        there: [false; TORRENTS as usize + 1],
        last: None,
        seen,
    };
    run.run(first, COMPACT, None).await?;
    for (at, op) in ops.iter().enumerate() {
        run.step(op)
            .await
            .with_context(|| format!("operation {at}, {op:?}"))?;
    }
    // Either can go on.
    for version in [Version::Before, Version::This, Version::Before] {
        run.step(&Op::Put(1)).await?;
        for job in [SEAL, DELTA, PRUNE] {
            run.now += 1;
            run.run(version, job, None)
                .await
                .with_context(|| format!("at the end, {version:?} with {job:?}"))?;
        }
        let watermark = tree::watermark(run.world.root())?;
        ensure!(
            watermark >= Some(time_of(run.now - 3)),
            "{version:?} leaves the watermark at {watermark:?}"
        );
    }
    Ok(())
}

#[test]
#[ignore = "requires BITMAGNET_PARQUET_TEST_DATABASE_URL, a migrated database, and BITMAGNET_PARQUET_BEFORE"]
fn two_versions_can_take_turns() {
    let config = Config::default()
        .name("parquet_versions")
        .seed(20_261_224)
        .tests(30)
        .timeout(Duration::from_secs(600))
        .no_regressions();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("a runtime");
    let checked = runtime.block_on(World::with_database(async |database| {
        let database = database.clone();
        tokio::task::spawn_blocking(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("a runtime");
            let mut all = Seen::default();
            let report = check(
                &config,
                history.with_shrink(shrink),
                |(first, ops): (Version, Vec<Op>)| {
                    let mut seen = Seen::default();
                    let ran = runtime.block_on(run(&database, first, &ops, &mut seen));
                    all.add(&seen);
                    match ran {
                        Ok(()) => TestResult::Pass,
                        Err(error) => TestResult::fail(format!("{error:#}")),
                    }
                },
            );
            (report, all)
        })
        .await
        .context("the histories")
    }));
    let (report, seen) = checked.expect("a database");
    println!("{report}");
    report.assert_passed();
    seen.assert_all(&[
        UPGRADE,
        WAY_BACK,
        BACK_TO_TIERS,
        BACK_TO_A_COMPACTION,
        AT_ONCE,
    ]);
}
