//! Generated histories: changes in PostgreSQL, every command, two at the same time, failed
//! syncs, kills and power cuts.
//!
//! After every step, the tree keeps its promises, now and after each power cut that is possible
//! then. A command that runs alone and without trouble ends well. In the end, one more seal and
//! one more delta must be enough: the files then have what PostgreSQL has, and nothing else is
//! left of all the commands.

use std::collections::BTreeSet;
use std::ops::ControlFlow;
use std::time::Duration;

use anyhow::{bail, ensure, Context as _, Result};
use bitmagnet_campaign::prelude::gens;
use bitmagnet_campaign::prelude::*;
use bitmagnet_campaign::{assert_seen, Refusal, Seen};
use sqlx::postgres::PgConnectOptions;

use super::cases::{COMPACT, DELTA, FOLD, MERGE_BASE, PRUNE, SEAL};
use super::disk::Contents;
use super::traced::{Stop, Traced};
use super::tree::{self, Segment};
use super::world::{time_of, World};

/// A quarter of this is what a fold takes at once: two of the segments that are made here, or a
/// single one.
pub(super) const FOLD_TWO: &[&str] = &["BITMAGNET_SORT_MEMORY=32000B", "fold", "--tier", "0"];
pub(super) const FOLD_NONE: &[&str] = &["BITMAGNET_SORT_MEMORY=4B", "fold", "--tier", "0"];
const FOLD_AGAIN: &[&str] = &["BITMAGNET_SORT_MEMORY=32000B", "fold", "--tier", "1"];
const FOLDS: std::ops::RangeInclusive<usize> = 5..=8;
const JOBS: [&[&str]; 9] = [
    SEAL, DELTA, COMPACT, MERGE_BASE, PRUNE, FOLD, FOLD_TWO, FOLD_NONE, FOLD_AGAIN,
];
const TORRENTS: u8 = 4;

#[derive(Debug, Clone, Copy, PartialEq)]
enum Trouble {
    None,
    /// The call that the command is stopped at fails.
    Fails,
    Killed,
    /// Of the renames that were not synced, the disk has kept those with a bit in this.
    PowerCut(u8, Contents),
    /// The same, at the next moment at which there is such a rename.
    PowerCutAfterARename(u8, Contents),
}

#[derive(Debug, Clone, PartialEq)]
enum Op {
    Put(u8),
    Delete(u8),
    /// The trouble comes after this many syncs, renames and deletions.
    Run(usize, usize, Trouble),
    /// The first goes on where there is `true`. When the list ends, both go on in turns.
    RunBoth(usize, usize, Vec<bool>),
}

fn history(g: &mut Source) -> Vec<Op> {
    let torrent = || gens::int(1..=TORRENTS);
    // Mostly seals, as only they give a fold and a merge something to do.
    let job = || {
        gens::frequency(vec![
            (5, BoxGen::new(gens::constant(0_usize))),
            (3, BoxGen::new(gens::int(FOLDS))),
            (3, BoxGen::new(gens::int(1..=4_usize))),
        ])
    };
    let contents = gens::pick_from(vec![Contents::Empty, Contents::CutShort, Contents::Zeros]);
    let power_cut = || (gens::int(0..=15_u8), contents.clone());
    let trouble = || {
        gens::frequency(vec![
            (5, BoxGen::new(gens::constant(Trouble::None))),
            (2, BoxGen::new(gens::constant(Trouble::Fails))),
            (2, BoxGen::new(gens::constant(Trouble::Killed))),
            (
                1,
                BoxGen::new(power_cut().map(|(kept, contents)| Trouble::PowerCut(kept, contents))),
            ),
            (
                4,
                BoxGen::new(
                    power_cut()
                        .map(|(kept, contents)| Trouble::PowerCutAfterARename(kept, contents)),
                ),
            ),
        ])
    };
    // Most commands end after 10 to 30 of these calls.
    let after = || gens::int(0..=15_usize);
    let run = (job(), after(), trouble());
    // Two segments that a fold can merge, and a fold.
    let backlog = (torrent(), torrent(), gens::int(FOLDS), after(), trouble());
    let both = (job(), job(), gens::vec(gens::bool()).len(0..=40));
    let step = gens::frequency(vec![
        (
            6,
            BoxGen::new(torrent().map(|torrent| vec![Op::Put(torrent)])),
        ),
        (
            2,
            BoxGen::new(torrent().map(|torrent| vec![Op::Delete(torrent)])),
        ),
        (
            8,
            BoxGen::new(run.map(|(job, after, trouble)| vec![Op::Run(job, after, trouble)])),
        ),
        (
            2,
            BoxGen::new(backlog.map(|(one, other, fold, after, trouble)| {
                vec![
                    Op::Put(one),
                    Op::Run(0, 0, Trouble::None),
                    Op::Put(other),
                    Op::Run(0, 0, Trouble::None),
                    Op::Run(fold, after, trouble),
                ]
            })),
        ),
        (
            2,
            BoxGen::new(both.map(|(one, other, turns)| vec![Op::RunBoth(one, other, turns)])),
        ),
    ]);
    let mut ops = Vec::new();
    // Some segments to begin with, in most of the histories.
    for torrent in 1..=g.draw(&gens::int(0..=TORRENTS)) {
        ops.extend([Op::Put(torrent), Op::Run(0, 0, Trouble::None)]);
    }
    ops.extend(g.draw(&gens::vec(step).len(4..=14)).concat());
    ops
}

/// Drops one operation, or makes one command go well.
#[allow(clippy::ptr_arg)] // Ephyra wants the type that is generated.
fn shrink(ops: &Vec<Op>, visit: &mut dyn FnMut(Vec<Op>) -> ControlFlow<()>) -> ControlFlow<()> {
    for at in 0..ops.len() {
        let mut shorter = ops.clone();
        shorter.remove(at);
        visit(shorter)?;
        let calmer = match &ops[at] {
            Op::Run(_, _, Trouble::None) | Op::Put(_) | Op::Delete(_) => continue,
            Op::Run(job, after, _) => Op::Run(*job, *after, Trouble::None),
            Op::RunBoth(job, _, _) => Op::Run(*job, 0, Trouble::None),
        };
        let mut next = ops.clone();
        next[at] = calmer;
        visit(next)?;
    }
    ControlFlow::Continue(())
}

const FOLDED: &str = "a fold";
const RAISED: &str = "a segment that is too large to fold";
const FAILED: &str = "a failed call";
const KILLED: &str = "a killed command";
const POWER_CUT: &str = "a power cut";
const LOST_A_RENAME: &str = "a power cut that takes back a rename";
const WAITED: &str = "a command that waits for another";

struct Run<'a> {
    world: World,
    /// The number of the last change.
    now: i64,
    there: BTreeSet<u8>,
    seen: &'a mut Seen,
}

impl Run<'_> {
    async fn step(&mut self, op: &Op) -> Result<()> {
        match op {
            Op::Put(torrent) => {
                self.now += 1;
                self.there.insert(*torrent);
                self.world.put(*torrent, self.now).await?;
            }
            Op::Delete(torrent) => {
                if self.there.remove(torrent) {
                    self.now += 1;
                    self.world.delete(*torrent, self.now).await?;
                }
            }
            Op::Run(job, after, trouble) => self.run(JOBS[*job], *after, *trouble).await?,
            Op::RunBoth(one, other, turns) => {
                self.run_both([JOBS[*one], JOBS[*other]], turns)?;
                self.world.check().await?;
            }
        }
        Ok(())
    }

    fn start(&mut self, job: &[&str]) -> Result<(Traced, Stop)> {
        if job == PRUNE {
            self.world.age_the_segments()?;
        }
        self.world.start(job, self.now)
    }

    async fn run(&mut self, job: &[&str], after: usize, trouble: Trouble) -> Result<()> {
        let before = tree::manifest(self.world.root())?;
        let (program, mut stop) = self.start(job)?;
        let mut left = if trouble == Trouble::None {
            usize::MAX
        } else {
            after
        };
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
                    if let ([.., "fold", _, tier], Some(before)) = (job, before) {
                        self.check_fold(&before.segments, tier.parse()?)?;
                    }
                    return self.world.check().await;
                }
            }
        }
        match trouble {
            Trouble::None => {}
            Trouble::Fails => {
                stop = program.fail()?;
                while matches!(stop, Stop::At(_)) {
                    stop = program.run()?;
                }
                ensure!(
                    matches!(stop, Stop::Ended(status) if !status.success()),
                    "{job:?} went on after an error"
                );
                self.seen.mark(true, FAILED);
            }
            Trouble::Killed => {
                program.kill()?;
                self.seen.mark(true, KILLED);
            }
            Trouble::PowerCut(kept, contents) | Trouble::PowerCutAfterARename(kept, contents) => {
                if matches!(trouble, Trouble::PowerCutAfterARename(..)) {
                    while matches!(stop, Stop::At(_)) && self.world.pending()?.is_empty() {
                        stop = program.run()?;
                    }
                    if let Stop::Ended(status) = stop {
                        ensure!(status.success(), "{job:?} ended with {status}");
                    }
                }
                program.kill()?;
                self.world.check().await?;
                let pending = self.world.pending()?;
                let kept: BTreeSet<&str> = pending
                    .iter()
                    .enumerate()
                    .filter(|(at, _)| kept & 1 << at != 0)
                    .map(|(_, name)| *name)
                    .collect();
                self.seen.mark(true, POWER_CUT);
                self.seen.mark(kept.len() < pending.len(), LOST_A_RENAME);
                self.world.cut_power(&kept, contents)?;
            }
        }
        self.world.check().await
    }

    /// At most one segment of the tier is left, and the others are as they were: none climbs with
    /// each round.
    fn check_fold(&mut self, before: &[Segment], tier: u8) -> Result<()> {
        let after = tree::manifest(self.world.root())?.context("a manifest")?;
        let after = after.segments;
        let is_left = |segment: &&Segment| segment.tier == tier;
        ensure!(
            after.iter().filter(is_left).count() <= 1,
            "it could fold more of {after:?}"
        );
        let mut others = before.iter().filter(|segment| segment.tier != tier);
        ensure!(
            others.all(|segment| after.contains(segment)),
            "a fold of tier {tier} made {after:?} out of {before:?}"
        );
        for segment in after.iter().filter(|segment| !before.contains(segment)) {
            let is_raised = before.iter().any(|old| old.version == segment.version);
            self.seen.mark(is_raised, RAISED);
            self.seen.mark(!is_raised, FOLDED);
        }
        Ok(())
    }

    /// One of them may be refused, if the other was faster.
    fn run_both(&mut self, jobs: [&[&str]; 2], turns: &[bool]) -> Result<()> {
        let mut programs = Vec::new();
        for job in jobs {
            programs.push(self.start(job)?);
        }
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
            self.seen.mark(matches!(stop, Stop::Locked), WAITED);
            let is_stuck = |(_, stop): &(Traced, Stop)| matches!(stop, Stop::Locked);
            ensure!(!programs.iter().all(is_stuck), "both wait for a lock");
        }
        Ok(())
    }

    async fn end(&mut self) -> Result<()> {
        self.now += 1;
        self.world.put(TORRENTS + 1, self.now).await?;
        self.run(SEAL, 0, Trouble::None).await?;
        self.run(DELTA, 0, Trouble::None).await?;
        self.run(PRUNE, 0, Trouble::None).await?;
        self.world.check_what_a_reader_sees().await?;
        let manifest = tree::manifest(self.world.root())?.context("a manifest")?;
        let watermark = tree::watermark(self.world.root())?;
        ensure!(
            [Some(manifest.cut()), watermark] == [Some(time_of(self.now)); 2],
            "the manifest goes up to {} and the watermark to {watermark:?} after change {}",
            manifest.cut(),
            self.now
        );
        let spares = tree::spares(self.world.root())?;
        ensure!(spares.is_empty(), "nobody deletes {spares:?}");
        Ok(())
    }
}

async fn run(database: &PgConnectOptions, ops: &[Op], seen: &mut Seen) -> Result<()> {
    let mut run = Run {
        world: World::new(database).await?,
        now: 0,
        there: BTreeSet::new(),
        seen,
    };
    // A tree begins with a compaction. Trouble in it is a case of its own.
    run.run(COMPACT, 0, Trouble::None).await?;
    for (at, op) in ops.iter().enumerate() {
        run.step(op)
            .await
            .with_context(|| format!("operation {at}, {op:?}"))?;
    }
    run.end().await.context("at the end")
}

/// The cause is the reason. Where in the history it was is not.
pub(super) fn refusal(error: anyhow::Error) -> Refusal {
    let reason = Refusal::from_message(error.root_cause());
    Refusal::new(reason.reason(), format!("{error:#}"))
}

#[test]
#[ignore = "requires BITMAGNET_PARQUET_TEST_DATABASE_URL, a migrated database"]
fn every_history_ends_with_what_postgresql_has() {
    let histories = std::env::var("BITMAGNET_PARQUET_HISTORIES")
        .map_or(100, |number| number.parse().expect("a number of histories"));
    let config = Config::default()
        .name("parquet_publish_histories")
        .seed(20_261_224)
        .tests(histories)
        .timeout(Duration::from_secs(10 * histories))
        .no_regressions();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("a runtime");
    let checked = runtime.block_on(World::with_database(async |database| {
        // Ephyra calls the property from this thread, which is in the runtime already.
        let database = database.clone();
        tokio::task::spawn_blocking(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("a runtime");
            let history = history.with_shrink(shrink);
            bitmagnet_campaign::run(&config, history, |ops: Vec<Op>| {
                let mut seen = Seen::nothing();
                let ran = runtime.block_on(run(&database, &ops, &mut seen));
                ran.map(|()| seen).map_err(refusal)
            })
        })
        .await
        .context("the histories")
    }));
    let labels = [
        FOLDED,
        RAISED,
        FAILED,
        KILLED,
        POWER_CUT,
        LOST_A_RENAME,
        WAITED,
    ];
    let report = checked.expect("a database");
    assert_seen(&report, labels.map(|label| (label, 1)));
}
