//! One test for each way in which a tree broke its promise. In each, the real program ran as it
//! was, and the check failed.

use std::collections::BTreeSet;
use std::future::Future;
use std::path::Path;

use anyhow::{ensure, Context as _, Result};
use sqlx::ConnectOptions as _;

use super::disk::Contents;
use super::traced::{Op, Stop, Traced};
use super::tree;
use super::world::{is_in_a_version, time_of, World};

pub(super) const COMPACT: &[&str] = &["compact"];
pub(super) const DELTA: &[&str] = &["delta", "--deleted-source", "audit"];
pub(super) const SEAL: &[&str] = &["seal", "--deleted-source", "audit", "--min-torrents", "0"];
pub(super) const FOLD: &[&str] = &["fold", "--tier", "0"];
pub(super) const MERGE_BASE: &[&str] = &["merge-base"];
/// It keeps nothing that has no name.
pub(super) const PRUNE: &[&str] = &[
    "prune",
    "--keep-base",
    "0",
    "--keep-delta",
    "0",
    "--gc-grace-secs",
    "0",
];

fn block_on<T>(work: impl Future<Output = Result<T>>) -> T {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("a runtime");
    match runtime.block_on(work) {
        Ok(done) => done,
        Err(error) => panic!("{error:?}"),
    }
}

/// Runs the program on until it would do something that `is_it` knows. `None` if it ends first,
/// which it must do without an error.
fn go_to(program: &Traced, mut stop: Stop, is_it: impl Fn(&Op) -> bool) -> Result<Option<Stop>> {
    loop {
        match &stop {
            Stop::At(op) if is_it(op) => return Ok(Some(stop)),
            Stop::At(_) => {}
            Stop::Locked => anyhow::bail!("somebody else has a lock"),
            Stop::Ended(status) => {
                ensure!(status.success(), "the program ended with {status}");
                return Ok(None);
            }
        }
        stop = program.run()?;
    }
}

/// To its end, at the time of change number `now`.
fn run(world: &World, arguments: &[&str], now: i64) -> Result<()> {
    let (program, stop) = world.start(arguments, now)?;
    go_to(&program, stop, |_| false).with_context(|| format!("{arguments:?}"))?;
    Ok(())
}

/// Starts a command, and kills it where it would do something that `is_it` knows.
fn kill_at(world: &World, arguments: &[&str], now: i64, is_it: impl Fn(&Op) -> bool) -> Result<()> {
    let (program, stop) = world.start(arguments, now)?;
    go_to(&program, stop, is_it)?.context("it never came there")?;
    program.kill()
}

fn syncs(path: &Path) -> impl Fn(&Op) -> bool {
    let path = path.to_owned();
    move |op| *op == Op::Sync(path.clone())
}

fn renames_to(path: &Path) -> impl Fn(&Op) -> bool {
    let path = path.to_owned();
    move |op| matches!(op, Op::Rename(_, to) if *to == path)
}

/// One torrent, and the first base.
async fn with_a_base(world: &mut World) -> Result<()> {
    world.put(1, 1).await?;
    run(world, COMPACT, 1)?;
    world.sync_everything()
}

/// Two segments on top of that. The second has torrent 1 again.
async fn with_two_segments(world: &mut World) -> Result<()> {
    with_a_base(world).await?;
    world.put(2, 2).await?;
    run(world, SEAL, 2)?;
    world.put(1, 3).await?;
    run(world, SEAL, 3)?;
    world.sync_everything()
}

/// Nothing synced the contents of a Parquet file.
#[test]
#[ignore = "requires BITMAGNET_PARQUET_TEST_DATABASE_URL, a migrated database"]
fn what_a_command_named_survives_a_power_cut() {
    block_on(World::with_database(async |database| {
        for arguments in [COMPACT, DELTA, SEAL, FOLD, MERGE_BASE] {
            let mut world = World::new(&database).await?;
            with_two_segments(&mut world).await?;
            world.put(3, 4).await?;
            run(&world, arguments, 4)?;
            world
                .check()
                .await
                .with_context(|| format!("{arguments:?}"))?;
        }
        Ok(())
    }));
}

/// A power cut right after each rename, which the disk may have kept. It catches a program that
/// syncs the contents of a new file only after its rename: the name then leads to an empty file.
/// Once the command has ended, that sync is done too, and nothing is wrong any more.
#[test]
#[ignore = "requires BITMAGNET_PARQUET_TEST_DATABASE_URL, a migrated database"]
fn a_rename_that_the_disk_kept_leads_to_whole_files() {
    block_on(World::with_database(async |database| {
        for arguments in [COMPACT, DELTA, SEAL, FOLD, MERGE_BASE] {
            let mut world = World::new(&database).await?;
            with_two_segments(&mut world).await?;
            world.put(3, 4).await?;
            let (program, mut stop) = world.start(arguments, 4)?;
            let mut renames = 0;
            while let Some(at) = go_to(&program, stop, |op| matches!(op, Op::Rename(..)))? {
                // The rename is done, and nothing after it.
                stop = program.run()?;
                world
                    .check()
                    .await
                    .with_context(|| format!("{arguments:?}, {at:?}"))?;
                renames += 1;
            }
            ensure!(renames > 1, "{arguments:?} made {renames} renames");
        }
        Ok(())
    }));
}

/// Every sync and every rename fails once. A run went on after most of the syncs.
#[test]
#[ignore = "requires BITMAGNET_PARQUET_TEST_DATABASE_URL, a migrated database"]
fn a_command_fails_if_a_sync_or_a_rename_fails() {
    block_on(World::with_database(async |database| {
        for arguments in [COMPACT, DELTA, SEAL, FOLD, MERGE_BASE, PRUNE] {
            for number in 0.. {
                let mut world = World::new(&database).await?;
                with_two_segments(&mut world).await?;
                world.put(3, 4).await?;
                let (program, mut stop) = world.start(arguments, 4)?;
                for _ in 0..number {
                    stop = program.run()?;
                }
                let Stop::At(op) = stop else {
                    ensure!(number > 1, "{arguments:?} did nothing");
                    break;
                };
                stop = program.fail()?;
                while !matches!(stop, Stop::Ended(_)) {
                    stop = program.run()?;
                }
                let what = format!("{arguments:?} after a failed {op:?}");
                ensure!(
                    matches!(stop, Stop::Ended(status) if !status.success()),
                    "{what}: it went on"
                );
                world.check().await.context(what)?;
            }
        }
        Ok(())
    }));
}

/// Killed between the manifest's rename and its sync. The next seal then moved the watermark up
/// to the manifest, and a power cut took back the manifest only.
#[test]
#[ignore = "requires BITMAGNET_PARQUET_TEST_DATABASE_URL, a migrated database"]
fn a_seal_goes_on_from_a_manifest_that_is_on_disk() {
    block_on(World::with_database(async |database| {
        let mut world = World::new(&database).await?;
        with_a_base(&mut world).await?;
        world.put(2, 2).await?;
        let root = world.root().to_owned();
        let (program, stop) = world.start(SEAL, 2)?;
        let manifest = root.join(tree::MANIFEST);
        go_to(&program, stop, renames_to(&manifest))?.context("no manifest")?;
        go_to(&program, program.run()?, syncs(&root))?.context("no sync of it")?;
        program.kill()?;

        let (program, mut stop) = world.start(SEAL, 2)?;
        while let Stop::At(_) = stop {
            world.check().await?;
            stop = program.run()?;
        }
        world.check().await
    }));
}

/// Two commands make the same delta, and the late one has nothing to name any more. It still writes
/// the watermark for a seal that was killed after it renamed the manifest, which has to be on disk
/// before. It catches a command that puts on disk what others have named only when it begins.
#[test]
#[ignore = "requires BITMAGNET_PARQUET_TEST_DATABASE_URL, a migrated database"]
fn a_late_delta_goes_on_from_a_seal_that_was_killed() {
    block_on(World::with_database(async |database| {
        let mut world = World::new(&database).await?;
        with_a_base(&mut world).await?;
        world.put(2, 2).await?;
        let root = world.root().to_owned();
        let draft = root.join("delta").join("draft-0");
        let (late, stop) = world.start(DELTA, 2)?;
        go_to(
            &late,
            stop,
            |op| matches!(op, Op::Sync(path) if path.starts_with(&draft)),
        )?
        .context("no delta")?;
        run(&world, DELTA, 2)?;

        let (seal, stop) = world.start(SEAL, 2)?;
        go_to(&seal, stop, renames_to(&root.join(tree::MANIFEST)))?.context("no manifest")?;
        go_to(&seal, seal.run()?, syncs(&root))?.context("no sync of it")?;
        seal.kill()?;

        let mut stop = late.run()?;
        while let Stop::At(_) = stop {
            world.check().await?;
            stop = late.run()?;
        }
        ensure!(
            matches!(stop, Stop::Ended(status) if status.success()),
            "{stop:?}"
        );
        world.check().await
    }));
}

/// The old segments stayed on top of the new base, and hid what was newer there.
#[test]
#[ignore = "requires BITMAGNET_PARQUET_TEST_DATABASE_URL, a migrated database"]
fn a_compaction_replaces_the_segments_too() {
    block_on(World::with_database(async |database| {
        let mut world = World::new(&database).await?;
        with_two_segments(&mut world).await?;
        world.put(1, 4).await?;
        world.delete(2, 5).await?;
        run(&world, COMPACT, 5)?;
        world.sync_everything()?;
        world.check().await?;
        // It said that the manifest did not fit the watermark, for ever.
        world.put(2, 6).await?;
        run(&world, SEAL, 6)?;
        world.check().await
    }));
}

/// Two in one second: the second wrote over the files of the first, which had a name.
#[test]
#[ignore = "requires BITMAGNET_PARQUET_TEST_DATABASE_URL, a migrated database"]
fn a_compaction_never_writes_to_files_that_have_a_name() {
    block_on(World::with_database(async |database| {
        let mut world = World::new(&database).await?;
        with_a_base(&mut world).await?;
        let base = tree::current(world.root(), tree::BASE)?.context("a base")?;
        let before = std::fs::metadata(base.join("fact.parquet"))?.modified()?;
        run(&world, COMPACT, 1)?;
        let after = std::fs::metadata(base.join("fact.parquet"))?.modified()?;
        ensure!(before == after, "it was written again, in place");
        world.check().await
    }));
}

/// Killed before the sync of the new name. The old base was deleted, and then a power cut
/// brought its name back.
#[test]
#[ignore = "requires BITMAGNET_PARQUET_TEST_DATABASE_URL, a migrated database"]
fn a_prune_deletes_nothing_that_a_power_cut_can_name_again() {
    block_on(World::with_database(async |database| {
        for arguments in [COMPACT, DELTA, FOLD, MERGE_BASE] {
            let mut world = World::new(&database).await?;
            with_two_segments(&mut world).await?;
            world.put(3, 4).await?;
            let is_name = |op: &Op| match op {
                Op::Rename(_, to) => tree::NAMES.iter().any(|name| to.ends_with(name)),
                _ => false,
            };
            let (program, stop) = world.start(arguments, 4)?;
            go_to(&program, stop, is_name)?.context("it names something")?;
            // The rename is done, and nothing after it.
            program.run()?;
            program.kill()?;
            world.age_the_segments()?;
            run(&world, PRUNE, 5)?;
            world
                .check()
                .await
                .with_context(|| format!("{arguments:?}"))?;
        }
        Ok(())
    }));
}

/// Only an age protected the files of a command that still ran.
#[test]
#[ignore = "requires BITMAGNET_PARQUET_TEST_DATABASE_URL, a migrated database"]
fn a_prune_leaves_the_files_of_a_running_command_alone() {
    block_on(World::with_database(async |database| {
        for arguments in [FOLD, MERGE_BASE, SEAL, COMPACT, DELTA] {
            let mut world = World::new(&database).await?;
            with_two_segments(&mut world).await?;
            world.put(3, 4).await?;
            // Its files are written, and it begins to sync or to name them.
            let has_a_draft = |op: &Op| match op {
                Op::Sync(path) => is_in_a_version(world.root(), path),
                _ => false,
            };
            let (program, stop) = world.start(arguments, 4)?;
            let stop = go_to(&program, stop, has_a_draft)?.context("it writes files")?;
            // As long as any clock says.
            world.age_the_segments()?;
            run(&world, PRUNE, 4)?;
            let ended = go_to(&program, stop, |_| false);
            ended.with_context(|| format!("{arguments:?} lost its files"))?;
            world
                .check()
                .await
                .with_context(|| format!("{arguments:?}"))?;
        }
        Ok(())
    }));
}

/// It took the base back, below the watermark. Everything is synced at each step here, so that only
/// the order can be wrong.
#[test]
#[ignore = "requires BITMAGNET_PARQUET_TEST_DATABASE_URL, a migrated database"]
fn an_older_compaction_does_not_replace_a_newer_one() {
    block_on(World::with_database(async |database| {
        let mut world = World::new(&database).await?;
        with_a_base(&mut world).await?;
        let (older, stop) = world.start(COMPACT, 1)?;
        let in_a_version = |op: &Op| match op {
            Op::Sync(path) => is_in_a_version(world.root(), path),
            _ => false,
        };
        let mut stop = go_to(&older, stop, in_a_version)?.context("it writes files")?;
        world.put(1, 2).await?;
        run(&world, COMPACT, 2)?;
        while matches!(stop, Stop::At(_)) {
            stop = older.run()?;
            world.sync_everything()?;
            world.check().await?;
        }
        Ok(())
    }));
}

/// The number in it was taken for 0: a delta then read every torrent, and said nothing.
#[test]
#[ignore = "requires BITMAGNET_PARQUET_TEST_DATABASE_URL, a migrated database"]
fn a_damaged_watermark_is_not_zero() {
    block_on(World::with_database(async |database| {
        let mut world = World::new(&database).await?;
        with_a_base(&mut world).await?;
        for damaged in ["", "17000", "\0\0\0\0\0\0\0\0\0\0", "soon"] {
            std::fs::write(world.root().join(tree::WATERMARK), damaged)?;
            run(&world, DELTA, 2)?;
            let watermark = tree::watermark(world.root())
                .with_context(|| format!("a delta went on from the watermark {damaged:?}"))?;
            ensure!(watermark == Some(time_of(1)));
        }
        world.check().await
    }));
}

/// It went on, and a merge would have made the loss permanent.
#[test]
#[ignore = "requires BITMAGNET_PARQUET_TEST_DATABASE_URL, a migrated database"]
fn a_damaged_file_stops_a_command_until_a_compaction() {
    block_on(World::with_database(async |database| {
        for file in ["fact.parquet", "tombstones.parquet", tree::MANIFEST] {
            let mut world = World::new(&database).await?;
            with_two_segments(&mut world).await?;
            world.put(1, 4).await?;
            let manifest = tree::manifest(world.root())?.context("a manifest")?;
            let base = tree::current(world.root(), tree::BASE)?.context("a base")?;
            let segment = format!("seg/v{}", manifest.segments[0].version);
            let damaged = match file {
                "fact.parquet" => base.join(file),
                "tombstones.parquet" => world.root().join(segment).join(file),
                _ => world.root().join(file),
            };
            let whole = std::fs::read(&damaged)?;
            std::fs::write(&damaged, &whole[..whole.len() / 2])?;
            for arguments in [DELTA, SEAL, FOLD, MERGE_BASE, PRUNE] {
                ensure!(
                    run(&world, arguments, 4).is_err(),
                    "{arguments:?} went on without {file}"
                );
            }
            run(&world, COMPACT, 4)?;
            world.check().await?;
            world.put(1, 5).await?;
            run(&world, SEAL, 5)?;
            world.check().await?;
            world.check_what_a_reader_sees().await?;
        }
        Ok(())
    }));
}

/// They had a name until the fold, and a server may still read them for a while. But the time was
/// counted from when they were written.
#[test]
#[ignore = "requires BITMAGNET_PARQUET_TEST_DATABASE_URL, a migrated database"]
fn a_prune_leaves_folded_segments_to_a_reader() {
    block_on(World::with_database(async |database| {
        for arguments in [FOLD, MERGE_BASE, COMPACT] {
            let mut world = World::new(&database).await?;
            with_two_segments(&mut world).await?;
            world.age_the_segments()?;
            let before = tree::manifest(world.root())?.context("a manifest")?;
            run(&world, arguments, 4)?;
            run(&world, &["prune"], 5)?;
            for segment in &before.segments {
                tree::segment(world.root(), segment)
                    .with_context(|| format!("{arguments:?}, and then a prune"))?;
            }
        }
        Ok(())
    }));
}

/// A delta that is older than a segment hid the newer rows of the segment.
#[test]
#[ignore = "requires BITMAGNET_PARQUET_TEST_DATABASE_URL, a migrated database"]
fn a_seal_is_seen_at_once() {
    block_on(World::with_database(async |database| {
        let mut world = World::new(&database).await?;
        with_a_base(&mut world).await?;
        world.put(1, 2).await?;
        run(&world, DELTA, 2)?;
        world.put(1, 3).await?;
        run(&world, SEAL, 3)?;
        world.check_what_a_reader_sees().await
    }));
}

/// Its ticks do the same as `delta`.
#[test]
#[ignore = "requires BITMAGNET_PARQUET_TEST_DATABASE_URL, a migrated database"]
fn a_follower_shows_the_changes() {
    block_on(World::with_database(async |database| {
        let mut world = World::new(&database).await?;
        with_a_base(&mut world).await?;
        world.put(2, 2).await?;
        world.delete(1, 3).await?;
        let follow = ["follow", "--deleted-source", "audit"];
        let twice = ["--interval-secs", "1", "--max-ticks", "2"];
        run(&world, &[follow.as_slice(), &twice].concat(), 3)?;
        world.check().await?;
        world.check_what_a_reader_sees().await?;
        let mark = std::fs::read_to_string(world.root().join("delta_mark"))?;
        ensure!(
            mark.trim() == time_of(3).to_string(),
            "it shows up to {mark}"
        );
        Ok(())
    }));
}

/// The exit status of a command that nobody disturbs.
fn ends(world: &World, arguments: &[&str], now: i64) -> Result<std::process::ExitStatus> {
    let (program, mut stop) = world.start(arguments, now)?;
    loop {
        match stop {
            Stop::Ended(status) => return Ok(status),
            Stop::At(_) => stop = program.run()?,
            Stop::Locked => anyhow::bail!("somebody else has a lock"),
        }
    }
}

/// `merge-base --dsn` logged that PostgreSQL had refused the prune, and ended well. The next run had
/// nothing to merge, and did not even try.
#[test]
#[ignore = "requires BITMAGNET_PARQUET_TEST_DATABASE_URL, a migrated database"]
fn a_prune_without_its_right_fails_until_somebody_grants_it() {
    block_on(World::with_database(async |database| {
        let mut world = World::new(&database).await?;
        with_two_segments(&mut world).await?;
        world.delete(2, 4).await?;
        run(&world, SEAL, 4)?;

        let role = format!("bitmagnet_parquet_pruner_{}", std::process::id());
        let admin = sqlx::PgPool::connect_with(database.clone()).await?;
        let sql = async |sql: &str| {
            let sql = sqlx::AssertSqlSafe(sql.replace("ROLE_NAME", &role));
            sqlx::raw_sql(sql).execute(&admin).await
        };
        let recorded = async || {
            sqlx::query_scalar::<_, i64>("SELECT count(*) FROM deleted_torrents")
                .fetch_one(&admin)
                .await
        };
        sql("CREATE ROLE ROLE_NAME LOGIN PASSWORD 'pruner'").await?;
        sql("GRANT SELECT, DELETE ON deleted_torrents TO ROLE_NAME").await?;
        let url = database.username(&role).password("pruner").to_url_lossy();
        let merge = [
            "merge-base",
            "--prune-margin-secs",
            "0",
            "--dsn",
            url.as_str(),
        ];

        let status = ends(&world, &merge, 5)?;
        ensure!(!status.success(), "it went on without its right");
        let manifest = tree::manifest(world.root())?.context("no manifest")?;
        ensure!(manifest.segments.is_empty(), "nothing was merged");
        world.check().await?;
        let status = ends(&world, &merge, 5)?;
        ensure!(!status.success(), "with nothing to merge, it did not prune");
        ensure!(recorded().await? == 1, "it pruned without its right");

        sql("GRANT UPDATE (deleted_at) ON deleted_torrents TO ROLE_NAME").await?;
        let status = ends(&world, &merge, 5)?;
        ensure!(status.success(), "it ended with {status}");
        ensure!(recorded().await? == 0, "the deletion is still on record");
        sql("DROP OWNED BY ROLE_NAME; DROP ROLE ROLE_NAME").await?;
        world.check().await
    }));
}

/// The helpers themselves: a tree without a base has nothing to lose.
#[test]
#[ignore = "requires BITMAGNET_PARQUET_TEST_DATABASE_URL, a migrated database"]
fn a_first_compaction_can_be_cut_at_any_point() {
    block_on(World::with_database(async |database| {
        let mut world = World::new(&database).await?;
        world.put(1, 1).await?;
        let (program, mut stop) = world.start(COMPACT, 1)?;
        while matches!(stop, Stop::At(_)) {
            world.check().await?;
            stop = program.run()?;
        }
        drop(program);
        world.cut_power(&BTreeSet::new(), Contents::CutShort)?;
        run(&world, COMPACT, 1)?;
        world.check().await
    }));
}
