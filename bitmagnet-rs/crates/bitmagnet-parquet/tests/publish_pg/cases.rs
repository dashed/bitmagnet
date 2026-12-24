use std::collections::BTreeSet;
use std::future::Future;

use anyhow::Result;

use super::disk::Contents;
use super::traced::{Op, Stop};
use super::tree;
use super::world::World;

fn block_on<T>(work: impl Future<Output = Result<T>>) -> T {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("a runtime");
    runtime.block_on(work).expect("the test ran")
}

/// Runs a command to its end, and returns whether it succeeded and what it did.
fn run(world: &World, arguments: &[&str], now: i64) -> Result<(bool, Vec<Op>)> {
    let (program, mut stop) = world.start(arguments, now)?;
    let mut ops = Vec::new();
    loop {
        match stop {
            Stop::At(op) => ops.push(op),
            Stop::Locked => anyhow::bail!("nobody else has the lock"),
            Stop::Ended(status) => return Ok((status.success(), ops)),
        }
        stop = program.run()?;
    }
}

const SEAL: [&str; 5] = ["seal", "--deleted-source", "audit", "--min-torrents", "0"];

#[test]
#[ignore = "requires BITMAGNET_PARQUET_TEST_DATABASE_URL, a migrated database"]
fn reproduce() {
    block_on(World::with_database(async |database| {
        let mut world = World::new(&database).await?;
        world.put(1, 1).await?;
        for (arguments, now) in [(&["compact"][..], 1), (&SEAL[..], 2)] {
            if now == 2 {
                world.put(2, 2).await?;
            }
            let (ok, ops) = run(&world, arguments, now)?;
            println!("{arguments:?}: ok={ok}");
            for op in &ops {
                println!("  {op:?}");
            }
            println!("live: {:?}", look(world.root()));
            println!("pending: {:?}", world.pending()?);
            let left = world.left(&BTreeSet::new(), Contents::Empty)?;
            println!("after a power cut: {:?}", look(left.path()));
        }
        world.cut_power(&BTreeSet::new(), Contents::Empty)?;
        Ok(())
    }));
}

fn look(root: &std::path::Path) -> Vec<String> {
    let mut lines = Vec::new();
    for (name, lists) in [(tree::BASE, false), (tree::DELTA, true)] {
        let dir = tree::current(root, name);
        let read = dir.and_then(|dir| dir.map(|dir| tree::layer(&dir, lists)).transpose());
        lines.push(format!("{name} {read:?}"));
    }
    match tree::manifest(root) {
        Ok(Some(manifest)) => {
            for segment in &manifest.segments {
                lines.push(format!("{segment:?} {:?}", tree::segment(root, segment)));
            }
        }
        other => lines.push(format!("manifest {other:?}")),
    }
    lines.push(format!("watermark {:?}", tree::watermark(root)));
    lines
}
