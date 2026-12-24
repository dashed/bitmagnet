//! Takes the steps that `spock test` picks from
//! `docs/dev/rust-rewrite/spec/parquet_publish.spock` with the real `bitmagnet-parquet`.
//! `docs/dev/rust-rewrite/spec/drive-parquet-publish.sh` starts it.
//!
//! What is real: the program, unmodified and in a process of its own for each command; the
//! files; the locks between two commands; and PostgreSQL, whose trigger records the deletions.
//! The driver stops a command before each sync, rename and deletion, with `ptrace`. It makes one
//! fail, or kills the command there.
//! What stands in: the driver sets the clock and the time of each change. A power cut is a new
//! directory, which has what a [`disk::Disk`] says is left. That file says what it cannot show.
//!
//! Every reply is read back from the files, by code of the test ([`tree`]). The driver counts
//! only the changes, the commands and the failures that it caused.
#![cfg_attr(not(all(target_os = "linux", target_arch = "x86_64")), allow(unused))]
// Tests write files as they like, and support/ is shared: each program uses a part of it.
#![allow(clippy::disallowed_methods, dead_code)]

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
#[path = "support/disk.rs"]
mod disk;
#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
#[path = "support/traced.rs"]
mod traced;
#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
#[path = "support/tree.rs"]
mod tree;
#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
#[path = "support/world.rs"]
mod world;

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
#[path = "support/drive.rs"]
mod drive;

fn main() -> anyhow::Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    // `cargo test` runs this too. Only spock passes such an argument.
    if args.first().is_none_or(|first| first != "drive") {
        println!("run by spock test, see docs/dev/rust-rewrite/spec/drive-parquet-publish.sh");
        return Ok(());
    }
    #[cfg(all(target_os = "linux", target_arch = "x86_64"))]
    return drive::main(&args[1..]);
    #[cfg(not(all(target_os = "linux", target_arch = "x86_64")))]
    anyhow::bail!("the driver needs Linux on x86_64")
}
