//! `bitmagnet-import` — loads torrents from outside.

use std::fs::File;
use std::io::{self, BufWriter, Read, Write};
use std::path::PathBuf;
use std::process::ExitCode;

use anyhow::{Context as _, Result};
use bitmagnet_import_lines::{Cutter, Line};
use bitmagnet_importer::{Record, LONGEST_LINE};
use clap::{Parser, Subcommand};

/// Loads torrents from outside, such as the dump of another tracker.
#[derive(Debug, Parser)]
#[command(name = "bitmagnet-import")]
struct Args {
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Name every line that an import would refuse, with the reason, and save nothing.
    ///
    /// This needs no database. It ends with 0 if all lines can be saved, and with 3 if not.
    Check {
        /// The lines, each a JSON object with one torrent. `-` is the standard input.
        file: PathBuf,
    },
}

/// Not every line can be saved. clap ends with 2 for wrong arguments, and an error with 1.
const INCOMPLETE: u8 = 3;

fn main() -> Result<ExitCode> {
    let Command::Check { file } = Args::parse().command;
    let from: Box<dyn Read> = if file.as_os_str() == "-" {
        Box::new(io::stdin().lock())
    } else {
        let name = file.display().to_string();
        Box::new(File::open(file).with_context(|| format!("could not open {name}"))?)
    };
    let mut to = BufWriter::new(io::stdout().lock());
    let checked = check(from, &mut to)?;
    to.flush().context("could not write")?;
    Ok(if checked.refused == 0 {
        ExitCode::SUCCESS
    } else {
        ExitCode::from(INCOMPLETE)
    })
}

/// How many lines can be saved, and how many can't. The empty ones are not in here.
#[derive(Default)]
struct Checked {
    good: u64,
    refused: u64,
}

/// Reads all lines, and writes what is wrong with them.
fn check(mut from: impl Read, to: &mut impl Write) -> Result<Checked> {
    let mut cutter = Cutter::new(LONGEST_LINE);
    let mut checked = Checked::default();
    let mut number = 0;
    let mut take = |line: Line| {
        number += 1;
        match Record::read(&line) {
            Ok(None) => {}
            Ok(Some(record)) => {
                checked.good += 1;
                if record.lost_hints {
                    let why = "its hints are left out, as it has no `contentType`";
                    writeln!(to, "line {number}: {why}")?;
                }
            }
            Err(refusal) => {
                checked.refused += 1;
                writeln!(to, "line {number} refused: {refusal}")?;
            }
        }
        io::Result::Ok(())
    };
    let mut buffer = vec![0; 64 * 1024];
    loop {
        let read = match from.read(&mut buffer) {
            Ok(0) => break,
            Ok(read) => read,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(error).context("could not read"),
        };
        for byte in &buffer[..read] {
            if let Some(line) = cutter.push(*byte) {
                take(line).context("could not write")?;
            }
        }
    }
    if let Some(line) = cutter.end() {
        take(line).context("could not write")?;
    }
    let Checked { good, refused } = checked;
    writeln!(to, "{good} lines can be saved, {refused} refused").context("could not write")?;
    Ok(Checked { good, refused })
}
