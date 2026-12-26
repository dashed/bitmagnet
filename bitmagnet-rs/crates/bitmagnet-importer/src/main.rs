//! `bitmagnet-import` — loads torrents from outside.

use std::fmt::Display;
use std::fs::File;
use std::io::{self, BufWriter, Read, Write};
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{bail, Context as _, Result};
use bitmagnet_db::DbConfig;
use bitmagnet_import_lines::{Cutter, Line};
use bitmagnet_importer::{import, Record, Settings, Verdict, LONGEST_LINE};
use bitmagnet_program::{run_command, Stop, StopLimit};
use clap::{Parser, Subcommand};
use futures::stream;
use tokio::sync::mpsc;

/// So much is read at once.
const PIECE: usize = 64 * 1024;
/// A signal ends an import within this time. The group that it has can still be saved in most of it.
const STOPS_WITHIN: StopLimit = StopLimit::Whole(Duration::from_secs(20));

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
    /// Save the torrents, and name every line that is not saved.
    ///
    /// The database is the one of the variables BITMAGNET_POSTGRES_*. The last line of the output is
    /// `import complete`, or it says from which line to go on. It ends with 0 if all lines are saved,
    /// and with 3 if not. To import a file again does no harm.
    ///
    /// Whoever imports a file wants its torrents. So one that was deleted comes back, also if it was
    /// blocked.
    Save {
        /// The lines, each a JSON object with one torrent. `-` is the standard input.
        file: PathBuf,
        /// Pass over the lines before this one.
        #[arg(long, value_name = "N", default_value_t = 1, value_parser = clap::value_parser!(u64).range(1..))]
        from_line: u64,
        /// A name for this import, for the rows that it writes. Without one it is the time.
        #[arg(long)]
        id: Option<String>,
        /// Name so many refused lines, and only count the others.
        #[arg(long, value_name = "LINES", default_value_t = Settings::NAMES)]
        names: u64,
        /// End if so many lines are refused before the first good one.
        #[arg(long, value_name = "LINES", default_value_t = Settings::GIVES_UP_AFTER)]
        gives_up_after: u64,
    },
}

/// Not every line is saved, or can be. clap ends with 2 for wrong arguments, and an error with 1.
const INCOMPLETE: u8 = 3;

fn main() -> Result<ExitCode> {
    let is_complete = match Args::parse().command {
        Command::Check { file } => {
            let mut to = BufWriter::new(io::stdout().lock());
            let checked = check(open(&file)?, &mut to)?;
            to.flush().context("could not write")?;
            checked.refused == 0
        }
        Command::Save {
            file,
            from_line,
            id,
            names,
            gives_up_after,
        } => {
            tracing_subscriber::fmt().with_writer(io::stderr).init();
            let settings = Settings {
                from_line,
                names,
                gives_up_after,
                ..Settings::new(id.unwrap_or_else(now))
            };
            let from = open(&file)?;
            let verdict = run_command(STOPS_WITHIN, |stop| save(from, settings, stop))?;
            say(verdict);
            verdict.is_complete()
        }
    };
    Ok(if is_complete {
        ExitCode::SUCCESS
    } else {
        ExitCode::from(INCOMPLETE)
    })
}

fn open(file: &Path) -> Result<Box<dyn Read + Send>> {
    if file.as_os_str() == "-" {
        return Ok(Box::new(io::stdin()));
    }
    let opened = File::open(file).with_context(|| format!("could not open {}", file.display()))?;
    Ok(Box::new(opened))
}

/// The seconds since 1970.
fn now() -> String {
    let since = SystemTime::now().duration_since(UNIX_EPOCH);
    since.unwrap_or_default().as_secs().to_string()
}

async fn save(from: Box<dyn Read + Send>, settings: Settings, stop: Stop) -> Result<Verdict> {
    let database = DbConfig::from_compatible_env()?;
    let pool = tokio::select! {
        biased;
        () = stop.asked() => bail!("stopped before the database answered, so nothing is saved"),
        pool = bitmagnet_db::connect(&database) => pool?,
    };
    let (to, mut pieces) = mpsc::channel(1);
    // Nothing waits for this thread. It may read from a terminal that says nothing any more.
    std::thread::spawn(move || read(from, &to));
    let pieces = stream::poll_fn(move |context| pieces.poll_recv(context));
    let (asked, time_is_up) = (stop.asked(), stop.time_is_up());
    let say = |line: String| say(line);
    Ok(import(pieces, asked, time_is_up, settings, &pool, say).await)
}

/// If nobody reads the output any more, the import goes on, and only its exit code says how it ended.
fn say(line: impl Display) {
    let _ = writeln!(io::stdout(), "{line}");
}

/// Sends what it reads, up to the end or the first error.
fn read(mut from: impl Read, to: &mpsc::Sender<io::Result<Vec<u8>>>) {
    loop {
        let mut piece = vec![0; PIECE];
        let read = match from.read(&mut piece) {
            Ok(0) => return,
            Ok(read) => {
                piece.truncate(read);
                Ok(piece)
            }
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) => Err(error),
        };
        let is_over = read.is_err();
        if to.blocking_send(read).is_err() || is_over {
            return;
        }
    }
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
    let mut buffer = vec![0; PIECE];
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
