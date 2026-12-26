//! Takes the steps that `spock test` picks from `docs/dev/rust-rewrite/spec/import_saves.spock`, with
//! two real importers. `drive-import-saves.sh` starts it.
//!
//! After each step it reads from PostgreSQL what is saved, which torrents have a job, and what the open
//! transactions have written. Which lines are refused or unknown, and the last word, comes from what the
//! importers say. The driver knows itself which lines it has sent, and which faults it has made.

use std::collections::{BTreeMap, BTreeSet};
use std::io::{self, BufRead as _, Write as _};
use std::time::Duration;

use anyhow::{bail, ensure, Context as _, Result};
use bitmagnet_importer::{Settings, Verdict};
use serde_json::{json, Value};

use super::commit_proxy::Fate;
use super::database::{Database, REFUSED};
use super::importer::{Importer, Stop};

const DRIVE: &str = "SPOCK_DRIVE_IMPORT_SAVES";
const REPLIES: &str = "SPOCK_DRIVE_REPLIES";

const IMPORTERS: [&str; 2] = ["one", "two"];
/// The model's torrents. The last byte of a hash is the place in this list.
const TORRENTS: [&str; 2] = ["a", "b"];

/// What a test in the spec passes: `lines=N faults=N [client-leaves] [bug]`.
struct Bounds {
    /// The importer has none, so the driver refuses what goes past them.
    lines: usize,
    faults: u64,
    client_leaves: bool,
    bug: Option<String>,
}

impl Bounds {
    fn read(settings: &str) -> Result<Self> {
        let (mut lines, mut faults, mut bug) = (None, None, None);
        let mut client_leaves = false;
        for setting in settings.split_whitespace() {
            match setting.split_once('=') {
                Some(("lines", most)) => lines = Some(most.parse()?),
                Some(("faults", most)) => faults = Some(most.parse()?),
                Some(_) => bail!("unknown setting {setting}"),
                None if setting == "client-leaves" => client_leaves = true,
                None => bug = Some(setting.to_owned()),
            }
        }
        Ok(Self {
            lines: lines.context("lines=N not given")?,
            faults: faults.context("faults=N not given")?,
            client_leaves,
            bug,
        })
    }
}

struct Driven {
    importer: Importer,
    stop: Stop,
    /// The lines that it got, as spock writes them.
    file: Vec<Value>,
    stream: &'static str,
}

struct Drive {
    bounds: Bounds,
    database: Database,
    importers: BTreeMap<&'static str, Driven>,
    faults: u64,
}

/// Works in a copy of the database, so that others can use the original.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "started by docs/dev/rust-rewrite/spec/drive-import-saves.sh"]
async fn drive() {
    let Ok(settings) = std::env::var(DRIVE) else {
        println!("{DRIVE} is not set, run by spock test");
        return;
    };
    let replies = std::env::var_os(REPLIES).expect("the way back to spock");
    let mut replies = std::fs::OpenOptions::new()
        .write(true)
        .open(replies)
        .expect("open the way back to spock");
    let bounds = Bounds::read(&settings).expect("the settings");
    let mut drive = Drive::start(bounds).await.expect("start the driver");
    for line in io::stdin().lock().lines() {
        let request: Value = serde_json::from_str(&line.expect("a request")).expect("JSON");
        let taken = match request["op"].as_str() {
            Some("quit") => break,
            Some("reset") => {
                drive.reset().await;
                Ok(true)
            }
            Some("step") => drive.step(&request).await,
            _ => panic!("unknown request {request}"),
        };
        let reply = match taken {
            Ok(took) => (drive.state().await).map(
                |state| json!({ "outcome": if took { "took" } else { "refused" }, "state": state }),
            ),
            Err(error) => Err(error),
        };
        let reply = reply.unwrap_or_else(|error| json!({ "error": format!("{error:#}") }));
        writeln!(replies, "{reply}").expect("answer spock");
    }
    drive.kill().await;
    drive.database.drop().await;
}

impl Drive {
    async fn start(bounds: Bounds) -> Result<Self> {
        let database = Database::copy("drive").await;
        match bounds.bug.as_deref() {
            None | Some("takes-silence-for-success" | "takes-success-for-silence") => {}
            Some("refuses-everything") => database.refuse_everything().await,
            Some(other) => bail!("unknown bug {other:?}"),
        }
        Ok(Self {
            bounds,
            database,
            importers: BTreeMap::new(),
            faults: 0,
        })
    }

    async fn kill(&mut self) {
        // One that has an open transaction goes first: the other may wait for it.
        let (open, others): (Vec<_>, Vec<_>) = std::mem::take(&mut self.importers)
            .into_values()
            .partition(|driven| driven.stop == Stop::Commits);
        for driven in open.into_iter().chain(others) {
            driven.importer.kill(&self.database).await;
        }
    }

    async fn reset(&mut self) {
        self.kill().await;
        self.database.empty().await;
        self.faults = 0;
        for name in IMPORTERS {
            let settings = Settings {
                group: 2,
                // The driver has no step for it.
                pause: Duration::from_secs(3_600),
                ..Settings::new(name.to_owned())
            };
            let driven = Driven {
                importer: Importer::start(&self.database, settings).await,
                stop: Stop::Reads,
                file: Vec::new(),
                stream: "Goes",
            };
            self.importers.insert(name, driven);
            self.go_on(name).await;
        }
    }

    async fn go_on(&mut self, name: &str) {
        let driven = self.importers.get_mut(name).expect("an importer");
        driven.stop = driven.importer.go_on(&self.database).await;
    }

    /// Takes spock's step. `false` if that isn't possible now.
    async fn step(&mut self, request: &Value) -> Result<bool> {
        let args = &request["args"];
        let action = request["action"].as_str().unwrap_or_default();
        let action = action.rsplit("::").next().unwrap_or_default();
        if action == "work" {
            return self.work().await;
        }
        let name = (IMPORTERS.into_iter())
            .find(|name| args[0] == **name)
            .context("an importer")?;
        let driven = self.importers.get_mut(name).expect("an importer");
        let reads = driven.stop == Stop::Reads && driven.stream == "Goes";
        match action {
            "read" => {
                if !reads || driven.file.len() >= self.bounds.lines {
                    return Ok(false);
                }
                driven.file.push(args[1].clone());
                let mut line = line(name, &args[1])?;
                line.push(b'\n');
                driven.importer.send(Ok(line));
            }
            "end" | "stop" | "breaks" if !reads => return Ok(false),
            "end" => {
                driven.stream = "Over";
                driven.importer.end();
            }
            "stop" => {
                driven.stream = "Cut";
                driven.importer.stop();
            }
            "breaks" => {
                driven.stream = "Cut";
                // Without its end this would be a good line.
                let whole = json!({ "Good": { "torrent": "a", "hint": "None" } });
                driven.importer.send(Ok(line(name, &whole)?));
                if self.bounds.client_leaves {
                    // Let the importer take the partial line before the client goes away.
                    ensure!(
                        driven.importer.go_on(&self.database).await == Stop::Reads,
                        "waiting for the rest of the line"
                    );
                    driven.importer.leave();
                } else {
                    let error = io::Error::from(io::ErrorKind::ConnectionReset);
                    driven.importer.send(Err(error));
                }
            }
            "commit" => return self.commit(name, Fate::Acknowledged).await,
            "commit_fails" => return self.commit(name, Fate::RolledBack).await,
            "commit_goes_unheard" => return self.commit(name, Fate::ReplyLost).await,
            other => bail!("the driver has no step {other}"),
        }
        self.go_on(name).await;
        Ok(true)
    }

    async fn commit(&mut self, name: &'static str, fate: Fate) -> Result<bool> {
        let driven = self.importers.get_mut(name).expect("an importer");
        let is_fault = fate != Fate::Acknowledged;
        if driven.stop != Stop::Commits || (is_fault && self.faults >= self.bounds.faults) {
            return Ok(false);
        }
        self.faults += u64::from(is_fault);
        let fate = match (self.bounds.bug.as_deref(), fate) {
            (Some("takes-silence-for-success"), Fate::RolledBack) => Fate::FalselyAcknowledged,
            (Some("takes-silence-for-success"), _) => Fate::Acknowledged,
            (Some("takes-success-for-silence"), Fate::Acknowledged) => Fate::ReplyLost,
            (_, fate) => fate,
        };
        driven.importer.commit(&self.database, fate).await;
        // Whoever waited has the locks now. This one begins its next transaction after that.
        for other in IMPORTERS {
            if other != name && self.importers[other].stop == Stop::Waits {
                self.go_on(other).await;
            }
        }
        self.go_on(name).await;
        Ok(true)
    }

    /// Stands in for a worker that does all jobs.
    async fn work(&mut self) -> Result<bool> {
        let is_open = (self.importers.values()).any(|driven| driven.stop == Stop::Commits);
        if is_open || self.database.saved().await.asked.is_empty() {
            return Ok(false);
        }
        self.database.run("DELETE FROM queue_jobs").await;
        Ok(true)
    }

    async fn state(&self) -> Result<Value> {
        let saved = self.database.saved().await;
        let mut hints = Vec::new();
        for (index, torrent) in (0..).zip(TORRENTS) {
            let hint = match saved.hints.get(&index) {
                None => json!("None"),
                Some(Some(title)) => some(json!(title)),
                Some(None) => bail!("{torrent} has a hint without a title"),
            };
            hints.push(json!([torrent, hint]));
        }
        let of_each = |what: &dyn Fn(&Driven) -> Result<Value>| {
            (self.importers.iter())
                .map(|(name, driven)| Ok(json!([name, what(driven)?])))
                .collect::<Result<Vec<_>>>()
        };
        let mut phases = Vec::new();
        for (name, driven) in &self.importers {
            let phase = match driven.stop {
                Stop::Reads => json!("Reads"),
                Stop::Waits => json!("Waits"),
                Stop::Commits => {
                    let written = self.database.written_by(&driven.importer.name).await;
                    json!({ "Commits": { "torrents": torrents(&written)? } })
                }
                Stop::Ended(verdict) => json!({ "Ended": { "verdict": as_model(verdict) } }),
            };
            phases.push(json!([name, phase]));
        }
        let links = (saved.links.iter())
            .map(|(source, index)| Ok(json!([source, torrent(*index)?])))
            .collect::<Result<Vec<_>>>()?;
        Ok(json!({
            "file": of_each(&|driven| Ok(json!(driven.file)))?,
            "stream": of_each(&|driven| Ok(json!(driven.stream)))?,
            "phase": phases,
            "refused": of_each(&|driven| Ok(json!(named(&driven.importer.said())?.0)))?,
            "unknown": of_each(&|driven| Ok(json!(named(&driven.importer.said())?.1)))?,
            "links": links,
            "hint": hints,
            "asked": torrents(&saved.asked)?,
            "faults": self.faults,
        }))
    }
}

/// How spock writes `Some(value)`. `None` is a text.
fn some(value: Value) -> Value {
    json!({ "Some": value })
}

fn as_model(verdict: Verdict) -> Value {
    json!({
        "saved": verdict.saved,
        "refused": verdict.refused,
        "unknown": verdict.unknown,
        "goes_on_from": verdict.goes_on_from.map_or(json!("None"), |line| some(json!(line))),
    })
}

fn torrent(index: i32) -> Result<&'static str> {
    let index = usize::try_from(index)?;
    TORRENTS
        .get(index)
        .copied()
        .context("a torrent of the model")
}

fn torrents(indexes: &BTreeSet<i32>) -> Result<BTreeSet<&'static str>> {
    indexes.iter().map(|index| torrent(*index)).collect()
}

/// The bytes that stand for a line of the model, without a newline.
fn line(source: &str, line: &Value) -> Result<Vec<u8>> {
    let kind = |name: &str| line.get(name).map(|fields| fields.get("torrent"));
    let (torrent, title) = if line == "Empty" {
        return Ok(Vec::new());
    } else if line == "Unreadable" {
        return Ok(br#"{"infoHash":"#.to_vec());
    } else if let Some(torrent) = kind("Good") {
        let hint = &line["Good"]["hint"];
        (torrent, hint.get("Some").and_then(Value::as_str))
    } else if let Some(torrent) = kind("Bad") {
        (torrent, Some(REFUSED))
    } else {
        bail!("no line of the model: {line}");
    };
    let index = TORRENTS
        .iter()
        .position(|name| torrent == Some(&json!(name)));
    let index = index.context("a torrent of the model")?;
    let mut fields = json!({
        // One of zeros would be none.
        "infoHash": format!("01{index:038x}"),
        "name": format!("torrent {index}"),
        "size": 1,
        "source": source,
    });
    if let Some(title) = title {
        fields["contentType"] = json!("movie");
        fields["title"] = json!(title);
    }
    Ok(fields.to_string().into_bytes())
}

/// The lines that an importer has called refused, and those that it has called unknown.
fn named(said: &[String]) -> Result<(BTreeSet<u64>, BTreeSet<u64>)> {
    let (mut refused, mut unknown) = (BTreeSet::new(), BTreeSet::new());
    for says in said {
        if let Some((line, _)) = says.split_once(" refused: ") {
            let line = line.strip_prefix("line ").context("which line?")?;
            ensure!(refused.insert(line.parse()?), "refused twice: {says}");
        } else if let Some(lines) = says.strip_prefix("unknown whether saved: line") {
            for run in lines.trim_start_matches('s').trim_start().split(", ") {
                let (first, last) = run.split_once(" to ").unwrap_or((run, run));
                for line in first.parse()?..=last.parse()? {
                    ensure!(unknown.insert(line), "unknown twice: {says}");
                }
            }
        } else {
            ensure!(says.starts_with("could not read: "), "what is that? {says}");
        }
    }
    Ok((refused, unknown))
}
