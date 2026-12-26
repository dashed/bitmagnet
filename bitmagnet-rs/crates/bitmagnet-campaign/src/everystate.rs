//! Whether an Everystate model allows a recorded run.

use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicUsize, Ordering};

use serde_json::Value;

use crate::Refusal;

/// A model for one recorded run.
pub struct Model<'a> {
    /// The run is kept in a folder with this name if the model refuses it.
    pub name: &'a str,
    /// The module to check. It can be one of the `files`.
    pub module: PathBuf,
    /// The constants, which can depend on the run.
    pub config: String,
    /// Modules that are written beside the run.
    pub files: Vec<(&'a str, String)>,
    /// How many steps between two lines the run does not show.
    pub hidden: u32,
}

impl Model<'_> {
    /// Each line of `run` has an `action`, but for the first.
    pub fn allows(&self, run: &[Value]) -> Result<(), Refusal> {
        static RUNS: AtomicUsize = AtomicUsize::new(0);
        let process = format!("bitmagnet-{}-{}", self.name, std::process::id());
        let number = RUNS.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(process).join(number.to_string());
        std::fs::create_dir_all(&dir).expect("create the run's folder");
        let write = |name: &str, text: &str| {
            let path = dir.join(name);
            std::fs::write(&path, text).expect("write the run's files");
            path
        };
        for (name, text) in &self.files {
            write(name, text);
        }
        let lines: String = run.iter().map(|line| format!("{line}\n")).collect();
        let binary = std::env::var_os("EVERYSTATE").unwrap_or_else(|| "everystate".into());
        let output = Command::new(&binary)
            .args(["conform", "-hidden", &self.hidden.to_string(), "-config"])
            .arg(write("run.cfg", &self.config))
            .arg("-trace")
            .arg(write("run.jsonl", &lines))
            .arg(dir.join(&self.module))
            .output()
            .unwrap_or_else(|error| {
                panic!(
                    "run {binary:?}: {error}. Install it with `npm install -g everystate@0.4.6`."
                )
            });
        let said = String::from_utf8_lossy(&output.stdout);
        match output.status.code() {
            Some(0) => {
                std::fs::remove_dir_all(&dir).expect("remove the run");
                Ok(())
            }
            // Refused by the model, or a rule broken on the way.
            Some(code @ (12 | 13 | 20)) => {
                let shown = format!("{said}\nthe run: {}", dir.display());
                Err(Refusal::new(reason(code, &said, run), shown))
            }
            code => panic!(
                "everystate gave no verdict ({code:?}): {said}{}",
                String::from_utf8_lossy(&output.stderr)
            ),
        }
    }
}

/// The step that the model refuses, or else how Everystate ended.
fn reason(code: i32, said: &str, run: &[Value]) -> String {
    let lines = said.split("line ").skip(1);
    let refused = lines.filter_map(|rest| {
        let (number, rest) = rest.split_once(' ')?;
        let number: usize = number.parse().ok()?;
        let line = run.get(number.checked_sub(1)?)?;
        rest.starts_with("(observation")
            .then(|| line["action"].as_str().unwrap_or("the start"))
    });
    match refused.last() {
        Some(action) => format!("the model refuses {action}"),
        None => format!("Everystate ends with {code}"),
    }
}

/// The text of a module, for [`Model::files`].
pub fn module(path: &Path) -> String {
    std::fs::read_to_string(path).unwrap_or_else(|error| panic!("{}: {error}", path.display()))
}
