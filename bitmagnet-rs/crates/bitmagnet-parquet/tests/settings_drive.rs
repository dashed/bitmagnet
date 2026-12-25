//! Takes the steps that `spock test` picks from
//! `docs/dev/rust-rewrite/spec/program_settings.spock` with the real program.
//! `drive-parquet-settings.sh` starts it. Without spock there is nothing to do here.

use std::collections::BTreeMap;
use std::ffi::OsString;
use std::io::{BufRead as _, Write as _};
use std::os::unix::ffi::OsStringExt as _;
use std::process::Command;

use serde_json::{json, Value};

/// What a bad value says, and no message may.
const SECRET: &str = "hunter2-and-more";

struct Setting {
    name: &'static str,
    flag: &'static str,
    variable: &'static str,
    good: &'static str,
}

const SETTINGS: [Setting; 2] = [
    Setting {
        name: "Memory",
        flag: "--sort-memory",
        variable: "BITMAGNET_SORT_MEMORY",
        good: "1GB",
    },
    Setting {
        name: "Threads",
        flag: "--sort-threads",
        variable: "BITMAGNET_SORT_THREADS",
        good: "2",
    },
];

fn setting(name: &str) -> &'static Setting {
    let found = SETTINGS.iter().find(|setting| setting.name == name);
    found.expect("a setting of the model")
}

/// `None` if it isn't set.
fn text_of(value: &str, setting: &Setting) -> Option<OsString> {
    Some(match value {
        "Unset" => return None,
        "Empty" => OsString::new(),
        "Good" => setting.good.into(),
        "Bad" => SECRET.into(),
        "NotText" => OsString::from_vec(vec![b'1', 0xff]),
        other => panic!("{other} is no value of the model"),
    })
}

struct Program {
    /// Without a generation, so there is nothing to fold.
    root: tempfile::TempDir,
    bug: Option<String>,
    variables: BTreeMap<&'static str, String>,
    flags: BTreeMap<&'static str, String>,
    outcome: Value,
}

impl Program {
    fn new(bug: Option<String>) -> Self {
        let unset = || {
            let names = SETTINGS.iter().map(|setting| setting.name);
            names.map(|name| (name, "Unset".to_owned())).collect()
        };
        Self {
            root: tempfile::tempdir().unwrap(),
            bug,
            variables: unset(),
            flags: unset(),
            outcome: json!("NotStarted"),
        }
    }

    fn step(&mut self, action: &str, args: &[Value]) -> bool {
        let text = |at: usize| args[at].as_str().expect("a name");
        match action {
            "set_variable" => {
                let name = setting(text(0)).name;
                self.variables.insert(name, text(1).to_owned());
                self.outcome = json!("NotStarted");
            }
            "set_flag" => {
                let name = setting(text(0)).name;
                self.flags.insert(name, text(1).to_owned());
                self.outcome = json!("NotStarted");
            }
            "start" => self.outcome = self.start(),
            other => panic!("{other} is no action"),
        }
        true
    }

    fn start(&self) -> Value {
        let mut command = Command::new(env!("CARGO_BIN_EXE_bitmagnet-parquet"));
        command.env_clear().arg("--root").arg(self.root.path());
        for setting in &SETTINGS {
            if let Some(value) = text_of(&self.variables[setting.name], setting) {
                command.env(setting.variable, value);
            }
            if let Some(value) = text_of(&self.flags[setting.name], setting) {
                let mut flag = OsString::from(format!("{}=", setting.flag));
                flag.push(value);
                command.arg(flag);
            }
        }
        let ended = command.args(["fold", "--tier", "0"]).output().unwrap();
        let said = [ended.stdout, ended.stderr].concat();
        let said = String::from_utf8_lossy(&said);
        let ran = match self.bug.as_deref() {
            None => ended.status.success(),
            Some("runs-with-anything") => true,
            Some("refuses-everything") => {
                return json!({ "Refused": { "names": "Memory", "shows_the_value": false } });
            }
            Some(other) => panic!("{other} is no bug"),
        };
        if ran {
            return json!("Ran");
        }
        // The first setting in the first line. If the program names none, that is no state of the model.
        let first = said.lines().next().unwrap_or_default();
        let names = SETTINGS
            .iter()
            .find(|setting| first.contains(setting.flag) || first.contains(setting.variable))
            .map(|setting| setting.name);
        json!({ "Refused": { "names": names, "shows_the_value": said.contains(SECRET) } })
    }

    fn state(&self) -> Value {
        json!({
            "variables": self.variables.iter().collect::<Vec<_>>(),
            "flags": self.flags.iter().collect::<Vec<_>>(),
            "outcome": self.outcome,
        })
    }
}

fn main() {
    let mut arguments = std::env::args().skip(1);
    if arguments.next().as_deref() != Some("drive") {
        println!("run by spock test");
        return;
    }
    let bug = arguments.find_map(|word| word.strip_prefix("bug=").map(str::to_owned));
    let mut program = Program::new(bug.clone());
    for line in std::io::stdin().lock().lines() {
        let request: Value = serde_json::from_str(&line.unwrap()).expect("a request");
        let reply = match request["op"].as_str().unwrap() {
            "reset" => {
                program = Program::new(bug.clone());
                json!({ "state": program.state() })
            }
            "step" => {
                let action = request["action"].as_str().unwrap();
                let action = action.rsplit("::").next().unwrap();
                let took = program.step(action, request["args"].as_array().unwrap());
                let outcome = if took { "took" } else { "refused" };
                json!({ "outcome": outcome, "state": program.state() })
            }
            "quit" => break,
            op => panic!("{op} is no request"),
        };
        println!("{reply}");
        std::io::stdout().flush().unwrap();
    }
}
