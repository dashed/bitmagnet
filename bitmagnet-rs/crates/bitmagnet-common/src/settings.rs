//! The one way in which a program gets its settings: from its arguments and its environment, once,
//! when it starts.

use std::error::Error as _;
use std::ffi::{OsStr, OsString};

use clap::error::{ContextKind, ContextValue, ErrorKind};
use clap::{Arg, Command, Error, Parser};

/// Reads all settings of a program. If one is bad, the program ends here with exit code 2.
///
/// The message names the setting and says what is allowed, but not what was there: that can be a
/// password in the wrong variable. So a `value_parser` says what it wants, and leaves the value out.
#[must_use]
pub fn read<Settings: Parser>() -> Settings {
    read_from(std::env::args_os()).unwrap_or_else(|error| error.exit())
}

fn read_from<Settings: Parser>(
    arguments: impl IntoIterator<Item = OsString>,
) -> Result<Settings, Error> {
    let arguments: Vec<OsString> = arguments.into_iter().collect();
    debug_assert!(
        reads_variables_once(&Settings::command()),
        "a `global` setting has a variable, and clap reads that again in the command, whatever the flag before it says"
    );
    Settings::try_parse_from(&arguments).map_err(|error| {
        let mut command = Settings::command();
        let message = if error.kind() == ErrorKind::InvalidUtf8 {
            unreadable(&command, &arguments)
                .map(|name| format!("{name} has a value that isn't UTF-8"))
        } else {
            // Before this, a setting can't say its name.
            command.build();
            without_value(&command, &error)
        };
        match message {
            Some(message) => command.error(error.kind(), message),
            None => error,
        }
    })
}

fn reads_variables_once(command: &Command) -> bool {
    let mut settings = command.get_arguments();
    settings.all(|setting| !setting.is_global_set() || setting.get_env().is_none())
        && command.get_subcommands().all(reads_variables_once)
}

/// The variable whose value isn't UTF-8 and that counts. A flag hides the variable of its setting, so
/// clap says which one it is, as it reads only one of them at a time here. `None` if it is a flag.
fn unreadable(command: &Command, arguments: &[OsString]) -> Option<String> {
    let fails_with = |variable: Option<&OsStr>| {
        let read = with_only(command.clone(), variable).try_get_matches_from(arguments);
        read.is_err_and(|error| error.kind() == ErrorKind::InvalidUtf8)
    };
    if fails_with(None) {
        return None;
    }
    let name = variables(command)
        .into_iter()
        .find(|name| fails_with(Some(name)))?;
    Some(name.to_string_lossy().into_owned())
}

fn variables(command: &Command) -> Vec<&OsStr> {
    let own = command.get_arguments().filter_map(Arg::get_env);
    own.chain(command.get_subcommands().flat_map(variables))
        .collect()
}

/// The command as if none of its settings had a variable but those with this one.
fn with_only(command: Command, variable: Option<&OsStr>) -> Command {
    command
        .mut_args(|setting| {
            if setting.get_env() == variable {
                setting
            } else {
                setting.env(None::<&'static str>)
            }
        })
        .mut_subcommands(|command| with_only(command, variable))
}

/// What to say of an error about a value. `None` if it is about something else.
fn without_value(command: &Command, error: &Error) -> Option<String> {
    let text = |kind| match error.get(kind) {
        Some(ContextValue::String(text)) => Some(text.as_str()),
        _ => None,
    };
    let (setting, value) = (
        text(ContextKind::InvalidArg)?,
        text(ContextKind::InvalidValue)?,
    );
    let variable = settings(command)
        .into_iter()
        .find(|(name, _)| name == setting)
        .and_then(|(_, variable)| variable);
    let allowed = match error.get(ContextKind::ValidValue) {
        Some(ContextValue::Strings(allowed)) if !allowed.is_empty() => {
            format!("allowed: {}", allowed.join(", "))
        }
        _ => error.source().map(ToString::to_string).unwrap_or_default(),
    };
    // A parser of a library may repeat the value. What is shorter is no secret, and may be a part of
    // a number.
    let allowed = if value.chars().count() > 3 {
        allowed.replace(value, "it")
    } else {
        allowed
    };
    Some(match variable {
        Some(variable) => format!("bad value for {setting} or {variable}: {allowed}"),
        None => format!("bad value for {setting}: {allowed}"),
    })
}

/// Each setting of a program and its commands, as `--name <VALUE>`, with its variable.
fn settings(command: &Command) -> Vec<(String, Option<&str>)> {
    let own = command.get_arguments().map(|setting| {
        (
            setting.to_string(),
            setting.get_env().and_then(|variable| variable.to_str()),
        )
    });
    own.chain(command.get_subcommands().flat_map(settings))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug, Parser)]
    struct Settings {
        #[arg(long, env = "SETTINGS_TEST_PLACES", default_value_t = 1, value_parser = 1..=100)]
        places: i64,
        #[arg(long, default_value = "a", value_parser = ["a", "b"])]
        kind: String,
        #[command(subcommand)]
        command: Option<Commands>,
    }

    #[derive(Debug, clap::Subcommand)]
    enum Commands {
        Wait {
            #[arg(long, env = "SETTINGS_TEST_FOR", value_parser = seconds)]
            seconds: u64,
        },
    }

    fn seconds(text: &str) -> Result<u64, String> {
        text.parse()
            .map_err(|_| format!("{text} isn't a number of seconds"))
    }

    /// The settings, or the first line of the message.
    fn read_line(arguments: &str) -> Result<Settings, String> {
        let arguments = std::iter::once("program").chain(arguments.split_whitespace());
        read_from(arguments.map(Into::into))
            .map_err(|error| error.to_string().lines().next().unwrap().to_owned())
    }

    #[test]
    fn good_settings_are_read() {
        let settings = read_line("--places 7 wait --seconds 3").unwrap();
        assert_eq!((settings.places, settings.kind.as_str()), (7, "a"));
        assert!(matches!(
            settings.command,
            Some(Commands::Wait { seconds: 3 })
        ));
    }

    #[test]
    fn a_bad_value_is_refused_with_the_name_of_its_setting_and_without_the_value() {
        for (arguments, message) in [
            (
                "--places hunter2",
                "error: bad value for --places <PLACES> or SETTINGS_TEST_PLACES: invalid digit found in string",
            ),
            (
                "--places 5000",
                "error: bad value for --places <PLACES> or SETTINGS_TEST_PLACES: it is not in 1..=100",
            ),
            (
                "--kind hunter2",
                "error: bad value for --kind <KIND>: allowed: a, b",
            ),
            (
                "wait --seconds hunter2",
                "error: bad value for --seconds <SECONDS> or SETTINGS_TEST_FOR: it isn't a number of seconds",
            ),
        ] {
            assert_eq!(read_line(arguments).unwrap_err(), message);
        }
    }

    #[test]
    #[should_panic(expected = "a `global` setting has a variable")]
    fn a_global_setting_has_no_variable() {
        #[derive(Debug, Parser)]
        struct Global {
            #[arg(long, env = "SETTINGS_TEST_GLOBAL", global = true)]
            _places: Option<i64>,
        }
        let _ = read_from::<Global>(["program".into()]);
    }

    #[test]
    fn what_is_no_bad_value_is_said_as_always() {
        let message = read_line("--no-such-setting").unwrap_err();
        assert_eq!(
            message,
            "error: unexpected argument '--no-such-setting' found"
        );
        assert!(read_line("--help").is_err());
    }
}
