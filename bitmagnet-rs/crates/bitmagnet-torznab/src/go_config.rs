//! Reads the profiles from the `config.yml` of the Go app.
//!
//! What Go accepts is accepted here too, and means the same, or else a switch would lose a profile or
//! change it. So this follows `internal/config/configresolver`, which looks at each value itself:
//! a number is no string, and no string is a number.

use serde::Deserialize as _;
use serde_yaml::{Mapping, Value};
use thiserror::Error;
use tracing::warn;

use crate::config::{Config, Profile};

/// Why the profiles can't be read. Go does not start with such a file either.
#[derive(Debug, Error)]
pub enum ConfigError {
    #[error(transparent)]
    Yaml(#[from] serde_yaml::Error),
    #[error("{at} must be {expected}")]
    Unexpected { at: String, expected: &'static str },
}

/// The profiles of `torznab.profiles`, as they are in the file. There are none without that section.
///
/// A key that nobody knows is ignored, as in Go, and the log names it.
pub fn profiles_from_go_config(yaml: &str) -> Result<Config, ConfigError> {
    // Go reads the first document, and an empty file has none.
    let mut file = match serde_yaml::Deserializer::from_str(yaml).next() {
        Some(document) => Value::deserialize(document)?,
        None => Value::Null,
    };
    file.apply_merge()?;
    if file.is_null() {
        return Ok(Config::default());
    }
    let Some(torznab) = mapping(&file, "the file")?.get("torznab") else {
        return Ok(Config::default());
    };
    let mut section = Section::new(torznab, "torznab".to_owned())?;
    let profiles = section.take("profiles", "Profiles");
    section.warn_about_the_rest();
    let profiles = list(profiles, "torznab.profiles", "a list of profiles")?;
    let profiles = (profiles.iter().enumerate())
        .map(|(number, value)| profile(value, format!("torznab.profiles[{number}]")))
        .collect::<Result<_, _>>()?;
    Ok(Config { profiles })
}

fn profile(value: &Value, at: String) -> Result<Profile, ConfigError> {
    let mut section = Section::new(value, at)?;
    let profile = Profile {
        id: section.text("id", "ID")?,
        title: section.text("title", "Title")?,
        disable_order_by_relevance: section
            .flag("disable_order_by_relevance", "DisableOrderByRelevance")?,
        default_limit: section.number("default_limit", "DefaultLimit")?,
        max_limit: section.number("max_limit", "MaxLimit")?,
        tags: section.texts("tags", "Tags")?,
    };
    section.warn_about_the_rest();
    if profile.id.is_empty() {
        return Err(section.unexpected("id", "there"));
    }
    Ok(profile)
}

/// A part of the file, and which of its keys were asked for.
struct Section<'a> {
    values: &'a Mapping,
    at: String,
    known: Vec<&'static str>,
}

impl<'a> Section<'a> {
    fn new(value: &'a Value, at: String) -> Result<Self, ConfigError> {
        Ok(Self {
            values: mapping(value, &at)?,
            at,
            known: Vec::new(),
        })
    }

    /// Go also takes the name of the field, and prefers it.
    fn take(&mut self, key: &'static str, field: &'static str) -> Option<&'a Value> {
        let name = if self.values.contains_key(field) {
            field
        } else {
            key
        };
        self.known.push(name);
        // A key without a value is as good as none.
        self.values.get(name).filter(|value| !value.is_null())
    }

    fn text(&mut self, key: &'static str, field: &'static str) -> Result<String, ConfigError> {
        match self.take(key, field) {
            None => Ok(String::new()),
            Some(Value::String(text)) => Ok(text.clone()),
            Some(_) => Err(self.unexpected(key, "a text")),
        }
    }

    fn flag(&mut self, key: &'static str, field: &'static str) -> Result<bool, ConfigError> {
        match self.take(key, field) {
            None => Ok(false),
            Some(Value::Bool(flag)) => Ok(*flag),
            Some(_) => Err(self.unexpected(key, "true or false")),
        }
    }

    /// A limit that is too large for this server is as large as it can be.
    fn number(&mut self, key: &'static str, field: &'static str) -> Result<u32, ConfigError> {
        let number = match self.take(key, field) {
            None => Some(0),
            Some(Value::Number(number)) => number
                .as_u64()
                // Go cuts a fraction off.
                .or_else(|| number.as_f64().filter(|n| *n >= 0.0).map(|n| n as u64)),
            Some(Value::String(text)) => go_number(text),
            Some(_) => None,
        };
        number
            .map(|number| u32::try_from(number).unwrap_or(u32::MAX))
            .ok_or_else(|| self.unexpected(key, "a number, and not below 0"))
    }

    fn texts(
        &mut self,
        key: &'static str,
        field: &'static str,
    ) -> Result<Vec<String>, ConfigError> {
        let values = self.take(key, field);
        let texts = list(values, &format!("{}.{key}", self.at), "a list of texts")?;
        let texts = texts.iter().map(|value| match value {
            Value::Null => Some(String::new()),
            Value::String(text) => Some(text.clone()),
            _ => None,
        });
        texts
            .collect::<Option<_>>()
            .ok_or_else(|| self.unexpected(key, "a list of texts"))
    }

    fn unexpected(&self, key: &str, expected: &'static str) -> ConfigError {
        ConfigError::Unexpected {
            at: format!("{}.{key}", self.at),
            expected,
        }
    }

    fn unknown(&self) -> impl Iterator<Item = &'a Value> + '_ {
        let is_known = |key: &Value| key.as_str().is_some_and(|key| self.known.contains(&key));
        self.values.keys().filter(move |key| !is_known(key))
    }

    fn warn_about_the_rest(&self) {
        for key in self.unknown() {
            let key = key.as_str().unwrap_or("a key that is no text");
            warn!("{}: nobody knows {key:?}, so it is ignored", self.at);
        }
    }
}

/// Numbers that Go's YAML knows and `serde_yaml` takes for a text: `1_000`, and `0144` for 100.
fn go_number(text: &str) -> Option<u64> {
    let digits = text.replace('_', "");
    match digits.strip_prefix('0') {
        Some(octal) if !octal.is_empty() => u64::from_str_radix(octal, 8).ok(),
        _ => digits.parse().ok(),
    }
}

fn mapping<'a>(value: &'a Value, at: &str) -> Result<&'a Mapping, ConfigError> {
    value.as_mapping().ok_or_else(|| ConfigError::Unexpected {
        at: at.to_owned(),
        expected: "a section with keys",
    })
}

fn list<'a>(
    value: Option<&'a Value>,
    at: &str,
    expected: &'static str,
) -> Result<&'a [Value], ConfigError> {
    match value {
        None => Ok(&[]),
        Some(Value::Sequence(values)) => Ok(values),
        Some(_) => Err(ConfigError::Unexpected {
            at: at.to_owned(),
            expected,
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn read(yaml: &str) -> Vec<Profile> {
        profiles_from_go_config(yaml).expect("a config").profiles
    }

    #[test]
    fn a_profile_keeps_what_the_file_says() {
        let profiles = read(
            "
# as for Go
http_server:
  local_address: ':3333'
torznab:
  profiles:
    - id: Films
      title: Films & more
      disable_order_by_relevance: true
      default_limit: 10
      max_limit: 1_000
      tags: [kept, other]
    - id: bare
",
        );
        assert_eq!(
            profiles,
            [
                Profile {
                    id: "Films".to_owned(),
                    title: "Films & more".to_owned(),
                    disable_order_by_relevance: true,
                    default_limit: 10,
                    max_limit: 1_000,
                    tags: vec!["kept".to_owned(), "other".to_owned()],
                },
                Profile {
                    id: "bare".to_owned(),
                    ..Profile::default()
                },
            ]
        );
    }

    #[test]
    fn a_file_without_profiles_has_none() {
        for yaml in [
            "",
            "# nothing\n",
            "log: {}",
            "torznab: {}",
            "torznab: {profiles: }",
        ] {
            assert_eq!(read(yaml), [], "{yaml:?}");
        }
    }

    #[test]
    fn what_makes_no_sense_is_refused_with_its_place() {
        for (yaml, place) in [
            ("[]", "the file must be"),
            ("torznab: ", "torznab must be"),
            ("torznab: {profiles: x}", "torznab.profiles must be"),
            (
                "torznab: {profiles: [{title: x}]}",
                "torznab.profiles[0].id must be",
            ),
            (
                "torznab: {profiles: [{id: 1}]}",
                "torznab.profiles[0].id must be",
            ),
            (
                "torznab: {profiles: [{id: a}, {id: b, max_limit: -1}]}",
                "torznab.profiles[1].max_limit must be",
            ),
            (
                "torznab: {profiles: [{id: a, disable_order_by_relevance: yes}]}",
                "torznab.profiles[0].disable_order_by_relevance must be",
            ),
            (
                "torznab: {profiles: [{id: a, tags: x}]}",
                "torznab.profiles[0].tags must be",
            ),
        ] {
            let error = profiles_from_go_config(yaml).expect_err(yaml).to_string();
            assert!(error.starts_with(place), "{yaml:?}: {error}");
        }
    }

    #[test]
    fn an_unknown_key_is_found() {
        let yaml: Value = serde_yaml::from_str("{id: a, titel: b, Tags: []}").expect("a mapping");
        let mut section = Section::new(&yaml, String::new()).expect("a section");
        section.text("id", "ID").expect("an id");
        section.texts("tags", "Tags").expect("the tags");
        assert_eq!(section.unknown().collect::<Vec<_>>(), ["titel"]);
    }
}
