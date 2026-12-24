//! Generated `config.yml` files: a profile that Go reads must mean the same to Rust.

use std::sync::Mutex;

use bitmagnet_torznab::profiles_from_go_config;
use ephyra::prelude::*;
use ephyra::{gens, TestResult};
use serde_json::{json, Value};

use crate::start_go;

/// The keys of a profile, and some that are none, or that Go also takes.
const KEYS: &[(u32, &str)] = &[
    (4, "title"),
    (4, "disable_order_by_relevance"),
    (4, "default_limit"),
    (4, "max_limit"),
    (4, "tags"),
    (1, "Title"),
    (1, "MaxLimit"),
    (1, "DisableOrderByRelevance"),
    (1, "Tags"),
    (1, "maxLimit"),
    (1, "TITLE"),
    (1, "limit"),
    (1, "7"),
];

const VALUES: &[&str] = &[
    "10",
    "0",
    "250",
    "1_000",
    "0100",
    "0x10",
    "0o17",
    "0b11",
    "+5",
    "-1",
    "1.5",
    "1e2",
    "5000000000",
    "18446744073709551615",
    ".inf",
    "\"10\"",
    "true",
    "false",
    "True",
    "yes",
    "on",
    "\"true\"",
    "",
    "~",
    "null",
    "\"\"",
    "a title",
    "'it''s'",
    "\"<&> \\u00e9\\n\"",
    "!!str 12",
    "[]",
    "[a, b]",
    "[a, ~, \"\"]",
    "[1]",
    "[[a]]",
    "a,b",
    "{a: b}",
    "&anchor [kept]",
    "2024-01-02",
    "|\n        two\n        lines",
];

const IDS: &[(u32, &str)] = &[
    (8, "films"),
    (4, "TV"),
    (1, "\"\""),
    (1, "~"),
    (1, "12"),
    (1, "\"12\""),
    (1, "true"),
    (1, "Ünï cödé"),
];

type Pair = (String, String);

fn profile(g: &mut Source) -> Vec<Pair> {
    let mut pairs = vec![("id".to_owned(), (*g.weighted(IDS)).to_owned())];
    for _ in 0..g.int(0..=4_u32) {
        let value = (*g.pick(VALUES)).to_owned();
        pairs.push(((*g.weighted(KEYS)).to_owned(), value));
    }
    pairs
}

fn yaml(profiles: &[Vec<Pair>]) -> String {
    let mut yaml = "torznab:\n  profiles:\n".to_owned();
    for profile in profiles {
        for (number, (key, value)) in profile.iter().enumerate() {
            let start = if number == 0 { "    - " } else { "      " };
            yaml.push_str(&format!("{start}{key}: {value}\n"));
        }
    }
    yaml
}

/// The profiles that Rust reads, as Go writes its own.
fn read(yaml: &str) -> Result<Value, String> {
    let config = profiles_from_go_config(yaml).map_err(|error| error.to_string())?;
    let profiles = config.merge_defaults().profiles;
    Ok((profiles.into_iter())
        .map(|profile| {
            json!({
                "ID": profile.id,
                "Title": profile.title,
                "DisableOrderByRelevance": profile.disable_order_by_relevance,
                "DefaultLimit": profile.default_limit,
                "MaxLimit": profile.max_limit,
                "Tags": profile.tags,
            })
        })
        .collect())
}

/// Go has no list where Rust has an empty one, and larger numbers.
fn as_rust_has_it(mut profiles: Value) -> Value {
    for profile in profiles.as_array_mut().into_iter().flatten() {
        if profile["Tags"].is_null() {
            profile["Tags"] = json!([]);
        }
        for limit in ["DefaultLimit", "MaxLimit"] {
            let number = profile[limit].as_u64().unwrap_or_default();
            profile[limit] = json!(number.min(u32::MAX.into()));
        }
    }
    profiles
}

#[test]
#[ignore = "needs BITMAGNET_FEED_ORACLE and POSTGRES_DSN"]
fn what_go_accepts_means_the_same() {
    let go = Mutex::new(start_go("").0);
    let config = Config::default()
        .name("feed_config")
        .seed(20_261_224)
        .tests(3_000)
        .no_regressions();
    let report = check(&config, gens::vec(profile).len(0..=3), |profiles| {
        let yaml = yaml(&profiles);
        let asked = json!(yaml).to_string();
        let answer: Option<Value> = go.lock().expect("Go").ask(&asked).expect("an answer");
        let rust = read(&yaml);
        classify(answer.is_some(), "Go accepts");
        classify(answer.is_none() && rust.is_err(), "both refuse");
        classify(answer.is_none() && rust.is_ok(), "only Rust accepts");
        let same = match answer {
            // It is no harm if Rust reads what Go does not start with.
            None => true,
            Some(go) => rust.as_ref() == Ok(&as_rust_has_it(go)),
        };
        TestResult::check(same, format!("{yaml}{rust:?}"))
    });
    println!("{report}");
    report.assert_passed();
    for label in ["Go accepts", "both refuse"] {
        let seen = report.labels.get(label).copied().unwrap_or_default();
        assert!(seen * 5 >= report.tests, "{label}: {seen} files");
    }
}
