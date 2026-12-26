//! What a whole crawler commits, as steps of the model of what it saves, `crawler_save.spock`.
//!
//! In the model one torrent can stand for many. Here it stands for all those that were written by
//! the same commits and are named by the jobs of the same commits. So a torrent whose job is missing,
//! or comes with a later commit, has one of its own, and the model has no step for that.

use std::collections::{BTreeMap, BTreeSet};

use bitmagnet_commit_trace::observer::{Commit, History, Write};
use bitmagnet_commit_trace::reader::{Reader, Recording};
use serde_json::{json, Value};

pub(crate) const WHOLE_CRAWLER: Reader = Reader {
    spec: "docs/dev/rust-rewrite/spec/crawler_save.spock",
    model: "whole_crawler",
    fields: &["jobs", "version"],
};

/// The tables that the model knows of.
pub(crate) const TABLES: [&str; 2] = ["torrents", "queue_jobs"];

/// The model's torrents.
const LABELS: [&str; 12] = [
    "g1", "g2", "g3", "g4", "g5", "g6", "g7", "g8", "g9", "g10", "g11", "g12",
];

/// What one commit wrote, by the hashes of the torrents.
#[derive(Debug, Default)]
struct Wrote {
    torrents: BTreeSet<String>,
    /// The torrents of each new job.
    jobs: Vec<BTreeSet<String>>,
}

/// The numbers of the commits that wrote a torrent, and of those whose jobs name it.
type Fate = (Vec<usize>, Vec<usize>);

/// `history` in the terms of the model. Who commits is not asked: only the crawler writes here.
///
/// # Panics
///
/// If a commit did what no crawler does, such as to delete something.
pub(crate) fn recording(history: &History) -> Recording {
    let old: BTreeSet<_> = (history.start.rows("torrents"))
        .map(|row| hash_of(&parsed(row)))
        .collect();
    let wrote: Vec<_> = (history.commits.iter())
        .map(|commit| wrote(commit, &old))
        .filter(|wrote| !wrote.torrents.is_empty() || !wrote.jobs.is_empty())
        .collect();

    let mut fates: BTreeMap<&str, Fate> = BTreeMap::new();
    for (number, wrote) in wrote.iter().enumerate() {
        for torrent in &wrote.torrents {
            fates.entry(torrent).or_default().0.push(number);
        }
        for torrent in wrote.jobs.iter().flatten() {
            fates.entry(torrent).or_default().1.push(number);
        }
    }
    let kinds: BTreeSet<&Fate> = fates.values().collect();
    assert!(
        kinds.len() <= LABELS.len(),
        "{} kinds of torrents, more than the model has",
        kinds.len()
    );
    let labels: BTreeMap<&Fate, &str> = kinds.into_iter().zip(LABELS).collect();
    let label = |torrent: &String| labels[&fates[torrent.as_str()]];

    let mut version: BTreeMap<&str, u64> = LABELS.map(|label| (label, 0)).into();
    let mut jobs: BTreeSet<BTreeSet<&str>> = BTreeSet::new();
    let mut lines = vec![json!({"state": state(&version, &jobs)})];
    for wrote in &wrote {
        let written: BTreeSet<_> = wrote.torrents.iter().map(label).collect();
        for label in written {
            *version.get_mut(label).expect("a label") += 1;
        }
        for job in &wrote.jobs {
            jobs.insert(job.iter().map(label).collect());
        }
        lines.push(json!({"action": "commit", "args": ["one"], "state": state(&version, &jobs)}));
    }
    // The jobs as a new session read them, and not as the commits added them.
    let end: BTreeSet<_> = (history.end.rows("queue_jobs"))
        .map(|row| torrents_of(&parsed(row)).iter().map(label).collect())
        .collect();
    let there: BTreeSet<_> = (history.end.rows("torrents"))
        .map(|row| hash_of(&parsed(row)))
        .filter(|torrent| !old.contains(torrent))
        .collect();
    for torrent in fates.keys() {
        assert!(there.contains(*torrent), "{torrent} is gone");
    }
    Recording {
        lines: lines.iter().map(Value::to_string).collect(),
        end: Some(state(&version, &end)),
    }
}

fn state(version: &BTreeMap<&str, u64>, jobs: &BTreeSet<BTreeSet<&str>>) -> Value {
    let jobs: Vec<_> = jobs
        .iter()
        .map(|job| json!([[job, 0], "Waiting"]))
        .collect();
    let version: Vec<_> = version.iter().map(|(label, n)| json!([label, n])).collect();
    json!({"jobs": jobs, "version": version})
}

/// Without the torrents that were there before the crawler, which it may only give new counts.
fn wrote(commit: &Commit, old: &BTreeSet<String>) -> Wrote {
    let mut wrote = Wrote::default();
    for write in &commit.writes {
        let Write {
            relation,
            old: before,
            new: Some(new),
        } = write
        else {
            panic!("a crawler deletes nothing: {write:?}");
        };
        let row = parsed(new);
        match relation.as_str() {
            "torrents" => {
                wrote.torrents.insert(hash_of(&row));
            }
            "queue_jobs" => {
                assert_eq!(*before, None, "a crawler changes no job");
                assert_eq!(row["status"], "pending", "a job that waits: {row}");
                wrote.jobs.push(torrents_of(&row));
            }
            other => panic!("nobody watches {other}"),
        }
    }
    wrote.torrents.retain(|torrent| !old.contains(torrent));
    wrote
}

fn parsed(row: &str) -> Value {
    serde_json::from_str(row).expect("a row as JSON")
}

fn hash_of(torrent: &Value) -> String {
    hex(&torrent["info_hash"])
}

fn torrents_of(job: &Value) -> BTreeSet<String> {
    let hashes = job["payload"]["InfoHashes"].as_array();
    hashes.expect("hashes").iter().map(hex).collect()
}

/// PostgreSQL writes `\x` before the digits, and a job does not.
fn hex(hash: &Value) -> String {
    let hash = hash.as_str().expect("a hash");
    hash.strip_prefix("\\x").unwrap_or(hash).to_owned()
}

#[cfg(test)]
mod tests {
    use bitmagnet_commit_trace::observer::Image;
    use bitmagnet_commit_trace::reader::Verdict;

    use super::*;

    fn insert(relation: &str, row: &Value) -> Write {
        Write {
            relation: relation.to_owned(),
            old: None,
            new: Some(row.to_string()),
        }
    }

    fn torrent(hash: &str) -> Write {
        insert("torrents", &json!({"info_hash": format!("\\x{hash}")}))
    }

    fn job(hashes: &[&str]) -> Write {
        let row = json!({"payload": {"InfoHashes": hashes}, "status": "pending"});
        insert("queue_jobs", &row)
    }

    fn verdict(commits: Vec<Vec<Write>>) -> Verdict {
        let mut end = Image::default();
        let commits: Vec<_> = (1..)
            .zip(commits)
            .map(|(position, writes)| Commit {
                position,
                author: "a crawler".to_owned(),
                writes,
            })
            .collect();
        for commit in &commits {
            end.apply(commit).expect("a commit that fits");
        }
        WHOLE_CRAWLER.read(&recording(&History {
            start: Image::default(),
            commits,
            end,
        }))
    }

    #[test]
    fn each_batch_with_its_job_is_a_step() {
        let verdict = verdict(vec![
            vec![torrent("aa"), torrent("bb"), job(&["aa", "bb"])],
            vec![torrent("cc"), job(&["cc"])],
        ]);
        assert!(matches!(verdict, Verdict::Conforms(_)), "{verdict}");
    }

    #[test]
    fn a_torrent_without_a_job_at_once_is_none() {
        let runs = [
            // Never one.
            vec![vec![torrent("aa")]],
            // For the others only.
            vec![vec![torrent("aa"), torrent("bb"), job(&["bb"])]],
            // Too late: the crawler could have been killed before that.
            vec![vec![torrent("aa")], vec![job(&["aa"])]],
        ];
        for commits in runs {
            let verdict = verdict(commits.clone());
            let Verdict::Refused(refusal) = &verdict else {
                panic!("{commits:?}: {verdict}");
            };
            // The first line is the empty database.
            assert_eq!(refusal.line, 2, "{verdict}");
        }
    }
}
