//! Every job with up to four names of three torrents, and everything that a worker can say about it.
//!
//! What is expected is worked out here from sets, without the crate's code. The proofs in
//! `bitmagnet-proofs/JobPlan` say the same for jobs of any size.

use std::collections::BTreeSet;
use std::fmt::{Debug, Display, Formatter, Result};

use bitmagnet_job_plan::{
    Child, Consumer, Fate, Hash, Job, Plan, Refusal, Seen, Stop, Verdict, Why, Workflow,
};

const PRIORITY: i32 = 7;
const SEEN: [Seen; 6] = [
    Seen::Saved,
    Seen::Deleted,
    Seen::Gone,
    Seen::Changed,
    Seen::Missing,
    Seen::Failed,
];

/// In no job.
const STRANGER: usize = 3;

/// They differ in the last byte, in the first one, or in both.
fn hash(torrent: usize) -> Hash {
    let mut hash = [0; 20];
    [hash[0], hash[19]] = [[0, 1], [1, 0], [1, 1], [0, 0]][torrent];
    hash
}

/// All lists with up to `longest` of these.
fn lists<T: Copy>(of: &[T], longest: usize) -> Vec<Vec<T>> {
    let mut all = vec![vec![]];
    let mut last = all.clone();
    for _ in 0..longest {
        last = (last.iter())
            .flat_map(|list| of.iter().map(move |one| [&list[..], &[*one]].concat()))
            .collect();
        all.extend(last.iter().cloned());
    }
    all
}

/// The names of a job, and what was said about it. Only a failure writes it out.
struct What<'a, T>(&'a [Hash], T);

impl<T: Debug> Display for What<'_, T> {
    fn fmt(&self, to: &mut Formatter<'_>) -> Result {
        write!(to, "{:?} with {:?}", self.0, self.1)
    }
}

struct Case {
    named: Vec<Hash>,
    /// Each torrent once, in the order in which they are first named.
    torrents: Vec<Hash>,
}

fn cases() -> impl Iterator<Item = Case> {
    lists(&[0, 1, 2], 4).into_iter().map(|named| {
        let named: Vec<Hash> = named.into_iter().map(hash).collect();
        let mut met = BTreeSet::new();
        let torrents = named.iter().copied().filter(|one| met.insert(*one));
        Case {
            torrents: torrents.collect(),
            named,
        }
    })
}

impl Case {
    fn job(&self) -> Job<&'static str> {
        Job::new(&self.named, PRIORITY, "options")
    }

    fn those(&self, are: impl Fn(&Hash) -> bool) -> Vec<Hash> {
        (self.torrents.iter().copied())
            .filter(|torrent| are(torrent))
            .collect()
    }

    /// What is true of every plan, however it came about.
    fn check(&self, plan: &Plan<&'static str>, what: &impl Display) {
        assert_eq!(*plan.options(), "options", "{what}: the options");
        assert_eq!(plan.fates().len(), self.named.len(), "{what}: the fates");
        let children = children(plan);
        for (name, fate) in self.named.iter().zip(plan.fates()) {
            let holders: Vec<usize> = (children.iter().enumerate())
                .flat_map(|(at, child)| child.torrents().iter().map(move |one| (at, one)))
                .filter(|(_, one)| *one == name)
                .map(|(at, _)| at)
                .collect();
            let expected = match fate {
                Fate::InChild(child) => vec![*child],
                _ => vec![],
            };
            assert_eq!(holders, expected, "{what}: the children that have {name:?}");
            let left = matches!(fate, Fate::InParent);
            let stays = matches!(plan.verdict(), Verdict::Again | Verdict::Leave);
            assert_eq!(
                left, stays,
                "{what}: a name is left exactly if the job stays"
            );
            let lost = matches!(fate, Fate::FailedForGood);
            let failed = matches!(plan.verdict(), Verdict::Failed);
            assert_eq!(lost, failed, "{what}: a name fails exactly if the job does");
        }
        for child in children {
            assert!(!child.torrents().is_empty(), "{what}: a child is empty");
            for torrent in child.torrents() {
                assert!(
                    self.torrents.contains(torrent),
                    "{what}: it is not in the job"
                );
            }
        }
    }
}

fn children<O>(plan: &Plan<O>) -> &[Child] {
    match plan.verdict() {
        Verdict::Done(children) => children,
        _ => &[],
    }
}

fn shown(children: &[Child]) -> Vec<(Why, Vec<Hash>)> {
    (children.iter())
        .map(|child| (child.why(), child.torrents().to_vec()))
        .collect()
}

#[test]
fn each_torrent_is_there_once_and_in_order() {
    for case in cases() {
        let what = format!("the torrents of {:?}", case.named);
        assert_eq!(case.job().torrents(), case.torrents, "{what}");
    }
}

/// Also if nothing is said about a torrent, or something twice. Then the first counts. Only
/// jobs with up to two names get the answers in every order and with repetitions.
#[test]
fn what_was_seen_decides_after_a_write() {
    let entries: Vec<(Hash, Seen)> = (0..3)
        .flat_map(|torrent| SEEN.map(|seen| (hash(torrent), seen)))
        .collect();
    let answers = lists(&entries, 3);
    let in_order = |seen: &[(Hash, Seen)]| seen.windows(2).all(|two| two[0].0 < two[1].0);
    let mut reached = BTreeSet::new();
    for case in cases() {
        let is_short = case.named.len() < 3;
        for seen in answers.iter().filter(|seen| is_short || in_order(seen)) {
            let what = What(&case.named, seen);
            let plan = case.job().after_write(seen);
            case.check(&plan, &what);
            let of = |torrent: &Hash| {
                let said = seen.iter().find(|(about, _)| about == torrent);
                said.map_or(Seen::Failed, |(_, seen)| *seen)
            };
            let those = |is: Seen| case.those(|torrent| of(torrent) == is);
            let failed = [those(Seen::Missing), those(Seen::Failed)].concat();
            let changed = those(Seen::Changed);
            if !failed.is_empty() && failed.len() == case.torrents.len() {
                let runs_again = matches!(plan.verdict(), Verdict::Again);
                assert!(runs_again, "{what}: it does not run again");
                reached.insert("again");
                continue;
            }
            let is_done = matches!(plan.verdict(), Verdict::Done(_));
            assert!(is_done, "{what}: it is not done");
            let mut expected = vec![(Why::Failed, failed), (Why::Changed, changed)];
            expected.retain(|(_, torrents)| !torrents.is_empty());
            assert_eq!(shown(children(&plan)), expected, "{what}: the children");
            reached.insert(["done", "one child", "two children"][expected.len()]);
            for (name, fate) in case.named.iter().zip(plan.fates()) {
                let seen = of(name);
                let is_true = match seen {
                    Seen::Saved => matches!(fate, Fate::Saved),
                    Seen::Deleted => matches!(fate, Fate::Deleted),
                    Seen::Gone => matches!(fate, Fate::Gone),
                    _ => matches!(fate, Fate::InChild(_)),
                };
                assert!(is_true, "{what}: {name:?} was {seen:?} and is {fate:?}");
            }
        }
        // What is said about a torrent of another job changes nothing.
        let stranger = [(hash(STRANGER), Seen::Changed)];
        let plan = case.job().after_write(&stranger);
        case.check(&plan, &What(&case.named, stranger));
        assert!(children(&plan).is_empty(), "{:?}", case.named);
    }
    assert_eq!(reached.len(), 4, "{reached:?}");
}

#[test]
fn a_job_of_which_nothing_was_written_stays() {
    for case in cases() {
        for consumer in [Consumer::Sole, Consumer::Shared] {
            let what = What(&case.named, consumer);
            for stop in [Stop::Transient, Stop::Unknown] {
                let plan = case.job().stopped(stop, consumer);
                case.check(&plan, &what);
                let runs_again = matches!(plan.verdict(), Verdict::Again);
                assert!(runs_again, "{what}: it does not run again");
            }
            let plan = case.job().stopped(Stop::NotNow, consumer);
            case.check(&plan, &what);
            let is_left = matches!(plan.verdict(), Verdict::Leave);
            assert!(is_left, "{what}: it is not left");
        }
    }
}

#[test]
fn another_kind_of_worker_may_do_what_this_one_refuses() {
    for case in cases() {
        let all = case.torrents.clone();
        for refusal in [Refusal::Payload, Refusal::Unnamed, Refusal::Torrents(all)] {
            let plan = (case.job()).stopped(Stop::Refused(refusal), Consumer::Shared);
            let what = What(&case.named, "another kind of worker");
            case.check(&plan, &what);
            let is_left = matches!(plan.verdict(), Verdict::Leave);
            assert!(is_left, "{what}: it is not left");
        }
    }
}

#[test]
fn a_job_is_split_until_the_refused_torrent_is_alone() {
    let answers = lists(&[0, 1, 2, STRANGER].map(hash), 3);
    let mut reached = BTreeSet::new();
    for case in cases() {
        let refusals = (answers.iter())
            .map(|refused| Refusal::Torrents(refused.clone()))
            .chain([Refusal::Unnamed, Refusal::Payload]);
        for refusal in refusals {
            let (is_payload, refused) = match &refusal {
                Refusal::Payload => (true, vec![]),
                Refusal::Unnamed => (false, vec![]),
                Refusal::Torrents(refused) => (false, refused.clone()),
            };
            let what = What(&case.named, (is_payload, &refused));
            let plan = case.job().stopped(Stop::Refused(refusal), Consumer::Sole);
            case.check(&plan, &what);
            let apart = case.those(|torrent| refused.contains(torrent));
            let rest = case.those(|torrent| !refused.contains(torrent));
            let alone = case.torrents.iter().map(|one| (Why::Single, vec![*one]));
            let expected = if is_payload {
                vec![]
            } else if apart.is_empty() {
                alone.collect()
            } else {
                vec![(Why::Refused, apart), (Why::Rest, rest)]
            };
            let can_split = expected.len() > 1 && expected.iter().all(|(_, one)| !one.is_empty());
            if can_split {
                assert_eq!(shown(children(&plan)), expected, "{what}");
                reached.insert(if expected[0].0 == Why::Single {
                    "alone"
                } else {
                    "apart"
                });
            } else {
                let has_failed = matches!(plan.verdict(), Verdict::Failed);
                assert!(has_failed, "{what}: it has not failed");
                reached.insert("failed");
            }
            for child in children(&plan) {
                let is_smaller = child.torrents().len() < case.torrents.len();
                assert!(is_smaller, "{what}: a child is as large as the job");
            }
        }
    }
    assert_eq!(reached.len(), 3, "{reached:?}");
}

#[test]
fn a_child_runs_as_its_reason_says() {
    let named = [hash(0), hash(1), hash(2)];
    let job = || Job::new(&named, PRIORITY, ());
    let refused = |refusal| job().stopped(Stop::Refused(refusal), Consumer::Sole);
    let plans = [
        job().after_write(&[(hash(1), Seen::Changed), (hash(2), Seen::Saved)]),
        refused(Refusal::Torrents(vec![hash(0)])),
        refused(Refusal::Unnamed),
    ];
    let mut met = Vec::new();
    for child in plans.iter().flat_map(children) {
        let expected = match child.why() {
            Why::Failed => (Workflow::Resolved, 0, 0),
            Why::Changed => (Workflow::AsNamed, PRIORITY, 5),
            Why::Refused | Why::Rest | Why::Single => (Workflow::Resolved, PRIORITY, 0),
        };
        let runs = (child.workflow(), child.priority(), child.pause());
        assert_eq!(runs, expected, "{:?}", child.why());
        met.push(child.why());
    }
    let single = Why::Single;
    let all = [
        Why::Failed,
        Why::Changed,
        Why::Refused,
        Why::Rest,
        single,
        single,
        single,
    ];
    assert_eq!(met, all);
}

fn job_work(distinct: usize) -> usize {
    if distinct == 0 {
        1
    } else {
        2 * distinct - 1
    }
}

/// Empty jobs, singletons, identical repeated hashes, payload refusals, and all-refused jobs
/// always terminate as `Verdict::Failed` under a sole consumer without self-reproducing.
#[test]
fn singleton_repeated_and_all_refused_fail_without_splitting() {
    let a = hash(0);
    let b = hash(1);
    let c = hash(2);

    for named in [vec![], vec![a], vec![a, a], vec![a, a, a, a]] {
        for refusal in [
            Refusal::Payload,
            Refusal::Unnamed,
            Refusal::Torrents(vec![]),
            Refusal::Torrents(vec![a]),
            Refusal::Torrents(vec![b]),
        ] {
            let plan =
                Job::new(&named, PRIORITY, "opts").stopped(Stop::Refused(refusal), Consumer::Sole);
            assert!(
                matches!(plan.verdict(), Verdict::Failed),
                "expected Failed for {named:?}"
            );
            assert_eq!(plan.fates().len(), named.len());
            assert!(plan
                .fates()
                .iter()
                .all(|f| matches!(f, Fate::FailedForGood)));
        }
    }

    // All distinct torrents refused (even with duplicates and extra stranger hashes in refused).
    let named = [b, a, b, c, a];
    let plan = Job::new(&named, PRIORITY, "opts").stopped(
        Stop::Refused(Refusal::Torrents(vec![hash(STRANGER), c, a, b])),
        Consumer::Sole,
    );
    assert!(matches!(plan.verdict(), Verdict::Failed));
    assert!(plan
        .fates()
        .iter()
        .all(|f| matches!(f, Fate::FailedForGood)));
}

/// Mixed refusals and unlocalized splits preserve first-occurrence order, coalesce duplicates
/// without concealing distinct torrents, and strictly decrease the global worklist measure
/// `2 * distinct - 1` on every deterministic split and terminal failure.
#[test]
fn mixed_splits_preserve_order_coalescing_and_well_founded_measure() {
    let a = hash(0);
    let b = hash(1);
    let c = hash(2);
    let named = [c, a, c, b, a];

    // Mixed refusal: `a` is refused, `c` and `b` are not. First-occurrence order is [c, a, b].
    let plan = Job::new(&named, PRIORITY, "opts")
        .stopped(Stop::Refused(Refusal::Torrents(vec![a])), Consumer::Sole);
    let Verdict::Done(children) = plan.verdict() else {
        panic!("mixed refusal must split");
    };
    assert_eq!(
        shown(children),
        vec![(Why::Refused, vec![a]), (Why::Rest, vec![c, b])]
    );
    // Duplicate occurrences share exact fates without concealing any distinct torrent.
    assert_eq!(
        plan.fates(),
        &[
            Fate::InChild(1),
            Fate::InChild(0),
            Fate::InChild(1),
            Fate::InChild(1),
            Fate::InChild(0),
        ]
    );

    // Multi-step deterministic worklist termination bound: measure strictly decreases every step.
    let mut pending: Vec<Vec<Hash>> = vec![named.to_vec()];
    let mut failed: Vec<Vec<Hash>> = Vec::new();
    let initial_measure = job_work(Job::new(&named, PRIORITY, ()).torrents().len());
    let mut steps = 0usize;
    while let Some(current) = pending.pop() {
        let before: usize = pending
            .iter()
            .chain(std::iter::once(&current))
            .map(|j| job_work(Job::new(j, PRIORITY, ()).torrents().len()))
            .sum();
        let refusal = if steps == 0 {
            Refusal::Torrents(vec![a])
        } else {
            Refusal::Unnamed
        };
        let plan =
            Job::new(&current, PRIORITY, "opts").stopped(Stop::Refused(refusal), Consumer::Sole);
        match plan.verdict() {
            Verdict::Done(children) => {
                for child in children {
                    assert_eq!(child.workflow(), Workflow::Resolved);
                    assert_eq!(child.priority(), PRIORITY);
                    assert_eq!(child.pause(), 0);
                    pending.push(child.torrents().to_vec());
                }
            }
            Verdict::Failed => failed.push(current),
            other => panic!("unexpected verdict on sole refusal: {other:?}"),
        }
        let after: usize = pending
            .iter()
            .map(|j| job_work(Job::new(j, PRIORITY, ()).torrents().len()))
            .sum();
        assert!(after < before, "worklist measure must strictly decrease");
        steps += 1;
    }
    assert!(
        steps <= initial_measure,
        "steps {steps} exceeded bound {initial_measure}"
    );
    let conserved: BTreeSet<Hash> = failed.into_iter().flatten().collect();
    assert_eq!(conserved, BTreeSet::from([a, b, c]));
}
