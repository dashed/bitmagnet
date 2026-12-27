//! Proofs about which jobs a worker claims, run by Kani, for all settings and every priority.

use super::*;

/// Whether the claim of a worker leaves out a job for its priority alone.
fn is_above_the_bound(worker: Abilities, priority: i32) -> bool {
    match ProcessTorrentAdmission::of(worker).claim() {
        ClaimSql::OfAnyPriority(_) => false,
        ClaimSql::UpTo(_, last) => priority > last,
    }
}

/// Nobody else would do a job that the only consumer leaves out.
#[kani::proof]
fn the_only_consumer_leaves_no_priority_out() {
    let worker: Abilities = kani::any_where(|worker: &Abilities| worker.sole);
    let priority = kani::any();
    assert!(!is_above_the_bound(worker, priority));
    let is_sole = ProcessTorrentAdmission::of(worker) == ProcessTorrentAdmission::Sole;
    assert_eq!(is_sole, worker.live);
    kani::cover!(is_sole && worker.organic_max_priority == Some(0) && priority > 0);
    kani::cover!(!is_sole, "without a live classifier");
}

/// Beside Go, the bound that is set is the one that counts, to the number.
#[kani::proof]
fn beside_go_the_bound_is_the_one_that_is_set() {
    let worker: Abilities = kani::any_where(|worker: &Abilities| !worker.sole);
    let priority: i32 = kani::any();
    let is_left_out = match worker.organic_max_priority {
        Some(last) if worker.live => priority > last,
        _ => false,
    };
    assert_eq!(is_above_the_bound(worker, priority), is_left_out);
    kani::cover!(is_left_out && priority == i32::MAX, "the last priority");
    kani::cover!(is_left_out && priority < 0, "a priority below zero");
    kani::cover!(!is_left_out && worker.live && worker.organic_max_priority == Some(priority));
}

/// It claims every payload only as the only consumer, and one that needs TMDB or the
/// search only with a live classifier.
#[kani::proof]
fn a_worker_claims_only_what_it_can_do() {
    let worker: Abilities = kani::any();
    match ProcessTorrentAdmission::of(worker) {
        ProcessTorrentAdmission::FlagsOff => assert!(!worker.live),
        ProcessTorrentAdmission::FlagsOffOrOn => {
            assert!(worker.live && !worker.sole && worker.organic_max_priority.is_none());
        }
        ProcessTorrentAdmission::Organic { max_priority } => {
            assert!(worker.live && !worker.sole);
            assert_eq!(worker.organic_max_priority, Some(max_priority));
        }
        ProcessTorrentAdmission::Sole => assert!(worker.live && worker.sole),
    }
    kani::cover!(worker.live && !worker.sole && worker.organic_max_priority.is_none());
}

/// If decoding fails there are no names to split apart. With any settings
/// and any job priority follow that refusal to the verdict given to the queue.
#[kani::proof]
#[kani::unwind(3)]
fn a_bad_payload_is_final_only_for_the_sole_worker() {
    use bitmagnet_job_plan::{Job, Refusal, Stop};

    use crate::{verdict_of, JobVerdict};

    let worker: Abilities = kani::any();
    let priority: i32 = kani::any();
    let admission = ProcessTorrentAdmission::of(worker);
    let refused = Stop::Refused(Refusal::Payload);
    let plan = Job::new(&[], priority, ()).stopped(refused, admission.consumer());
    let verdict = verdict_of(&plan, String::new(), |_, _| Err("no child"));
    if worker.live && worker.sole {
        assert!(
            matches!(verdict, JobVerdict::FailNow(_)),
            "sole must fail the payload"
        );
    } else {
        assert!(
            matches!(verdict, JobVerdict::Abstain(_)),
            "shared must leave the payload"
        );
    }
    kani::cover!(matches!(admission, ProcessTorrentAdmission::Sole) && priority == i32::MAX);
    kani::cover!(matches!(admission, ProcessTorrentAdmission::FlagsOff) && worker.sole);
    kani::cover!(matches!(admission, ProcessTorrentAdmission::FlagsOffOrOn));
    kani::cover!(matches!(admission, ProcessTorrentAdmission::Organic { .. }));
}
