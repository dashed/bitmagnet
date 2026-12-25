//! Proofs about a sweep of the cleanup, run by Kani. Each holds for every state that a sweep can have,
//! and for every end of a batch.
//!
//! What the database deletes, and when the loop asks, is outside: `queue_cleanup.spock` and
//! `cleanup_owner.spock` drive that.

use super::*;

fn any_failure() -> Failure {
    match kani::any_where(|&one| one < 3_u8) {
        0 => Failure::RolledBack,
        1 => Failure::TimedOut,
        _ => Failure::Unknown,
    }
}

/// Whatever the database can answer, if it doesn't contradict itself.
fn any_end() -> Result<Batch, Failure> {
    match Batch::read(kani::any(), kani::any(), kani::any()) {
        Some(batch) if kani::any() => Ok(batch),
        _ => Err(any_failure()),
    }
}

fn any_sweep() -> Sweep {
    Sweep {
        oldest_overdue: kani::any(),
    }
}

#[kani::proof]
fn an_answer_is_taken_as_it_is_unless_it_contradicts_itself() {
    let (deleted, more, oldest_overdue) =
        (kani::any::<i64>(), kani::any::<bool>(), kani::any::<f64>());

    let batch = Batch::read(deleted, more, oldest_overdue);

    assert_eq!(batch.is_none(), deleted < 0 || (more && deleted == 0));
    if let Some(batch) = batch {
        assert!(i128::from(batch.deleted()) == i128::from(deleted) && batch.more() == more);
        assert!(batch.oldest_overdue.to_bits() == oldest_overdue.to_bits());
    }
    kani::cover!(more && deleted == 1000, "a full batch");
    kani::cover!(!more && deleted == 0, "nothing to delete");
}

/// So a sweep never spins: each batch that follows without a pause has deleted something before.
#[kani::proof]
fn the_next_batch_follows_at_once_only_if_this_one_was_full_and_deleted_something() {
    let end = any_end();

    let next = any_sweep().after(end);

    let full = matches!(end, Ok(batch) if batch.more());
    assert_eq!(next.wait().is_zero(), full);
    assert!(next.wait().is_zero() || next.wait() == Duration::from_secs(600));
    if next.wait().is_zero() {
        assert!(matches!(end, Ok(batch) if batch.deleted() > 0));
    }
    kani::cover!(full, "at once");
    kani::cover!(!full, "after the pause");
}

/// An error, a commit without an answer and a full batch never count as one.
#[kani::proof]
fn a_sweep_got_through_if_and_only_if_its_last_batch_is_committed_and_not_full() {
    let end = any_end();

    let next = any_sweep().after(end);

    let last = matches!(end, Ok(batch) if !batch.more());
    assert_eq!(matches!(next, Next::PauseAfterSweep { .. }), last);
    kani::cover!(last, "got through");
    kani::cover!(!last, "did not");
}

#[kani::proof]
fn a_failure_is_reported_as_what_it_was() {
    let failure = any_failure();

    assert_eq!(any_sweep().after(Err(failure)), Next::PauseAfter(failure));
    kani::cover!(failure == Failure::Unknown, "it may have deleted something");
}

/// `seen` stands for the most overdue job of the batches of this sweep before this one. That it is what
/// the sweep has kept holds at the start, and each batch keeps it so.
#[kani::proof]
fn the_most_overdue_job_is_that_of_all_batches_of_this_sweep_and_of_no_other() {
    let seen = kani::any_where(|seconds: &f64| *seconds >= 0.0);
    let mut sweep = Sweep {
        oldest_overdue: seen,
    };
    let end = any_end();
    if let Ok(batch) = end {
        kani::assume(batch.oldest_overdue >= 0.0);
    }

    let next = sweep.after(end);

    let so_far = |batch: Batch| {
        if batch.oldest_overdue > seen {
            batch.oldest_overdue
        } else {
            seen
        }
    };
    match (end, next) {
        (Ok(batch), Next::Batch) => assert!(sweep.oldest_overdue == so_far(batch)),
        (Ok(batch), Next::PauseAfterSweep { oldest_overdue }) => {
            assert!(oldest_overdue == so_far(batch) && sweep.oldest_overdue == 0.0);
        }
        _ => assert!(sweep.oldest_overdue == 0.0),
    }
    assert!(Sweep::default().oldest_overdue == 0.0);
    kani::cover!(matches!(next, Next::Batch), "kept");
    kani::cover!(matches!(next, Next::PauseAfterSweep { .. }), "reported");
}

#[kani::proof]
fn a_batch_is_over_before_the_grace_is_if_that_is_two_seconds_or_more() {
    let grace = Duration::new(kani::any(), kani::any_where(|&nanos| nanos < 1_000_000_000));

    let limit = batch_limit(grace);

    assert!(limit >= Duration::from_secs(1));
    if grace >= Duration::from_secs(2) {
        assert!(limit <= grace - limit);
    }
    kani::cover!(
        grace == Duration::from_secs(2),
        "the shortest that is enough"
    );
    kani::cover!(grace.is_zero(), "no grace");
}
