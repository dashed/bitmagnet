//! A proof about what an error of the database means for the cleanup, run by Kani. What a sweep makes of
//! it is in `sweep/proofs.rs`.

use super::*;

/// A timeout, or another error that stands for all of `sqlx`: the code looks at nothing but that.
fn any_bounded(timed_out: bool) -> BoundedError {
    if timed_out {
        BoundedError::TimedOut
    } else {
        BoundedError::Database(sqlx::Error::PoolClosed)
    }
}

/// So whoever reads `rolled_back` or `timed_out` can rely on it that nothing was deleted, as far as
/// `BoundedTransaction` can.
#[kani::proof]
fn a_failure_is_unknown_if_and_only_if_the_batch_can_have_been_committed() {
    let (timed_out, time_is_up) = (kani::any(), kani::any());
    let stage = kani::any_where(|&stage: &u8| stage < 4);
    let error = match stage {
        0 if timed_out && kani::any() => BatchError::NotRun(BoundedError::NoConnection),
        0 => BatchError::NotRun(any_bounded(timed_out)),
        1 => BatchError::NotCommitted(CommitError::RolledBack(any_bounded(timed_out))),
        2 => BatchError::NotCommitted(CommitError::Unknown(any_bounded(timed_out))),
        _ => BatchError::Unreadable(sqlx::Error::RowNotFound),
    };

    let failure = error.failure(time_is_up);

    let expected = match (stage < 2, timed_out && time_is_up) {
        (false, _) => Failure::Unknown,
        (true, true) => Failure::TimedOut,
        (true, false) => Failure::RolledBack,
    };
    assert_eq!(failure, expected);
    kani::cover!(
        stage == 2 && timed_out && time_is_up,
        "the answer to the commit is late"
    );
    kani::cover!(failure == Failure::TimedOut, "timed out");
    kani::cover!(
        failure == Failure::RolledBack && timed_out,
        "canceled before its time was up"
    );
    // Dropping an error of sqlx is a call that Kani can't resolve, and not what this is about.
    std::mem::forget(error);
}
