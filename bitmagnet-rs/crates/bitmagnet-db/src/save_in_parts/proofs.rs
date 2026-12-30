//! The two conversions in `SavesInParts::save`. The retry rule is proved
//! separately in SaveTries. This checks what it hears and, when it ends a
//! part, what the caller reports. No query, clock or callback runs here.

use super::{answer, ended, Answer, End, Ended, SaveError};

/// A nonempty allocation so the last error can be identified by its address.
#[derive(Debug, thiserror::Error)]
#[error("try {0}")]
struct Cause(u8);

#[kani::proof]
#[kani::unwind(3)]
fn only_a_confirmed_reply_ends_as_saved() {
    let cause = Box::new(Cause(1));
    let address = std::ptr::from_ref(&*cause);
    let (result, wanted) = match kani::any::<u8>() {
        0 => (Ok(()), Answer::Saved),
        1 => (Err(SaveError::Busy(cause)), Answer::Busy),
        2 => (Err(SaveError::Rejected(cause)), Answer::Rejected),
        3 => (Err(SaveError::TooMuch(cause)), Answer::TooMuch),
        4 => (Err(SaveError::Failed(cause)), Answer::Failed),
        _ => (Err(SaveError::Unknown(cause)), Answer::Unknown),
    };
    let confirmed = result.is_ok();
    let last = result.as_ref().err().map(std::mem::discriminant);
    assert!(
        answer(&result) == wanted,
        "the policy sees the writer's answer"
    );
    kani::cover!(wanted == Answer::Busy, "busy reply");

    // For an Ended decision, after_spec and Part.ends_cases in SaveTries
    // imply that the decision says Saved iff the last answer was Saved.
    // Quantify even over mismatched pairs to check the success and cause
    // independently of this premise. Only reporting the decision needs it.
    let end = match kani::any::<u8>() {
        0 => End::Saved,
        1 => End::Rejected,
        2 => End::TooSlow,
        _ => End::Unknown,
    };
    let (reported, error) = match ended(end, result) {
        Ended::Saved => (End::Saved, None),
        Ended::Refused(e) => (End::Rejected, Some(e)),
        Ended::TooSlow(e) => (End::TooSlow, Some(e)),
        Ended::Unknown(e) => (End::Unknown, Some(e)),
    };
    assert!(
        (reported == End::Saved) == confirmed,
        "only a confirmation succeeds"
    );
    if let Some(error) = error {
        assert!(
            last == Some(std::mem::discriminant(&error)),
            "keep the last error category"
        );
        assert!(
            std::ptr::addr_eq(address, &*error.into_source()),
            "keep the last cause"
        );
    }
    if (end == End::Saved) == confirmed {
        assert!(reported == end, "report the decision for this whole part");
    }

    kani::cover!(end == End::Saved && confirmed, "confirmed");
    kani::cover!(
        end == End::Rejected && wanted == Answer::Rejected,
        "outright refusal"
    );
    kani::cover!(
        end == End::Rejected && wanted == Answer::Failed,
        "known failures"
    );
    kani::cover!(
        end == End::TooSlow && wanted == Answer::TooMuch,
        "one too slow"
    );
    kani::cover!(
        end == End::Unknown && wanted == Answer::Unknown,
        "reply lost"
    );
    kani::cover!(
        end == End::Unknown && wanted == Answer::Rejected,
        "refusal while unsure"
    );
    kani::cover!(
        end == End::Unknown && wanted == Answer::Failed,
        "failure while unsure"
    );
    kani::cover!(
        end == End::Unknown && wanted == Answer::TooMuch,
        "too slow while unsure"
    );
    kani::cover!(
        end == End::Saved && !confirmed,
        "inconsistent success decision"
    );
    kani::cover!(
        end != End::Saved && confirmed,
        "inconsistent failure decision"
    );
}
