//! One reply and one release of a prefix. The previous prefix, the two lengths and the
//! position are arbitrary. A busy writer that is still in flight belongs to the stage ledger.

use crate::persist_source::Why as Source;
use crate::persist_torrent_worker::Why as Torrent;

use super::{Answer, Ended, InDoubt, InfoHash, Problem, SaveError, WriteCounts};

/// A nonempty allocation identifies the error returned to the retry policy.
#[derive(Debug, thiserror::Error)]
#[error("try {0}")]
struct Cause(u8);

#[kani::proof]
#[kani::unwind(3)]
fn only_items_still_in_doubt_keep_the_group_unsure() {
    assert!(InDoubt::default().maybe_saved == 0);
    let (old, tried, left, at): (usize, usize, usize, usize) = kani::any();
    let mut group = InDoubt { maybe_saved: old };
    let reply = kani::any_where(|&n: &u8| n <= 5);
    let cause = Box::new(Cause(1));
    let address = std::ptr::from_ref(&*cause);
    let omitted = kani::any::<bool>();
    let result = match reply {
        0 if omitted => Ok(vec![InfoHash::from([1; 20]), InfoHash::from([2; 20])]),
        0 => Ok(Vec::new()),
        1 => Err(SaveError::Busy(cause)),
        2 => Err(SaveError::Rejected(cause)),
        3 => Err(SaveError::TooMuch(cause)),
        4 => Err(SaveError::Failed(cause)),
        _ => Err(SaveError::Unknown(cause)),
    };
    let kind = result.as_ref().err().map(std::mem::discriminant);
    // A failure leaves even a previous list intact. Check the allocation and
    // an arbitrary byte of each possible key, including their order.
    let mut left_out = vec![InfoHash::ZERO];
    let expected = result.as_ref().unwrap_or(&left_out);
    let list = (expected.as_ptr(), expected.len());
    let mut mark = None;
    let returned = group.tried(tried, result, &mut left_out, |may| mark = Some(may));
    assert!(
        returned.as_ref().err().map(std::mem::discriminant) == kind,
        "keep the writer's answer"
    );
    if let Err(error) = returned {
        assert!(
            std::ptr::addr_eq(address, &*error.into_source()),
            "keep the writer's cause"
        );
    }
    assert!(
        (left_out.as_ptr(), left_out.len()) == list,
        "only a confirmation moves its omissions"
    );
    let i = kani::any_where(|&i: &usize| i < 20);
    if reply != 0 {
        assert!(
            left_out[0].as_bytes()[i] == 0,
            "previous omissions untouched"
        );
    } else if omitted {
        assert!(
            left_out[0].as_bytes()[i] == 1 && left_out[1].as_bytes()[i] == 2,
            "original omission order"
        );
    }
    let lost = reply == 5;
    let covered = at < old || (lost && at < tried);
    assert!(
        (at < group.maybe_saved) == covered,
        "an unheard try adds exactly its own items"
    );
    assert!(
        mark == Some(old > 0 || (lost && tried > 0)),
        "only a nonempty unheard prefix makes the group unsure"
    );

    let still = group.left(left);
    assert!(
        (at >= left && at - left < group.maybe_saved) == (at >= left && covered),
        "only outstanding items retain uncertainty"
    );
    assert!(
        still == (old > left || (lost && tried > left)),
        "the group clears exactly when the last uncertain item leaves"
    );

    kani::cover!(lost && tried > 0 && old == 0 && still);
    kani::cover!(lost && old > tried && tried > 0 && left == tried && still);
    kani::cover!(reply == 1 && old > 0 && left == 0 && still);
    kani::cover!(reply == 0 && old > 0 && old == left && !still);
    kani::cover!(lost && tried == 0 && old == 0 && mark == Some(false));
    kani::cover!(
        reply == 0 && omitted && tried >= 2 && old == 0,
        "new omissions"
    );
    kani::cover!(reply == 0 && !omitted && tried > 0, "no omissions");
    kani::cover!(
        reply == 4 && old > 0 && tried > 0,
        "still unsure while checking"
    );
    kani::cover!(
        reply == 4 && old == 0 && tried > 0,
        "a check without prior doubt"
    );
    kani::cover!(reply == 2 && tried > 0, "refusal");
    kani::cover!(reply == 3 && tried > 0, "too much");
}

/// The reason for stopping is independent of the last error. In particular
/// an earlier lost reply can keep a later refusal in doubt.
#[kani::proof]
#[kani::unwind(3)]
fn a_part_has_one_end_and_keeps_the_last_error() {
    let finish = kani::any_where(|&tag: &u8| tag < 4);
    let last = kani::any_where(|&tag: &u8| tag < 5);
    let error = match last {
        0 => SaveError::Busy(Box::new(std::fmt::Error)),
        1 => SaveError::Rejected(Box::new(std::fmt::Error)),
        2 => SaveError::TooMuch(Box::new(std::fmt::Error)),
        3 => SaveError::Failed(Box::new(std::fmt::Error)),
        _ => SaveError::Unknown(Box::new(std::fmt::Error)),
    };
    let cause = std::mem::discriminant(&error);
    let end = match finish {
        0 => Ended::Saved,
        1 => Ended::Refused(error),
        2 => Ended::TooSlow(error),
        _ => Ended::Unknown(error),
    };
    let before = WriteCounts {
        sent: kani::any(),
        items_sent: kani::any(),
        halved: kani::any(),
        saved: kani::any(),
        rejected: kani::any(),
        too_slow: kani::any(),
        unknown: kani::any(),
        busy: kani::any(),
        not_saving_since: None,
    };
    let mut expected = before;
    let (one, torrent, source) = match finish {
        0 => (&mut expected.saved, Torrent::Saved, Source::Saved),
        1 => (&mut expected.rejected, Torrent::Rejected, Source::Rejected),
        2 => (&mut expected.too_slow, Torrent::TooSlow, Source::TooSlow),
        _ => (&mut expected.unknown, Torrent::Unknown, Source::Unknown),
    };
    kani::assume(*one != u64::MAX);
    *one += 1;

    let mut counts = before;
    let result = counts.finish(end);
    assert!(counts == expected, "one part in the right category");
    assert!(
        result.is_ok() == (finish == 0),
        "only a confirmed part can yield a scrape"
    );
    let answer = Answer::of(&result);
    if let Err((_, error)) = result {
        assert!(
            std::mem::discriminant(&error) == cause,
            "last error category kept"
        );
    }
    assert!(Torrent::from(answer) == torrent, "reason for a torrent");
    assert!(Source::from(answer) == source, "reason for a source");
    assert!(
        Torrent::from(Answer::LeftOut) == Torrent::Blocked,
        "a blocked torrent"
    );
    assert!(
        Source::from(Answer::LeftOut) == Source::WithoutTorrent,
        "a source with no torrent"
    );
    kani::cover!(finish == 0, "confirmed");
    kani::cover!(finish == 1 && last == 1, "refused");
    kani::cover!(finish == 2 && last == 2, "one too slow");
    kani::cover!(finish == 3 && last == 4, "no reply");
    kani::cover!(
        matches!(answer, Answer::Unconfirmed(Problem::Unknown)) && last == 1,
        "refused but still in doubt"
    );
    kani::cover!(
        finish == 0 && before.unknown == u64::MAX,
        "an untouched counter is full"
    );
}

/// Two completed items of the same batch, which need not have the same
/// outcome. Check the stage conversion used by Saving::leave and apply its
/// reason to the stage ledger. Scheduling and storage are outside the check.
pub(crate) fn two_ends<R>(expected: [R; 5])
where
    R: crate::stage::Reason + From<Answer> + PartialEq,
{
    use bitmagnet_stage_ledger::{Ending, Ledger, REASONS};
    use std::num::NonZeroU64;

    let mut book = Ledger::new(NonZeroU64::MIN, NonZeroU64::new(2).unwrap());
    assert!(book.take() && book.take());
    let mut entry = book.start().unwrap();
    let slot = kani::any_where(|&n: &usize| n < REASONS);
    let mut left = 0;
    let first = kani::any_where(|&tag: &u8| tag < 5);
    let second = kani::any_where(|&tag: &u8| tag < 5);
    for tag in [first, second] {
        let answer = match tag {
            0 => Answer::Saved,
            1 => Answer::LeftOut,
            2 => Answer::Unconfirmed(Problem::Rejected),
            3 => Answer::Unconfirmed(Problem::TooSlow),
            _ => Answer::Unconfirmed(Problem::Unknown),
        };
        let reason = R::from(answer);
        let wanted = expected[usize::from(tag)];
        assert!(reason == wanted, "the reason for this item");
        assert!(book.leave(&mut entry, 1, reason.index()));
        left += u64::from(wanted.index() == slot);
        assert!(book.counts().left[slot] == left, "one departure at a time");
    }
    assert!(entry.items() == 0);
    // Cancellation after both answers must not charge either item again.
    book.end(entry, Ending::Dropped);
    let counts = book.counts();
    assert!(counts.left[slot] == left && counts.worked == 2);
    assert!(counts.dropped == 0 && counts.unsure == 0);
    assert!(counts.at_work == 0 && counts.free == 1);
    kani::cover!(first == 4 && second == 4, "two unknowns");
    kani::cover!(first == 1 && second == 0, "a save after an omission");
    kani::cover!(first == 2 && second == 3, "different failures");
    kani::cover!(first == 0 && second == 4, "success then uncertainty");
}
