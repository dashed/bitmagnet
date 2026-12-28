//! One reply and one release of a prefix. The previous prefix, the two lengths and the
//! position are arbitrary. A busy writer that is still in flight belongs to the stage ledger.

use crate::persist_source::Why as Source;
use crate::persist_torrent_worker::Why as Torrent;

use super::{Answer, Ended, InDoubt, Problem, SaveError, WriteCounts};

#[kani::proof]
#[kani::unwind(3)]
fn only_items_still_in_doubt_keep_the_group_unsure() {
    assert!(InDoubt::default().maybe_saved == 0);
    let (old, tried, left, at): (usize, usize, usize, usize) = kani::any();
    let mut group = InDoubt { maybe_saved: old };
    let reply = kani::any_where(|&n: &u8| n <= 5);
    let error = match reply {
        0 => None,
        1 => Some(SaveError::Busy(Box::new(std::fmt::Error))),
        2 => Some(SaveError::Rejected(Box::new(std::fmt::Error))),
        3 => Some(SaveError::TooMuch(Box::new(std::fmt::Error))),
        4 => Some(SaveError::Failed(Box::new(std::fmt::Error))),
        _ => Some(SaveError::Unknown(Box::new(std::fmt::Error))),
    };
    let lost = reply == 5;
    let covered = at < old || (lost && at < tried);
    let unsure = group.tried(tried, error.as_ref());
    assert!(
        (at < group.maybe_saved) == covered,
        "an unheard try adds exactly its own items"
    );
    assert!(
        unsure == (old > 0 || (lost && tried > 0)),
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
    kani::cover!(lost && tried == 0 && old == 0 && !unsure);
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
