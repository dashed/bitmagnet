//! One step of sending nodes back. The accepted prefix is arbitrary. It and
//! the remaining suffix partition one answer. These counters have no other writers.

use super::{NodeQueryCounts, NodesLeft, WentBack};

#[kani::proof]
#[kani::unwind(3)]
fn every_remaining_node_has_one_outcome() {
    let (total, prefix): (usize, usize) = kani::any();
    kani::assume(prefix < total);
    let remaining = total - prefix;
    let counts = NodeQueryCounts::default();
    counts.nodes.add(total);
    counts.nodes_queued.add(prefix);
    let left = NodesLeft {
        count: remaining,
        counts: &counts,
    };

    let event = kani::any_where(|&event: &u8| event < 4);
    let kept = match event {
        0 => left.offered(WentBack::Queued),
        1 => left.offered(WentBack::TooLate),
        2 => left.offered(WentBack::Closed),
        _ => {
            drop(left);
            None
        }
    };
    let accepted = prefix + usize::from(event == 0);
    let late = if event == 1 { remaining } else { 0 };
    let closed = if event == 2 { remaining } else { 0 };
    let cancelled = if event == 3 { remaining } else { 0 };
    let pending = total - accepted - late - closed - cancelled;
    assert!(
        kept.is_some() == (pending != 0),
        "an accepted prefix keeps its suffix"
    );
    assert!(kept.as_ref().map_or(0, |left| left.count) == pending);
    assert!(
        counts.nodes_task_dropped.as_usize() == cancelled,
        "only an interrupted task drops the suffix"
    );
    drop(kept);
    assert!(counts.nodes.as_usize() == total);
    assert!(
        counts.nodes_queued.as_usize() == accepted,
        "every successful offer counts"
    );
    assert!(
        counts.nodes_timed_out.as_usize() == late,
        "only a deadline charges the timed out suffix"
    );
    assert!(
        counts.nodes_closed_dropped.as_usize() == closed,
        "a closed route charges the whole suffix"
    );
    assert!(counts.nodes_task_dropped.as_usize() == cancelled + pending);

    kani::cover!(
        event == 0 && accepted == total,
        "the final node is accepted"
    );
    kani::cover!(pending > 0, "a prefix is accepted and the task then drops");
    kani::cover!(prefix > 0 && late > 0, "a deadline after a prefix");
    kani::cover!(
        prefix > 0 && closed > 0,
        "the way back closes after a prefix"
    );
    kani::cover!(prefix == 0 && cancelled > 0, "the first offer is cancelled");
    kani::cover!(prefix > 0 && cancelled > 0, "a later offer is cancelled");
    kani::cover!(late == usize::MAX, "even a full-width suffix is charged");
}
