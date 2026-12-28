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

/// A single question with at most one peer. The translated plan checks arbitrary lists.
/// Here the stage must give the books the right reason, or keep its result intact.
#[kani::proof]
#[kani::unwind(3)]
fn how_a_node_question_ends_in_the_stage() {
    use crate::lookup_end::EndsLookup;
    use crate::stage::{Reason, Rest};
    use crate::{get_peers, scrape};
    use bitmagnet_dht::DhtLookupEnd;
    use bitmagnet_node_answers::{after_get_peers, after_scrape, Answer, Asked, Question};
    use get_peers::Why as Peers;
    use scrape::Why as Counts;

    #[derive(kani::Arbitrary, Clone, Copy)]
    enum Event {
        Busy,
        Silent,
        Stopped,
        Empty,
        WithPeer,
    }
    use Event::*;

    fn reply<T>(event: Event, knows: T) -> Asked<Answer<(), (), T>> {
        match event {
            Busy => Asked::NotSent,
            Silent => Asked::NoAnswer,
            Stopped => Asked::Stopped,
            Empty | WithPeer => Asked::Answer(Answer {
                id: (),
                nodes: vec![],
                knows,
            }),
        }
    }

    let event = kani::any();
    let (hash, node, peer, counts): (u8, u8, u8, u8) = kani::any();
    let question = Question { hash, node };
    let values = if matches!(event, WithPeer) {
        vec![peer]
    } else {
        vec![]
    };
    let peers = after_get_peers(question, reply(event, values));
    let scrape = after_scrape(question, reply(event, counts));
    let p: Result<_, Rest<Peers>> = super::for_stage(peers.becomes);
    let s: Result<_, Rest<Counts>> = super::for_stage(scrape.becomes);

    assert!(
        match (&p, event) {
            (Err(Rest::Leave(Peers::NotSent)), Busy)
            | (Err(Rest::Leave(Peers::NoAnswer)), Silent)
            | (Err(Rest::GivenUp), Stopped)
            | (Err(Rest::Leave(Peers::NoPeers)), Empty) => true,
            (Ok(found), WithPeer) =>
                found.hash == hash && found.node == node && found.knows.as_slice() == [peer],
            _ => false,
        },
        "get-peers keeps its result or the right reason"
    );
    assert!(
        match (&s, event) {
            (Err(Rest::Leave(Counts::NotSent)), Busy)
            | (Err(Rest::Leave(Counts::NoAnswer)), Silent)
            | (Err(Rest::GivenUp), Stopped) => true,
            (Ok(found), Empty | WithPeer) =>
                found.hash == hash && found.node == node && found.knows == counts,
            _ => false,
        },
        "scrape keeps its counts or the right reason"
    );
    assert!(
        Peers::NotSent.index() != Peers::NoAnswer.index()
            && Peers::NoPeers.index() != Peers::NotSent.index()
            && Peers::NoPeers.index() != Peers::NoAnswer.index()
            && Counts::NotSent.index() != Counts::NoAnswer.index(),
        "each stage has separate slots for its reasons"
    );
    assert!(
        Peers::GOES_ON.is_none()
            && Peers::NotSent.lookup_end().is_none()
            && Peers::NoAnswer.lookup_end() == Some(DhtLookupEnd::NoAnswer)
            && Peers::NoPeers.lookup_end() == Some(DhtLookupEnd::Failed),
        "only an empty answer or silence ends the lookup here"
    );

    kani::cover!(matches!(event, Busy));
    kani::cover!(matches!(event, Silent));
    kani::cover!(matches!(event, Stopped));
    kani::cover!(matches!(event, Empty) && s.is_ok());
    kani::cover!(p.is_ok() && s.is_ok() && peer != node && hash != peer && node != hash);
}
