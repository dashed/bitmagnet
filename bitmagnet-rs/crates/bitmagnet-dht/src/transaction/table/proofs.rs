//! Proofs about the table of the transaction IDs, run by Kani.
//!
//! Each one is about one step from any table of three IDs, whatever led to it, so it holds after any
//! history. The registry has 65,536 IDs. Nothing in the table depends on their number but how often a loop
//! runs. An answer goes to a number here instead of a channel.

use std::net::{Ipv4Addr, Ipv6Addr, SocketAddrV4, SocketAddrV6};

use super::*;

const IDS: usize = 3;

fn any_node() -> SocketAddr {
    if kani::any() {
        SocketAddrV4::new(Ipv4Addr::from(kani::any::<[u8; 4]>()), kani::any()).into()
    } else {
        let ip = Ipv6Addr::from(kani::any::<[u8; 16]>());
        SocketAddrV6::new(ip, kani::any(), kani::any(), kani::any()).into()
    }
}

fn any_time() -> Duration {
    Duration::new(kani::any(), kani::any_where(|&nanos| nanos < 1_000_000_000))
}

fn any_slot() -> Slot<u8> {
    match kani::any_where(|&kind: &u8| kind < 3) {
        0 => Slot::Free,
        1 => Slot::Open {
            asked: any_node(),
            way: kani::any(),
        },
        _ => Slot::Resting {
            asked: any_node(),
            until: any_time(),
        },
    }
}

fn any_table() -> (Table<u8>, [Slot<u8>; IDS]) {
    let slots = [any_slot(), any_slot(), any_slot()];
    (
        Table {
            slots: slots.to_vec(),
        },
        slots,
    )
}

/// No query has the ID, and no answer with it can still come.
fn is_free(slot: Slot<u8>, now: Duration) -> bool {
    match slot {
        Slot::Free => true,
        Slot::Open { .. } => false,
        Slot::Resting { until, .. } => until <= now,
    }
}

fn is_open(slot: Slot<u8>) -> bool {
    matches!(slot, Slot::Open { .. })
}

#[kani::proof]
#[kani::unwind(4)]
fn a_new_query_gets_an_id_that_is_free_or_else_the_one_whose_rest_ends_first() {
    let (mut table, before) = any_table();
    let (now, asked, way) = (any_time(), any_node(), kani::any());

    let ticket = table.open(now, asked, way, || Ok::<u16, ()>(kani::any()));

    let place = kani::any_where(|&place: &usize| place < IDS);
    let Ok(ticket) = ticket else {
        assert!(table.slots[place] == before[place], "nothing has changed");
        return;
    };
    let id = usize::from(ticket.id());
    assert!(!is_open(before[id]), "an open query keeps its ID");
    if let (false, Slot::Resting { until, .. }) = (is_free(before[id], now), before[id]) {
        assert!(!is_free(before[place], now), "a free ID goes first");
        if let Slot::Resting { until: other, .. } = before[place] {
            assert!(until <= other, "the others rest longer");
        }
    }
    let expected = if place == id {
        Slot::Open {
            asked,
            way: Some(way),
        }
    } else {
        before[place]
    };
    assert!(table.slots[place] == expected, "only this ID has changed");
    kani::cover!(before[id] == Slot::Free, "an ID that was never used");
    kani::cover!(
        before[id] != Slot::Free && is_free(before[id], now),
        "one that has rested"
    );
    kani::cover!(
        !is_free(before[id], now) && is_open(before[place]),
        "one that still rests, beside an open one"
    );
    kani::cover!(
        before
            .into_iter()
            .all(|slot| !is_free(slot, now) && !is_open(slot)),
        "all rest, and none of them for long enough"
    );
}

#[kani::proof]
#[kani::unwind(4)]
fn a_new_query_gets_no_id_only_if_all_are_open_or_the_source_fails() {
    let (mut table, before) = any_table();
    let now = any_time();
    let mut drawn = [None; IDS];
    let mut times = 0;

    let opened = table.open(now, any_node(), kani::any(), || {
        let id: Result<u16, ()> = kani::any();
        drawn[times] = Some(id);
        times += 1;
        id
    });

    let all_are_open = before.into_iter().all(is_open);
    let one_is_free = before.into_iter().any(|slot| is_free(slot, now));
    match opened {
        Ok(_) => assert!(!all_are_open),
        Err(NotOpened::AllAreOpen) => assert!(all_are_open && times == 1),
        Err(NotOpened::NoId(())) => assert!(drawn[times - 1] == Some(Err(()))),
        Err(NotOpened::OnlyTakenIds) => {
            assert!(one_is_free && times == IDS);
            let one = drawn[kani::any_where(|&place: &usize| place < IDS)];
            if let Some(Ok(id @ 0..3)) = one {
                assert!(!is_free(before[usize::from(id)], now), "it was taken");
            }
        }
    }
    kani::cover!(all_are_open, "all are open");
    kani::cover!(
        matches!(opened, Err(NotOpened::OnlyTakenIds)),
        "only taken ones come up"
    );
    kani::cover!(matches!(opened, Err(NotOpened::NoId(()))), "no ID comes up");
    kani::cover!(opened.is_ok() && !one_is_free, "none was free");
}

#[kani::proof]
#[kani::unwind(4)]
fn an_answer_ends_only_the_wait_of_the_query_that_has_its_id_and_asked_this_node() {
    let (mut table, before) = any_table();
    let (now, id, from) = (any_time(), kani::any(), any_node());

    let answer = table.answer(now, id, from);

    let slot = before.get(usize::from(id)).copied().unwrap_or(Slot::Free);
    let expected = match slot {
        Slot::Open { asked, way } if asked == from => match way {
            Some(way) => Answer::First(way),
            None => Answer::Second,
        },
        Slot::Open { asked, .. } => Answer::Mismatch { asked },
        Slot::Resting { asked, until } if asked == from && now < until => Answer::Late,
        Slot::Resting { .. } | Slot::Free => Answer::Unknown,
    };
    assert!(answer == expected, "the registry hears what it was");
    let place = kani::any_where(|&place: &usize| place < IDS);
    let after = match before[place] {
        Slot::Open { asked, .. } if place == usize::from(id) && asked == from => {
            Slot::Open { asked, way: None }
        }
        same => same,
    };
    assert!(table.slots[place] == after, "nothing else has changed");
    kani::cover!(matches!(answer, Answer::First(_)), "the first answer");
    kani::cover!(answer == Answer::Second, "a second one");
    kani::cover!(answer == Answer::Late, "one after the end");
    kani::cover!(matches!(answer, Answer::Mismatch { .. }), "of another node");
    kani::cover!(answer == Answer::Unknown && id > 2, "of no query");
}

/// A query that is open, and all else is anything.
fn any_table_with_a_query() -> (Table<u8>, [Slot<u8>; IDS], Ticket, SocketAddr) {
    let id = kani::any_where(|&id: &u16| id < 3);
    let (asked, way) = (any_node(), kani::any());
    let mut slots = [any_slot(), any_slot(), any_slot()];
    slots[usize::from(id)] = Slot::Open { asked, way };
    (
        Table {
            slots: slots.to_vec(),
        },
        slots,
        Ticket { id },
        asked,
    )
}

#[kani::proof]
#[kani::unwind(4)]
fn the_id_rests_after_a_query_that_was_sent_and_is_free_after_another() {
    let (mut table, before, ticket, asked) = any_table_with_a_query();
    let id = usize::from(ticket.id());
    let until = kani::any::<bool>().then(any_time);

    match until {
        Some(until) => table.rest(ticket, until),
        None => table.free(ticket),
    }

    let place = kani::any_where(|&place: &usize| place < IDS);
    let expected = match until {
        _ if place != id => before[place],
        Some(until) => Slot::Resting { asked, until },
        None => Slot::Free,
    };
    assert!(
        table.slots[place] == expected,
        "only its own ID has changed"
    );
    kani::cover!(until.is_some() && place == id, "it was sent");
    kani::cover!(until.is_none() && place == id, "it was not");
}

/// The history that this table is there for: a query ends, any others begin, and then its answer comes.
#[kani::proof]
#[kani::unwind(4)]
fn an_answer_ends_no_other_query_while_its_id_rests_and_another_is_free() {
    let (mut table, _, ticket, asked) = any_table_with_a_query();
    let (id, until) = (ticket.id(), any_time());
    table.rest(ticket, until);

    let now = any_time();
    kani::assume(now < until);
    let one_is_free = table.slots.iter().any(|slot| is_free(*slot, now));
    let opened = table.open(now, any_node(), kani::any(), || Ok::<u16, ()>(kani::any()));
    let later = any_time();
    kani::assume(now <= later && later < until);

    if one_is_free {
        assert!(table.answer(later, id, asked) == Answer::Late);
    }
    kani::cover!(one_is_free && opened.is_ok(), "another query has begun");
    kani::cover!(
        !one_is_free && opened.is_ok(),
        "or has taken its ID, since none was free"
    );
}

#[kani::proof]
#[kani::unwind(4)]
fn the_count_is_that_of_the_open_queries() {
    let (table, slots) = any_table();
    let id: u16 = kani::any();

    let expected = slots.iter().filter(|slot| is_open(**slot)).count();
    assert_eq!(table.count_open(), expected);
    let slot = slots.get(usize::from(id)).copied();
    assert_eq!(table.is_open(id), slot.is_some_and(is_open));
    kani::cover!(expected == IDS, "all are open");
    kani::cover!(table.is_open(id), "one of them");
}
