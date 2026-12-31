//! Check the worker's stable partition for two distinct keys and a
//! confirmed part. Only the second key was saved. Planning flags and both
//! IPv4 suppliers are arbitrary. The database and the membership lookup
//! itself are outside this harness.
use super::{DhtInfoHashTriageRequest, InfoHash, Scrape, Scrapes};
use std::net::{Ipv4Addr, SocketAddr};

// Check an arbitrary byte of the key, along with the entire address.
fn same(sent: &DhtInfoHashTriageRequest, expected: &DhtInfoHashTriageRequest) -> bool {
    let i = kani::any_where(|i: &usize| *i < 20);

    let (SocketAddr::V4(got), SocketAddr::V4(want)) =
        (sent.source_node_addr, expected.source_node_addr)
    else {
        return false;
    };
    sent.info_hash.as_bytes()[i] == expected.info_hash.as_bytes()[i]
        && got.port() == want.port()
        && got.ip().to_bits() == want.ip().to_bits()
}

#[kani::proof]
#[kani::unwind(3)]
fn only_confirmed_members_release_their_scrapes() {
    let (a, b, first, second): (u16, u16, bool, bool) = kani::any();
    let (here, there) = (false, true);
    let (ip_a, ip_b): ([u8; 4], [u8; 4]) = kani::any();
    let left = DhtInfoHashTriageRequest {
        info_hash: InfoHash::ZERO,
        source_node_addr: SocketAddr::from((Ipv4Addr::from(ip_a), a)),
    };
    let right = DhtInfoHashTriageRequest {
        info_hash: InfoHash::from([1; 20]),
        source_node_addr: SocketAddr::from((Ipv4Addr::from(ip_b), b)),
    };
    let mut pending = Scrapes(vec![
        Scrape {
            request: left,
            is_planned: first,
        },
        Scrape {
            request: right,
            is_planned: second,
        },
    ]);
    let due = pending.release(|key| if key.as_bytes()[0] == 0 { here } else { there });

    let keep_left = first && !here;
    let keep_right = second && !there;
    let waiting = usize::from(keep_left) + usize::from(keep_right);
    assert!(
        due.len() == 2 - waiting,
        "issue exactly the eligible requests"
    );
    assert!(
        pending.0.len() == waiting,
        "retain exactly the requests still waiting"
    );
    // Check an arbitrary original position against the matching destination.
    let right_hand: bool = kani::any();
    let (keep, expected) = if right_hand {
        (keep_right, right)
    } else {
        (keep_left, left)
    };
    let slot = usize::from(right_hand && keep_left == keep);
    if keep {
        let it = &pending.0[slot];
        assert!(
            it.is_planned && same(&it.request, &expected),
            "pending request and supplier in order"
        );
    } else {
        assert!(
            same(&due[slot], &expected),
            "released request and supplier in order"
        );
    }
    kani::cover!(first && second && a != b);
    kani::cover!(!first && second && a != b);
    kani::cover!(first && !second);
    kani::cover!(!first && !second);
    kani::cover!(first && second && a == b);
}
