use std::net::Ipv4Addr;
use std::time::Duration;

use tokio::time::advance;

use super::*;

const MINUTE: Duration = Duration::from_secs(60);
const HOUR: Duration = Duration::from_secs(60 * 60);

/// With `half` it depends on the last two bits how a hash rests.
const AS_BEFORE: u8 = 1;
const BY_HASH: u8 = 4;
const BY_ADDRESS: u8 = 6;

fn id(last: u8) -> Id20 {
    let mut bytes = [9; 20];
    bytes[19] = last;
    Id20::from_slice(&bytes).unwrap()
}

fn node(last: u8) -> IpAddr {
    Ipv4Addr::new(192, 0, 2, last).into()
}

fn small(which: DhtWhichHashesRest) -> DhtTriedInfoHashes {
    DhtTriedInfoHashes::with_size(Some(which), 4, 8)
}

/// As if so many other hashes had gone on, which makes a filter forget.
fn forgets(tried: &DhtTriedInfoHashes) -> DhtTriedInfoHashes {
    let resting = tried.resting.as_ref().map(|old| {
        Arc::new(Resting {
            which: old.which,
            lately: DhtInfoHashDeduper::new(),
            key: old.key.clone(),
            began: old.began,
            entries: Mutex::new(old.entries.lock().unwrap().clone()),
            places_of_a_bucket: old.places_of_a_bucket,
            counts: Counts::default(),
        })
    });
    DhtTriedInfoHashes {
        lately: DhtInfoHashDeduper::new(),
        resting,
    }
}

#[tokio::test(start_paused = true)]
async fn a_hash_goes_on_after_its_rest_and_not_before() {
    let mut tried = small(DhtWhichHashesRest::Half);
    for last in [BY_HASH, BY_ADDRESS] {
        for minutes in [60, 120, 240, 360, 360] {
            assert!(tried.goes_on(id(last), node(1)));
            tried.ended(id(last), node(1), DhtLookupEnd::Failed);
            tried = forgets(&tried);
            advance(MINUTE * (minutes - 1)).await;
            assert!(!tried.goes_on(id(last), node(1)));
            advance(MINUTE).await;
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_hash_rests_for_everybody_or_for_one_address() {
    let tried = small(DhtWhichHashesRest::Half);
    for last in [AS_BEFORE, BY_HASH, BY_ADDRESS] {
        tried.ended(id(last), node(1), DhtLookupEnd::Failed);
    }
    let go_on = |sender| {
        let tried = forgets(&tried);
        [AS_BEFORE, BY_HASH, BY_ADDRESS].map(|last| tried.goes_on(id(last), sender))
    };
    assert_eq!(go_on(node(1)), [true, false, false]);
    assert_eq!(go_on(node(2)), [true, false, true]);
    // The same address, written as one of IPv6.
    let IpAddr::V4(first) = node(1) else {
        unreachable!("it was made of four bytes");
    };
    assert_eq!(go_on(first.to_ipv6_mapped().into()), [true, false, false]);
}

/// The filter alone would keep one that turns up often for as long as it does.
#[tokio::test(start_paused = true)]
async fn a_hash_that_turns_up_often_has_its_turn_after_the_rest() {
    let tried = small(DhtWhichHashesRest::All);
    let hash = id(BY_HASH);
    assert!(tried.goes_on(hash, node(1)));
    tried.ended(hash, node(1), DhtLookupEnd::Failed);
    let lately = &tried.resting.as_ref().unwrap().lately;
    let mut others = 0_u32;
    while lately.test_or_add(hash) {
        // It takes another hash to make the filter forget. This one is added again in vain.
        let mut other = [0; 20];
        other[..4].copy_from_slice(&others.to_be_bytes());
        assert!(!tried.goes_on(hash, node(1)));
        let _ = lately.test_and_add(Id20::from_slice(&other).unwrap());
        others += 1;
        assert!(others < 3_000_000, "it is never forgotten");
    }
}

#[tokio::test]
async fn without_a_setting_nothing_rests_and_nothing_is_counted() {
    let tried = DhtTriedInfoHashes::new(None);
    let hash = id(BY_HASH);
    assert!(tried.goes_on(hash, node(1)));
    assert!(!tried.goes_on(hash, node(1)));
    for end in [
        DhtLookupEnd::Found,
        DhtLookupEnd::Failed,
        DhtLookupEnd::Unreadable,
        DhtLookupEnd::Busy,
        DhtLookupEnd::NoAnswer,
    ] {
        tried.ended(hash, node(1), end);
        assert!(!tried.goes_on(hash, node(1)), "{end:?}");
        assert!(forgets(&tried).goes_on(hash, node(1)), "{end:?}");
    }
    tried.ended(hash, node(1), DhtLookupEnd::NoRoom);
    assert!(tried.goes_on(hash, node(1)));
    assert!(!tried.goes_on(hash, node(1)));
    assert_eq!(tried.counts(), DhtTriedInfoHashesCounts::default());
}

#[tokio::test]
async fn one_without_room_has_another_turn_at_once() {
    let tried = small(DhtWhichHashesRest::Half);
    for last in [AS_BEFORE, BY_HASH, BY_ADDRESS] {
        assert!(tried.goes_on(id(last), node(1)));
        assert!(!tried.goes_on(id(last), node(1)));
        tried.ended(id(last), node(1), DhtLookupEnd::NoRoom);
        assert!(tried.goes_on(id(last), node(1)));
        assert!(!tried.goes_on(id(last), node(1)));
    }
}

#[tokio::test(start_paused = true)]
async fn it_counts_by_how_a_hash_rests() {
    let tried = small(DhtWhichHashesRest::Half);
    let hash = id(BY_ADDRESS);
    assert!(tried.goes_on(hash, node(1)));
    assert!(!tried.goes_on(hash, node(1)));
    tried.ended(hash, node(1), DhtLookupEnd::Failed);
    assert!(!tried.goes_on(hash, node(1)));
    advance(HOUR).await;
    tried.ended(hash, node(1), DhtLookupEnd::Unreadable);
    tried.ended(id(AS_BEFORE), node(1), DhtLookupEnd::Found);
    let counts = tried.counts();
    assert_eq!((counts.sampled.len(), counts.lookups.len()), (9, 90));
    let sampled = counts.sampled.into_iter().filter(|(_, count)| *count > 0);
    assert_eq!(
        sampled.collect::<Vec<_>>(),
        [
            (["by_address", "goes_on"], 1),
            (["by_address", "rests"], 1),
            (["by_address", "ignored"], 1),
        ]
    );
    let lookups = counts.lookups.into_iter().filter(|(_, count)| *count > 0);
    assert_eq!(
        lookups.collect::<Vec<_>>(),
        [
            (["as_before", "0", "found"], 1),
            (["by_address", "0", "failed"], 1),
            (["by_address", "1", "unreadable"], 1),
        ]
    );
}

#[test]
fn each_count_has_a_place_of_its_own() {
    let groups = GROUPS.map(|(group, _)| group as usize);
    let sampled = SAMPLED.map(|(sampled, _)| sampled as usize);
    let ends = ENDS.map(|(end, _)| end as usize);
    assert_eq!(groups, [0, 1, 2]);
    assert_eq!(sampled, [0, 1, 2]);
    assert_eq!(ends, [0, 1, 2, 3, 4, 5]);
}

/// The buckets are as many as they should be, and each hash has one.
#[tokio::test]
async fn the_memory_has_room_for_many_hashes() {
    let tried = small(DhtWhichHashesRest::All);
    let resting = tried.resting.as_ref().unwrap();
    assert_eq!(size_of::<Entry>() * BUCKETS * PLACES_OF_A_BUCKET, 128 << 20);
    let mut buckets = [false; 4];
    for last in 0..=255 {
        let key = resting.key(id(last), node(1));
        buckets[(key.mark % 4) as usize] = true;
        assert_eq!(resting.with_bucket(key, |bucket, _| bucket.len()), 8);
    }
    assert_eq!(buckets, [true; 4]);
}
