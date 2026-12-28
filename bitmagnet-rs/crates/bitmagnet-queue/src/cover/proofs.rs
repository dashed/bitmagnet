//! The identifiers that an ordinary change sends to the job constructor.
//! These are the keys of the already collected set, in iteration order.

use super::*;

/// All lists of up to three full hashes, for any nonzero job size.
#[kani::proof]
#[kani::unwind(4)]
fn every_group_has_its_part_of_the_changes() {
    let bytes: [[u8; 20]; 3] = kani::any();
    let count = kani::any_where(|count: &usize| *count <= bytes.len());
    let limit = NonZeroUsize::new(kani::any()).unwrap_or(NonZeroUsize::MAX);
    let byte = kani::any_where(|i: &usize| *i < bytes[0].len());
    let hashes = bytes.map(InfoHash::new);
    let mut at = 0;
    for group in groups(&hashes[..count], limit) {
        let start = at;
        for torrent in group {
            assert!(at < count);
            assert!(torrent.as_bytes()[byte] == bytes[at][byte]);
            at += 1;
        }
        assert!(at > start);
        assert!(at - start == limit.get().min(count - start));
    }
    assert!(at == count);
    kani::cover!(count == 0, "nothing changed");
    kani::cover!(count == 3 && limit.get() == 2, "one full job and one more");
    kani::cover!(
        count == 3 && limit == NonZeroUsize::MAX,
        "all changes in one job"
    );
    kani::cover!(count == 3 && limit.get() == 1, "one job for each torrent");
}
