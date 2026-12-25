use super::*;

const ENDS: [End; 6] = [
    End::Found,
    End::Failed,
    End::Unreadable,
    End::Busy,
    End::NoAnswer,
    End::NoRoom,
];

const YEARS: u64 = MINUTES - LONGEST - 1;

fn key(group: Group, print: u64) -> Key {
    Key {
        group,
        mark: print * REST_OF_MARK + 12_345,
    }
}

const fn known_as(failures: u64, rests: bool) -> Known {
    Known { failures, rests }
}

/// The same rule once more, with the time as it is and any number of bits.
#[derive(Clone, Copy)]
struct Plain {
    print: u64,
    failures: u64,
    until: u64,
}

struct PlainMemory(Vec<Option<Plain>>);

impl PlainMemory {
    fn known(&self, key: Key, now: u64) -> Known {
        let print = key.mark >> 23;
        let found = self.0.iter().flatten().find(|entry| entry.print == print);
        known_as(
            found.map_or(0, |entry| entry.failures),
            key.group != Group::AsBefore && found.is_some_and(|entry| entry.until > now),
        )
    }

    fn ended(&mut self, key: Key, now: u64, end: End) {
        let print = key.mark >> 23;
        let Known { failures, rests } = self.known(key, now);
        let place = |entry: &Option<Plain>| entry.is_some_and(|entry| entry.print == print);
        let at = self.0.iter().position(place);
        let (hours, minutes, failures) = match end {
            End::Found => {
                if let Some(at) = at {
                    self.0[at] = None;
                }
                return;
            }
            End::NoAnswer | End::NoRoom => return,
            _ if rests => return,
            End::Failed => ([1, 2, 4, 6, 6][failures as usize], 0, (failures + 1).min(4)),
            End::Unreadable => (6, 0, 4),
            End::Busy => (0, 10, failures),
        };
        let first_to_go = |at: &usize| self.0[*at].map(|entry| entry.until);
        let at = at.unwrap_or_else(|| (0..self.0.len()).min_by_key(first_to_go).unwrap());
        self.0[at] = Some(Plain {
            print,
            failures,
            until: now + hours * 60 + minutes,
        });
    }
}

/// Numbers that look random, and are the same each time.
struct Numbers(u64);

impl Numbers {
    fn below(&mut self, limit: usize) -> usize {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        ((self.0 >> 33) % limit as u64) as usize
    }

    fn of<T: Copy>(&mut self, all: &[T]) -> T {
        all[self.below(all.len())]
    }
}

#[test]
fn it_does_what_the_plain_memory_does() {
    let prints = [0, 1, 2, 3, (1 << 41) - 1];
    let groups = [Group::AsBefore, Group::ByHash, Group::ByAddress];
    let (mut rested, mut was_full) = (0, 0);
    for seed in 0..4_000 {
        let mut numbers = Numbers(seed);
        let size = 1 + numbers.below(5);
        let mut bucket = vec![Entry::FREE; size];
        let mut plain = PlainMemory(vec![None; size]);
        // In some of them the minutes begin again.
        let mut now = numbers.of(&[0, 7, MINUTES - 200, 5 * MINUTES - 1]);
        for _ in 0..60 {
            now += numbers.of(&[0, 0, 1, 9, 10, 59, 60, 61, 120, 240, 359, 360, 361]);
            let key = key(numbers.of(&groups), numbers.of(&prints));
            for print in prints {
                let key = Key {
                    mark: print << 23,
                    ..key
                };
                assert_eq!(known(&bucket, key, now), plain.known(key, now), "{seed}");
            }
            rested += usize::from(plain.known(key, now).rests);
            was_full += usize::from(plain.0.iter().all(Option::is_some));
            // Most lookups fail.
            let end = numbers.of(&[ENDS.as_slice(), &[End::Failed; 6]].concat());
            ended(&mut bucket, key, now, end);
            plain.ended(key, now, end);
        }
    }
    assert!(rested > 10_000, "{rested}");
    assert!(was_full > 10_000, "{was_full}");
}

#[test]
fn each_rest_is_longer_up_to_six_hours() {
    for group in [Group::ByHash, Group::ByAddress] {
        let (key, mut now) = (key(group, 5), 1_000);
        let mut bucket = [Entry::FREE; 8];
        for (before, minutes) in [(0, 60), (1, 120), (2, 240), (3, 360), (4, 360), (4, 360)] {
            assert_eq!(known(&bucket, key, now), known_as(before, false));
            ended(&mut bucket, key, now, End::Failed);
            let after = (before + 1).min(4);
            assert_eq!(known(&bucket, key, now), known_as(after, true));
            assert_eq!(
                known(&bucket, key, now + minutes - 1),
                known_as(after, true)
            );
            now += minutes;
        }
    }
}

#[test]
fn a_hash_as_before_never_rests_and_its_failures_are_known() {
    let key = key(Group::AsBefore, 5);
    let mut bucket = [Entry::FREE; 8];
    for failures in [1, 2, 3, 4, 4] {
        ended(&mut bucket, key, 9, End::Failed);
        assert_eq!(known(&bucket, key, 9), known_as(failures, false));
    }
}

#[test]
fn an_unreadable_one_rests_longest_at_once() {
    let key = key(Group::ByHash, 5);
    let mut bucket = [Entry::FREE; 8];
    ended(&mut bucket, key, 9, End::Unreadable);
    assert_eq!(known(&bucket, key, 9 + 359), known_as(4, true));
    assert_eq!(known(&bucket, key, 9 + 360), known_as(4, false));
}

#[test]
fn a_busy_one_rests_shortly_and_has_not_failed() {
    let key = key(Group::ByHash, 0);
    let mut bucket = [Entry::FREE; 8];
    // The rest ends in the first minute. All bits of the entry but one are zero then.
    let now = MINUTES - 10;
    ended(&mut bucket, key, now, End::Busy);
    assert_eq!(known(&bucket, key, now + 9), known_as(0, true));
    assert_eq!(known(&bucket, key, now + 10), known_as(0, false));
    ended(&mut bucket, key, now + 10, End::Failed);
    ended(&mut bucket, key, now + 70, End::Busy);
    assert_eq!(known(&bucket, key, now + 79), known_as(1, true));
}

#[test]
fn during_a_rest_only_a_find_changes_something() {
    let key = key(Group::ByHash, 5);
    for end in ENDS {
        let mut bucket = [Entry::FREE; 8];
        ended(&mut bucket, key, 100, End::Failed);
        ended(&mut bucket, key, 130, end);
        let after = if end == End::Found {
            known_as(0, false)
        } else {
            known_as(1, true)
        };
        assert_eq!(known(&bucket, key, 159), after, "{end:?}");
        assert!(!known(&bucket, key, 160).rests, "{end:?}");
    }
}

#[test]
fn a_full_bucket_forgets_the_rest_that_ends_first() {
    let [long, over, short, new] = [1, 2, 3, 4].map(|print| key(Group::ByHash, print));
    let mut bucket = [Entry::FREE; 3];
    ended(&mut bucket, over, 0, End::Busy);
    ended(&mut bucket, long, 100, End::Unreadable);
    ended(&mut bucket, short, 100, End::Failed);
    ended(&mut bucket, new, 100, End::Unreadable);
    let rest = |bucket: &[Entry]| [long, over, short, new].map(|key| known(bucket, key, 100).rests);
    assert_eq!(rest(&bucket), [true, false, true, true]);
    ended(&mut bucket, over, 100, End::Unreadable);
    assert_eq!(rest(&bucket), [true, true, false, true]);
}

#[test]
fn a_rest_that_is_long_over_stays_over() {
    let key = key(Group::ByHash, 5);
    let mut bucket = [Entry::FREE; 1];
    ended(&mut bucket, key, 0, End::Failed);
    for later in [60, 61, 10_000, YEARS] {
        assert_eq!(known(&bucket, key, later), known_as(1, false), "{later}");
    }
    // It is there again after almost two years, and no longer than any other.
    let resting = (YEARS..YEARS + MINUTES).filter(|now| known(&bucket, key, *now).rests);
    assert_eq!(resting.count() as u64, LONGEST);
}

#[test]
fn no_input_is_too_large() {
    let mark = u64::MAX;
    for group in [Group::AsBefore, Group::ByHash, Group::ByAddress] {
        for end in ENDS {
            let key = Key { group, mark };
            for size in 0..3 {
                let mut bucket = vec![Entry::FREE; size];
                ended(&mut bucket, key, u64::MAX, end);
                ended(&mut bucket, key, u64::MAX, End::Failed);
                let rests = size > 0 && group != Group::AsBefore;
                assert_eq!(known(&bucket, key, u64::MAX).rests, rests);
            }
        }
    }
}

#[test]
fn half_of_them_is_two_quarters() {
    let mut hash = [255; 20];
    let mut count = |which, group| {
        let in_group = |last: &u8| {
            hash[19] = *last;
            group_of(which, &hash) == group
        };
        (0..=255).filter(in_group).count()
    };
    let groups = [Group::AsBefore, Group::ByHash, Group::ByAddress];
    assert_eq!(groups.map(|group| count(Which::Count, group)), [256, 0, 0]);
    assert_eq!(groups.map(|group| count(Which::Half, group)), [128, 64, 64]);
    assert_eq!(groups.map(|group| count(Which::All, group)), [0, 256, 0]);
    let by_address = groups.map(|group| count(Which::AllByAddress, group));
    assert_eq!(by_address, [0, 0, 256]);
}

#[test]
fn half_decides_as_the_go_crawler_does() {
    let mut hash = [0; 20];
    let groups = [0, 1, 2, 3].map(|last| {
        hash[19] = 0xf0 + last;
        group_of(Which::Half, &hash)
    });
    use Group::{AsBefore, ByAddress, ByHash};
    assert_eq!(groups, [ByHash, AsBefore, ByAddress, AsBefore]);
}
