//! How long a job pauses whose claim was lost.

#[cfg(kani)]
mod proofs;

/// The first pause: ten minutes.
const FIRST: u32 = 600;
/// The longest one: a day. So a job whose process dies each time still runs once a day,
/// and somebody can see it.
const LONGEST: u32 = 86_400;
/// From so many pauses on, the double would be longer than that.
const DOUBLINGS: u32 = 8;

/// The seconds that a job pauses which has paused `pauses` times before. Each pause is
/// twice as long as the last. If it stayed short, two such jobs could take turns, and
/// no other job would ever run.
pub(crate) const fn seconds(pauses: u32) -> u32 {
    if pauses < DOUBLINGS {
        FIRST << pauses
    } else {
        LONGEST
    }
}

#[cfg(test)]
mod tests {
    use super::seconds;

    #[test]
    fn a_pause_doubles_up_to_a_day() {
        let pauses = [0, 1, 2, 6, 7, 8, 9, 31, 32, u32::MAX].map(seconds);
        assert_eq!(
            pauses,
            [600, 1_200, 2_400, 38_400, 76_800, 86_400, 86_400, 86_400, 86_400, 86_400]
        );
    }
}
