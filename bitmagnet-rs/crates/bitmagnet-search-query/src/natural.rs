//! The order of labels and tags for a reader.

use std::cmp::Ordering;

/// Compares as Go's `natsort` does: run by run, digits by their value and everything else as text. So
/// `a2` comes before `a10`, and `a1` before `a-b`.
///
/// Different from Go on purpose: `1` always comes before `01`, where Go's answer depends on which of
/// them it is given first. And a number of any length counts by its value, where Go takes one that
/// doesn't fit in 64 bits for text.
#[must_use]
pub fn natural_cmp(left: &str, right: &str) -> Ordering {
    let (mut left_rest, mut right_rest) = (left, right);
    while !left_rest.is_empty() && !right_rest.is_empty() {
        let (left_run, right_run);
        (left_run, left_rest) = first_run(left_rest);
        (right_run, right_rest) = first_run(right_rest);
        let order = match (value(left_run), value(right_run)) {
            (Some(left), Some(right)) => left.len().cmp(&right.len()).then(left.cmp(right)),
            _ => left_run.cmp(right_run),
        };
        if order.is_ne() {
            return order;
        }
    }
    // Either one of them is over, or they differ at most in zeros before a number.
    left_rest
        .len()
        .cmp(&right_rest.len())
        .then(left.len().cmp(&right.len()))
        .then(left.cmp(right))
}

/// The first digits, or the text before the first digit, and what follows.
fn first_run(text: &str) -> (&str, &str) {
    let is_number = text.starts_with(|first: char| first.is_ascii_digit());
    let end = text.find(|next: char| next.is_ascii_digit() != is_number);
    text.split_at(end.unwrap_or(text.len()))
}

/// The digits that count, if this run is a number.
fn value(run: &str) -> Option<&str> {
    run.starts_with(|first: char| first.is_ascii_digit())
        .then(|| run.trim_start_matches('0'))
}

#[cfg(test)]
mod tests {
    use super::natural_cmp;

    #[test]
    fn labels_have_the_order_of_go() {
        // Go's natsort.Compare gives this order for each two of them, except for `a1` and `a01`.
        let in_order = [
            "1a", "9", "10", "1080p", "A1", "a", "a1", "a01", "a1-", "a1b", "a2", "a10", "a 1",
            "a-b", "ab", "e", "x2", "x264-hq", "é",
        ];
        for (at, left) in in_order.iter().enumerate() {
            for (to, right) in in_order.iter().enumerate() {
                assert_eq!(
                    natural_cmp(left, right),
                    at.cmp(&to),
                    "{left:?} and {right:?}"
                );
            }
        }
    }

    #[test]
    fn a_number_can_have_any_length() {
        assert!(natural_cmp("a99999999999999999998", "a99999999999999999999").is_lt());
        assert!(natural_cmp("a99999999999999999999", "a100000000000000000000").is_lt());
        assert!(natural_cmp("", "a").is_lt());
    }
}
