//! Decisions on metadata with the right hash, and the reasons for refusing it.

use bitmagnet_metadata_rules::{Odd, Reason, Unreadable, Unwanted};

use prometheus::IntCounter;

use crate::stage::Counter;

const LABELS: [&str; 12] = [
    "empty",
    "bencode",
    "trailing",
    "field",
    "too_large",
    "version",
    "other_hash",
    "size",
    "files",
    "short_name",
    "small",
    "no_text",
];

/// The labels of a reason. A torrent that breaks several rules has one for each.
fn labels(reason: Reason) -> impl Iterator<Item = &'static str> {
    let labels = match reason {
        Reason::Peer | Reason::NoRoom | Reason::Busy => [None; 3],
        Reason::Unreadable(why) => {
            let label = match why {
                Unreadable::Empty => "empty",
                Unreadable::Bencode => "bencode",
                Unreadable::Trailing => "trailing",
                Unreadable::Field => "field",
                Unreadable::TooLarge => "too_large",
                Unreadable::Version => "version",
            };
            [Some(label), None, None]
        }
        Reason::Odd(Odd { hash, size, files }) => [
            hash.then_some("other_hash"),
            size.then_some("size"),
            files.then_some("files"),
        ],
        Reason::Unwanted(Unwanted { name, small, text }) => [
            name.then_some("short_name"),
            small.then_some("small"),
            text.then_some("no_text"),
        ],
    };
    labels.into_iter().flatten()
}

pub(crate) struct MetadataCounts {
    per_rule: [Counter; LABELS.len()],
    accepted: IntCounter,
    unwanted: IntCounter,
}

impl Default for MetadataCounts {
    fn default() -> Self {
        Self {
            per_rule: Default::default(),
            accepted: IntCounter::new(
                "bitmagnet_dht_crawler_metadata_policy_accepted_total",
                "Decoded torrents accepted by the local metadata rules.",
            )
            .expect("fixed counter name"),
            unwanted: IntCounter::new(
                "bitmagnet_dht_crawler_metadata_policy_unwanted_total",
                "Decoded torrents rejected by one or more local metadata rules.",
            )
            .expect("fixed counter name"),
        }
    }
}

impl MetadataCounts {
    pub(crate) fn policy(&self) -> [IntCounter; 2] {
        [self.accepted.clone(), self.unwanted.clone()]
    }

    /// The requester decoded a torrent and the local rules accepted it.
    pub(crate) fn record_accepted(&self) {
        self.accepted.inc();
    }

    pub(crate) fn refuse(&self, reason: Reason) {
        // A decoded torrent has one decision, even if several rules apply.
        if matches!(reason, Reason::Unwanted(_)) {
            self.unwanted.inc();
        }
        for (label, counter) in LABELS.iter().zip(&self.per_rule) {
            if labels(reason).any(|of_reason| of_reason == *label) {
                counter.one();
            }
        }
    }

    pub(crate) fn get(&self) -> DhtMetaInfoRefusals {
        DhtMetaInfoRefusals(self.per_rule.each_ref().map(Counter::get))
    }
}

/// How often metadata with the right hash was not taken, for each reason and in the order of [`Self::by_reason`].
/// Metadata that breaks several rules counts for each of them.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DhtMetaInfoRefusals(pub [u64; LABELS.len()]);

impl DhtMetaInfoRefusals {
    /// Each reason that there is, by its label.
    pub fn by_reason(self) -> impl Iterator<Item = (&'static str, u64)> {
        LABELS.into_iter().zip(self.0)
    }

    /// How often it would have taken more memory than any torrent gets.
    #[must_use]
    pub fn too_large(self) -> u64 {
        let mut counts = self.by_reason();
        counts
            .find_map(|(label, count)| (label == "too_large").then_some(count))
            .unwrap_or_default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Each reason that metadata with the right hash can have, by itself.
    fn reasons() -> Vec<Reason> {
        let unreadable = [
            Unreadable::Empty,
            Unreadable::Bencode,
            Unreadable::Trailing,
            Unreadable::Field,
            Unreadable::TooLarge,
            Unreadable::Version,
        ];
        let odd = |hash, size, files| Reason::Odd(Odd { hash, size, files });
        let unwanted = |name, small, text| Reason::Unwanted(Unwanted { name, small, text });
        let mut reasons: Vec<_> = unreadable.map(Reason::Unreadable).into();
        reasons.extend([
            odd(true, false, false),
            odd(false, true, false),
            odd(false, false, true),
            unwanted(true, false, false),
            unwanted(false, true, false),
            unwanted(false, false, true),
        ]);
        reasons
    }

    #[test]
    fn each_reason_has_a_counter_of_its_own() {
        for (place, reason) in reasons().into_iter().enumerate() {
            let counts = MetadataCounts::default();
            counts.refuse(reason);
            let mut expected = [0; LABELS.len()];
            expected[place] = 1;
            assert_eq!(counts.get(), DhtMetaInfoRefusals(expected), "{reason:?}");
        }
    }

    #[test]
    fn metadata_that_breaks_all_rules_counts_for_each_and_a_peer_for_none() {
        let counts = MetadataCounts::default();
        let policy = || counts.policy().map(|n| n.get());
        assert_eq!(policy(), [0, 0]);
        counts.record_accepted();
        assert_eq!(policy(), [1, 0]);
        counts.refuse(Reason::Unwanted(Unwanted {
            name: true,
            small: true,
            text: true,
        }));
        assert_eq!(policy(), [1, 1]);
        counts.refuse(Reason::Peer);
        counts.refuse(Reason::NoRoom);
        assert_eq!(policy(), [1, 1]);
        let counted = counts.get().by_reason().filter(|(_, count)| *count > 0);
        let expected = [("short_name", 1), ("small", 1), ("no_text", 1)];
        assert_eq!(counted.collect::<Vec<_>>(), expected);
    }

    #[test]
    fn too_large_is_the_one_of_that_name() {
        let counts = MetadataCounts::default();
        counts.refuse(Reason::Unreadable(Unreadable::TooLarge));
        assert_eq!(counts.get().too_large(), 1);
    }
}
