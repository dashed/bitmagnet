//! What happened in generated histories. A test in which something never happened has not shown
//! that it goes well.

use std::collections::BTreeMap;

#[derive(Debug, Default)]
pub(super) struct Seen(BTreeMap<&'static str, u64>);

impl Seen {
    pub(super) fn count(&mut self, what: &'static str, happened: bool) {
        if happened {
            *self.0.entry(what).or_default() += 1;
        }
    }

    /// Adds what a history had. The report says how many histories had it.
    pub(super) fn add(&mut self, history: &Self) {
        for (what, times) in &history.0 {
            ephyra::label(*what);
            *self.0.entry(*what).or_default() += *times;
        }
    }

    pub(super) fn assert_all(&self, wanted: &[&'static str]) {
        for what in wanted {
            println!(
                "{:6} x {what}",
                self.0.get(what).copied().unwrap_or_default()
            );
        }
        for what in wanted {
            assert!(self.0.contains_key(what), "no history had {what}");
        }
    }
}
