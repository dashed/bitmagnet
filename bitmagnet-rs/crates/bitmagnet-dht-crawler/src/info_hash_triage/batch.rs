//! Only a request creates a slot. The first accepted occurrence
//! determines where its key belongs in reply order.

use std::collections::HashMap;
use std::num::NonZeroUsize;

use super::{DhtInfoHashTriageRequest as Request, DhtTorrentTriageRow as Row, InfoHash};

// Keep the directory interface inside the batch and its proofs.
mod directory {
    use super::{HashMap, InfoHash};

    pub(crate) struct Place {
        pub(super) first: usize,
        pub(super) selected: Option<usize>,
    }

    /// A slot per distinct identity. No query about a reply creates one.
    pub(crate) trait Directory {
        fn slot(&mut self, key: InfoHash) -> &mut Option<Place>;
        fn find(&mut self, key: &InfoHash) -> Option<&mut Place>;
    }

    impl Directory for HashMap<InfoHash, Option<Place>> {
        fn slot(&mut self, key: InfoHash) -> &mut Option<Place> {
            self.entry(key).or_default()
        }

        fn find(&mut self, key: &InfoHash) -> Option<&mut Place> {
            self.get_mut(key)?.as_mut()
        }
    }
}
use self::directory::{Directory, Place};

pub(super) struct Offered<'a, D> {
    input: &'a [Request],
    places: D,
}

pub(super) struct Allowed<'a, D> {
    question: &'a [InfoHash],
    ordered: Vec<Selection<'a>>,
    places: D,
}

pub(super) struct Selection<'a> {
    pub(super) request: &'a Request,
    pub(super) row: Option<&'a Row>,
}

/// A new batch always starts with an empty map keyed by the full identity.
pub(super) fn group(input: &[Request]) -> (Vec<InfoHash>, Offered<'_, impl Directory>) {
    group_in(input, HashMap::with_capacity(input.len()))
}

fn group_in<D: Directory>(input: &[Request], mut places: D) -> (Vec<InfoHash>, Offered<'_, D>) {
    let mut keys = Vec::with_capacity(input.len());
    for (first, request) in input.iter().enumerate() {
        let slot = places.slot(request.info_hash);
        if slot.is_none() {
            *slot = Some(Place {
                first,
                selected: None,
            });
            keys.push(request.info_hash);
        }
    }
    (keys, Offered { input, places })
}

impl<'a, D: Directory> Offered<'a, D> {
    /// Count all foreign occurrences. Even one invalidates the entire answer.
    pub(super) fn allow(
        mut self,
        question: &'a [InfoHash],
    ) -> Result<Allowed<'a, D>, NonZeroUsize> {
        let mut ordered = Vec::with_capacity(self.input.len().min(question.len()));
        let mut foreign = 0;
        for key in question {
            let Some(place) = self.places.find(key) else {
                foreign += 1;
                continue;
            };
            if place.selected.is_none() {
                place.selected = Some(ordered.len());
                ordered.push(Selection {
                    request: &self.input[place.first],
                    row: None,
                });
            }
        }
        if let Some(count) = NonZeroUsize::new(foreign) {
            return Err(count);
        }
        Ok(Allowed {
            question,
            ordered,
            places: self.places,
        })
    }
}

impl<'a, D: Directory> Allowed<'a, D> {
    pub(super) fn len(&self) -> usize {
        self.ordered.len()
    }

    pub(super) fn is_empty(&self) -> bool {
        self.ordered.is_empty()
    }

    /// The database gets the exact reply, repeats included.
    pub(super) fn question(&self) -> &[InfoHash] {
        self.question
    }

    /// The final matching row wins. Ask about another name only for a missing row.
    pub(super) fn match_rows<'b>(mut self, rows: &'b [Row]) -> (Vec<Selection<'b>>, Vec<InfoHash>)
    where
        'a: 'b,
    {
        let mut ordered: Vec<Selection<'b>> = self.ordered;
        for row in rows {
            if let Some(place) = self.places.find(&row.info_hash) {
                if let Some(at) = place.selected {
                    ordered[at].row = Some(row);
                }
            }
        }
        let mut missing = Vec::with_capacity(ordered.len());
        for choice in &ordered {
            if choice.row.is_none() {
                missing.push(choice.request.info_hash);
            }
        }
        (ordered, missing)
    }
}

#[cfg(kani)]
mod proofs;
