//! How the lookup of a hash ends, made from what a stage says of the hash.
//!
//! A stage gives back what becomes of each hash ([`Rest`]), and nothing else says it. So the end of
//! its lookup is made from that, here and nowhere else. What the end means for the next lookup of
//! the hash is up to [`DhtTriedInfoHashes`].

use std::net::IpAddr;

use bitmagnet_dht::{DhtLookupEnd, DhtTriedInfoHashes, Id20};

use crate::stage::{Reason, Rest};

/// The reasons of a stage in which a lookup can end.
pub(crate) trait EndsLookup: Reason {
    /// How the lookup ends if a result goes to the next stage. `None`: that stage says it.
    const GOES_ON: Option<DhtLookupEnd>;

    /// How it ends if the hash leaves for this reason. `None`: nobody was asked, so that says
    /// nothing of the hash.
    ///
    /// This names each reason, and has no arm for all others. So a new reason doesn't compile until
    /// somebody has said how the hash rests.
    fn lookup_end(self) -> Option<DhtLookupEnd>;
}

/// Hears of the lookups that end in a stage.
#[derive(Clone, Default)]
pub(crate) struct Lookups(Option<DhtTriedInfoHashes>);

impl Lookups {
    pub(crate) const fn heard_by(tried: DhtTriedInfoHashes) -> Self {
        Self(Some(tried))
    }

    /// The stage is through with this hash, which the node at `sender` has named.
    pub(crate) fn ended<R: EndsLookup>(&self, info_hash: Id20, sender: IpAddr, rest: &Rest<R>) {
        let end = match rest {
            Rest::Leave(reason) => reason.lookup_end(),
            Rest::GoOn(_) => R::GOES_ON,
            // The crawler stops, so that says nothing of the hash either.
            Rest::GivenUp => None,
        };
        if let Some(tried) = &self.0 {
            if let Some(end) = end {
                tried.ended(info_hash, sender, end);
            } else if matches!(rest, Rest::Leave(_)) {
                tried.not_asked(info_hash, sender);
            }
        }
    }
}
