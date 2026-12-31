//! How the lookup of a hash ends, made from what a stage says of the hash.
//!
//! A stage gives back what becomes of each hash ([`Rest`]), and nothing else says it. So the end of
//! its lookup is made from that, here and nowhere else. What the end means for the next lookup of
//! the hash is up to [`DhtTriedInfoHashes`].
//!
//! Lookup stages implement [`LookupStage`] rather than [`Stage`] directly and run through
//! [`Reported`], which always reports the resulting [`Rest`] to [`Lookups`] before returning it to
//! `stage::run`. In production [`Lookups`] can only be constructed by `pipeline_supervisor` via
//! [`Lookups::heard_by`] (enforced by `.semguard/rules/resting-hashes.dl`).

use std::future::Future;
use std::net::IpAddr;

use bitmagnet_dht::queue::At;
use bitmagnet_dht::{DhtLookupEnd, DhtTriedInfoHashes, InfoHash};

use crate::stage::{Handed, Handoff, Held, Reason, Rest, Stage};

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
///
/// In production this always wraps a live [`DhtTriedInfoHashes`] created via [`Self::heard_by`].
#[derive(Clone)]
pub(crate) struct Lookups(Option<DhtTriedInfoHashes>);

impl Lookups {
    pub(crate) const fn heard_by(tried: DhtTriedInfoHashes) -> Self {
        Self(Some(tried))
    }

    #[cfg(test)]
    pub(crate) const fn ignored() -> Self {
        Self(None)
    }

    /// The stage is through with this hash, which the node at `sender` has named.
    pub(crate) fn ended<R: EndsLookup>(&self, info_hash: InfoHash, sender: IpAddr, rest: &Rest<R>) {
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

/// A stage whose work on each hash ends (or hands on) a lookup.
///
/// Only [`Reported`] implements [`Stage`] for a [`LookupStage`], and its `work` always calls
/// [`Lookups::ended`] before returning the [`Rest`]. A lookup stage cannot finish work on a hash
/// without reporting how the lookup ended.
pub(crate) trait LookupStage: Sized + Send + Sync + 'static {
    type At: At;
    type Input: Send + 'static;
    type Found: Send + 'static;
    type Reason: EndsLookup;

    fn hash_and_sender(input: &Self::Input) -> (InfoHash, IpAddr);

    fn look_up(
        &self,
        input: Self::Input,
        held: &mut Held<Reported<Self>>,
    ) -> impl Future<Output = Rest<Self::Reason>> + Send;

    fn hand_on(
        &self,
        found: Self::Found,
        send: Handoff<'_, Self::At>,
    ) -> impl Future<Output = Handed<Self::At>> + Send;
}

/// Wraps a [`LookupStage`] so every completed hash is reported to [`Lookups`] before `stage::run`
/// receives its [`Rest`].
pub(crate) struct Reported<S> {
    stage: S,
    lookups: Lookups,
}

impl<S: LookupStage> Reported<S> {
    pub(crate) const fn new(stage: S, lookups: Lookups) -> Self {
        Self { stage, lookups }
    }
}

impl<S: LookupStage> Stage for Reported<S> {
    type At = S::At;
    type Input = S::Input;
    type Found = S::Found;
    type Reason = S::Reason;

    async fn work(&self, input: Self::Input, held: &mut Held<Self>) -> Rest<Self::Reason> {
        let (info_hash, sender) = S::hash_and_sender(&input);
        let rest = self.stage.look_up(input, held).await;
        self.lookups.ended(info_hash, sender, &rest);
        rest
    }

    async fn hand_on(&self, found: Self::Found, send: Handoff<'_, Self::At>) -> Handed<Self::At> {
        self.stage.hand_on(found, send).await
    }
}
