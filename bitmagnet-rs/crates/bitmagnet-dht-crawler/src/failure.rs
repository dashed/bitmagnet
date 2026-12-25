//! What it means that a peer didn't give the metadata of a torrent.

use std::error::Error;

use bitmagnet_metainfo::ParseInfoError;

use crate::budget::BudgetError;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Failure {
    /// Another peer may give it.
    OfThePeer,
    /// The memory for it is taken by what others have sent.
    NoMemory,
    /// The metadata has the hash that was asked for, and we don't take it. Whoever has it has the same.
    OfTheTorrent { too_large: bool },
}

impl Failure {
    /// The parser's error or that of the budget says it, wherever it is among the causes. Any other is about the peer.
    pub(crate) fn of(error: &(dyn Error + 'static)) -> Self {
        let mut causes = std::iter::successors(Some(error), |error| (*error).source());
        let known = causes.find_map(|cause| {
            let refused = cause.downcast_ref().map(|error| match error {
                ParseInfoError::WrongHash => Self::OfThePeer,
                error => Self::OfTheTorrent {
                    too_large: *error == ParseInfoError::TooLarge,
                },
            });
            refused.or_else(|| {
                cause.downcast_ref().map(|error| match error {
                    BudgetError::NoRoom => Self::NoMemory,
                    // The bytes of an info always fit, so this is about what is in it.
                    BudgetError::NeverFits => Self::OfTheTorrent { too_large: true },
                })
            })
        });
        known.unwrap_or(Self::OfThePeer)
    }
}
