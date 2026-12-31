//! Who answers a search, and how long all of it may take.

use std::collections::BTreeSet;
use std::future::Future;

use bitmagnet_search_serve::{Missing, PathAnswer, Reason};
use tokio::time::{timeout_at, Instant};

use crate::error::{Error, Result};

/// What was found, and by whom.
#[derive(Debug, Clone, PartialEq)]
pub struct Answer<T> {
    /// What was found.
    pub result: T,
    /// Who found it.
    pub source: Source,
}

/// The backend that answered a search, and what its answer can lack.
///
/// Two backends find different things, and in another order. If the backend changes from one page to
/// the next, something can be on both or on neither, so a client has to start again from the first page.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Source {
    /// The path index, and PostgreSQL for the torrents that it named.
    PathIndex {
        /// What there was no time or no memory for.
        missing: BTreeSet<Missing>,
    },
    /// The other one: PostgreSQL alone for torrents, and the index of files for files.
    Other {
        /// Why the path index did not answer, if this search could have used it. PostgreSQL finds
        /// less: it knows the names of a torrent's files only up to a size limit, and matches
        /// whole words. So an empty page here does not mean that there is nothing.
        fallback: Option<Reason>,
    },
}

enum RouteStep<T> {
    Answer(Answer<T>),
    Fallback(Option<Reason>),
}

/// Pure routing decision after asking (or skipping) the path index.
fn after_path_index<T>(path: Option<Result<PathAnswer<T>>>) -> Result<RouteStep<T>> {
    match path {
        None => Ok(RouteStep::Fallback(None)),
        Some(Ok(PathAnswer::Served { result, missing })) => Ok(RouteStep::Answer(Answer {
            result,
            source: Source::PathIndex { missing },
        })),
        Some(Ok(PathAnswer::Unsuited)) => Ok(RouteStep::Fallback(None)),
        Some(Ok(PathAnswer::Declined(reason))) => Ok(RouteStep::Fallback(Some(reason))),
        Some(Err(error)) => Err(error),
    }
}

/// Pure completion after the fallback backend answers.
fn finish_other<T>(fallback: Option<Reason>, other: Result<T>) -> Result<Answer<T>> {
    Ok(Answer {
        result: other?,
        source: Source::Other { fallback },
    })
}

/// The path index answers if it can. Otherwise `other` does in the time that is left, and learns why.
///
/// An error of the path index ends the search: it found something, and there was no turn or no time to
/// read it. A second search would only add to the load.
pub(crate) async fn first_the_path_index<T, O>(
    until: Instant,
    path_index: Option<impl Future<Output = Result<PathAnswer<T>>> + Send>,
    other: impl FnOnce(Option<Reason>) -> O + Send,
) -> Result<Answer<T>>
where
    O: Future<Output = Result<T>> + Send,
{
    let answer = async {
        let path = match path_index {
            Some(path_index) => Some(path_index.await),
            None => None,
        };
        let fallback = match after_path_index(path)? {
            RouteStep::Answer(answer) => return Ok(answer),
            RouteStep::Fallback(fallback) => fallback,
        };
        finish_other(fallback, other(fallback).await)
    };
    timeout_at(until, answer)
        .await
        .unwrap_or(Err(Error::TimedOut))
}

#[cfg(kani)]
mod proofs {
    use super::*;

    fn any_reason() -> Reason {
        match kani::any_where(|&kind: &u8| kind < 6) {
            0 => Reason::IndexUnavailable,
            1 => Reason::IndexBehind,
            2 => Reason::IndexFailed,
            3 => Reason::IndexTimedOut,
            4 => Reason::CandidatesUnreadable,
            _ => Reason::IndexUnavailable,
        }
    }

    fn any_error() -> Error {
        match kani::any_where(|&kind: &u8| kind < 4) {
            0 => Error::NotConfigured("index"),
            1 => Error::Busy,
            2 => Error::TimedOut,
            _ => Error::Damaged,
        }
    }

    #[kani::proof]
    #[kani::unwind(6)]
    fn every_path_index_outcome_routes_without_hiding_errors() {
        let case: u8 = kani::any_where(|&case| case < 5);
        let value: u8 = kani::any();
        let reason = any_reason();

        let path = match case {
            0 => None,
            1 => {
                let mut missing = BTreeSet::new();
                missing.insert(Missing::Time);
                Some(Ok(PathAnswer::Served {
                    result: value,
                    missing,
                }))
            }
            2 => Some(Ok(PathAnswer::Unsuited)),
            3 => Some(Ok(PathAnswer::Declined(reason))),
            _ => Some(Err(any_error())),
        };

        let step = after_path_index(path);

        match case {
            0 => assert!(
                matches!(step, Ok(RouteStep::Fallback(None))),
                "no path index falls back without a reason"
            ),
            1 => {
                let Ok(RouteStep::Answer(answer)) = step else {
                    panic!("a served path answer must not fall back or fail");
                };
                assert!(answer.result == value, "served result is preserved");
                let Source::PathIndex { missing } = answer.source else {
                    panic!("served answer must report PathIndex source");
                };
                assert!(
                    missing.contains(&Missing::Time),
                    "served missing flags are preserved"
                );
            }
            2 => assert!(
                matches!(step, Ok(RouteStep::Fallback(None))),
                "unsuited query falls back without a reason"
            ),
            3 => assert!(
                matches!(step, Ok(RouteStep::Fallback(Some(got))) if got == reason),
                "declined query preserves its fallback reason"
            ),
            _ => assert!(
                step.is_err(),
                "a path index error ends the search without falling back"
            ),
        }

        kani::cover!(case == 0, "no path index");
        kani::cover!(case == 1, "served with missing flag");
        kani::cover!(case == 2, "unsuited");
        kani::cover!(case == 3 && reason == Reason::IndexFailed, "declined");
        kani::cover!(case == 4, "path index error");
    }

    #[kani::proof]
    #[kani::unwind(4)]
    fn every_fallback_outcome_keeps_its_reason_and_never_hides_errors() {
        let fallback = if kani::any() {
            Some(any_reason())
        } else {
            None
        };
        let succeeds: bool = kani::any();
        let value: u8 = kani::any();
        let other = if succeeds {
            Ok(value)
        } else {
            Err(any_error())
        };

        let outcome = finish_other(fallback, other);

        if succeeds {
            let Ok(answer) = outcome else {
                panic!("a fallback answer must succeed");
            };
            assert!(answer.result == value, "fallback result is preserved");
            assert!(
                answer.source == Source::Other { fallback },
                "fallback reason is preserved"
            );
        } else {
            assert!(outcome.is_err(), "a fallback error is never an empty page");
        }

        kani::cover!(
            succeeds && fallback.is_none(),
            "other without fallback reason"
        );
        kani::cover!(succeeds && fallback.is_some(), "other with fallback reason");
        kani::cover!(!succeeds, "fallback error");
    }
}

#[cfg(test)]
mod tests {
    use std::future::{pending, ready};
    use std::time::Duration;

    use super::{first_the_path_index, Error, Instant, PathAnswer, Source};

    #[tokio::test(start_paused = true)]
    async fn a_timeout_while_waiting_for_the_fallback_is_not_an_empty_page() {
        let until = Instant::now() + Duration::from_secs(1);
        let path = || Some(ready(Ok(PathAnswer::<usize>::Unsuited)));
        let timely = first_the_path_index(until, path(), |_| ready(Ok(3)))
            .await
            .expect("the fallback answered in time");
        assert_eq!(timely.result, 3);
        assert_eq!(timely.source, Source::Other { fallback: None });

        let late = first_the_path_index(until, path(), |_| pending()).await;
        assert!(
            matches!(late, Err(Error::TimedOut)),
            "expected the fallback to time out, got {late:?}"
        );
    }
}
