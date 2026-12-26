//! Who answers a search, and how long all of it may take.

use std::collections::BTreeSet;
use std::future::Future;

use bitmagnet_search_serve::{Missing, PathAnswer, Reason};
use tokio::time::{timeout_at, Instant};

use crate::torrents::{Error, Result};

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
        let mut fallback = None;
        if let Some(path_index) = path_index {
            fallback = match path_index.await? {
                PathAnswer::Served { result, missing } => {
                    let source = Source::PathIndex { missing };
                    return Ok(Answer { result, source });
                }
                PathAnswer::Unsuited => None,
                PathAnswer::Declined(reason) => Some(reason),
            };
        }
        Ok(Answer {
            result: other(fallback).await?,
            source: Source::Other { fallback },
        })
    };
    timeout_at(until, answer)
        .await
        .unwrap_or(Err(Error::TimedOut))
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
