//! Whether the crawler still asks nodes and peers.
//!
//! A stop ends the search, and nothing else. A stage goes on as always: it works
//! off its queue until nobody can send to it any more, and hands on what it has.
//! But each question to a node or a peer ends at once, and so nothing after the
//! stop waits for the network. What a peer has given already is saved.

use std::future::Future;

use tokio::sync::watch;

/// Lets a stage ask nodes and peers, until the crawler stops.
#[derive(Clone)]
pub(crate) struct Search {
    ended: Option<watch::Receiver<bool>>,
}

/// Ends the search, also when it is dropped.
pub(crate) struct SearchEnd {
    ended: watch::Sender<bool>,
}

impl Search {
    pub(crate) fn new() -> (Self, SearchEnd) {
        let (ended, receiver) = watch::channel(false);
        let search = Self {
            ended: Some(receiver),
        };
        (search, SearchEnd { ended })
    }

    /// For a stage that no supervisor runs.
    pub(crate) const fn without_end() -> Self {
        Self { ended: None }
    }

    /// The answer to `question`, or nothing once the search has ended. The question
    /// is dropped then, and one that comes later is not asked.
    pub(crate) async fn ask<T>(&self, question: impl Future<Output = T>) -> Option<T> {
        let Some(mut ended) = self.ended.clone() else {
            return Some(question.await);
        };
        tokio::select! {
            biased;
            _ = ended.wait_for(|ended| *ended) => None,
            answer = question => Some(answer),
        }
    }
}

impl SearchEnd {
    pub(crate) fn end(&self) {
        self.ended.send_replace(true);
    }
}

#[cfg(test)]
mod tests {
    use std::future::{pending, ready};

    use super::*;

    #[tokio::test]
    async fn asks_until_the_search_ends() {
        let (search, end) = Search::new();
        assert_eq!(search.ask(ready(1)).await, Some(1));
        let asked = search.clone();
        let question = tokio::spawn(async move { asked.ask(pending::<()>()).await });
        tokio::task::yield_now().await;
        assert!(!question.is_finished());

        end.end();
        assert_eq!(question.await.unwrap(), None);
        let asked = search
            .ask(async { panic!("nobody is asked any more") })
            .await;
        assert_eq!(asked, None::<()>);
    }

    #[tokio::test]
    async fn a_dropped_end_ends_the_search() {
        let (search, end) = Search::new();
        drop(end);
        assert_eq!(search.ask(pending::<()>()).await, None);
    }

    #[tokio::test]
    async fn a_search_without_an_end_asks() {
        assert_eq!(Search::without_end().ask(ready(1)).await, Some(1));
    }
}
