//! How long a stage may go on.
//!
//! A stage ends by itself once nobody can send to it any more. If that takes too long, its
//! time is up: it drops what it still has, and says how much. It needs a [`TimeLeft`] to
//! run, only a [`Deadline`] makes one, and the supervisor of the pipeline has the only
//! deadline. So no stage starts without an end.

use std::future::Future;
use std::pin::Pin;

use tokio::sync::watch;

/// What a stage needs to run: it tells when the time is up.
#[must_use = "a stage runs only with it"]
pub struct TimeLeft(Pin<Box<dyn Future<Output = ()> + Send>>);

impl TimeLeft {
    pub(crate) async fn is_up(self) {
        self.0.await;
    }
}

/// A test may end a stage with any future, or never. Programs can't: `test-support` is on
/// for the tests of this crate only.
#[cfg(any(test, feature = "test-support"))]
impl<F> From<F> for TimeLeft
where
    F: Future<Output = ()> + Send + 'static,
{
    fn from(end: F) -> Self {
        Self(Box::pin(end))
    }
}

/// Ends the time of all stages at once, also when it is dropped.
pub(crate) struct Deadline {
    is_over: watch::Sender<bool>,
}

impl Deadline {
    pub(crate) fn new() -> Self {
        let (is_over, _) = watch::channel(false);
        Self { is_over }
    }

    pub(crate) fn time_left(&self) -> TimeLeft {
        let mut is_over = self.is_over.subscribe();
        TimeLeft(Box::pin(async move {
            // It is an error if the deadline is gone, and then the time is up as well.
            let _ = is_over.wait_for(|is_over| *is_over).await;
        }))
    }

    pub(crate) fn end(&self) {
        self.is_over.send_replace(true);
    }
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use futures::FutureExt as _;

    use super::*;

    #[tokio::test]
    async fn the_time_of_every_stage_ends_at_once() {
        let deadline = Deadline::new();
        let mut early = Box::pin(deadline.time_left().is_up());
        assert_eq!(early.as_mut().now_or_never(), None);

        deadline.end();
        assert_eq!(early.now_or_never(), Some(()));
        // One that begins only now has no time at all.
        assert_eq!(deadline.time_left().is_up().now_or_never(), Some(()));
    }

    #[tokio::test]
    async fn no_stage_goes_on_without_its_deadline() {
        let deadline = Deadline::new();
        let mut left = Box::pin(deadline.time_left().is_up());
        assert_eq!(left.as_mut().now_or_never(), None);
        drop(deadline);
        assert_eq!(left.now_or_never(), Some(()));
    }

    #[test]
    fn only_tests_of_this_crate_make_one_from_a_future() {
        let crates = Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap();
        let mut with_it = Vec::new();
        for folder in crates.read_dir().unwrap() {
            let manifest = folder.unwrap().path().join("Cargo.toml");
            let Ok(text) = std::fs::read_to_string(&manifest) else {
                continue;
            };
            let mut section = String::new();
            for line in text.lines().map(str::trim) {
                if line.starts_with('[') {
                    line.clone_into(&mut section);
                }
                if line.contains("bitmagnet-dht-crawler\"") && line.contains("test-support") {
                    with_it.push((manifest.clone(), section.clone()));
                }
            }
        }
        let own = crates.join("bitmagnet-dht-crawler/Cargo.toml");
        assert_eq!(with_it, [(own, "[dev-dependencies]".to_owned())]);
    }
}
