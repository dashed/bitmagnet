//! Tasks that the frame owns.

use std::future::Future;
use std::pin::Pin;

use tokio::task::{AbortHandle, JoinError, JoinHandle};

use crate::stop::{Reason, Stop};

pub(crate) type BoxFuture<T> = Pin<Box<dyn Future<Output = T> + Send + 'static>>;

/// A task that is aborted when this is dropped.
///
/// An aborted task is over only when it says so. It may be in the middle of something that nobody
/// can interrupt.
pub(crate) struct Task<T> {
    abort: AbortHandle,
    end: BoxFuture<Result<T, JoinError>>,
}

impl<T: Send + 'static> Task<T> {
    pub(crate) fn spawn(future: impl Future<Output = T> + Send + 'static) -> Self {
        Self::of(tokio::spawn(future))
    }

    /// One that has to last until the program stops: its end, also by a panic, is a reason to stop.
    pub(crate) fn spawn_part(
        stop: &Stop,
        reason: Reason,
        future: impl Future<Output = T> + Send + 'static,
    ) -> Self {
        let end = SaysThatItEnded::new(stop, reason);
        Self::spawn(async move {
            let _end = end;
            future.await
        })
    }

    pub(crate) fn of(task: JoinHandle<T>) -> Self {
        Self {
            abort: task.abort_handle(),
            end: Box::pin(task),
        }
    }

    /// The same task, but it is over only when `gone` says so too, however soon an abort ends it.
    #[cfg(test)]
    pub(crate) fn that_lingers(mut self, gone: impl Future<Output = ()> + Send + 'static) -> Self {
        let end = std::mem::replace(&mut self.end, Box::pin(std::future::pending()));
        self.end = Box::pin(async {
            let result = end.await;
            gone.await;
            result
        });
        self
    }
}

impl<T> Task<T> {
    pub(crate) fn abort(&self) {
        self.abort.abort();
    }

    /// How the task ended, or nothing if `limit` was over first. Not to be called again after it
    /// has said how.
    pub(crate) async fn ends_before(
        &mut self,
        limit: impl Future<Output = ()>,
    ) -> Option<Result<T, JoinError>> {
        tokio::select! {
            biased;
            result = &mut self.end => Some(result),
            () = limit => None,
        }
    }
}

impl<T> Drop for Task<T> {
    fn drop(&mut self) {
        self.abort();
    }
}

/// For a part that has to last until the program stops. Its end is a reason to stop, and this says
/// so when it is dropped.
pub(crate) struct SaysThatItEnded(Stop, Reason);

impl SaysThatItEnded {
    pub(crate) fn new(stop: &Stop, reason: Reason) -> Self {
        Self(stop.clone(), reason)
    }
}

impl Drop for SaysThatItEnded {
    fn drop(&mut self) {
        self.0.begin_for(self.1);
    }
}
