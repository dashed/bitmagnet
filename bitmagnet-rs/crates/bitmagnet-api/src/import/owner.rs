//! Admission and shutdown share the one place that can start a writer.

use std::future::Future;
use std::sync::{Arc, Mutex, PoisonError, Weak};

use futures::FutureExt as _;
use tokio::task::{JoinError, JoinSet};

use super::Notice;

pub(super) struct Owner(Mutex<Option<Open>>);

struct Open {
    writer: JoinSet<()>,
    // A slow reader can retain one bounded answer even after the writer is done.
    reader: Weak<()>,
}

fn joined(result: Result<(), JoinError>) {
    if let Err(error) = result {
        tracing::error!(%error, "an import ended without its verdict");
    }
}

impl Owner {
    pub(super) fn new() -> Self {
        Self(Mutex::new(Some(Open {
            writer: JoinSet::new(),
            reader: Weak::new(),
        })))
    }

    /// The caller holds its place until it takes or drops the final answer.
    pub(super) fn admit(
        &self,
        asked: Notice,
        writer: impl Future<Output = ()> + Send + 'static,
    ) -> Option<Arc<()>> {
        let mut lock = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let open = lock.as_mut()?;
        if let Some(ended) = open.writer.try_join_next() {
            joined(ended);
        }
        if !open.writer.is_empty()
            || open.reader.upgrade().is_some()
            || asked.now_or_never().is_some()
        {
            return None;
        }
        let reader = Arc::new(());
        open.reader = Arc::downgrade(&reader);
        open.writer.spawn(writer);
        Some(reader)
    }

    /// Close admission before waiting. A writer can still be accounting for an accepted group.
    pub(super) async fn drain(&self) {
        let open = self.0.lock().unwrap_or_else(PoisonError::into_inner).take();
        if let Some(mut open) = open {
            while let Some(ended) = open.writer.join_next().await {
                joined(ended);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::future::{pending, ready};

    use futures::FutureExt as _;
    use tokio::sync::oneshot;

    use super::Owner;

    #[tokio::test]
    async fn leaving_does_not_free_a_live_writer_or_let_shutdown_pass_it() {
        let owner = Owner::new();
        let running = || pending().boxed().shared();
        let (go, wait) = oneshot::channel();
        let (done, mut observed) = oneshot::channel();
        let reader = owner
            .admit(running(), async move {
                wait.await.expect("release the writer");
                done.send(()).expect("the observer");
            })
            .expect("one writer");
        drop(reader);
        assert!(
            owner.admit(running(), ready(())).is_none(),
            "a live writer still owns its slot"
        );

        let drain = owner.drain();
        tokio::pin!(drain);
        assert!(
            futures::poll!(&mut drain).is_pending(),
            "shutdown must join the writer"
        );
        assert!(
            owner.admit(running(), ready(())).is_none(),
            "admission during shutdown"
        );
        go.send(()).expect("the writer still runs");
        drain.await;
        observed.try_recv().expect("the writer finished");
        assert!(
            owner.admit(running(), ready(())).is_none(),
            "admission after shutdown"
        );
    }

    #[derive(Clone, Copy, Debug)]
    enum Step {
        Finished,
        Released,
        Stop,
        Request,
    }

    async fn replay(order: [Step; 4], allowed: bool) {
        let owner = Owner::new();
        let (stop, notice) = oneshot::channel();
        let asked = notice.map(|stop| stop.unwrap()).boxed().shared();
        let mut stop = Some(stop);

        let (go, wait) = oneshot::channel();
        let (done, ended) = oneshot::channel();
        let mut finish = Some((go, ended));
        let first = owner.admit(asked.clone(), async move {
            wait.await.unwrap();
            done.send(()).unwrap();
        });
        let mut reader = Some(first.expect("the first upload"));

        let (started, mut observed) = oneshot::channel();
        let mut second = Some(async move { started.send(()).unwrap() });
        for step in order {
            match step {
                Step::Finished => {
                    let (go, ended) = finish.take().unwrap();
                    go.send(()).unwrap();
                    // On this single thread the first task returns before we can resume.
                    ended.await.unwrap();
                }
                Step::Released => drop(reader.take().unwrap()),
                Step::Stop => stop.take().unwrap().send(()).unwrap(),
                Step::Request => {
                    let next = owner.admit(asked.clone(), second.take().unwrap());
                    assert_eq!(next.is_some(), allowed, "second admission {order:?}");
                }
            }
        }
        owner.drain().await;
        let expected = if allowed {
            Ok(())
        } else {
            Err(oneshot::error::TryRecvError::Closed)
        };
        assert_eq!(observed.try_recv(), expected, "second writer {order:?}");
    }

    /// The second request is the first opportunity to collect the old writer. A stop
    /// can have arrived in the meantime, even when both halves are now finished.
    #[tokio::test(start_paused = true)]
    async fn two_uploads_across_a_stop() {
        use std::time::Duration;
        use Step::{Finished, Released, Request, Stop};

        let mut outcomes = [0; 2];
        for [x, y] in [[Finished, Released], [Released, Finished]] {
            for [a, b, c] in [[Stop, x, y], [x, Stop, y], [x, y, Stop]] {
                for order in [
                    [Request, a, b, c],
                    [a, Request, b, c],
                    [a, b, Request, c],
                    [a, b, c, Request],
                ] {
                    let allowed = matches!(
                        order,
                        [Finished, Released, Request, Stop] | [Released, Finished, Request, Stop]
                    );
                    tokio::time::timeout(Duration::from_secs(1), replay(order, allowed))
                        .await
                        .unwrap_or_else(|_| panic!("the owner did not finish {order:?}"));
                    outcomes[usize::from(allowed)] += 1;
                }
            }
        }
        assert_eq!(outcomes, [22, 2]);
    }

    #[tokio::test]
    async fn a_stop_closes_admission_before_the_owner_drains() {
        let owner = Owner::new();
        let stopping = ready(()).boxed().shared();
        assert!(
            owner.admit(stopping, ready(())).is_none(),
            "a stop must end intake"
        );
    }
}
