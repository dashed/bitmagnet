//! What only a few requests may do at once, because it needs much of the server or of PostgreSQL.

use std::future::Future;
use std::sync::Arc;

use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::time::{timeout_at, Instant};

use crate::{Error, Result};

/// Each can take about 310 MiB: 64 MiB as it is stored, twice for a moment, as much again unpacked,
/// and the files that are made of it. So this decides how much memory the server needs.
const LISTS_AT_ONCE: usize = 2;
/// PostgreSQL works on one for seconds, and can take several processes for it.
const COUNTS_AT_ONCE: usize = 1;

#[derive(Clone)]
pub(super) struct Rooms(Arc<Semaphore>);

/// Room for one of them. Whoever fetches or unpacks a list has to show it.
pub(super) struct Room {
    _permit: OwnedSemaphorePermit,
}

impl Rooms {
    /// For whole lists of files.
    pub(super) fn for_lists() -> Self {
        Self::of(LISTS_AT_ONCE)
    }

    /// For counts of many torrents.
    pub(super) fn for_counts() -> Self {
        Self::of(COUNTS_AT_ONCE)
    }

    fn of(at_once: usize) -> Self {
        Self(Arc::new(Semaphore::new(at_once)))
    }

    /// Waits until there is room, or for [`Error::Busy`] at `until`.
    pub(super) async fn one(&self, until: Instant) -> Result<Room> {
        let permit = timeout_at(until, Arc::clone(&self.0).acquire_owned()).await;
        let permit = permit.map_err(|_| Error::Busy)?;
        Ok(Room {
            _permit: permit.expect("nobody closes it"),
        })
    }
}

impl Room {
    /// Does `work` beside the threads that answer requests, as it can take a second.
    ///
    /// Nothing can interrupt it. So it keeps the room until it is done, also if its request has ended.
    pub(super) async fn work<T: Send + 'static>(
        self,
        work: impl FnOnce(&Self) -> T + Send + 'static,
    ) -> T {
        let done = tokio::task::spawn_blocking(move || work(&self));
        done.await
            .unwrap_or_else(|error| std::panic::resume_unwind(error.into_panic()))
    }

    /// Lets a query end, and keeps the room until then, also if its request has ended. PostgreSQL would
    /// go on with it anyway, beside the next one.
    pub(super) async fn query<T: Send + 'static>(
        self,
        query: impl Future<Output = T> + Send + 'static,
    ) -> T {
        let done = tokio::spawn(async move {
            let answer = query.await;
            drop(self);
            answer
        });
        done.await
            .unwrap_or_else(|error| std::panic::resume_unwind(error.into_panic()))
    }
}

#[cfg(test)]
mod tests {
    use std::pin::pin;
    use std::sync::mpsc;
    use std::time::Duration;

    use super::*;

    async fn all_but_one(rooms: &Rooms) -> Vec<Room> {
        let mut taken = Vec::new();
        for _ in 1..LISTS_AT_ONCE {
            taken.push(rooms.one(Instant::now()).await.unwrap());
        }
        taken
    }

    #[tokio::test(start_paused = true)]
    async fn who_gets_no_room_in_time_is_told_that_others_have_it() {
        let rooms = Rooms::for_lists();
        let _others = all_but_one(&rooms).await;
        let last = rooms.one(Instant::now()).await.unwrap();
        let began = Instant::now();
        let none = rooms.one(began + Duration::from_secs(5)).await;
        assert!(matches!(none, Err(Error::Busy)));
        assert_eq!(began.elapsed(), Duration::from_secs(5));
        drop(last);
        assert!(rooms.one(Instant::now()).await.is_ok());
    }

    #[tokio::test]
    async fn work_keeps_its_room_when_its_request_has_ended() {
        let rooms = Rooms::for_lists();
        let _others = all_but_one(&rooms).await;
        let room = rooms.one(Instant::now()).await.unwrap();
        let (begins, begun) = tokio::sync::oneshot::channel();
        let (end, ends) = mpsc::channel::<()>();
        let request = tokio::spawn(room.work(move |_| {
            begins.send(()).unwrap();
            ends.recv()
        }));
        begun.await.unwrap();
        request.abort();
        assert!(request.await.unwrap_err().is_cancelled());

        let mut next = pin!(rooms.one(Instant::now() + Duration::from_secs(60)));
        let now = timeout_at(Instant::now(), next.as_mut()).await;
        assert!(now.is_err(), "the work still needs its room");
        drop(end);
        assert!(next.await.is_ok());
    }

    #[tokio::test]
    async fn a_query_keeps_its_room_when_its_request_has_ended() {
        let rooms = Rooms::for_counts();
        let room = rooms.one(Instant::now()).await.unwrap();
        let (begins, begun) = tokio::sync::oneshot::channel();
        let (end, ends) = tokio::sync::oneshot::channel::<()>();
        let request = tokio::spawn(room.query(async move {
            begins.send(()).unwrap();
            ends.await
        }));
        begun.await.unwrap();
        request.abort();
        assert!(request.await.unwrap_err().is_cancelled());

        let mut next = pin!(rooms.one(Instant::now() + Duration::from_secs(60)));
        let now = timeout_at(Instant::now(), next.as_mut()).await;
        assert!(now.is_err(), "PostgreSQL still works on the query");
        drop(end);
        assert!(next.await.is_ok());
    }

    /// There is one thread here.
    #[tokio::test]
    async fn others_are_answered_during_the_work() {
        let room = Rooms::for_lists().one(Instant::now()).await.unwrap();
        let (answered, other) = mpsc::channel();
        let work = room.work(move |_| other.recv_timeout(Duration::from_secs(10)));
        // Start the work first. If it blocks this thread, the receiver times out before the send.
        let (other, sent) = tokio::join!(biased; work, async { answered.send(()) });
        assert_eq!(other, Ok(()), "the other one had to wait for the work");
        sent.unwrap();
    }
}
