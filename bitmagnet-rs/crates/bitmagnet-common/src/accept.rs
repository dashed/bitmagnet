//! Takes connections from a listener, also when that fails for a while.

use std::convert::Infallible;
use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::time::Duration;

use futures::Stream;
use tokio::net::{TcpListener, TcpStream};
use tokio::time::Instant;

use crate::seldom::Seldom;

/// From a failure to the next try. axum's `serve` waits as long.
const PAUSE: Duration = Duration::from_secs(1);

/// Where connections come from.
pub trait Listener: Send + Sync {
    type Connection: Send;

    /// Dropping the future must not lose a connection.
    fn accept(&self) -> impl Future<Output = io::Result<Self::Connection>> + Send;
}

impl Listener for TcpListener {
    type Connection = (TcpStream, SocketAddr);

    async fn accept(&self) -> io::Result<Self::Connection> {
        TcpListener::accept(self).await
    }
}

#[cfg(unix)]
impl Listener for tokio::net::UnixListener {
    type Connection = tokio::net::UnixStream;

    async fn accept(&self) -> io::Result<Self::Connection> {
        let (stream, _unnamed) = tokio::net::UnixListener::accept(self).await?;
        Ok(stream)
    }
}

/// The connections of one listener.
///
/// [`Self::next`] never fails, so a server cannot forget to pause after a failure.
#[derive(Debug)]
pub struct Connections<L = TcpListener> {
    listener: L,
    trouble: Trouble,
}

impl<L: Listener> Connections<L> {
    /// `listener` names the listener in the log.
    #[must_use]
    pub fn new(name: &'static str, listener: L) -> Self {
        Self {
            listener,
            trouble: Trouble::new(name),
        }
    }

    /// The next connection.
    ///
    /// If the listener fails, this waits a second and tries again, until it works. It warns at the
    /// first failure, and then at most once a minute with the number of failures since. A
    /// connection that breaks before it is taken is no failure of the listener.
    ///
    /// Dropping the future loses no connection and ends the wait at once. The next call goes on
    /// with what was left of the wait.
    pub async fn next(&mut self) -> L::Connection {
        self.trouble.outlast(|| self.listener.accept()).await
    }

    /// All connections, for a server that asks for a stream. It never ends, and has no errors.
    pub fn into_stream(self) -> impl Stream<Item = Result<L::Connection, Infallible>> + Send {
        futures::stream::unfold(self, |mut connections| async move {
            Some((Ok(connections.next().await), connections))
        })
    }
}

#[derive(Debug)]
struct Trouble {
    name: &'static str,
    pause_until: Option<Instant>,
    warnings: Seldom,
}

impl Trouble {
    const fn new(name: &'static str) -> Self {
        Self {
            name,
            pause_until: None,
            warnings: Seldom::new(),
        }
    }

    async fn outlast<T, F>(&mut self, mut accept: impl FnMut() -> F) -> T
    where
        F: Future<Output = io::Result<T>>,
    {
        loop {
            if let Some(until) = self.pause_until {
                #[expect(
                    clippy::disallowed_methods,
                    reason = "the same pause after each failure"
                )]
                tokio::time::sleep_until(until).await;
                self.pause_until = None;
            }
            match accept().await {
                Ok(connection) => return connection,
                Err(error) if is_about_one_connection(&error) => {
                    tracing::debug!(%error, listener = self.name, "a connection broke before it was accepted");
                }
                Err(error) => {
                    self.pause_until = Some(Instant::now() + PAUSE);
                    if let Some(failures) = self.warnings.count() {
                        tracing::warn!(
                            %error,
                            failures,
                            listener = self.name,
                            "failed to accept a connection; trying again every second"
                        );
                    }
                }
            }
        }
    }
}

/// The error came with a connection, and that connection is gone. The next one may be fine.
fn is_about_one_connection(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::ConnectionRefused
            | io::ErrorKind::ConnectionAborted
            | io::ErrorKind::ConnectionReset
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::RefCell;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::Arc;

    fn no_descriptor_left() -> io::Error {
        // EMFILE on Linux.
        io::Error::from_raw_os_error(24)
    }

    #[tokio::test(start_paused = true)]
    async fn each_failure_is_followed_by_a_pause_of_a_second() {
        let start = Instant::now();
        let tries = RefCell::new(Vec::new());
        let mut trouble = Trouble::new("test");
        let mut accept = || {
            tries.borrow_mut().push(start.elapsed().as_secs());
            let works = tries.borrow().len() % 4 == 0;
            async move { works.then_some(works).ok_or_else(no_descriptor_left) }
        };
        assert!(trouble.outlast(&mut accept).await);
        // A connection in between: the listener works, so the next try is at once.
        assert!(trouble.outlast(&mut accept).await);
        assert_eq!(*tries.borrow(), [0, 1, 2, 3, 3, 4, 5, 6]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_connection_that_broke_does_not_hold_up_the_next() {
        let start = Instant::now();
        let mut left = vec![
            Ok("next"),
            Err(io::ErrorKind::ConnectionReset.into()),
            Err(io::ErrorKind::ConnectionAborted.into()),
        ];
        let mut trouble = Trouble::new("test");
        let next = trouble.outlast(|| std::future::ready(left.pop().unwrap()));
        assert_eq!(next.await, "next");
        assert_eq!(start.elapsed(), Duration::ZERO);
        assert_eq!(trouble.warnings.count(), Some(1), "nothing was counted");
    }

    #[tokio::test(start_paused = true)]
    async fn a_stop_ends_the_pause_and_a_new_call_does_not_skip_it() {
        let start = Instant::now();
        let tries = AtomicU64::new(0);
        let mut trouble = Trouble::new("test");
        let mut accept = || {
            tries.fetch_add(1, Ordering::Relaxed);
            std::future::ready(Err::<(), _>(no_descriptor_left()))
        };
        // Somebody else wants the task again and again, as in a `select!`.
        for _ in 0..3 {
            let stop = tokio::time::sleep(Duration::from_millis(300));
            tokio::select! {
                () = trouble.outlast(&mut accept) => unreachable!("it never works"),
                () = stop => {}
            }
        }
        assert_eq!(start.elapsed(), Duration::from_millis(900), "no stop waits");
        assert_eq!(tries.load(Ordering::Relaxed), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn an_aborted_server_ends_during_the_pause() {
        let tries = Arc::new(AtomicU64::new(0));
        let server = tokio::spawn({
            let tries = Arc::clone(&tries);
            async move {
                let mut trouble = Trouble::new("test");
                trouble
                    .outlast(|| {
                        tries.fetch_add(1, Ordering::Relaxed);
                        std::future::ready(Err::<(), _>(no_descriptor_left()))
                    })
                    .await;
            }
        });
        tokio::time::sleep(Duration::from_millis(1500)).await;
        assert_eq!(tries.load(Ordering::Relaxed), 2);
        let stop = Instant::now();
        server.abort();
        assert!(server.await.unwrap_err().is_cancelled());
        assert_eq!(stop.elapsed(), Duration::ZERO);
    }
}
