//! Register a resource as soon as its acquisition returns.

use std::future::Future;

use crate::{BoxFuture, Start};

pub(crate) type Closers = Vec<(&'static str, BoxFuture<()>)>;

pub(crate) fn add(
    closers: &mut Closers,
    what: &'static str,
    close: impl Future<Output = ()> + Send + 'static,
) {
    closers.push((what, Box::pin(close)));
}

impl Start {
    /// Registers the acquired handle for cleanup and returns a clone to the caller.
    /// Both handles must share the resource. The closer stays registered even if
    /// a later step of startup fails.
    ///
    /// # Errors
    /// Returns the acquisition error unchanged and registers nothing.
    pub fn register_acquired<T: Clone, E, F: Future<Output = ()> + Send + 'static>(
        &mut self,
        what: &'static str,
        acquired: Result<T, E>,
        close: impl FnOnce(T) -> F,
    ) -> Result<T, E> {
        register(&mut self.closers, what, acquired, close)
    }
}

fn register<T: Clone, E, F: Future<Output = ()> + Send + 'static>(
    closers: &mut Closers,
    what: &'static str,
    acquired: Result<T, E>,
    close: impl FnOnce(T) -> F,
) -> Result<T, E> {
    let owned = acquired?;
    let shared = owned.clone();
    add(closers, what, close(owned));
    Ok(shared)
}

#[cfg(kani)]
mod proofs {
    use super::*;

    /// The crawler acquires a single pool. Its handle and the error are arbitrary IDs here.
    #[kani::proof]
    #[kani::unwind(4)]
    fn only_an_acquired_resource_gets_a_closer() {
        let mut closers = Closers::new();
        let acquired: Result<u8, u8> = if kani::any() {
            Ok(kani::any())
        } else {
            Err(kani::any())
        };
        let mut given = None;

        let result = register(&mut closers, "pool", acquired, |handle| {
            given = Some(handle);
            std::future::ready(())
        });

        assert!(result == acquired, "the caller gets the same result");
        assert!(
            given == acquired.ok(),
            "only the acquired handle goes to the closer"
        );
        if acquired.is_ok() {
            assert!(!closers.is_empty(), "an acquired resource needs a closer");
            assert!(
                closers.len() <= 1,
                "an acquired resource gets just one closer"
            );
        } else {
            assert!(closers.is_empty(), "no closer after a failed acquisition");
        }
        kani::cover!(result.is_ok() && closers.len() == 1, "one resource");
        kani::cover!(result.is_err() && closers.is_empty(), "no resource");
    }
}
