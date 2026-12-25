//! Transactions that write, and never wait for each other in a circle.

use std::marker::PhantomData;

use sqlx::PgPool;
use tokio::time::Instant;

use crate::bounded::{BoundedError, BoundedTransaction, CommitError, OpenTransaction};
use place::{After, Nothing, Place};

/// The places in the order in which transactions wait for locks.
pub mod place {
    use bitmagnet_lock_order::Lock;

    mod sealed {
        pub trait Place {}
    }

    /// A place in the order in which transactions wait for locks. [`Lock`] says what each one is.
    pub trait Place: sealed::Place {}

    /// A transaction at `At` holds nothing that comes later, so it may wait for this.
    #[diagnostic::on_unimplemented(
        message = "a transaction that has got to `{At}` can't wait for `{Self}` any more",
        label = "comes no later than `{At}` in the order of the locks",
        note = "two transactions that wait in different orders can wait for each other for ever; \
                the order is `bitmagnet_lock_order::Lock`"
    )]
    pub trait After<At: Place>: Place {}

    /// Where a transaction begins that holds nothing, and whose program holds nothing beside it.
    #[derive(Clone, Copy, Debug)]
    pub struct Nothing;
    impl sealed::Place for Nothing {}
    impl Place for Nothing {}

    /// Each place comes after those before it in the list, and after no others. For every pair, the
    /// compiler compares that with the order that is proven.
    macro_rules! places {
        (in order $first:ident $($later:ident)*) => {
            places!($first is not after $first);
            $(
                impl After<$first> for $later {}
                const _: () = assert!(Lock::$first.may_wait_for(Lock::$later));
                places!($first is not after $later);
            )*
            places!(in order $($later)*);
        };
        (in order) => {};
        ($place:ident is not after $at:ident) => {
            const _: () = {
                assert!(!Lock::$at.may_wait_for(Lock::$place));
                // If it were, there would be two answers, and `_` could be either.
                trait Answer<Which> {
                    fn one() {}
                }
                impl<T> Answer<()> for T {}
                #[allow(dead_code)]
                struct ItIs;
                impl<T: After<$at>> Answer<ItIs> for T {}
                let _ = <$place as Answer<_>>::one;
            };
        };
        // The last rule, because `in` would do for a place too.
        ($($place:ident)*) => {
            $(
                #[doc = concat!("As [`Lock::", stringify!($place), "`].")]
                #[derive(Clone, Copy, Debug)]
                pub struct $place;
                impl sealed::Place for $place {}
                impl Place for $place {}
                impl After<Nothing> for $place {}
            )*
            const _: () = assert!([$(Lock::$place),*].len() == Lock::ALL.len());
            places!(in order $($place)*);
        };
    }

    places!(Claim SourceNames Torrents Hints Sources Films Deletions Filter Jobs Settled);
}

/// A transaction that writes. It has got to `At` in the order of the locks, and its last step
/// returned a `T`.
///
/// Each step says what it may wait for, and that comes later than everything before it. So two of
/// these never wait for each other in a circle, however many there are:
///
/// ```no_run
/// # use bitmagnet_db::{BoundedError, OpenTransaction};
/// # async fn lock_torrents(_: OpenTransaction<'_>, _: &[u8]) -> Result<u32, BoundedError> { Ok(1) }
/// # async fn write_films(_: OpenTransaction<'_>, held: u32) -> Result<u32, BoundedError> { Ok(held) }
/// # async fn save(pool: &sqlx::PgPool, hashes: &[u8]) -> Result<(), BoundedError> {
/// use bitmagnet_db::place::{Films, Torrents};
/// use bitmagnet_db::{Commit, Write};
/// use tokio::time::{Duration, Instant};
///
/// let until = Instant::now() + Duration::from_secs(10);
/// let commit = Write::begin(pool, until)
///     .await?
///     .step(Torrents, async |tx, ()| lock_torrents(tx, hashes).await)
///     .await?
///     .step(Films, async |tx, held| write_films(tx, held).await)
///     .await?
///     .commit()
///     .await;
/// match commit {
///     Commit::Done(films) => println!("{films} films were written"),
///     Commit::RolledBack(error) => println!("nothing was written: {error}"),
///     Commit::Unknown(error) => println!("all of it was written, or nothing: {error}"),
/// }
/// # Ok(())
/// # }
/// ```
///
/// The other way round, it doesn't compile:
///
/// ```compile_fail,E0277
/// # use bitmagnet_db::{place::{Films, Torrents}, BoundedError, Write};
/// # async fn wrong(write: Write) -> Result<(), BoundedError> {
/// let write = write.step(Films, async |_, ()| Ok::<_, BoundedError>(())).await?;
/// let write = write.step(Torrents, async |_, ()| Ok::<_, BoundedError>(())).await?;
/// # Ok(())
/// # }
/// ```
///
/// Nor does a second step for the same kind of lock. Two sorted lists, one after the other, are not
/// one sorted list:
///
/// ```compile_fail,E0277
/// # use bitmagnet_db::{place::Torrents, BoundedError, Write};
/// # async fn wrong(write: Write) -> Result<(), BoundedError> {
/// let write = write.step(Torrents, async |_, ()| Ok::<_, BoundedError>(())).await?;
/// let write = write.step(Torrents, async |_, ()| Ok::<_, BoundedError>(())).await?;
/// # Ok(())
/// # }
/// ```
///
/// **What a step still has to do itself:** wait for nothing but its own kind, and if that is several
/// rows, lock them in one go with an `ORDER BY` of their key. What never waits, such as `SKIP
/// LOCKED`, counts as held from then on, so it belongs to the step of its kind too.
#[must_use = "a transaction that is dropped is rolled back"]
#[derive(Debug)]
pub struct Write<At = Nothing, T = ()> {
    transaction: BoundedTransaction<T>,
    at: PhantomData<At>,
}

impl Write {
    /// Waits for a connection and begins. Everything has to be done at `until`.
    ///
    /// Each statement sees what was committed before it, whatever the database's default is.
    ///
    /// # Errors
    ///
    /// [`BoundedError::TimedOut`] at the limit, and otherwise what PostgreSQL reports.
    pub async fn begin(pool: &PgPool, until: Instant) -> Result<Self, BoundedError> {
        Write::beside(Nothing, pool, until).await
    }
}

impl<At: Place> Write<At> {
    /// As [`Write::begin`], for a program that holds locks up to `At` on another connection, such as the
    /// [`Claim`](place::Claim) of the job that it does.
    ///
    /// PostgreSQL sees two sessions there, and never a circle that goes through the program. So this
    /// one may only wait for what comes after `At`.
    ///
    /// # Errors
    ///
    /// As [`Write::begin`].
    pub async fn beside(_: At, pool: &PgPool, until: Instant) -> Result<Self, BoundedError> {
        Ok(Self {
            transaction: BoundedTransaction::begin(pool, until).await?,
            at: PhantomData,
        })
    }
}

impl<At: Place, T> Write<At, T> {
    /// Does `work`, which may wait for locks of the kind `next`. It gets what the step before
    /// returned.
    ///
    /// # Errors
    ///
    /// What `work` says, or that the time is over. The transaction is rolled back.
    pub async fn step<Next: After<At>, U, E: From<BoundedError>>(
        self,
        _: Next,
        work: impl AsyncFnOnce(OpenTransaction<'_>, T) -> Result<U, E>,
    ) -> Result<Write<Next, U>, E> {
        Ok(Write {
            transaction: self.transaction.step(work).await?,
            at: PhantomData,
        })
    }

    /// Commits, and says what became of it.
    pub async fn commit(self) -> Commit<T> {
        match self.transaction.commit().await {
            Ok(returned) => Commit::Done(returned),
            Err(CommitError::RolledBack(error)) => Commit::RolledBack(error),
            Err(CommitError::Unknown(error)) => Commit::Unknown(error),
        }
    }
}

/// What became of a transaction. There is no `?` for it: "nothing was written" and "nobody knows"
/// are not the same, and whoever asked has to say what each one means.
///
/// ```compile_fail,E0277
/// # use bitmagnet_db::{BoundedError, Write};
/// # async fn wrong(write: Write) -> Result<(), BoundedError> {
/// write.commit().await?;
/// # Ok(())
/// # }
/// ```
#[must_use = "a commit can fail, or its answer can get lost"]
#[derive(Debug)]
pub enum Commit<T> {
    /// Everything was written. This is what the last step returned.
    Done(T),
    /// Nothing was written.
    RolledBack(BoundedError),
    /// The answer did not arrive. Everything was written, or nothing.
    Unknown(BoundedError),
}
