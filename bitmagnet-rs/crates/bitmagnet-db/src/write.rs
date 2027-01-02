//! Transactions that write, and never wait for each other in a circle.

use std::collections::BTreeSet;
use std::future::Future;
use std::marker::PhantomData;

use bitmagnet_model::InfoHash;
use sqlx::postgres::PgArguments;
use sqlx::query::Query;
use sqlx::{PgPool, Postgres};
use tokio::time::{Duration, Instant};

use crate::bounded::{BoundedError, BoundedTransaction, CommitError, OpenTransaction, Resting};
use crate::changed::Changed;
use debt::{Debt, Free, Owes, Paid};
use place::{After, Jobs, Nothing, Place, Plain, ReadByJobs};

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

    /// What a job reads of a torrent. Whoever has got here says whether it changes any.
    #[diagnostic::on_unimplemented(
        message = "no job reads what is at `{Self}`",
        label = "is a place for `Write::step`"
    )]
    pub trait ReadByJobs: Place {}

    /// All other places.
    #[diagnostic::on_unimplemented(
        message = "a step at `{Self}` has to say whether it changes a torrent",
        label = "is what a job reads of a torrent",
        note = "`Write::change` returns the torrents that it has changed, and `Write::without_a_job` is \
                for work that no job has to see, such as a lock"
    )]
    pub trait Plain: Place {}

    macro_rules! each_is {
        ($what:ident: $($place:ident)*) => { $(impl $what for $place {})* };
    }

    each_is!(ReadByJobs: Torrents Hints Sources);
    each_is!(Plain: Claim SourceNames Films Deletions Filter Jobs Settled);
}

/// What a transaction has to do before it can commit.
pub mod debt {
    use std::collections::BTreeSet;

    use bitmagnet_model::InfoHash;

    mod sealed {
        pub trait Debt {}
    }

    /// Whether a transaction owes something.
    pub trait Debt: sealed::Debt {
        /// The torrents that it has changed, and that no job covers yet.
        #[doc(hidden)]
        fn owed(self) -> BTreeSet<InfoHash>;
    }

    /// Whoever owes nothing can commit.
    #[diagnostic::on_unimplemented(
        message = "a transaction that has changed a torrent can't commit before a job covers it",
        label = "it owes a job",
        note = "`Write::cover` asks for the job, and the queue has what it takes"
    )]
    pub trait Paid: Debt {}

    /// It has changed nothing that a job reads, or a job covers all of it.
    #[derive(Clone, Copy, Debug)]
    pub struct Free;
    impl sealed::Debt for Free {}
    impl Debt for Free {
        fn owed(self) -> BTreeSet<InfoHash> {
            BTreeSet::new()
        }
    }
    impl Paid for Free {}

    /// It has changed these torrents, and what a job has read of them may be old.
    #[derive(Clone, Debug)]
    pub struct Owes(pub(super) BTreeSet<InfoHash>);
    impl sealed::Debt for Owes {}
    impl Debt for Owes {
        fn owed(self) -> BTreeSet<InfoHash> {
            self.0
        }
    }
}

/// Has a job read torrents once the transaction that has changed them is committed.
///
/// Only the queue knows how, so nobody else implements this.
pub trait Cover {
    /// Why it can't be done. The transaction is rolled back.
    type Error: From<BoundedError>;

    /// Writes what it takes into the same transaction. There is at least one torrent.
    fn cover(
        self,
        transaction: OpenTransaction<'_>,
        changed: BTreeSet<InfoHash>,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send;
}

/// A transaction that writes. It has got to `At` in the order of the locks, its last step returned a
/// `T`, and `D` says whether it owes a job.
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
///     .without_a_job(Torrents, async |tx, ()| lock_torrents(tx, hashes).await)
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
/// let write = write.without_a_job(Torrents, async |_, ()| Ok::<_, BoundedError>(())).await?;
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
/// let write = write.without_a_job(Torrents, async |_, ()| Ok::<_, BoundedError>(())).await?;
/// let write = write.without_a_job(Torrents, async |_, ()| Ok::<_, BoundedError>(())).await?;
/// # Ok(())
/// # }
/// ```
///
/// Nor checking the blocked-torrents filter before writing torrents:
///
/// ```compile_fail,E0277
/// # use bitmagnet_db::{place::{Filter, Torrents}, BoundedError, Write};
/// # async fn wrong(write: Write) -> Result<(), BoundedError> {
/// let write = write.step(Filter, async |_, ()| Ok::<_, BoundedError>(())).await?;
/// let write = write.without_a_job(Torrents, async |_, ()| Ok::<_, BoundedError>(())).await?;
/// # Ok(())
/// # }
/// ```
///
/// Nor settling a claimed job before enqueuing follow-up jobs:
///
/// ```compile_fail,E0277
/// # use bitmagnet_db::{place::{Jobs, Settled}, BoundedError, Write};
/// # async fn wrong(write: Write) -> Result<(), BoundedError> {
/// let write = write.step(Settled, async |_, ()| Ok::<_, BoundedError>(())).await?;
/// let write = write.step(Jobs, async |_, ()| Ok::<_, BoundedError>(())).await?;
/// # Ok(())
/// # }
/// ```
///
/// Nor waiting for a claim on a transaction begun beside a claim:
///
/// ```compile_fail,E0277
/// # use bitmagnet_db::{place::Claim, BoundedError, Write};
/// # async fn wrong(write: Write<Claim>) -> Result<(), BoundedError> {
/// let write = write.step(Claim, async |_, ()| Ok::<_, BoundedError>(())).await?;
/// # Ok(())
/// # }
/// ```
///
/// Nor resting a transaction that still owes a job for a torrent it has changed:
///
/// ```compile_fail,E0599
/// # use bitmagnet_db::{place::Torrents, BoundedError, Changed, Write};
/// # async fn wrong(write: Write, changed: Changed) -> Result<(), BoundedError> {
/// let work = async |_, ()| Ok::<_, BoundedError>((changed, ()));
/// let _ = write.change(Torrents, work).await?.rest().await?;
/// # Ok(())
/// # }
/// ```
///
/// # Whoever changes a torrent owes a job
///
/// A job classifies a torrent by its row, its hints and its sources. Whoever writes one of them does
/// that with [`change`](Write::change), and then there is no commit before [`cover`](Write::cover):
///
/// ```no_run
/// # use bitmagnet_db::{BoundedError, Changed, Commit, Cover, OpenTransaction, Write};
/// # async fn write_hints(_: OpenTransaction<'_>) -> Result<(Changed, ()), BoundedError> { todo!() }
/// # async fn save(write: Write, jobs: impl Cover<Error = BoundedError>) -> Result<Commit<()>, BoundedError> {
/// use bitmagnet_db::place::{Hints, Torrents};
///
/// let insert = "INSERT INTO torrents SELECT * FROM found ORDER BY info_hash \
///               ON CONFLICT DO NOTHING RETURNING info_hash";
/// let commit = write
///     .change(Torrents, async |mut tx, ()| {
///         Ok::<_, BoundedError>((Changed::by(sqlx::query(insert), &mut tx).await?, ()))
///     })
///     .await?
///     .change(Hints, async |tx, ()| write_hints(tx).await)
///     .await?
///     .cover(jobs)
///     .await?
///     .commit()
///     .await;
/// # Ok(commit)
/// # }
/// ```
///
/// Without `cover`, it doesn't compile:
///
/// ```compile_fail,E0277
/// # use bitmagnet_db::{place::Torrents, BoundedError, Changed, Write};
/// # async fn wrong(write: Write, changed: Changed) -> Result<(), BoundedError> {
/// let work = async |_, ()| Ok::<_, BoundedError>((changed, ()));
/// let _ = write.change(Torrents, work).await?.commit().await;
/// # Ok(())
/// # }
/// ```
///
/// Nor does a plain step for one of the three. Work that no job has to see says so, with
/// [`without_a_job`](Write::without_a_job):
///
/// ```compile_fail,E0277
/// # use bitmagnet_db::{place::Torrents, BoundedError, Write};
/// # async fn wrong(write: Write) -> Result<(), BoundedError> {
/// let write = write.step(Torrents, async |_, ()| Ok::<_, BoundedError>(())).await?;
/// # Ok(())
/// # }
/// ```
///
/// **What the type can't see:** a change `without_a_job`, or in a step for another place, and a statement
/// that hides what it writes, as a `WITH` in front of a `SELECT` can.
///
/// # What a step still has to do itself
///
/// Wait for nothing but its own kind, and if that is several rows, lock them in one go with an `ORDER
/// BY` of their key. What never waits, such as `SKIP LOCKED`, counts as held from then on, so it belongs
/// to the step of its kind too.
#[must_use = "a transaction that is dropped is rolled back"]
#[derive(Debug)]
pub struct Write<At = Nothing, T = (), D = Free> {
    transaction: BoundedTransaction<T>,
    at: PhantomData<At>,
    debt: D,
}

impl Write {
    /// Waits for a connection and begins. Everything has to be done at `until`.
    ///
    /// Each statement sees what was committed before it, whatever the database's default is.
    ///
    /// # Errors
    ///
    /// As [`BoundedTransaction::begin`].
    pub async fn begin(pool: &PgPool, until: Instant) -> Result<Self, BoundedError> {
        Write::beside(Nothing, pool, until).await
    }

    /// Begins a write with the session's statement and idle transaction limits.
    /// A missing limit gets the shorter of the fallback and the time left.
    /// The client deadline still covers the entire transaction.
    ///
    /// # Errors
    ///
    /// As [`Self::begin`].
    pub async fn with_session_limits(
        pool: &PgPool,
        until: Instant,
        fallback: Duration,
    ) -> Result<Self, BoundedError> {
        let transaction = BoundedTransaction::with_session_limits(pool, until, fallback).await?;
        Ok(Self::opened(transaction))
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
        Ok(Self::opened(BoundedTransaction::begin(pool, until).await?))
    }

    fn opened(transaction: BoundedTransaction) -> Self {
        Self {
            transaction,
            at: PhantomData,
            debt: Free,
        }
    }
}

impl<At: Place, T, D: Debt> Write<At, T, D> {
    /// From now on PostgreSQL ends a statement that runs for longer than `statement`, or that waits
    /// for longer than `lock` for one lock.
    ///
    /// # Errors
    ///
    /// As [`BoundedTransaction::with_limits`].
    pub async fn with_limits(
        self,
        statement: Duration,
        lock: Duration,
    ) -> Result<Self, BoundedError> {
        Ok(Self {
            transaction: self.transaction.with_limits(statement, lock).await?,
            at: self.at,
            debt: self.debt,
        })
    }

    /// What is left has to be done in this time, if the transaction doesn't end sooner anyway.
    ///
    /// Right before the commit, it says how long that may stay without an answer.
    pub fn within(self, limit: Duration) -> Self {
        Self {
            transaction: self.transaction.within(limit),
            at: self.at,
            debt: self.debt,
        }
    }

    /// Does `work`, which may wait for locks of the kind `next`. It gets what the step before
    /// returned.
    ///
    /// # Errors
    ///
    /// What `work` says, or that the time is over. The transaction is rolled back.
    pub async fn step<Next: After<At> + Plain, U, E: From<BoundedError>>(
        self,
        _: Next,
        work: impl AsyncFnOnce(OpenTransaction<'_>, T) -> Result<U, E>,
    ) -> Result<Write<Next, U, D>, E> {
        self.go_on(work).await
    }

    /// As [`Self::step`], for `work` that changes nothing that a job has to see: it only locks, or
    /// deletes, or writes the numbers of a scrape.
    ///
    /// # Errors
    ///
    /// As [`Self::step`].
    pub async fn without_a_job<Next: After<At> + ReadByJobs, U, E: From<BoundedError>>(
        self,
        _: Next,
        work: impl AsyncFnOnce(OpenTransaction<'_>, T) -> Result<U, E>,
    ) -> Result<Write<Next, U, D>, E> {
        self.go_on(work).await
    }

    /// Runs one statement that gives back `info_hash` for each row it changes.
    /// The caller builds it inside the step's time limit. Only the write sees the answer,
    /// so the caller cannot put aside a change before it counts towards the jobs.
    ///
    /// # Errors
    ///
    /// As [`Self::step`] and [`Changed::by`].
    pub async fn change_statement<'q, Next: After<At> + ReadByJobs>(
        self,
        next: Next,
        statement: impl FnOnce() -> Query<'q, Postgres, PgArguments>,
    ) -> Result<Write<Next, T, Owes>, BoundedError> {
        self.change(next, async move |mut tx, value| {
            let changed = Changed::by(statement(), &mut tx)
                .await
                .map_err(BoundedError::in_step)?;
            Ok((changed, value))
        })
        .await
    }

    /// As [`Self::step`], for `work` that changes what a job reads of a torrent. It returns what it has
    /// changed, beside what the next step gets. A torrent whose rows it left alone owes nothing.
    ///
    /// # Errors
    ///
    /// As [`Self::step`].
    pub async fn change<Next: After<At> + ReadByJobs, U, E: From<BoundedError>>(
        self,
        _: Next,
        work: impl AsyncFnOnce(OpenTransaction<'_>, T) -> Result<(Changed, U), E>,
    ) -> Result<Write<Next, U, Owes>, E> {
        let mut owed = self.debt.owed();
        let transaction = self.transaction.step(async |transaction, returned| {
            let (changed, returned) = work(transaction, returned).await?;
            owed.extend(changed.into_torrents());
            Ok::<_, E>(returned)
        });
        Ok(Write {
            transaction: transaction.await?,
            at: PhantomData,
            debt: Owes(owed),
        })
    }

    async fn go_on<Next: After<At>, U, E: From<BoundedError>>(
        self,
        work: impl AsyncFnOnce(OpenTransaction<'_>, T) -> Result<U, E>,
    ) -> Result<Write<Next, U, D>, E> {
        Ok(Write {
            transaction: self.transaction.step(work).await?,
            at: PhantomData,
            debt: self.debt,
        })
    }

    /// Commits, and says what became of it.
    pub async fn commit(self) -> Commit<T>
    where
        D: Paid,
    {
        match self.transaction.commit().await {
            Ok(returned) => Commit::Done(returned),
            Err(CommitError::RolledBack(error)) => Commit::RolledBack(error),
            Err(CommitError::Unknown(error)) => Commit::Unknown(error),
        }
    }
}

impl<At: Place, T> Write<At, T, Free> {
    /// What the last step returned, and the transaction, which now stays open without a limit while
    /// keeping its place `At` in the order of the locks.
    ///
    /// Only a transaction that owes no job can rest. Nothing is saved yet: this is for locks held
    /// while work runs on other connections, such as a claimed job.
    ///
    /// # Errors
    ///
    /// As [`BoundedTransaction::rest`].
    pub async fn rest(self) -> Result<(T, RestingWrite<At>), BoundedError> {
        let (returned, resting) = self.transaction.rest().await?;
        Ok((
            returned,
            RestingWrite {
                resting,
                at: PhantomData,
            },
        ))
    }
}

/// A [`Write`] that stays open with its locks while its caller does something else, remembering
/// its place `At` in the order of the locks.
///
/// Resuming it continues from `At`, so it can only wait for locks that come later than `At`:
///
/// ```compile_fail,E0277
/// # use bitmagnet_db::{place::Claim, BoundedError, RestingWrite};
/// # use tokio::time::Instant;
/// # async fn wrong(resting: RestingWrite<Claim>, until: Instant) -> Result<(), BoundedError> {
/// let _ = resting
///     .go_on(until)
///     .await?
///     .step(Claim, async |_, ()| Ok::<_, BoundedError>(()))
///     .await?;
/// # Ok(())
/// # }
/// ```
///
/// ```compile_fail,E0277
/// # use bitmagnet_db::{place::{Claim, Jobs, Settled}, BoundedError, RestingWrite};
/// # use tokio::time::Instant;
/// # async fn wrong(resting: RestingWrite<Claim>, until: Instant) -> Result<(), BoundedError> {
/// let _ = resting
///     .go_on(until)
///     .await?
///     .step(Settled, async |_, ()| Ok::<_, BoundedError>(()))
///     .await?
///     .step(Jobs, async |_, ()| Ok::<_, BoundedError>(()))
///     .await?;
/// # Ok(())
/// # }
/// ```
#[must_use = "a transaction that is dropped is rolled back"]
#[derive(Debug)]
pub struct RestingWrite<At = Nothing> {
    resting: Resting,
    at: PhantomData<At>,
}

impl<At: Place> RestingWrite<At> {
    /// Continues the transaction from `At`, with everything to be done by `until`.
    ///
    /// # Errors
    ///
    /// As [`Resting::go_on`].
    pub async fn go_on(self, until: Instant) -> Result<Write<At>, BoundedError> {
        Ok(Write::opened(self.resting.go_on(until).await?))
    }
}

impl<At: Place, T> Write<At, T, Owes> {
    /// Has a job read all torrents that this has changed. If there are none, that takes no statement.
    ///
    /// The locks of the queue come after all that a change needs, and all jobs are asked for at once. So
    /// this comes last.
    ///
    /// # Errors
    ///
    /// What `jobs` says, or that the time is over. The transaction is rolled back.
    pub async fn cover<C: Cover>(self, jobs: C) -> Result<Write<Jobs, T>, C::Error>
    where
        Jobs: After<At>,
    {
        let Owes(changed) = self.debt;
        let transaction = if changed.is_empty() {
            self.transaction
        } else {
            let covered = self.transaction.step(async |transaction, returned| {
                jobs.cover(transaction, changed).await?;
                Ok::<_, C::Error>(returned)
            });
            covered.await?
        };
        Ok(Write {
            transaction,
            at: PhantomData,
            debt: Free,
        })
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
