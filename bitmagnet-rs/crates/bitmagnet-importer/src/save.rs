//! Saves a group in one transaction.

use std::time::Duration;

use bitmagnet_db::place::{Hints, SourceNames, Sources, Torrents};
use bitmagnet_db::{BoundedError, Commit, CommitError, Ended, SaveError, SaveInParts, Write};
use bitmagnet_queue::NotCovered;
use sqlx::PgPool;
use tokio::time::Instant;

use crate::rows::{one_job, Rows};
use crate::Item;

/// An item, and the line that it comes from.
#[derive(Debug)]
pub(crate) struct Numbered {
    pub(crate) line: u64,
    pub(crate) item: Item,
}

/// The numbers of their lines.
pub(crate) fn numbers(items: &[Numbered]) -> Vec<u64> {
    items.iter().map(|item| item.line).collect()
}

/// Saves a group for the import with the ID `import`, and tells `heard` how its items end. Each try ends
/// after `limit`.
pub(crate) struct Group<'a, F> {
    pool: &'a PgPool,
    import: &'a str,
    limit: Duration,
    heard: F,
    /// The lines in a transaction whose `COMMIT` has no answer yet.
    committing: Vec<u64>,
}

impl<'a, F: FnMut(&[Numbered], &Ended)> Group<'a, F> {
    pub(crate) fn new(pool: &'a PgPool, import: &'a str, limit: Duration, heard: F) -> Self {
        Self {
            pool,
            import,
            limit,
            heard,
            committing: Vec::new(),
        }
    }

    /// The lines that may be saved although they have not ended, if saving them was given up. They are
    /// the first ones of those that have not ended.
    pub(crate) fn may_be_saved(self) -> Vec<u64> {
        self.committing
    }
}

impl<F: FnMut(&[Numbered], &Ended) + Send> SaveInParts for Group<'_, F> {
    type Item = Numbered;

    /// Between a lost answer and the next try somebody else can save a newer hint, and this one would
    /// replace it.
    const TWICE_IS_THE_SAME: bool = false;

    async fn save(&mut self, items: &[Numbered]) -> Result<(), SaveError> {
        let rows = &Rows::of(items.iter().map(|numbered| &numbered.item));
        let until = Instant::now() + self.limit;
        let write = Write::begin(self.pool, until)
            .await
            .map_err(|error| SaveError::Busy(error.into()))?
            .step(SourceNames, async |tx, ()| {
                rows.name_sources(tx).await.map_err(refused)
            })
            .await?
            .change(Torrents, async |tx, ()| {
                Ok::<_, SaveError>((rows.hold_torrents(tx).await.map_err(refused)?, ()))
            })
            .await?
            .change(Hints, async |tx, ()| {
                Ok::<_, SaveError>((rows.save_hints(tx).await.map_err(refused)?, ()))
            })
            .await?
            .change(Sources, async |tx, ()| {
                let changed = rows.save_links(tx, self.import).await;
                Ok::<_, SaveError>((changed.map_err(refused)?, ()))
            })
            .await?
            .cover(one_job())
            .await
            .map_err(|error| match error {
                NotCovered::Impossible(source) => SaveError::Failed(source),
                NotCovered::Failed(error) => error.into(),
            })?;
        self.committing = numbers(items);
        let commit = write.commit().await;
        self.committing.clear();
        match commit {
            Commit::Done(()) => Ok(()),
            Commit::RolledBack(error) => Err(CommitError::RolledBack(error).into()),
            Commit::Unknown(error) => Err(CommitError::Unknown(error).into()),
        }
    }

    fn ended(&mut self, items: Vec<Numbered>, end: Ended) {
        (self.heard)(&items, &end);
    }
}

/// PostgreSQL's code for a statement that it ended early.
const QUERY_CANCELED: &str = "57014";

/// What it means that a statement has failed.
///
/// PostgreSQL has the same limit as this program, and either can be the first to notice that it is
/// reached. That must not make a difference.
fn refused(error: sqlx::Error) -> SaveError {
    let code = error.as_database_error().and_then(|error| error.code());
    if code.as_deref() == Some(QUERY_CANCELED) {
        BoundedError::TimedOut.into()
    } else {
        BoundedError::from(error).into()
    }
}
