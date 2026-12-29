//! One PostgreSQL statement and the rows it writes.

use std::ops::Range;

use sqlx::{Postgres, QueryBuilder};

use crate::chunks::chunks;

/// Inserts some rows of a batch.
pub(crate) struct Insert {
    pub(crate) table: &'static str,
    pub(crate) rows: Range<usize>,
    pub(crate) query: QueryBuilder<Postgres>,
}

/// Inserts `rows`, at most so many with one statement.
pub(crate) fn inserts<'a, R>(
    table: &'static str,
    rows: &'a [R],
    at_most: usize,
    query: fn(&[R]) -> QueryBuilder<Postgres>,
) -> impl Iterator<Item = Insert> + use<'a, R> {
    chunks(rows, at_most).map(move |(rows, chunk)| Insert {
        table,
        rows,
        query: query(chunk),
    })
}
