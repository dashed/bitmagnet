//! Rows, some at a time.

use std::ops::Range;

use bitmagnet_save_plan::{chunk, Chunk};

/// All `rows`, each once and in order, at most so many at a time, and which ones they are.
pub(crate) fn chunks<T>(
    rows: &[T],
    at_most: usize,
) -> impl Iterator<Item = (Range<usize>, &[T])> + use<'_, T> {
    let mut next = 0;
    std::iter::from_fn(move || {
        let Chunk { first, rows: count } = chunk(rows.len(), next, at_most)?;
        next = first + count;
        Some((first..next, &rows[first..next]))
    })
}
