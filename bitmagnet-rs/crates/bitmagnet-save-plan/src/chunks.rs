//! Which rows go together into a statement, or which torrents into a job.

/// So many rows from there on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Chunk {
    pub first: usize,
    pub rows: usize,
}

/// The chunk of `all` rows that begins with the row `first`: at most `at_most` rows, and at least one.
/// The next chunk begins right after it. `None` if no row is left.
pub const fn chunk(all: usize, first: usize, at_most: usize) -> Option<Chunk> {
    if first >= all {
        return None;
    }
    let left = all - first;
    let rows = if at_most == 0 {
        1
    } else if left < at_most {
        left
    } else {
        at_most
    };
    Some(Chunk { first, rows })
}
