//! Which torrents of a batch go into which job, and where the next chunk starts.
//!
//! These are all the decisions of a batch, and nothing else is here: no job, no JSON, no database.
//! `BatchPlanner` in `bitmagnet-queue` turns each answer into a job. The crate has no dependency and
//! is written plainly, with loops over an index, so that it can be translated for a proof.

/// The info hash of a torrent.
pub type Hash = [u8; 20];

/// What a batch job asks for.
#[derive(Clone, Copy)]
pub struct Request {
    /// The chunk starts right after this torrent.
    pub after: Hash,
    /// The most torrents in a page. With 0 there is no such limit.
    pub page_size: u64,
    /// After this many torrents the chunk asks for no further page.
    pub chunk_size: u64,
    pub apis_disabled: bool,
}

/// A chunk of a batch, with the pages that it has got so far.
pub struct Chunk {
    request: Request,
    after: Hash,
    selected: u64,
    ended: bool,
}

/// One job: these torrents, at this priority. Only [`Chunk::page`] makes one.
pub struct Plan {
    hashes: Vec<Hash>,
    priority: i32,
}

/// What follows from a page: the job for it, if it has torrents, and the chunk from there on.
pub struct Answer {
    pub job: Option<Plan>,
    pub next: Chunk,
}

/// The page has more torrents than were asked for, or they don't ascend from the last one.
pub struct Refused;

/// How a chunk ended.
pub struct End {
    /// The last torrent, after which the next chunk starts.
    pub after: Hash,
    pub selected: u64,
    /// Whether the selection has ended too, so that there is no next chunk.
    pub done: bool,
}

impl Plan {
    #[must_use]
    pub fn hashes(&self) -> &[Hash] {
        &self.hashes
    }

    #[must_use]
    pub const fn priority(&self) -> i32 {
        self.priority
    }
}

impl Chunk {
    #[must_use]
    pub const fn new(request: Request) -> Self {
        Self {
            request,
            after: request.after,
            selected: 0,
            ended: false,
        }
    }

    /// The torrent after which the next page starts.
    #[must_use]
    pub const fn after(&self) -> Hash {
        self.after
    }

    #[must_use]
    pub const fn wants_a_page(&self) -> bool {
        !self.ended && (self.selected == 0 || self.selected < self.request.chunk_size)
    }

    /// What follows from the next page. This chunk stays as it is, so after a refusal it goes on from
    /// where it was.
    ///
    /// # Errors
    /// [`Refused`] if it isn't a page that comes after this chunk.
    pub fn page(&self, hashes: Vec<Hash>) -> Result<Answer, Refused> {
        let count = hashes.len() as u64;
        if count == 0 {
            let next = Self {
                request: self.request,
                after: self.after,
                selected: self.selected,
                ended: true,
            };
            return Ok(Answer { job: None, next });
        }
        if self.request.page_size > 0 && count > self.request.page_size {
            return Err(Refused);
        }
        if !ascend(&self.after, &hashes) {
            return Err(Refused);
        }
        let next = Self {
            request: self.request,
            after: hashes[hashes.len() - 1],
            selected: add(self.selected, count),
            ended: self.ends_after(count),
        };
        let priority = if self.request.apis_disabled { 4 } else { 10 };
        let job = Some(Plan { hashes, priority });
        Ok(Answer { job, next })
    }

    /// Whether a page of `count` torrents is the last one. It is a function of its own because Lean
    /// doesn't accept the translation if this stands where it is used.
    const fn ends_after(&self, count: u64) -> bool {
        self.ended || count < self.request.page_size
    }

    #[must_use]
    pub const fn finish(&self) -> End {
        End {
            after: self.after,
            selected: self.selected,
            done: self.ended,
        }
    }
}

/// `u64::saturating_add`, written out. Aeneas has a model of that function, but Lean's modules can't see
/// what it does, so nothing could be proven about it.
const fn add(count: u64, more: u64) -> u64 {
    if more > u64::MAX - count {
        u64::MAX
    } else {
        count + more
    }
}

/// Whether each hash is above the one before it, and the first above `after`.
fn ascend(after: &Hash, hashes: &[Hash]) -> bool {
    let mut previous = *after;
    let mut index = 0;
    while index < hashes.len() {
        if !is_below(&previous, &hashes[index]) {
            return false;
        }
        previous = hashes[index];
        index += 1;
    }
    true
}

/// The order of PostgreSQL's `bytea`: the first byte that differs decides, without a sign.
fn is_below(low: &Hash, high: &Hash) -> bool {
    let mut index = 0;
    while index < 20 {
        if low[index] != high[index] {
            return low[index] < high[index];
        }
        index += 1;
    }
    false
}

#[cfg(test)]
mod tests {
    use super::add;

    #[test]
    fn add_stops_at_the_largest_number() {
        const ENDS: [u64; 6] = [0, 1, 1 << 63, (1 << 63) - 1, u64::MAX - 1, u64::MAX];
        for count in ENDS {
            for more in ENDS {
                assert_eq!(
                    add(count, more),
                    count.saturating_add(more),
                    "{count} + {more}"
                );
            }
        }
    }
}
