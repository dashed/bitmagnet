//! What triage does with each hash of a batch.
//!
//! These are all its decisions, and nothing else is here: no queue, no filter, no database, no clock.
//! `info_hash_triage` in `bitmagnet-dht-crawler` asks the questions and sends the hashes on. The crate has no
//! dependency and is written plainly, with loops over an index, so that it can be translated for a proof.
//!
//! Each hash is looked for in the whole list, one after the other. A batch has at most 1,000 of them.

/// The info hash of a torrent.
pub type Hash = [u8; 20];

/// What the database has about the files of a torrent.
#[derive(Clone, Copy)]
pub enum Files {
    Nothing,
    Single,
    Several,
    /// They were too many to save them.
    TooMany,
}

/// What the database has of a torrent.
#[derive(Clone, Copy)]
pub struct Row {
    pub hash: Hash,
    pub files: Files,
    pub number_of_files: Option<u64>,
    /// Whether it has the number of seeders and that of leechers.
    pub has_counts: bool,
    /// When they were counted, in microseconds.
    pub counted_at: Option<i64>,
}

#[derive(Clone, Copy)]
pub struct Rules {
    /// See [`keeps_file_list`].
    pub files_saved: u64,
    /// Counts from before this moment are old, in microseconds.
    pub old_before: i64,
}

/// What the database lacks of a hash, and so why the hash goes on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Lacks {
    Torrent,
    /// It has the torrent, but nothing about its files.
    Files,
    NumberOfFiles,
    /// It has only their number, as there were too many to save. Now more may be saved.
    SavedFiles,
    /// It has no number of seeders or of leechers.
    Counts,
    /// It has old ones.
    NewCounts,
}

impl Lacks {
    /// Whether the hash needs somebody who has the torrent. Any node can tell the counts.
    #[must_use]
    pub const fn needs_a_peer(self) -> bool {
        match self {
            Self::Torrent | Self::Files | Self::NumberOfFiles | Self::SavedFiles => true,
            Self::Counts | Self::NewCounts => false,
        }
    }
}

/// What becomes of a hash that the filter allows.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Becomes {
    /// It goes to the next stage.
    GoesOn(Lacks),
    /// The database has all of it.
    Known,
    /// The database has the torrent, but under its other hash.
    KnownOtherName,
}

/// A hash, and its place in the batch.
#[derive(Clone, Copy)]
struct Placed {
    hash: Hash,
    place: usize,
}

/// The hashes of a batch, each once: where it comes first. The others are doubles.
pub struct Batch {
    firsts: Vec<Placed>,
}

/// The hashes of a batch that somebody may save. Only [`Batch::allow`] makes this.
pub struct Allowed {
    hashes: Vec<Placed>,
}

impl Batch {
    #[must_use]
    pub fn of(hashes: &[Hash]) -> Self {
        let mut firsts = Vec::new();
        let mut place = 0;
        while place < hashes.len() {
            let hash = hashes[place];
            if !is_among(&hash, hashes, place) {
                firsts.push(Placed { hash, place });
            }
            place += 1;
        }
        Self { firsts }
    }

    #[must_use]
    pub const fn count(&self) -> usize {
        self.firsts.len()
    }

    /// The question for the filter.
    #[must_use]
    pub fn hashes(&self) -> Vec<Hash> {
        hashes_of(&self.firsts)
    }

    /// What is left, if the filter lets these through.
    ///
    /// # Errors
    /// How many hashes of the answer are not in the batch. Then the answer says nothing.
    pub fn allow(&self, answer: &[Hash]) -> Result<Allowed, usize> {
        let foreign = foreign(answer, &self.firsts);
        if foreign > 0 {
            return Err(foreign);
        }
        let mut hashes = Vec::new();
        let mut index = 0;
        while index < self.firsts.len() {
            let first = self.firsts[index];
            if is_among(&first.hash, answer, answer.len()) {
                hashes.push(first);
            }
            index += 1;
        }
        Ok(Allowed { hashes })
    }
}

impl Allowed {
    #[must_use]
    pub const fn count(&self) -> usize {
        self.hashes.len()
    }

    /// The hashes that the database has no row for: the question whether it has their torrents under another
    /// hash.
    #[must_use]
    pub fn without_row(&self, rows: &[Row]) -> Vec<Hash> {
        let mut without = Vec::new();
        let mut index = 0;
        while index < self.hashes.len() {
            let hash = self.hashes[index].hash;
            #[expect(
                clippy::redundant_pattern_matching,
                reason = "Aeneas knows nothing about `is_none`"
            )]
            if let None = row_of(&hash, rows) {
                without.push(hash);
            }
            index += 1;
        }
        without
    }

    /// What becomes of each, with its place in the batch.
    #[must_use]
    pub fn sort_out(
        &self,
        rows: &[Row],
        under_other_hash: &[Hash],
        rules: Rules,
    ) -> Vec<(usize, Becomes)> {
        let mut sorted = Vec::new();
        let mut index = 0;
        while index < self.hashes.len() {
            let Placed { hash, place } = self.hashes[index];
            sorted.push((place, becomes(&hash, rows, under_other_hash, rules)));
            index += 1;
        }
        sorted
    }
}

fn hashes_of(placed: &[Placed]) -> Vec<Hash> {
    let mut hashes = Vec::new();
    let mut index = 0;
    while index < placed.len() {
        hashes.push(placed[index].hash);
        index += 1;
    }
    hashes
}

/// How many hashes of the answer nobody has asked about.
fn foreign(answer: &[Hash], asked: &[Placed]) -> usize {
    let mut foreign = 0;
    let mut index = 0;
    while index < answer.len() {
        if !was_asked(&answer[index], asked) {
            foreign += 1;
        }
        index += 1;
    }
    foreign
}

fn was_asked(hash: &Hash, asked: &[Placed]) -> bool {
    let mut index = 0;
    while index < asked.len() {
        if asked[index].hash == *hash {
            return true;
        }
        index += 1;
    }
    false
}

fn becomes(hash: &Hash, rows: &[Row], under_other_hash: &[Hash], rules: Rules) -> Becomes {
    match row_of(hash, rows) {
        None => {
            if is_among(hash, under_other_hash, under_other_hash.len()) {
                Becomes::KnownOtherName
            } else {
                Becomes::GoesOn(Lacks::Torrent)
            }
        }
        Some(row) => match lacks(&row, rules) {
            None => Becomes::Known,
            Some(lacks) => Becomes::GoesOn(lacks),
        },
    }
}

/// What a row lacks. If that is something about the files and also the counts, it is the files: who asks for
/// those gets the counts too.
fn lacks(row: &Row, rules: Rules) -> Option<Lacks> {
    match lacks_of_files(row.files, row.number_of_files, rules.files_saved) {
        Some(files) => Some(files),
        None => lacks_of_counts(row.has_counts, row.counted_at, rules.old_before),
    }
}

const fn lacks_of_counts(
    has_counts: bool,
    counted_at: Option<i64>,
    old_before: i64,
) -> Option<Lacks> {
    if !has_counts {
        return Some(Lacks::Counts);
    }
    match counted_at {
        // Nobody knows how old they are.
        None => Some(Lacks::NewCounts),
        Some(moment) => {
            if moment < old_before {
                Some(Lacks::NewCounts)
            } else {
                None
            }
        }
    }
}

const fn lacks_of_files(files: Files, number: Option<u64>, saved: u64) -> Option<Lacks> {
    match files {
        Files::Nothing => Some(Lacks::Files),
        Files::Single => None,
        Files::Several => match number {
            None => Some(Lacks::NumberOfFiles),
            Some(_) => None,
        },
        Files::TooMany => match number {
            None => Some(Lacks::NumberOfFiles),
            Some(number) => {
                if keeps_file_list(number, saved) {
                    Some(Lacks::SavedFiles)
                } else {
                    None
                }
            }
        },
    }
}

/// Whether a torrent with so many files is saved with its list of files. The list is saved whole or not at
/// all, because whoever reads a torrent over the limit takes it to have none. Triage asks for such a torrent
/// again once this says yes.
#[must_use]
pub const fn keeps_file_list(files: u64, limit: u64) -> bool {
    files <= limit
}

/// The last row counts, if a hash has more than one.
fn row_of(hash: &Hash, rows: &[Row]) -> Option<Row> {
    let mut found = None;
    let mut index = 0;
    while index < rows.len() {
        if rows[index].hash == *hash {
            found = Some(rows[index]);
        }
        index += 1;
    }
    found
}

/// Whether the hash is one of the first `count` of them.
fn is_among(hash: &Hash, hashes: &[Hash], count: usize) -> bool {
    let mut index = 0;
    while index < count {
        if hashes[index] == *hash {
            return true;
        }
        index += 1;
    }
    false
}

#[cfg(test)]
mod tests;
