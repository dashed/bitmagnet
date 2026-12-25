//! From parsed metadata to metadata that may be saved.
//!
//! The rules are in `bitmagnet-metadata-rules`. Here is what they ask about, read out of the metadata.

use bitmagnet_metadata_rules::{check, Facts, Kept, Reason, Unreadable};

use super::{
    invalid_utf8_or_nul, invalid_v1_display_path, FileTree, Info, ParseInfoError, ParsedInfo,
};

/// Metadata that keeps all rules. Only [`Self::new`] makes one, so whoever has it may save it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Admitted {
    parsed: ParsedInfo,
    requested: [u8; 20],
    kept: Kept,
}

impl Admitted {
    /// Takes the metadata that was found for this hash, or says why not.
    ///
    /// # Errors
    /// If it is of a version that we don't know, can't be saved, or isn't wanted.
    pub fn new(requested: [u8; 20], parsed: ParsedInfo) -> Result<Self, Reason> {
        let kept = check_info(requested, &parsed)?;
        Ok(Self {
            parsed,
            requested,
            kept,
        })
    }

    /// The hash that was asked for. The torrent is saved under it.
    #[must_use]
    pub const fn info_hash(&self) -> [u8; 20] {
        self.requested
    }

    #[must_use]
    pub const fn parsed(&self) -> &ParsedInfo {
        &self.parsed
    }

    /// All files together.
    #[must_use]
    pub const fn size(&self) -> i64 {
        self.kept.size()
    }
}

fn check_info(requested: [u8; 20], parsed: &ParsedInfo) -> Result<Kept, Reason> {
    let info = parsed.info();
    let list: Vec<i64> = info
        .files()
        .unwrap_or_default()
        .iter()
        .map(|file| file.length())
        .collect();
    let tree = Tree::of(info.file_tree());
    check(Facts {
        has_v1: info.has_v1(),
        has_v2: info.has_v2(),
        is_sha1: parsed.info_hash_v1() == Some(requested),
        is_sha256: parsed
            .info_hash_v2()
            .is_some_and(|hash| hash[..20] == requested),
        name: info.best_name().len(),
        is_text: is_text(info) && tree.is_text,
        length: info.length(),
        list: &list,
        tree: &tree.sizes,
        piece_length: info.piece_length(),
        roots_are_whole: tree.roots_are_whole,
    })
}

fn is_text(info: &Info) -> bool {
    let mut files = info.files().unwrap_or_default().iter();
    !invalid_utf8_or_nul(info.best_name()) && !files.any(|file| invalid_v1_display_path(info, file))
}

/// What the rules ask about a file tree.
struct Tree {
    is_text: bool,
    sizes: Vec<i64>,
    roots_are_whole: bool,
}

impl Tree {
    fn of(root: &FileTree) -> Self {
        let mut tree = Self {
            is_text: true,
            sizes: Vec::new(),
            roots_are_whole: true,
        };
        tree.add(root);
        tree
    }

    /// The parser has limited how deep a tree is.
    fn add(&mut self, entry: &FileTree) {
        let file = entry.file();
        // The size of a directory is nothing that is saved. A negative one is wrong all the same, as in the Go app.
        if !entry.is_dir() || file.length() < 0 {
            self.sizes.push(file.length());
        }
        self.roots_are_whole &= matches!(file.pieces_root().len(), 0 | 32);
        for (name, child) in entry.children() {
            self.is_text &= !invalid_utf8_or_nul(name);
            self.add(child);
        }
    }
}

/// A new error has to be answered here, or this doesn't compile.
impl From<&ParseInfoError> for Reason {
    fn from(error: &ParseInfoError) -> Self {
        Self::Unreadable(match error {
            ParseInfoError::WrongHash => return Self::Peer,
            ParseInfoError::Bencode(_) => Unreadable::Bencode,
            ParseInfoError::Empty => Unreadable::Empty,
            ParseInfoError::TrailingObject => Unreadable::Trailing,
            ParseInfoError::InvalidField { .. } => Unreadable::Field,
            ParseInfoError::PathsTooLong => Unreadable::Paths,
        })
    }
}
