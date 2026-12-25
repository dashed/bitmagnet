//! What we read of an info dictionary.

use std::collections::{btree_map, BTreeMap};
use std::iter::once;

use bendy::decoding::{DictDecoder, Object};

use crate::{bencode_error, parse_integer, skip, ParseInfoError, ShortText};

/// The parts of an info that we read. Texts stay bytes here, since they need not be UTF-8.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Info {
    piece_length: i64,
    pieces: Vec<u8>,
    name: Vec<u8>,
    name_utf8: Vec<u8>,
    length: u64,
    private: Option<bool>,
    /// If the key is there without any files, that is not the same as if it is not there.
    files: Option<Vec<InfoFile>>,
    meta_version: i64,
    file_tree: FileTree,
}

/// One file of a torrent.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct File<'a> {
    /// The names of the directories, and that of the file. This is empty for the only file of an info of
    /// version 1, which has the name of the torrent.
    pub path: Vec<&'a [u8]>,
    pub length: u64,
}

/// A file as version 1 lists it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct InfoFile {
    length: u64,
    path: Path,
    path_utf8: Path,
}

/// The parts of a path, all in one text. That takes far less memory than a text for each, since a part can
/// be empty.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct Path {
    text: Box<[u8]>,
    ends: Box<[usize]>,
}

/// A file or a directory of version 2.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct FileTree {
    length: u64,
    children: BTreeMap<Box<[u8]>, FileTree>,
}

impl Info {
    #[must_use]
    pub const fn piece_length(&self) -> i64 {
        self.piece_length
    }

    #[must_use]
    pub fn pieces(&self) -> &[u8] {
        &self.pieces
    }

    #[must_use]
    pub fn name(&self) -> &[u8] {
        if self.name_utf8.is_empty() {
            &self.name
        } else {
            &self.name_utf8
        }
    }

    #[must_use]
    pub const fn private(&self) -> Option<bool> {
        self.private
    }

    /// Whether the files are in a directory. In version 2 they always are, also if there is only one.
    #[must_use]
    pub fn is_dir(&self) -> bool {
        if self.has_v2() {
            self.file_tree.is_dir()
        } else {
            self.files.as_ref().is_some_and(|files| !files.is_empty())
        }
    }

    #[must_use]
    pub fn has_v1(&self) -> bool {
        self.meta_version == 0
            || self.meta_version == 1
            || self.files.is_some()
            || self.length != 0
            || !self.pieces.is_empty()
    }

    #[must_use]
    pub const fn has_v2(&self) -> bool {
        self.meta_version == 2
    }

    /// All files, in the order of the info. If it has them in both versions, these are those of version 2.
    ///
    /// Each path is made when its turn comes. Together the paths of a file tree can have far more text
    /// than the info.
    pub fn files(&self) -> Box<dyn Iterator<Item = File<'_>> + '_> {
        if self.has_v2() {
            return Box::new(self.file_tree.files());
        }
        match self.files.as_deref() {
            None | Some([]) => Box::new(once(File {
                path: Vec::new(),
                length: self.length,
            })),
            Some(files) => Box::new(files.iter().map(|file| File {
                path: file.best_path().parts().collect(),
                length: file.length,
            })),
        }
    }

    /// The size of all files together. It fits into 63 bits.
    #[must_use]
    pub fn total_length(&self) -> u64 {
        self.files().map(|file| file.length).sum()
    }

    /// Every name in the info that is shown to somebody. The name of a directory of version 2 is there once,
    /// however many files are in it.
    pub(crate) fn names(&self) -> impl Iterator<Item = &[u8]> {
        let v1 = self.files.iter().flatten();
        once(self.name())
            .chain(v1.flat_map(|file| file.best_path().parts()))
            .chain(
                self.file_tree
                    .entries()
                    .map(|(mut path, _)| path.pop().expect("an entry has a name")),
            )
    }
}

impl InfoFile {
    fn best_path(&self) -> &Path {
        if self.path_utf8.ends.is_empty() {
            &self.path
        } else {
            &self.path_utf8
        }
    }
}

impl Path {
    fn parts(&self) -> impl Iterator<Item = &[u8]> {
        let starts = once(0).chain(self.ends.iter().copied());
        starts
            .zip(&self.ends)
            .map(|(start, end)| &self.text[start..*end])
    }
}

impl FileTree {
    fn is_dir(&self) -> bool {
        !self.children.is_empty()
    }

    /// Everything below this, with its path.
    fn entries(&self) -> Entries<'_> {
        Entries {
            left: vec![self.children.iter()],
            path: Vec::new(),
        }
    }

    fn files(&self) -> impl Iterator<Item = File<'_>> {
        let only = (!self.is_dir()).then(|| File {
            path: Vec::new(),
            length: self.length,
        });
        only.into_iter()
            .chain(
                self.entries()
                    .filter(|(_, entry)| !entry.is_dir())
                    .map(|(path, entry)| File {
                        path,
                        length: entry.length,
                    }),
            )
    }
}

struct Entries<'a> {
    /// What is left in each directory, from the first down to the one where we are.
    left: Vec<btree_map::Iter<'a, Box<[u8]>, FileTree>>,
    /// Their names, without the first, which has none.
    path: Vec<&'a [u8]>,
}

impl<'a> Iterator for Entries<'a> {
    type Item = (Vec<&'a [u8]>, &'a FileTree);

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            let Some((name, entry)) = self.left.last_mut()?.next() else {
                self.left.pop();
                self.path.pop();
                continue;
            };
            let mut path = Vec::with_capacity(self.path.len() + 1);
            path.extend_from_slice(&self.path);
            path.push(name);
            if entry.is_dir() {
                self.left.push(entry.children.iter());
                self.path.push(name);
            }
            return Some((path, entry));
        }
    }
}

impl Info {
    /// Every field is decoded into its own type at once, and everything else is only checked. So there is no
    /// memory for what is thrown away later.
    pub(crate) fn decode(value: Object<'_, '_>) -> Result<Self, ParseInfoError> {
        let mut dict = into_dict(value, "info")?;
        let mut info = Self::default();
        let (mut in_list, mut in_tree) = (Lengths::default(), Lengths::default());
        while let Some((key, value)) = dict.next_pair().map_err(bencode_error)? {
            match key {
                b"piece length" => info.piece_length = into_integer(value, "info.piece length")?,
                b"pieces" => info.pieces = into_bytes(value, "info.pieces")?.to_vec(),
                b"name" => info.name = into_bytes(value, "info.name")?.to_vec(),
                b"name.utf-8" => info.name_utf8 = into_bytes(value, "info.name.utf-8")?.to_vec(),
                b"length" => {
                    info.length = Lengths::default().add(into_integer(value, "info.length")?)?;
                }
                b"private" => info.private = Some(into_integer(value, "info.private")? != 0),
                // Nobody reads it, but the Go app refuses an info with a wrong one.
                b"source" => drop(into_bytes(value, "info.source")?),
                b"files" => info.files = Some(decode_files(value, &mut in_list)?),
                b"meta version" => info.meta_version = into_integer(value, "info.meta version")?,
                b"file tree" => {
                    info.file_tree = decode_file_tree(value, &mut in_tree)
                        .map_err(|error| error.inside("info.file tree"))?;
                }
                _ => skip(value)?,
            }
        }
        if info.has_v2() && info.piece_length < 1 {
            return Err(ParseInfoError::NoPieceLength);
        }
        Ok(info)
    }
}

/// The sizes of files that belong together. Their sum has to fit into a column of the database.
#[derive(Default)]
struct Lengths(i64);

impl Lengths {
    fn add(&mut self, length: i64) -> Result<u64, ParseInfoError> {
        let length_u64 = u64::try_from(length).map_err(|_| ParseInfoError::InvalidLength)?;
        self.0 = self
            .0
            .checked_add(length)
            .ok_or(ParseInfoError::InvalidLength)?;
        Ok(length_u64)
    }
}

fn decode_files(
    value: Object<'_, '_>,
    lengths: &mut Lengths,
) -> Result<Vec<InfoFile>, ParseInfoError> {
    let Object::List(mut list) = value else {
        return Err(invalid_field("info.files", "a list"));
    };
    let mut files = Vec::new();
    while let Some(value) = list.next_object().map_err(bencode_error)? {
        let file = decode_file(value, lengths)
            .map_err(|error| error.inside(format_args!("info.files[{}]", files.len())))?;
        files.push(file);
    }
    files.shrink_to_fit();
    Ok(files)
}

fn decode_file(value: Object<'_, '_>, lengths: &mut Lengths) -> Result<InfoFile, ParseInfoError> {
    let mut dict = into_dict(value, "")?;
    let mut length = None;
    let (mut is_link, mut is_padding) = (false, false);
    let mut file = InfoFile::default();
    while let Some((key, value)) = dict.next_pair().map_err(bencode_error)? {
        match key {
            // If it is no text, it says nothing.
            b"attr" => match value {
                Object::Bytes(attr) => {
                    is_link = attr.contains(&b'l');
                    is_padding = attr.contains(&b'p');
                }
                other => skip(other)?,
            },
            b"length" => length = Some(into_integer(value, ".length")?),
            b"path" => file.path = decode_path(value).map_err(|error| error.inside(".path"))?,
            b"path.utf-8" => {
                file.path_utf8 = decode_path(value).map_err(|error| error.inside(".path.utf-8"))?;
            }
            _ => skip(value)?,
        }
    }
    // BEP 47 lets out the length of a link, and the path of what only fills up a piece.
    if length.is_none() && !is_link {
        return Err(ParseInfoError::FileWithoutLength);
    }
    if file.best_path().ends.is_empty() && !is_padding {
        return Err(ParseInfoError::FileWithoutPath);
    }
    file.length = lengths.add(length.unwrap_or_default())?;
    Ok(file)
}

/// The names of the directories get into the field of an error on the way back, so that no file costs the
/// length of its path here.
fn decode_file_tree(
    value: Object<'_, '_>,
    lengths: &mut Lengths,
) -> Result<FileTree, ParseInfoError> {
    let mut dict = into_dict(value, "")?;
    let mut tree = FileTree::default();
    let mut is_empty = true;
    while let Some((name, value)) = dict.next_pair().map_err(bencode_error)? {
        is_empty = false;
        if name.is_empty() {
            tree.length =
                decode_properties(value, lengths).map_err(|error| error.inside(".<properties>"))?;
        } else {
            let child = decode_file_tree(value, lengths)
                .map_err(|error| error.inside(format_args!(".{}", name.escape_ascii())))?;
            tree.children.insert(name.into(), child);
        }
    }
    // An empty directory would count as a file.
    if is_empty {
        return Err(ParseInfoError::FileWithoutLength);
    }
    Ok(tree)
}

fn decode_properties(value: Object<'_, '_>, lengths: &mut Lengths) -> Result<u64, ParseInfoError> {
    let mut dict = into_dict(value, "")?;
    let mut length = None;
    while let Some((key, value)) = dict.next_pair().map_err(bencode_error)? {
        match key {
            b"length" => length = Some(into_integer(value, ".length")?),
            // We don't keep it, but nobody else should get a wrong one from us.
            b"pieces root" => {
                if !matches!(into_bytes(value, ".pieces root")?.len(), 0 | 32) {
                    return Err(ParseInfoError::InvalidPiecesRoot);
                }
            }
            _ => skip(value)?,
        }
    }
    lengths.add(length.ok_or(ParseInfoError::FileWithoutLength)?)
}

fn decode_path(value: Object<'_, '_>) -> Result<Path, ParseInfoError> {
    let Object::List(mut list) = value else {
        return Err(invalid_field("", "a list"));
    };
    let (mut text, mut ends) = (Vec::new(), Vec::new());
    while let Some(value) = list.next_object().map_err(bencode_error)? {
        let part = into_bytes(value, "")
            .map_err(|error| error.inside(format_args!("[{}]", ends.len())))?;
        text.extend_from_slice(part);
        ends.push(text.len());
    }
    Ok(Path {
        text: text.into(),
        ends: ends.into(),
    })
}

fn into_dict<'obj, 'ser>(
    value: Object<'obj, 'ser>,
    field: &str,
) -> Result<DictDecoder<'obj, 'ser>, ParseInfoError> {
    match value {
        Object::Dict(dict) => Ok(dict),
        _ => Err(invalid_field(field, "a dictionary")),
    }
}

fn into_bytes<'ser>(value: Object<'_, 'ser>, field: &str) -> Result<&'ser [u8], ParseInfoError> {
    match value {
        Object::Bytes(value) => Ok(value),
        _ => Err(invalid_field(field, "a byte string")),
    }
}

fn into_integer(value: Object<'_, '_>, field: &str) -> Result<i64, ParseInfoError> {
    match value {
        Object::Integer(digits) => parse_integer(digits),
        _ => Err(invalid_field(field, "an integer")),
    }
}

fn invalid_field(field: &str, expected: &'static str) -> ParseInfoError {
    ParseInfoError::InvalidField {
        field: ShortText::of(field),
        expected,
    }
}
