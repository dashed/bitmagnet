//! Owned BitTorrent v1/v2 info-dictionary parsing.
//!
//! [`parse_info_bytes`] hashes the exact received bytes before decoding them,
//! and [`check_default_banning`] applies Bitmagnet's side-effect-free default
//! rejection policy. This crate deliberately does not parse a whole `.torrent`
//! file, perform BEP-9 transport, block hashes, or persist anything.

use std::borrow::Cow;
use std::collections::BTreeMap;

use bendy::decoding::{Decoder, FromBencode};
use bendy::value::Value;
use thiserror::Error;

mod admitted;
mod verified;

pub use admitted::Admitted;
pub use bitmagnet_metadata_rules::{then, Odd, Reason, Then, Unreadable, Unwanted};
use verified::VerifiedInfo;

/// Maximum nested list/dictionary depth accepted from an untrusted peer.
pub const MAX_INFO_NESTING_DEPTH: usize = 64;

/// Minimum byte length accepted by Bitmagnet's default name checker.
pub const DEFAULT_MIN_NAME_BYTES: usize = 8;

/// Minimum unpadded total length accepted by Bitmagnet's default size checker.
pub const DEFAULT_MIN_TOTAL_LENGTH: i64 = 1_024;

/// The text of all paths of a file tree may have this many times the size of its info, and
/// [`FREE_PATHS`] besides. The files of a directory share its name in the tree, and each gets a copy
/// later. These are the limits of the Go app.
const MAX_PATHS_PER_BYTE: usize = 8;
const FREE_PATHS: usize = 4 * 1024 * 1024;
/// What each part of a path counts besides its text.
const PATH_PART_SIZE: usize = 1 + 16;

type OwnedValue = Value<'static>;
type OwnedDict = BTreeMap<Cow<'static, [u8]>, OwnedValue>;

/// The normalized BitTorrent metadata generation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MetaVersion {
    V1,
    V2,
}

impl MetaVersion {
    #[must_use]
    pub const fn as_u8(self) -> u8 {
        match self {
            Self::V1 => 1,
            Self::V2 => 2,
        }
    }
}

/// A decoded v1 file entry. Byte strings remain bytes so a later banning
/// policy can distinguish invalid UTF-8 from a parser failure.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct InfoFile {
    length: i64,
    path: Vec<Vec<u8>>,
    path_utf8: Vec<Vec<u8>>,
}

impl InfoFile {
    #[must_use]
    pub const fn length(&self) -> i64 {
        self.length
    }

    #[must_use]
    pub fn path(&self) -> &[Vec<u8>] {
        &self.path
    }

    #[must_use]
    pub fn path_utf8(&self) -> &[Vec<u8>] {
        &self.path_utf8
    }

    #[must_use]
    pub fn best_path(&self) -> &[Vec<u8>] {
        if self.path_utf8.is_empty() {
            &self.path
        } else {
            &self.path_utf8
        }
    }
}

/// An owned file projection shared by v1, v2, and hybrid info dictionaries.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NormalizedFile {
    length: i64,
    path: Vec<Vec<u8>>,
    path_utf8: Vec<Vec<u8>>,
    pieces_root: Option<[u8; 32]>,
    torrent_offset: i64,
}

impl NormalizedFile {
    #[must_use]
    pub const fn length(&self) -> i64 {
        self.length
    }

    #[must_use]
    pub fn path(&self) -> &[Vec<u8>] {
        &self.path
    }

    #[must_use]
    pub fn path_utf8(&self) -> &[Vec<u8>] {
        &self.path_utf8
    }

    #[must_use]
    pub fn best_path(&self) -> &[Vec<u8>] {
        if self.path_utf8.is_empty() {
            &self.path
        } else {
            &self.path_utf8
        }
    }

    #[must_use]
    pub const fn pieces_root(&self) -> Option<[u8; 32]> {
        self.pieces_root
    }

    #[must_use]
    pub const fn torrent_offset(&self) -> i64 {
        self.torrent_offset
    }
}

/// File properties stored under the empty key in a BEP-52 file tree.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct FileTreeFile {
    length: i64,
    pieces_root: Vec<u8>,
}

impl FileTreeFile {
    #[must_use]
    pub const fn length(&self) -> i64 {
        self.length
    }

    #[must_use]
    pub fn pieces_root(&self) -> &[u8] {
        &self.pieces_root
    }
}

/// An owned recursive BEP-52 file tree.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct FileTree {
    file: FileTreeFile,
    properties_present: bool,
    children: BTreeMap<Vec<u8>, FileTree>,
}

impl FileTree {
    #[must_use]
    pub const fn file(&self) -> &FileTreeFile {
        &self.file
    }

    #[must_use]
    pub const fn properties_present(&self) -> bool {
        self.properties_present
    }

    #[must_use]
    pub fn children(&self) -> &BTreeMap<Vec<u8>, Self> {
        &self.children
    }

    #[must_use]
    pub fn is_dir(&self) -> bool {
        !self.children.is_empty()
    }
}

/// The fields consumed by Bitmagnet from a v1, v2, or hybrid info dictionary.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Info {
    piece_length: i64,
    pieces: Vec<u8>,
    name: Vec<u8>,
    name_utf8: Vec<u8>,
    length: i64,
    private: Option<bool>,
    source: Vec<u8>,
    files: Option<Vec<InfoFile>>,
    raw_meta_version: i64,
    file_tree: FileTree,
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
        &self.name
    }

    #[must_use]
    pub fn name_utf8(&self) -> &[u8] {
        &self.name_utf8
    }

    #[must_use]
    pub fn best_name(&self) -> &[u8] {
        if self.name_utf8.is_empty() {
            &self.name
        } else {
            &self.name_utf8
        }
    }

    #[must_use]
    pub const fn length(&self) -> i64 {
        self.length
    }

    #[must_use]
    pub const fn private(&self) -> Option<bool> {
        self.private
    }

    #[must_use]
    pub fn source(&self) -> &[u8] {
        &self.source
    }

    /// `None` means the v1 `files` key was omitted; `Some([])` means it was
    /// present with an empty list. That distinction participates in Go's
    /// hybrid detection.
    #[must_use]
    pub fn files(&self) -> Option<&[InfoFile]> {
        self.files.as_deref()
    }

    #[must_use]
    pub const fn raw_meta_version(&self) -> i64 {
        self.raw_meta_version
    }

    #[must_use]
    pub const fn file_tree(&self) -> &FileTree {
        &self.file_tree
    }

    /// Mirrors `anacrolix/metainfo.Info.IsDir`.
    #[must_use]
    pub fn is_dir(&self) -> bool {
        if self.has_v2() {
            self.file_tree.is_dir()
        } else {
            self.files.as_ref().is_some_and(|files| !files.is_empty())
        }
    }

    /// Selects and normalizes files using the same generation preference as
    /// `anacrolix/metainfo.Info.UpvertedFiles`.
    ///
    /// Unlike Go's helper, which panics for short piece roots and silently
    /// truncates overlong ones, this requires every nonempty root to be exactly
    /// 32 bytes and returns a typed error for malformed input.
    pub fn upverted_files(&self) -> Result<Vec<NormalizedFile>, InfoFilesError> {
        let selected = self.selected_files()?;
        let mut offset = 0_i64;
        let mut files = Vec::with_capacity(selected.len());
        for file in selected {
            let advance = if self.has_v2() {
                checked_piece_aligned_length(file.length, self.piece_length).ok_or_else(|| {
                    InfoFilesError::TorrentOffsetOverflow {
                        path: file.path.clone(),
                    }
                })?
            } else {
                file.length
            };
            let next_offset = offset.checked_add(advance).ok_or_else(|| {
                InfoFilesError::TorrentOffsetOverflow {
                    path: file.path.clone(),
                }
            })?;
            files.push(NormalizedFile {
                length: file.length,
                path: file.path,
                path_utf8: file.path_utf8,
                pieces_root: file.pieces_root,
                torrent_offset: offset,
            });
            offset = next_offset;
        }
        Ok(files)
    }

    /// Returns the checked sum of the selected files' unpadded lengths.
    pub fn total_length(&self) -> Result<i64, InfoFilesError> {
        self.selected_files()?
            .into_iter()
            .try_fold(0_i64, |total, file| {
                total
                    .checked_add(file.length)
                    .ok_or_else(|| InfoFilesError::TotalLengthOverflow {
                        path: file.path.clone(),
                    })
            })
    }

    /// Mirrors `anacrolix/metainfo.Info.HasV1`, including presence of an empty
    /// `files` list.
    #[must_use]
    pub fn has_v1(&self) -> bool {
        self.raw_meta_version == 0
            || self.raw_meta_version == 1
            || self.files.is_some()
            || self.length != 0
            || !self.pieces.is_empty()
    }

    /// Mirrors `anacrolix/metainfo.Info.HasV2`.
    #[must_use]
    pub const fn has_v2(&self) -> bool {
        self.raw_meta_version == 2
    }

    fn selected_files(&self) -> Result<Vec<SelectedFile>, InfoFilesError> {
        if self.has_v2() {
            if self.piece_length <= 0 {
                return Err(InfoFilesError::NonPositiveV2PieceLength(self.piece_length));
            }
            let mut files = Vec::new();
            self.file_tree
                .collect_selected_files(&mut Vec::new(), &mut files)?;
            return Ok(files);
        }

        let Some(info_files) = self.files.as_ref().filter(|files| !files.is_empty()) else {
            return Ok(vec![SelectedFile::v1(self.length, Vec::new(), Vec::new())?]);
        };
        info_files
            .iter()
            .map(|file| SelectedFile::v1(file.length, file.path.clone(), file.path_utf8.clone()))
            .collect()
    }
}

/// A verified info dictionary plus every identity it legitimately carries. Whoever has one has metadata
/// with the hash that was asked for: only [`parse_info_bytes`] makes one, after it has compared the hash.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ParsedInfo {
    info: Info,
    meta_version: MetaVersion,
    info_hash_v1: Option<[u8; 20]>,
    info_hash_v2: Option<[u8; 32]>,
}

impl ParsedInfo {
    #[must_use]
    pub const fn info(&self) -> &Info {
        &self.info
    }

    #[must_use]
    pub const fn meta_version(&self) -> MetaVersion {
        self.meta_version
    }

    #[must_use]
    pub const fn info_hash_v1(&self) -> Option<[u8; 20]> {
        self.info_hash_v1
    }

    #[must_use]
    pub const fn info_hash_v2(&self) -> Option<[u8; 32]> {
        self.info_hash_v2
    }
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum ParseInfoError {
    #[error("info bytes have wrong hash")]
    WrongHash,
    #[error("invalid bencode: {0}")]
    Bencode(String),
    #[error("empty info bytes")]
    Empty,
    #[error("trailing bencode object after info dictionary")]
    TrailingObject,
    #[error("{field} must be {expected}")]
    InvalidField {
        field: String,
        expected: &'static str,
    },
    #[error("the paths of the files are much longer than the info")]
    PathsTooLong,
}

impl ParseInfoError {
    /// The same error for a field that is inside of another.
    fn inside(self, outer: &str) -> Self {
        match self {
            Self::InvalidField { field, expected } => Self::InvalidField {
                field: format!("{outer}{field}"),
                expected,
            },
            other => other,
        }
    }
}

/// Invalid file data or arithmetic encountered while normalizing an info dict.
#[derive(Debug, Error, PartialEq, Eq)]
pub enum InfoFilesError {
    #[error("file at {path:?} has negative length {length}")]
    NegativeFileLength { path: Vec<Vec<u8>>, length: i64 },
    #[error("v2 piece length must be positive, got {0}")]
    NonPositiveV2PieceLength(i64),
    #[error("file at {path:?} has pieces root length {actual}, expected zero or 32")]
    InvalidPiecesRootLength { path: Vec<Vec<u8>>, actual: usize },
    #[error("torrent offset overflow after file at {path:?}")]
    TorrentOffsetOverflow { path: Vec<Vec<u8>> },
    #[error("total length overflow after file at {path:?}")]
    TotalLengthOverflow { path: Vec<Vec<u8>> },
}

/// One issue reported by [`check_default_banning`].
///
/// The first three variants preserve the exact messages emitted by the Go
/// default checkers. [`Self::InvalidFileProjection`] is the Rust safety
/// extension that rejects malformed metadata instead of panicking, wrapping,
/// or accidentally allowing it during the size check.
#[derive(Debug, Error, PartialEq, Eq)]
pub enum DefaultBanIssue {
    #[error("name too short")]
    NameTooShort,
    #[error("size too small")]
    SizeTooSmall,
    #[error("meta info contains an invalid utf8 string")]
    InvalidUtf8,
    #[error("could not project info files for size check: {0}")]
    InvalidFileProjection(#[source] InfoFilesError),
}

/// Ordered reasons why the default banning check rejected an info dictionary.
#[derive(Debug, PartialEq, Eq)]
pub struct DefaultBanReport {
    issues: Vec<DefaultBanIssue>,
}

impl DefaultBanReport {
    /// Issues in default checker order: name, size (or projection), then UTF-8.
    #[must_use]
    pub fn issues(&self) -> &[DefaultBanIssue] {
        &self.issues
    }

    /// Returns the file-projection error, when malformed file data prevented
    /// the size checker from calculating a trustworthy total.
    #[must_use]
    pub fn projection_error(&self) -> Option<&InfoFilesError> {
        self.issues.iter().find_map(|issue| match issue {
            DefaultBanIssue::InvalidFileProjection(error) => Some(error),
            _ => None,
        })
    }
}

impl std::fmt::Display for DefaultBanReport {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        for (index, issue) in self.issues.iter().enumerate() {
            if index != 0 {
                formatter.write_str("\n")?;
            }
            std::fmt::Display::fmt(issue, formatter)?;
        }
        Ok(())
    }
}

impl std::error::Error for DefaultBanReport {}

/// Apply Bitmagnet's default metainfo banning policy without side effects.
///
/// Like Go's combined checker, all independent checks run and their failures
/// are returned in deterministic name, size, UTF-8 order. Name limits count
/// bytes. UTF-8 validation covers the best name and raw v1 `files` display
/// paths only; BEP-52 file-tree names are deliberately outside this Go parity
/// contract. A typed projection issue safely rejects metadata whose total
/// length cannot be calculated.
pub fn check_default_banning(info: &Info) -> Result<(), DefaultBanReport> {
    let mut issues = Vec::with_capacity(3);

    if info.best_name().len() < DEFAULT_MIN_NAME_BYTES {
        issues.push(DefaultBanIssue::NameTooShort);
    }

    match info.total_length() {
        Ok(length) if length < DEFAULT_MIN_TOTAL_LENGTH => {
            issues.push(DefaultBanIssue::SizeTooSmall);
        }
        Ok(_) => {}
        Err(error) => issues.push(DefaultBanIssue::InvalidFileProjection(error)),
    }

    if has_invalid_default_utf8(info) {
        issues.push(DefaultBanIssue::InvalidUtf8);
    }

    if issues.is_empty() {
        Ok(())
    } else {
        Err(DefaultBanReport { issues })
    }
}

fn has_invalid_default_utf8(info: &Info) -> bool {
    invalid_utf8_or_nul(info.best_name())
        || info
            .files()
            .is_some_and(|files| files.iter().any(|file| invalid_v1_display_path(info, file)))
}

fn invalid_v1_display_path(info: &Info, file: &InfoFile) -> bool {
    if !info.is_dir() {
        return invalid_utf8_or_nul(info.best_name());
    }

    // Go joins BestPath components with an ASCII slash. Since that separator
    // is valid, non-NUL UTF-8, checking each component is equivalent without
    // allocating the joined display path.
    file.best_path()
        .iter()
        .any(|component| invalid_utf8_or_nul(component))
}

fn invalid_utf8_or_nul(value: &[u8]) -> bool {
    std::str::from_utf8(value).is_err() || value.contains(&0)
}

struct SelectedFile {
    length: i64,
    path: Vec<Vec<u8>>,
    path_utf8: Vec<Vec<u8>>,
    pieces_root: Option<[u8; 32]>,
}

impl SelectedFile {
    fn v1(
        length: i64,
        path: Vec<Vec<u8>>,
        path_utf8: Vec<Vec<u8>>,
    ) -> Result<Self, InfoFilesError> {
        if length < 0 {
            return Err(InfoFilesError::NegativeFileLength { path, length });
        }
        Ok(Self {
            length,
            path,
            path_utf8,
            pieces_root: None,
        })
    }
}

impl FileTree {
    /// Takes the text of all paths from what is left, and ends as soon as that is not enough.
    fn paths_fit(&self, path: usize, left: &mut usize) -> bool {
        if self.is_dir() {
            return self
                .children
                .iter()
                .all(|(name, child)| child.paths_fit(path + name.len() + PATH_PART_SIZE, left));
        }
        match left.checked_sub(path) {
            Some(rest) => {
                *left = rest;
                true
            }
            None => false,
        }
    }

    fn collect_selected_files(
        &self,
        path: &mut Vec<Vec<u8>>,
        files: &mut Vec<SelectedFile>,
    ) -> Result<(), InfoFilesError> {
        if self.is_dir() {
            for (name, child) in &self.children {
                path.push(name.clone());
                child.collect_selected_files(path, files)?;
                path.pop();
            }
            return Ok(());
        }

        if self.file.length < 0 {
            return Err(InfoFilesError::NegativeFileLength {
                path: path.clone(),
                length: self.file.length,
            });
        }
        let pieces_root = match self.file.pieces_root.len() {
            0 => None,
            32 => {
                let mut root = [0_u8; 32];
                for (destination, source) in root.iter_mut().zip(&self.file.pieces_root) {
                    *destination = *source;
                }
                Some(root)
            }
            actual => {
                return Err(InfoFilesError::InvalidPiecesRootLength {
                    path: path.clone(),
                    actual,
                });
            }
        };
        files.push(SelectedFile {
            length: self.file.length,
            path: path.clone(),
            path_utf8: path.clone(),
            pieces_root,
        });
        Ok(())
    }
}

fn checked_piece_aligned_length(length: i64, piece_length: i64) -> Option<i64> {
    let pieces = length
        .checked_div(piece_length)?
        .checked_add(i64::from(length % piece_length != 0))?;
    pieces.checked_mul(piece_length)
}

/// Verify and decode the raw info dictionary returned for a 20-byte DHT hash.
///
/// The requested hash may match either the SHA-1 digest or the first 20 bytes
/// of the SHA-256 digest. Hashing always precedes decoding, which preserves the
/// Go crawl path's anti-poisoning error precedence.
pub fn parse_info_bytes(
    requested: [u8; 20],
    raw_info: &[u8],
) -> Result<ParsedInfo, ParseInfoError> {
    let verified = VerifiedInfo::new(requested, raw_info).ok_or(ParseInfoError::WrongHash)?;
    parse(&verified)
}

/// The only place that makes a [`ParsedInfo`].
fn parse(verified: &VerifiedInfo<'_>) -> Result<ParsedInfo, ParseInfoError> {
    let raw_info = verified.raw();
    let mut decoder = Decoder::new(raw_info).with_max_depth(MAX_INFO_NESTING_DEPTH);
    let object = decoder
        .next_object()
        .map_err(bencode_error)?
        .ok_or(ParseInfoError::Empty)?;
    let value = Value::decode_bencode_object(object)
        .map_err(bencode_error)?
        .into_owned();
    if decoder.next_object().map_err(bencode_error)?.is_some() {
        return Err(ParseInfoError::TrailingObject);
    }

    let info = decode_info(value)?;
    let mut paths_left = FREE_PATHS + MAX_PATHS_PER_BYTE * raw_info.len();
    if info.has_v2() && !info.file_tree.paths_fit(0, &mut paths_left) {
        return Err(ParseInfoError::PathsTooLong);
    }
    let info_hash_v1 = info.has_v1().then(|| verified.v1());
    let info_hash_v2 = info.has_v2().then(|| verified.v2());
    let meta_version = if info.has_v2() {
        MetaVersion::V2
    } else {
        MetaVersion::V1
    };

    Ok(ParsedInfo {
        info,
        meta_version,
        info_hash_v1,
        info_hash_v2,
    })
}

fn bencode_error(error: bendy::decoding::Error) -> ParseInfoError {
    ParseInfoError::Bencode(error.to_string())
}

fn decode_info(value: OwnedValue) -> Result<Info, ParseInfoError> {
    let mut dict = into_dict(value, "info")?;
    Ok(Info {
        piece_length: take_integer(&mut dict, b"piece length", "info.piece length")?
            .unwrap_or_default(),
        pieces: take_bytes(&mut dict, b"pieces", "info.pieces")?.unwrap_or_default(),
        name: take_bytes(&mut dict, b"name", "info.name")?.unwrap_or_default(),
        name_utf8: take_bytes(&mut dict, b"name.utf-8", "info.name.utf-8")?.unwrap_or_default(),
        length: take_integer(&mut dict, b"length", "info.length")?.unwrap_or_default(),
        private: take_integer(&mut dict, b"private", "info.private")?.map(|value| value != 0),
        source: take_bytes(&mut dict, b"source", "info.source")?.unwrap_or_default(),
        files: take_value(&mut dict, b"files")
            .map(|value| decode_files(value, "info.files"))
            .transpose()?,
        raw_meta_version: take_integer(&mut dict, b"meta version", "info.meta version")?
            .unwrap_or_default(),
        file_tree: take_value(&mut dict, b"file tree")
            .map(|value| decode_file_tree(value).map_err(|error| error.inside("info.file tree")))
            .transpose()?
            .unwrap_or_default(),
    })
}

fn decode_files(value: OwnedValue, field: &str) -> Result<Vec<InfoFile>, ParseInfoError> {
    let list = into_list(value, field)?;
    list.into_iter()
        .enumerate()
        .map(|(index, value)| {
            let prefix = format!("{field}[{index}]");
            let mut dict = into_dict(value, &prefix)?;
            Ok(InfoFile {
                length: take_integer(&mut dict, b"length", &format!("{prefix}.length"))?
                    .unwrap_or_default(),
                path: take_value(&mut dict, b"path")
                    .map(|value| decode_byte_list(value, &format!("{prefix}.path")))
                    .transpose()?
                    .unwrap_or_default(),
                path_utf8: take_value(&mut dict, b"path.utf-8")
                    .map(|value| decode_byte_list(value, &format!("{prefix}.path.utf-8")))
                    .transpose()?
                    .unwrap_or_default(),
            })
        })
        .collect()
}

/// The names of the directories get into the field of an error on the way back, so that no file costs
/// the length of its path here.
fn decode_file_tree(value: OwnedValue) -> Result<FileTree, ParseInfoError> {
    let mut dict = into_dict(value, "")?;
    let properties = take_value(&mut dict, b"");
    let properties_present = properties.is_some();
    let file = properties
        .map(|value| decode_file_tree_file(value, ".<properties>"))
        .transpose()?
        .unwrap_or_default();
    let children = dict
        .into_iter()
        .map(|(name, value)| match decode_file_tree(value) {
            Ok(tree) => Ok((name.into_owned(), tree)),
            Err(error) => Err(error.inside(&format!(".{}", String::from_utf8_lossy(&name)))),
        })
        .collect::<Result<_, _>>()?;
    Ok(FileTree {
        file,
        properties_present,
        children,
    })
}

fn decode_file_tree_file(value: OwnedValue, field: &str) -> Result<FileTreeFile, ParseInfoError> {
    let mut dict = into_dict(value, field)?;
    Ok(FileTreeFile {
        length: take_integer(&mut dict, b"length", &format!("{field}.length"))?.unwrap_or_default(),
        pieces_root: take_bytes(&mut dict, b"pieces root", &format!("{field}.pieces root"))?
            .unwrap_or_default(),
    })
}

fn decode_byte_list(value: OwnedValue, field: &str) -> Result<Vec<Vec<u8>>, ParseInfoError> {
    into_list(value, field)?
        .into_iter()
        .enumerate()
        .map(|(index, value)| into_bytes(value, &format!("{field}[{index}]")))
        .collect()
}

fn take_value(dict: &mut OwnedDict, key: &[u8]) -> Option<OwnedValue> {
    dict.remove(key)
}

fn take_bytes(
    dict: &mut OwnedDict,
    key: &[u8],
    field: &str,
) -> Result<Option<Vec<u8>>, ParseInfoError> {
    take_value(dict, key)
        .map(|value| into_bytes(value, field))
        .transpose()
}

fn take_integer(
    dict: &mut OwnedDict,
    key: &[u8],
    field: &str,
) -> Result<Option<i64>, ParseInfoError> {
    take_value(dict, key)
        .map(|value| into_integer(value, field))
        .transpose()
}

fn into_dict(value: OwnedValue, field: &str) -> Result<OwnedDict, ParseInfoError> {
    match value {
        Value::Dict(value) => Ok(value),
        _ => Err(invalid_field(field, "a dictionary")),
    }
}

fn into_list(value: OwnedValue, field: &str) -> Result<Vec<OwnedValue>, ParseInfoError> {
    match value {
        Value::List(value) => Ok(value),
        _ => Err(invalid_field(field, "a list")),
    }
}

fn into_bytes(value: OwnedValue, field: &str) -> Result<Vec<u8>, ParseInfoError> {
    match value {
        Value::Bytes(value) => Ok(value.into_owned()),
        _ => Err(invalid_field(field, "a byte string")),
    }
}

fn into_integer(value: OwnedValue, field: &str) -> Result<i64, ParseInfoError> {
    match value {
        Value::Integer(value) => Ok(value),
        _ => Err(invalid_field(field, "an integer")),
    }
}

fn invalid_field(field: &str, expected: &'static str) -> ParseInfoError {
    ParseInfoError::InvalidField {
        field: field.to_owned(),
        expected,
    }
}
