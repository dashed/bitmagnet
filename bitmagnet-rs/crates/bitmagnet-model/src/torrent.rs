//! [`Torrent`], mirroring Go's `model.Torrent` (`torrents.gen.go`).

use serde::{Deserialize, Serialize};

use crate::blob::{deserialize_files, BlobError, BlobFile};
use crate::enums::FilesStatus;
use crate::info_hash::InfoHash;

/// A torrent row from the `torrents` table.
///
/// This ports the scalar columns plus the Phase 1 blob columns (`files_data`,
/// `file_extensions`). The GORM association graph (contents, sources, files,
/// pieces, tags, hint) and the DB-managed `created_at` / `updated_at`
/// timestamps are intentionally omitted — the Rust services read those via
/// dedicated queries when needed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Torrent {
    /// 20-byte info hash (primary key).
    pub info_hash: InfoHash,
    /// Torrent display name.
    pub name: String,
    /// Total size in bytes.
    pub size: u64,
    /// Whether this is a private torrent.
    pub private: bool,
    /// Whether/how the file list is known.
    pub files_status: FilesStatus,
    /// Single-file torrent extension, if applicable.
    #[serde(default)]
    pub extension: Option<String>,
    /// Number of files, when known.
    #[serde(default)]
    pub files_count: Option<u32>,
    /// Compressed `files_data` blob (see [`deserialize_files`]); `None` when no
    /// file list is stored. Go tags this `json:"-"`; we keep it for in-process
    /// use, but skip it during (de)serialisation to match the Go API shape and
    /// avoid emitting the binary blob.
    #[serde(skip)]
    pub files_data: Option<Vec<u8>>,
    /// Distinct lowercased file extensions (the `file_extensions` JSON column).
    #[serde(default)]
    pub file_extensions: Vec<String>,
}

impl Torrent {
    /// Decompresses and decodes [`Self::files_data`], returning an empty vec
    /// when no blob is present.
    pub fn files(&self) -> Result<Vec<BlobFile>, BlobError> {
        match &self.files_data {
            Some(blob) => deserialize_files(blob),
            None => Ok(Vec::new()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ih() -> InfoHash {
        "0123456789abcdef0123456789abcdef01234567".parse().unwrap()
    }

    #[test]
    fn torrent_without_blob_has_no_files() {
        let t = Torrent {
            info_hash: ih(),
            name: "x".to_owned(),
            size: 0,
            private: false,
            files_status: FilesStatus::NoInfo,
            extension: None,
            files_count: None,
            files_data: None,
            file_extensions: vec![],
        };
        assert!(t.files().unwrap().is_empty());
    }
}
