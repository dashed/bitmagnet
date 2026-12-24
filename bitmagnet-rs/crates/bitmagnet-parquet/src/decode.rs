//! Blob → file-row decode, the reused `bench/blob_export` path.
//!
//! One torrent's `files_data` blob (zstd(msgpack[{i,p,e,s}]), see
//! `bitmagnet-model/src/blob.rs`) becomes a sequence of [`FileRow`]s, one per
//! file. The single rule that matters here is **G1**: the row's `extension` is
//! derived from the file PATH via [`file_extension_from_path`], **never** the
//! blob's stored `e` field (empty for crawl-path torrents). This matches the
//! live PostgreSQL generated column byte-for-byte and is the uniform basis for
//! `WHERE extension = 'mkv'`.

use bitmagnet_model::{file_extension_from_path, BlobFile};

/// BitTorrent padding-file classification (computed ONCE at export; queries
/// filter on the materialized column instead of pattern-matching 880 M paths).
/// THREE conventions, inventoried on the real corpus (33,039,281 rows = 3.74 %,
/// 55 % of the NULL-extension bucket; the residue beyond these is ~759 rows of
/// coincidental substrings):
/// * **BEP-47**: a `.pad/` directory at the torrent root (`.pad/<size>`).
/// * **BitComet** (pre-BEP-47): `_____padding_file…` (5 underscores) markers.
/// * **libtorrent** (older): a `.____padding_file/` (4 underscores) directory,
///   possibly nested under the torrent's root folder.
///
/// Padding is alignment filler, not content. The fact keeps the rows (faithful
/// to the metainfo); the ROLLUPS exclude them, and the query layer defaults to
/// `NOT is_padding` with an opt-in (`include_padding`).
pub fn is_padding_path(path: &str) -> bool {
    path.starts_with(".pad/")
        || path.contains("_____padding_file")
        || path.contains(".____padding_file/")
}

/// One file inside a torrent, flattened for the columnar fact table.
///
/// `extension == None` is a SQL `NULL` extension (a file with no path-derived
/// extension), kept distinct from the empty string so the Parquet column's
/// null/zone-map statistics stay correct.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct FileRow {
    /// 40-char lowercase hex info hash of the owning torrent.
    pub(crate) info_hash_hex: String,
    /// Zero-based file index within the torrent.
    pub(crate) file_index: u32,
    /// File path relative to the torrent root.
    pub(crate) path: String,
    /// G1 path-derived extension (lowercased, no dot), or `None`.
    pub(crate) extension: Option<String>,
    /// File size in bytes.
    pub(crate) size: u64,
    /// BitTorrent padding file ([`is_padding_path`]) — kept in the fact,
    /// excluded from rollups and (by default) from queries.
    pub(crate) is_padding: bool,
}

/// Running counters for an export, surfaced by V3 (the first production base
/// export is the "0 decode errors across all torrents" validation).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DecodeStats {
    /// Torrents whose blob was present and decoded (incl. empty file lists).
    pub torrents_ok: u64,
    /// Torrents whose blob failed to decode (zstd/msgpack error). **V3 target = 0.**
    pub decode_errors: u64,
    /// Total file rows emitted.
    pub file_rows: u64,
    /// Of [`Self::file_rows`], rows classified as padding ([`is_padding_path`])
    /// — kept in the fact, excluded from rollups/default queries.
    pub padding_rows: u64,
}

/// Decode one torrent's blob into [`FileRow`]s, applying G1.
///
/// `files` is the already-decompressed file list. The caller updates [`DecodeStats`].
pub(crate) fn rows_from_files(info_hash_hex: &str, files: &[BlobFile]) -> Vec<FileRow> {
    files
        .iter()
        .map(|f| FileRow {
            info_hash_hex: info_hash_hex.to_owned(),
            file_index: f.index,
            path: f.path.clone(),
            // G1: ALWAYS path-derive; ignore the blob `e`.
            extension: file_extension_from_path(&f.path),
            size: f.size,
            is_padding: is_padding_path(&f.path),
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn files() -> Vec<BlobFile> {
        vec![
            BlobFile {
                index: 0,
                // G1: ext derived from PATH, NOT the (intentionally wrong) `e`.
                path: "Movie/video.MKV".to_owned(),
                extension: "wrong".to_owned(),
                size: 2_000_000_000,
            },
            BlobFile {
                index: 1,
                path: "Movie/readme".to_owned(), // no extension
                extension: String::new(),
                size: 10,
            },
        ]
    }

    #[test]
    fn g1_extension_is_path_derived_lowercased() {
        let rows = rows_from_files("aa", &files());
        assert_eq!(rows[0].extension.as_deref(), Some("mkv"));
        assert_eq!(rows[1].extension, None);
        assert_eq!(rows[0].size, 2_000_000_000);
    }

    #[test]
    fn padding_classification_covers_both_conventions() {
        assert!(is_padding_path(".pad/2095104"));
        assert!(is_padding_path(
            "_____padding_file_0_if you see this file please update to BitComet"
        ));
        assert!(is_padding_path("dir/_____padding_file_12_"));
        assert!(!is_padding_path("Movie/video.mkv"));
        assert!(!is_padding_path("pad/notpad.txt")); // no leading dot-dir
        assert!(!is_padding_path("my_padding_file.txt")); // fewer underscores
                                                          // libtorrent's older pad-directory convention, incl. nested
        assert!(is_padding_path(".____padding_file/0"));
        assert!(is_padding_path("show-s01/.____padding_file/3"));
        let rows = rows_from_files(
            "aa",
            &[BlobFile {
                index: 0,
                path: ".pad/123".to_owned(),
                extension: String::new(),
                size: 123,
            }],
        );
        assert!(rows[0].is_padding);
        assert_eq!(rows[0].extension, None);
    }
}
