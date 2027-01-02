//! The files of one torrent.
//!
//! They are stored with the torrent, as one compressed list. Older ones can have a row for each file
//! instead, in `torrent_files`, a table that is to go one day.

use std::cmp::Ordering;

use bitmagnet_db::Reader;
use bitmagnet_model::{
    deserialize_files_bounded, file_extension_from_path, BlobError, BlobFile, FilesStatus, InfoHash,
};
use bitmagnet_search_query::number_of_files;
use sqlx::postgres::PgRow;
use sqlx::{FromRow, Row as _};

use super::damaged;
use super::room::Room;
use crate::{Error, Result};

/// The most files that one torrent may have to be read.
const MOST_FILES: usize = 300_000;
/// The largest list, compressed or not.
const MOST_BYTES: usize = 64 * 1024 * 1024;

/// The files of a torrent, as far as they are stored.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredFiles {
    pub status: FilesStatus,
    /// In the order of the torrent, each with the extension that its path has.
    pub files: Vec<BlobFile>,
    /// How many files the torrent has, as it was saved with it.
    count: Option<u32>,
    /// What the torrent is if it is a file.
    itself: BlobFile,
}

/// Some of the files of a torrent, and what is known about the others.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FilePage {
    pub status: FilesStatus,
    /// How many files the torrent has, if that is known. It can be more than are `listed`.
    pub total: Option<u32>,
    /// How many files all pages have together. A torrent that is a file has itself.
    pub listed: usize,
    pub files: Vec<BlobFile>,
    pub has_next: bool,
}

/// What comes first. Files that are level are in the order of the torrent.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FileOrder {
    pub by: FileOrderBy,
    pub descending: bool,
}

/// What files can be ordered by. Texts go by the numbers of their characters, and not by the rules
/// of a language.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FileOrderBy {
    /// The place in the torrent.
    Index,
    Path,
    /// Files without one come first.
    Extension,
    Size,
}

impl StoredFiles {
    /// The files from `offset` on, `limit` at most.
    #[must_use]
    pub fn page(self, order: FileOrder, offset: usize, limit: usize) -> FilePage {
        let mut files = self.files;
        if self.status == FilesStatus::Single && files.is_empty() {
            files.push(self.itself);
        }
        // It keeps the order of those that are level.
        files.sort_by(|left, right| order.compare(left, right));
        let listed = files.len();
        FilePage {
            status: self.status,
            total: total(self.count, listed),
            listed,
            files: files.into_iter().skip(offset).take(limit).collect(),
            has_next: listed > offset.saturating_add(limit),
        }
    }
}

/// How many files a torrent has: the `count` that was saved with it, and never less than are
/// `listed`.
fn total(count: Option<u32>, listed: usize) -> Option<u32> {
    let listed = u32::try_from(listed).unwrap_or(u32::MAX);
    number_of_files(count, None, Some(listed)).map(|number| number.max(listed))
}

impl FileOrder {
    fn compare(self, left: &BlobFile, right: &BlobFile) -> Ordering {
        let by = match self.by {
            FileOrderBy::Index => left.index.cmp(&right.index),
            FileOrderBy::Path => left.path.cmp(&right.path),
            FileOrderBy::Extension => left.extension.cmp(&right.extension),
            FileOrderBy::Size => left.size.cmp(&right.size),
        };
        if self.descending {
            by.reverse()
        } else {
            by
        }
    }
}

/// The place in the torrent. Two files that claim the same one are in the order of their paths.
fn place(file: &BlobFile) -> (u32, &str) {
    (file.index, &file.path)
}

/// Does not read a list that is too large.
const TORRENT: &str = "\
SELECT name, size, files_status::text AS files_status, files_count::bigint AS files_count,
       octet_length(files_data) > $2 AS too_large,
       CASE WHEN octet_length(files_data) <= $2 THEN files_data END AS files_data,
       to_regclass('torrent_files') IS NOT NULL AS has_rows
FROM torrents WHERE info_hash = $1";

/// Has no path from where on all of them together are too large.
const ROWS: &str = "\
SELECT index, CASE WHEN bytes <= $3 THEN path END AS path, size
FROM (
  SELECT index, path, size, sum(octet_length(path)) OVER (ORDER BY index) AS bytes
  FROM torrent_files WHERE info_hash = $1 ORDER BY index LIMIT $2
) AS files
ORDER BY index";

#[derive(FromRow)]
struct TorrentRow<'r> {
    name: String,
    #[sqlx(try_from = "i64")]
    size: u64,
    files_status: String,
    files_count: Option<i64>,
    files_data: Option<&'r [u8]>,
}

#[derive(FromRow)]
struct FileRow {
    index: i32,
    path: Option<String>,
    #[sqlx(try_from = "i64")]
    size: u64,
}

/// A whole list as PostgreSQL has it, as one value or as rows.
struct Packed {
    info_hash: InfoHash,
    torrent: PgRow,
    rows: Vec<PgRow>,
}

/// What `take` makes of the files. All of them stay in their `room`, and only what it returns leaves.
///
/// When `allow_legacy_fallback` is `false` (drop-compatible / Gen 2+ blob-only or retired mode),
/// PostgreSQL is never queried for `torrent_files` even if the table still exists before physical removal.
pub(super) async fn read<T: Send + 'static>(
    room: Room,
    reader: Reader<'_>,
    info_hash: InfoHash,
    allow_legacy_fallback: bool,
    take: impl FnOnce(StoredFiles) -> T + Send + 'static,
) -> Result<Option<T>> {
    let Some(packed) = Packed::fetch(&room, reader, info_hash, allow_legacy_fallback).await? else {
        return Ok(None);
    };
    let taken = room.work(move |room| packed.unpack(room).map(take));
    taken.await.map(Some)
}

impl Packed {
    async fn fetch(
        _: &Room,
        reader: Reader<'_>,
        info_hash: InfoHash,
        allow_legacy_fallback: bool,
    ) -> Result<Option<Self>> {
        let hash = info_hash.as_slice().to_vec();
        let most_bytes = i32::try_from(MOST_BYTES).expect("64 MiB fit");
        let query = sqlx::query(TORRENT).bind(hash.clone()).bind(most_bytes);
        let (torrents, snapshot) = reader.snapshot().await?.fetch_all(query).await?;
        let Some(torrent) = torrents.into_iter().next() else {
            snapshot.end().await?;
            return Ok(None);
        };

        // Nothing if there is no list, or if legacy fallback is disabled (blob-only / retired mode).
        let too_large: Option<bool> = torrent.try_get("too_large")?;
        let (rows, snapshot) = if !allow_legacy_fallback {
            (Vec::new(), snapshot)
        } else if too_large.is_none() && torrent.try_get("has_rows")? {
            let one_more = i64::try_from(MOST_FILES + 1).expect("a small number");
            let query = sqlx::query(ROWS).bind(hash).bind(one_more).bind(most_bytes);
            snapshot.fetch_all(query).await?
        } else {
            (Vec::new(), snapshot)
        };
        snapshot.end().await?;
        if too_large == Some(true) || rows.len() > MOST_FILES {
            return Err(too_many());
        }
        Ok(Some(Self {
            info_hash,
            torrent,
            rows,
        }))
    }

    fn unpack(self, _: &Room) -> Result<StoredFiles> {
        let info_hash = self.info_hash;
        let torrent = TorrentRow::from_row(&self.torrent)?;
        let mut files = match torrent.files_data {
            Some(list) => unpacked(list, info_hash)?,
            None => {
                let files = self.rows.iter().map(|row| stored_as_row(row, info_hash));
                files.collect::<Result<_>>()?
            }
        };
        files.sort_by(|left, right| place(left).cmp(&place(right)));

        let status = torrent.files_status.parse();
        let count = torrent.files_count.map(u32::try_from).transpose();
        Ok(StoredFiles {
            status: status.map_err(|_| damaged(info_hash, "a files status is unknown"))?,
            files,
            count: count.map_err(|_| damaged(info_hash, "a number of files is out of range"))?,
            itself: BlobFile {
                index: 0,
                extension: file_extension_from_path(&torrent.name).unwrap_or_default(),
                path: torrent.name,
                size: torrent.size,
            },
        })
    }
}

fn stored_as_row(row: &PgRow, info_hash: InfoHash) -> Result<BlobFile> {
    let FileRow { index, path, size } = FileRow::from_row(row)?;
    let index = u32::try_from(index);
    let path = path.ok_or_else(too_many)?;
    let extension = file_extension_from_path(&path).unwrap_or_default();
    Ok(BlobFile {
        index: index.map_err(|_| damaged(info_hash, "a file has a place below 0"))?,
        path,
        extension,
        size,
    })
}

fn unpacked(list: &[u8], info_hash: InfoHash) -> Result<Vec<BlobFile>> {
    match deserialize_files_bounded(list, MOST_BYTES, MOST_FILES) {
        Ok(mut decoded) => {
            for file in &mut decoded.files {
                // Historical blobs can carry an empty or stale `e`; always derive from path.
                file.extension = file.effective_extension().unwrap_or_default();
            }
            Ok(decoded.files)
        }
        Err(
            BlobError::DecompressedLimitExceeded { .. } | BlobError::FileCountLimitExceeded { .. },
        ) => Err(too_many()),
        Err(error) => Err(damaged(
            info_hash,
            format_args!("its list of files: {error}"),
        )),
    }
}

fn too_many() -> Error {
    Error::Refused("This torrent has too many files to list them.".to_owned())
}

#[cfg(test)]
mod tests {
    use bitmagnet_model::serialize_files;

    use super::*;

    fn file(index: u32, path: &str, size: u64) -> BlobFile {
        BlobFile {
            index,
            path: path.to_owned(),
            extension: file_extension_from_path(path).unwrap_or_default(),
            size,
        }
    }

    fn stored(status: FilesStatus, count: Option<u32>, files: Vec<BlobFile>) -> StoredFiles {
        StoredFiles {
            status,
            files,
            count,
            itself: file(0, "itself.mkv", 7),
        }
    }

    const INDEX: FileOrder = FileOrder {
        by: FileOrderBy::Index,
        descending: false,
    };

    #[test]
    fn files_that_are_level_keep_the_order_of_the_torrent() {
        let files = vec![
            file(0, "b.mkv", 1),
            file(1, "a", 2),
            file(2, "Z.mkv", 1),
            file(3, "é.srt", 1),
        ];
        let order = |by, descending| {
            let order = FileOrder { by, descending };
            let page = stored(FilesStatus::Multi, Some(4), files.clone()).page(order, 0, 10);
            let places = page.files.iter().map(|file| file.index);
            places.collect::<Vec<_>>()
        };
        assert_eq!(order(FileOrderBy::Index, true), [3, 2, 1, 0]);
        assert_eq!(order(FileOrderBy::Path, false), [2, 1, 0, 3]);
        assert_eq!(order(FileOrderBy::Path, true), [3, 0, 1, 2]);
        assert_eq!(order(FileOrderBy::Extension, false), [1, 0, 2, 3]);
        assert_eq!(order(FileOrderBy::Extension, true), [3, 0, 2, 1]);
        assert_eq!(order(FileOrderBy::Size, false), [0, 2, 3, 1]);
        assert_eq!(order(FileOrderBy::Size, true), [1, 0, 2, 3]);
    }

    #[test]
    fn the_pages_together_are_the_list() {
        let files: Vec<_> = (0..5).map(|index| file(index, "a", 1)).collect();
        for limit in 1..=6 {
            let mut all = Vec::new();
            for offset in (0..).step_by(limit) {
                let page = stored(FilesStatus::Multi, None, files.clone());
                let page = page.page(INDEX, offset, limit);
                assert_eq!(page.listed, 5);
                all.extend(page.files);
                if !page.has_next {
                    break;
                }
            }
            assert_eq!(all, files, "{limit} on a page");
        }
        let after_the_end = stored(FilesStatus::Multi, None, files).page(INDEX, usize::MAX, 1000);
        assert_eq!(
            (after_the_end.files.len(), after_the_end.has_next),
            (0, false)
        );
    }

    #[test]
    fn it_says_how_many_files_there_are_and_how_many_are_listed() {
        let two = || vec![file(0, "a", 1), file(1, "b", 1)];
        use FilesStatus::{Multi, NoInfo, OverThreshold, Single};
        for (status, count, files, expected) in [
            (NoInfo, None, vec![], (None, 0)),
            (Single, None, vec![], (Some(1), 1)),
            (Single, Some(1), vec![file(0, "a", 1)], (Some(1), 1)),
            (Multi, Some(2), two(), (Some(2), 2)),
            (Multi, None, two(), (Some(2), 2)),
            // No torrent has 0 files, so nobody knows it.
            (Multi, Some(0), two(), (Some(2), 2)),
            (Multi, Some(0), vec![], (None, 0)),
            (Multi, None, vec![], (None, 0)),
            // Above the limit of the crawler. It has saved some of them, or none.
            (OverThreshold, Some(1001), two(), (Some(1001), 2)),
            (OverThreshold, Some(1001), vec![], (Some(1001), 0)),
            (Multi, Some(1001), vec![], (Some(1001), 0)),
            (OverThreshold, None, vec![], (None, 0)),
        ] {
            let page = stored(status, count, files).page(INDEX, 0, 10);
            assert_eq!((page.total, page.listed), expected, "{status:?} {count:?}");
        }
        let page = stored(Single, None, vec![]).page(INDEX, 0, 10);
        assert_eq!(page.files, [file(0, "itself.mkv", 7)]);
    }

    #[test]
    fn a_list_that_cannot_be_read_is_not_empty() {
        let hash: InfoHash = "0123456789abcdef0123456789abcdef01234567".parse().unwrap();
        assert!(matches!(unpacked(b"no list", hash), Err(Error::Damaged)));
        let most = vec![file(0, "a", 1); MOST_FILES];
        let list = serialize_files(&most).unwrap();
        assert_eq!(unpacked(&list, hash).unwrap().len(), MOST_FILES);
        let one_more = vec![file(0, "a", 1); MOST_FILES + 1];
        let list = serialize_files(&one_more).unwrap();
        assert!(matches!(unpacked(&list, hash), Err(Error::Refused(_))));
    }

    #[test]
    fn unpacked_and_page_ignore_stale_blob_extensions_across_fixtures() {
        const FIXTURES_JSON: &str = include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../../testdata/file-extension-fixtures.json"
        ));
        let doc: serde_json::Value = serde_json::from_str(FIXTURES_JSON).unwrap();
        let cases = doc["cases"].as_array().unwrap();
        assert!(!cases.is_empty());

        let hash: InfoHash = "0123456789abcdef0123456789abcdef01234567".parse().unwrap();
        for case in cases {
            let name = case["name"].as_str().unwrap();
            let path = case["path"].as_str().unwrap();
            let blob_e = case["blob_e"].as_str().unwrap();
            let expected = case["expected_extension"].as_str().unwrap();

            // Encode a genuine historical blob preserving the raw stale `e` on the wire.
            let raw_files = vec![BlobFile {
                index: 0,
                path: path.to_owned(),
                extension: blob_e.to_owned(),
                size: 42,
            }];
            let raw_msgpack = rmp_serde::to_vec_named(&raw_files).unwrap();
            let legacy_blob = zstd::encode_all(raw_msgpack.as_slice(), 3).unwrap();

            let files = unpacked(&legacy_blob, hash).unwrap();
            let page = stored(FilesStatus::Multi, Some(1), files).page(
                FileOrder {
                    by: FileOrderBy::Extension,
                    descending: false,
                },
                0,
                10,
            );
            assert_eq!(page.files.len(), 1, "case {name}");
            assert_eq!(
                page.files[0].extension, expected,
                "case {name}: file browser must derive extension from path, not stale blob_e {blob_e:?}"
            );
        }
    }
}
