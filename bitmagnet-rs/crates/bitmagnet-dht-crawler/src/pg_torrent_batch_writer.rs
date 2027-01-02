//! The rows, filter names and classifier jobs of one planned DHT torrent batch.

use std::collections::{BTreeSet, HashMap};

use bitmagnet_db::SaveError;
use bitmagnet_model::{FilesStatus, InfoHash};
use bitmagnet_queue::{JobError, QueueJob};
use sqlx::{Postgres, QueryBuilder};

use crate::persist_torrent::{classifier_jobs, FileListWriteMode, DHT_TORRENT_SOURCE};
use crate::pg_insert::{inserts, Insert};
use crate::{
    DhtTorrentFileSummaryWrite, DhtTorrentFileWrite, DhtTorrentPiecesWrite, DhtTorrentWrite,
};

/// Maximum rows in one torrents/files/summaries/sources statement.
pub(crate) const PG_DHT_TORRENT_WRITE_CHUNK_LIMIT: usize = 100;
/// Maximum rows in one pieces statement.
pub(crate) const PG_DHT_TORRENT_SMALL_WRITE_CHUNK_LIMIT: usize = 10;

const TORRENTS: &str = "torrents";
const FILES: &str = "torrent_files";
const SUMMARIES: &str = "torrent_file_summary";
const SOURCES: &str = "torrents_torrent_sources";
const PIECES: &str = "torrent_pieces";

/// Why a batch is refused before PostgreSQL is asked.
#[derive(Debug, thiserror::Error)]
pub(crate) enum PgDhtTorrentBatchWriterError {
    #[error(
        "duplicate torrent info hash {info_hash} at indexes {first_index} and {duplicate_index}"
    )]
    DuplicateTorrentInfoHash {
        info_hash: InfoHash,
        first_index: usize,
        duplicate_index: usize,
    },
    #[error(
        "{table} row {row_index} {field} value {value} exceeds its PostgreSQL signed integer type"
    )]
    IntegerOutOfRange {
        table: &'static str,
        row_index: usize,
        field: &'static str,
        value: u64,
    },
    #[error("{table} row {row_index} {field} value {value} is negative")]
    NegativeInteger {
        table: &'static str,
        row_index: usize,
        field: &'static str,
        value: i64,
    },
    #[error("{table} row {row_index} {field}{} contains a PostgreSQL-incompatible NUL",
        element_index.map(|index| format!(" element {index}")).unwrap_or_default())]
    TextContainsNul {
        table: &'static str,
        row_index: usize,
        field: &'static str,
        element_index: Option<usize>,
    },
    /// With info hashes this can't happen.
    #[error("a job can't be built: {0}")]
    Job(#[from] JobError),
    #[error("torrent {torrent_index} ({info_hash}) has mismatched files_data ({files_data_present}) and file_extensions ({file_extensions_present}) presence")]
    BlobExtensionPresenceMismatch {
        torrent_index: usize,
        info_hash: InfoHash,
        files_data_present: bool,
        file_extensions_present: bool,
    },
    #[error("torrent {torrent_index} ({info_hash}) in {write_mode:?} mode cannot persist legacy torrent_files rows ({file_count} rows)")]
    LegacyFilesNotAllowedInBlobOnlyMode {
        torrent_index: usize,
        info_hash: InfoHash,
        write_mode: FileListWriteMode,
        file_count: usize,
    },
    #[error("torrent {torrent_index} ({info_hash}) with files_status=multi in {write_mode:?} mode lacks a durable file list: {reason}")]
    MissingDurableFileList {
        torrent_index: usize,
        info_hash: InfoHash,
        write_mode: FileListWriteMode,
        reason: &'static str,
    },
    #[error("torrent {torrent_index} ({info_hash}) summary disagrees with its committed file representation: {reason}")]
    SummaryMismatch {
        torrent_index: usize,
        info_hash: InfoHash,
        reason: &'static str,
    },
    #[error(
        "{table} row {row_index} {field} element {element_index} ({value:?}) is invalid: {reason}"
    )]
    InvalidExtension {
        table: &'static str,
        row_index: usize,
        field: &'static str,
        element_index: usize,
        value: String,
        reason: &'static str,
    },
    #[error("{table} row {row_index} {field} is not strictly sorted and unique between elements {previous_index} ({previous:?}) and {element_index} ({value:?})")]
    ExtensionsNotStrictlySorted {
        table: &'static str,
        row_index: usize,
        field: &'static str,
        previous_index: usize,
        element_index: usize,
        previous: String,
        value: String,
    },
    #[error("torrent {torrent_index} ({info_hash}) has unsupported meta version {meta_version}")]
    InvalidMetaVersion {
        torrent_index: usize,
        info_hash: InfoHash,
        meta_version: u16,
    },
    #[error("torrent {torrent_index} ({info_hash}) has incoherent meta-version-{meta_version} identity: {reason}")]
    InvalidTorrentIdentity {
        torrent_index: usize,
        info_hash: InfoHash,
        meta_version: u16,
        reason: &'static str,
    },
}

/// All that is saved of a batch. The rows are as PostgreSQL takes them, each with its torrent. They and the
/// jobs come from the same torrents, so none is written that no job reads.
pub(crate) struct Prepared<'a> {
    write_mode: FileListWriteMode,
    /// Keep input order for jobs, the filter and any further attempt.
    ordered: Vec<&'a DhtTorrentWrite>,
    /// In the order of their info hashes. Each has a source as well.
    torrents: Vec<PreparedTorrent<'a>>,
    files: Vec<PreparedFile<'a>>,
    summaries: Vec<PreparedSummary<'a>>,
    pieces: Vec<PreparedPieces<'a>>,
    jobs: Vec<QueueJob>,
}

impl<'a> Prepared<'a> {
    pub(crate) fn for_save_in_mode(
        torrents: Vec<&'a DhtTorrentWrite>,
        write_mode: FileListWriteMode,
    ) -> Result<Self, SaveError> {
        Self::of_in_mode(torrents, write_mode).map_err(|error| SaveError::Rejected(error.into()))
    }

    #[cfg(test)]
    fn of(
        torrents: impl IntoIterator<Item = &'a DhtTorrentWrite>,
    ) -> Result<Self, PgDhtTorrentBatchWriterError> {
        Self::of_in_mode(torrents, FileListWriteMode::DualWrite)
    }

    fn of_in_mode(
        torrents: impl IntoIterator<Item = &'a DhtTorrentWrite>,
        write_mode: FileListWriteMode,
    ) -> Result<Self, PgDhtTorrentBatchWriterError> {
        let torrents: Vec<_> = torrents.into_iter().collect();
        Ok(Self {
            write_mode,
            torrents: prepare_torrents_in_mode(&torrents, write_mode)?,
            files: match write_mode {
                FileListWriteMode::DualWrite => prepare_files(&torrents)?,
                FileListWriteMode::BlobOnly => Vec::new(),
            },
            summaries: prepare_summaries(&torrents)?,
            pieces: rows_of(&torrents, |torrent| &torrent.pieces)
                .map(|(_, torrent, row)| PreparedPieces { torrent, row })
                .collect(),
            jobs: classifier_jobs(&torrents)?,
            ordered: torrents,
        })
    }

    /// After a rollback keep the order of the survivors, but none of the old rows or jobs.
    pub(crate) fn unblocked(
        self,
        blocked: &BTreeSet<InfoHash>,
        left_out: &mut Vec<InfoHash>,
    ) -> Vec<&'a DhtTorrentWrite> {
        let mut left = self.ordered;
        let is_blocked = |name: InfoHash| blocked.contains(&InfoHash::new(*name.as_bytes()));
        let without = left.extract_if(.., |torrent| torrent.names().any(is_blocked));
        left_out.extend(without.map(|torrent| torrent.info_hash));
        left
    }

    pub(crate) fn names(&self) -> Vec<InfoHash> {
        let names = self.ordered.iter().flat_map(|torrent| torrent.names());
        names.map(|name| InfoHash::new(*name.as_bytes())).collect()
    }

    pub(crate) fn jobs(&self) -> &[QueueJob] {
        &self.jobs
    }

    /// Inserts for `torrents` and the dependent tables guarded by the `Torrents` lock.
    pub(crate) fn torrent_inserts(&self) -> impl Iterator<Item = Insert> + use<'_, 'a> {
        let (many, few) = (
            PG_DHT_TORRENT_WRITE_CHUNK_LIMIT,
            PG_DHT_TORRENT_SMALL_WRITE_CHUNK_LIMIT,
        );
        let legacy_files: &[PreparedFile<'a>] = match self.write_mode {
            FileListWriteMode::DualWrite => &self.files,
            FileListWriteMode::BlobOnly => &[],
        };
        inserts(TORRENTS, &self.torrents, many, build_torrents_query)
            .chain(inserts(FILES, legacy_files, many, build_files_query))
            .chain(inserts(
                SUMMARIES,
                &self.summaries,
                many,
                build_summaries_query,
            ))
            .chain(inserts(PIECES, &self.pieces, few, build_pieces_query))
    }

    /// Inserts for `torrents_torrent_sources`, guarded by the `Sources` lock.
    pub(crate) fn source_inserts(&self) -> impl Iterator<Item = Insert> + use<'_, 'a> {
        inserts(
            SOURCES,
            &self.torrents,
            PG_DHT_TORRENT_WRITE_CHUNK_LIMIT,
            build_sources_query,
        )
    }

    #[cfg(test)]
    pub(crate) fn inserts(&self) -> impl Iterator<Item = Insert> + use<'_, 'a> {
        self.torrent_inserts().chain(self.source_inserts())
    }
}

#[derive(Clone, Copy)]
struct PreparedTorrent<'a> {
    row: &'a DhtTorrentWrite,
    meta_version: i16,
    size: i64,
    files_count: Option<i32>,
    file_extensions: &'a [String],
}

#[derive(Clone, Copy)]
struct PreparedFile<'a> {
    torrent: InfoHash,
    row: &'a DhtTorrentFileWrite,
    index: i32,
    size: i64,
}

#[derive(Clone, Copy)]
struct PreparedSummary<'a> {
    torrent: InfoHash,
    row: &'a DhtTorrentFileSummaryWrite,
    file_count: i32,
    compressed_bytes: Option<i64>,
}

#[derive(Clone, Copy)]
struct PreparedPieces<'a> {
    torrent: InfoHash,
    row: &'a DhtTorrentPiecesWrite,
}

#[cfg(test)]
fn prepare_torrents<'a>(
    rows: &[&'a DhtTorrentWrite],
) -> Result<Vec<PreparedTorrent<'a>>, PgDhtTorrentBatchWriterError> {
    prepare_torrents_in_mode(rows, FileListWriteMode::DualWrite)
}

fn prepare_torrents_in_mode<'a>(
    rows: &[&'a DhtTorrentWrite],
    write_mode: FileListWriteMode,
) -> Result<Vec<PreparedTorrent<'a>>, PgDhtTorrentBatchWriterError> {
    let table = TORRENTS;
    let mut first_indexes = HashMap::with_capacity(rows.len());
    let mut prepared = Vec::with_capacity(rows.len());
    for (row_index, row) in rows.iter().copied().enumerate() {
        if let Some(first_index) = first_indexes.insert(row.info_hash, row_index) {
            return Err(PgDhtTorrentBatchWriterError::DuplicateTorrentInfoHash {
                info_hash: row.info_hash,
                first_index,
                duplicate_index: row_index,
            });
        }
        require_no_nul(table, row_index, "name", None, &row.name)?;
        let meta_version = validate_identity(row_index, row)?;
        let size = checked_i64(table, row_index, "size", row.size)?;
        let files_count = row
            .files_count
            .map(|value| checked_i32(table, row_index, "files_count", value))
            .transpose()?;
        validate_file_list_durability(row_index, row, write_mode)?;
        let file_extensions = row.file_extensions.as_deref().unwrap_or(&[]);
        validate_extensions(table, row_index, "file_extensions", file_extensions)?;
        prepared.push(PreparedTorrent {
            row,
            meta_version,
            size,
            files_count,
            file_extensions,
        });
    }
    prepared.sort_unstable_by_key(|torrent| torrent.row.info_hash);
    Ok(prepared)
}

fn validate_file_list_durability(
    torrent_index: usize,
    row: &DhtTorrentWrite,
    write_mode: FileListWriteMode,
) -> Result<(), PgDhtTorrentBatchWriterError> {
    let files_data_present = row.files_data.is_some();
    let file_extensions_present = row.file_extensions.is_some();
    let has_legacy_files = !row.files.is_empty();

    if write_mode == FileListWriteMode::BlobOnly && has_legacy_files {
        return Err(
            PgDhtTorrentBatchWriterError::LegacyFilesNotAllowedInBlobOnlyMode {
                torrent_index,
                info_hash: row.info_hash,
                write_mode,
                file_count: row.files.len(),
            },
        );
    }

    if row.files_status == FilesStatus::Multi {
        match write_mode {
            FileListWriteMode::BlobOnly => {
                let Some(blob) = row.files_data.as_deref() else {
                    return Err(PgDhtTorrentBatchWriterError::MissingDurableFileList {
                        torrent_index,
                        info_hash: row.info_hash,
                        write_mode,
                        reason: "blob-only mode requires non-null files_data",
                    });
                };
                if blob.is_empty() {
                    return Err(PgDhtTorrentBatchWriterError::MissingDurableFileList {
                        torrent_index,
                        info_hash: row.info_hash,
                        write_mode,
                        reason: "blob-only mode requires non-empty files_data",
                    });
                }
                if !file_extensions_present {
                    return Err(
                        PgDhtTorrentBatchWriterError::BlobExtensionPresenceMismatch {
                            torrent_index,
                            info_hash: row.info_hash,
                            files_data_present,
                            file_extensions_present,
                        },
                    );
                }
                if row.summary.is_none() {
                    return Err(PgDhtTorrentBatchWriterError::SummaryMismatch {
                        torrent_index,
                        info_hash: row.info_hash,
                        reason: "blob-only multi-file torrent requires torrent_file_summary",
                    });
                }
            }
            FileListWriteMode::DualWrite => {
                if !files_data_present && !has_legacy_files {
                    return Err(PgDhtTorrentBatchWriterError::MissingDurableFileList {
                        torrent_index,
                        info_hash: row.info_hash,
                        write_mode,
                        reason: "dual-write multi-file torrent requires files_data or legacy torrent_files",
                    });
                }
                if !file_extensions_present {
                    return Err(
                        PgDhtTorrentBatchWriterError::BlobExtensionPresenceMismatch {
                            torrent_index,
                            info_hash: row.info_hash,
                            files_data_present,
                            file_extensions_present,
                        },
                    );
                }
            }
        }
    } else if files_data_present || file_extensions_present {
        return Err(
            PgDhtTorrentBatchWriterError::BlobExtensionPresenceMismatch {
                torrent_index,
                info_hash: row.info_hash,
                files_data_present,
                file_extensions_present,
            },
        );
    }

    if let Some(summary) = row.summary.as_ref() {
        let expected_extensions = row.file_extensions.as_deref().unwrap_or(&[]);
        if summary.extensions.as_slice() != expected_extensions {
            return Err(PgDhtTorrentBatchWriterError::SummaryMismatch {
                torrent_index,
                info_hash: row.info_hash,
                reason: "summary extensions must match torrents.file_extensions",
            });
        }
        let expected_compressed = row
            .files_data
            .as_deref()
            .map(|blob| u64::try_from(blob.len()).expect("usize fits in u64"));
        if summary.compressed_bytes != expected_compressed {
            return Err(PgDhtTorrentBatchWriterError::SummaryMismatch {
                torrent_index,
                info_hash: row.info_hash,
                reason: "summary compressed_bytes must match files_data length",
            });
        }
    }

    Ok(())
}

/// The rows that the torrents have in another table, each with the info hash of its torrent.
fn rows_of<'t, 'a: 't, R: 'a, I: IntoIterator<Item = &'a R> + 't>(
    torrents: &'t [&'a DhtTorrentWrite],
    of: fn(&'a DhtTorrentWrite) -> I,
) -> impl Iterator<Item = (usize, InfoHash, &'a R)> + 't {
    let rows = torrents.iter().flat_map(move |torrent| {
        let rows = of(torrent).into_iter();
        rows.map(move |row| (torrent.info_hash, row))
    });
    rows.enumerate()
        .map(|(index, (torrent, row))| (index, torrent, row))
}

fn prepare_files<'a>(
    torrents: &[&'a DhtTorrentWrite],
) -> Result<Vec<PreparedFile<'a>>, PgDhtTorrentBatchWriterError> {
    let table = FILES;
    rows_of(torrents, |torrent| &torrent.files)
        .map(|(row_index, torrent, row)| {
            require_no_nul(table, row_index, "path", None, &row.path)?;
            Ok(PreparedFile {
                torrent,
                row,
                index: checked_i32(table, row_index, "index", row.index)?,
                size: checked_i64(table, row_index, "size", row.size)?,
            })
        })
        .collect()
}

fn prepare_summaries<'a>(
    torrents: &[&'a DhtTorrentWrite],
) -> Result<Vec<PreparedSummary<'a>>, PgDhtTorrentBatchWriterError> {
    let table = SUMMARIES;
    rows_of(torrents, |torrent| &torrent.summary)
        .map(|(row_index, torrent, row)| {
            require_not_negative(table, row_index, "total_size", row.total_size)?;
            require_not_negative(table, row_index, "largest_file_size", row.largest_file_size)?;
            validate_extensions(table, row_index, "extensions", &row.extensions)?;
            let packed = row
                .compressed_bytes
                .map(|value| checked_i64(table, row_index, "compressed_bytes", value));
            Ok(PreparedSummary {
                torrent,
                row,
                file_count: checked_i32(table, row_index, "file_count", row.file_count)?,
                compressed_bytes: packed.transpose()?,
            })
        })
        .collect()
}

fn validate_identity(
    torrent_index: usize,
    row: &DhtTorrentWrite,
) -> Result<i16, PgDhtTorrentBatchWriterError> {
    match row.meta_version {
        1 => {
            if row.info_hash_v1 != Some(row.info_hash) || row.info_hash_v2.is_some() {
                return Err(PgDhtTorrentBatchWriterError::InvalidTorrentIdentity {
                    torrent_index,
                    info_hash: row.info_hash,
                    meta_version: row.meta_version,
                    reason: "v1 requires matching info_hash_v1 and no info_hash_v2",
                });
            }
        }
        2 => {
            let Some(info_hash_v2) = row.info_hash_v2 else {
                return Err(PgDhtTorrentBatchWriterError::InvalidTorrentIdentity {
                    torrent_index,
                    info_hash: row.info_hash,
                    meta_version: row.meta_version,
                    reason: "v2 requires info_hash_v2",
                });
            };
            let matches_v1 = row.info_hash_v1 == Some(row.info_hash);
            let matches_truncated_v2 = row.info_hash.as_bytes().as_slice() == &info_hash_v2[..20];
            if !matches_v1 && !matches_truncated_v2 {
                return Err(PgDhtTorrentBatchWriterError::InvalidTorrentIdentity {
                    torrent_index,
                    info_hash: row.info_hash,
                    meta_version: row.meta_version,
                    reason: "primary is neither info_hash_v1 nor truncated info_hash_v2",
                });
            }
        }
        meta_version => {
            return Err(PgDhtTorrentBatchWriterError::InvalidMetaVersion {
                torrent_index,
                info_hash: row.info_hash,
                meta_version,
            });
        }
    }
    Ok(i16::try_from(row.meta_version).expect("validated meta version fits smallint"))
}

fn checked_i32(
    table: &'static str,
    row_index: usize,
    field: &'static str,
    value: u32,
) -> Result<i32, PgDhtTorrentBatchWriterError> {
    i32::try_from(value).map_err(|_| PgDhtTorrentBatchWriterError::IntegerOutOfRange {
        table,
        row_index,
        field,
        value: u64::from(value),
    })
}

fn checked_i64(
    table: &'static str,
    row_index: usize,
    field: &'static str,
    value: u64,
) -> Result<i64, PgDhtTorrentBatchWriterError> {
    i64::try_from(value).map_err(|_| PgDhtTorrentBatchWriterError::IntegerOutOfRange {
        table,
        row_index,
        field,
        value,
    })
}

fn require_not_negative(
    table: &'static str,
    row_index: usize,
    field: &'static str,
    value: i64,
) -> Result<(), PgDhtTorrentBatchWriterError> {
    if value < 0 {
        return Err(PgDhtTorrentBatchWriterError::NegativeInteger {
            table,
            row_index,
            field,
            value,
        });
    }
    Ok(())
}

fn require_no_nul(
    table: &'static str,
    row_index: usize,
    field: &'static str,
    element_index: Option<usize>,
    value: &str,
) -> Result<(), PgDhtTorrentBatchWriterError> {
    if value.contains('\0') {
        Err(PgDhtTorrentBatchWriterError::TextContainsNul {
            table,
            row_index,
            field,
            element_index,
        })
    } else {
        Ok(())
    }
}

fn validate_extensions(
    table: &'static str,
    row_index: usize,
    field: &'static str,
    extensions: &[String],
) -> Result<(), PgDhtTorrentBatchWriterError> {
    for (element_index, extension) in extensions.iter().enumerate() {
        require_no_nul(table, row_index, field, Some(element_index), extension)?;
        if extension.is_empty() {
            return Err(PgDhtTorrentBatchWriterError::InvalidExtension {
                table,
                row_index,
                field,
                element_index,
                value: extension.clone(),
                reason: "extension must be nonempty",
            });
        }
        if !extension
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit())
        {
            return Err(PgDhtTorrentBatchWriterError::InvalidExtension {
                table,
                row_index,
                field,
                element_index,
                value: extension.clone(),
                reason: "extension must contain only lowercase ASCII letters and digits",
            });
        }
    }
    for (previous_index, pair) in extensions.windows(2).enumerate() {
        if pair[0] >= pair[1] {
            return Err(PgDhtTorrentBatchWriterError::ExtensionsNotStrictlySorted {
                table,
                row_index,
                field,
                previous_index,
                element_index: previous_index + 1,
                previous: pair[0].clone(),
                value: pair[1].clone(),
            });
        }
    }
    Ok(())
}

fn build_torrents_query(rows: &[PreparedTorrent<'_>]) -> QueryBuilder<Postgres> {
    debug_assert!(!rows.is_empty());
    debug_assert!(rows.len() <= PG_DHT_TORRENT_WRITE_CHUNK_LIMIT);
    let mut query = QueryBuilder::<Postgres>::new(
        "INSERT INTO torrents (info_hash, info_hash_v1, info_hash_v2, meta_version, name, size, private, files_status, files_count, files_data, file_extensions, created_at, updated_at) ",
    );
    query.push_values(rows, |mut values, row| {
        values
            .push_bind(row.row.info_hash.as_bytes().as_slice())
            .push_bind(
                row.row
                    .info_hash_v1
                    .as_ref()
                    .map(|hash| hash.as_bytes().as_slice()),
            )
            .push_bind(row.row.info_hash_v2.as_ref().map(<[u8; 32]>::as_slice))
            .push_bind(row.meta_version)
            .push_bind(&row.row.name)
            .push_bind(row.size)
            .push_bind(row.row.private)
            .push_bind(row.row.files_status.as_str())
            .push_unseparated("::\"FilesStatus\"")
            .push_bind(row.files_count)
            .push_bind(row.row.files_data.as_deref())
            .push_bind(sqlx::types::Json(row.file_extensions));
        values.push("CURRENT_TIMESTAMP").push("CURRENT_TIMESTAMP");
    });
    query.push(
        " ON CONFLICT (info_hash) DO UPDATE SET name = EXCLUDED.name, updated_at = EXCLUDED.updated_at",
    );
    // A torrent that has its list of files and is now over the limit keeps what it has. One from before there
    // was a count gets that, so that the triage doesn't ask for it again each time. The status decides, as for
    // whoever reads the torrent: the list may be in `torrent_files` alone. So a torrent that says `multi` and
    // has no list anywhere stays like that.
    // On a DualWrite re-crawl of an existing `multi` torrent whose blob encoder fails (`EXCLUDED.files_data IS NULL`),
    // preserve the existing durable blob when file count and extensions match so a transient fallback never destroys
    // an already-committed blob.
    for column in [
        "files_status",
        "files_count",
        "files_data",
        "file_extensions",
    ] {
        if column == "files_data" {
            query.push(
                ", files_data = CASE WHEN torrents.files_status = 'multi' AND EXCLUDED.files_status = 'over_threshold' \
                 THEN COALESCE(torrents.files_data, EXCLUDED.files_data) \
                 WHEN torrents.files_status = 'multi' AND EXCLUDED.files_status = 'multi' \
                 AND EXCLUDED.files_data IS NULL \
                 AND (torrents.files_count IS NULL OR torrents.files_count = EXCLUDED.files_count) \
                 AND torrents.file_extensions = EXCLUDED.file_extensions \
                 THEN torrents.files_data \
                 ELSE EXCLUDED.files_data END",
            );
        } else {
            query.push(format_args!(
                ", {column} = CASE WHEN torrents.files_status = 'multi' AND EXCLUDED.files_status = 'over_threshold' \
                 THEN COALESCE(torrents.{column}, EXCLUDED.{column}) ELSE EXCLUDED.{column} END"
            ));
        }
    }
    query
}

fn build_files_query(rows: &[PreparedFile<'_>]) -> QueryBuilder<Postgres> {
    debug_assert!(!rows.is_empty());
    debug_assert!(rows.len() <= PG_DHT_TORRENT_WRITE_CHUNK_LIMIT);
    let mut query = QueryBuilder::<Postgres>::new(
        "INSERT INTO torrent_files (info_hash, index, path, size, created_at, updated_at) ",
    );
    query.push_values(rows, |mut values, row| {
        values
            .push_bind(row.torrent.as_bytes().as_slice())
            .push_bind(row.index)
            .push_bind(&row.row.path)
            .push_bind(row.size)
            .push("CURRENT_TIMESTAMP")
            .push("CURRENT_TIMESTAMP");
    });
    query.push(" ON CONFLICT DO NOTHING");
    query
}

fn build_summaries_query(rows: &[PreparedSummary<'_>]) -> QueryBuilder<Postgres> {
    debug_assert!(!rows.is_empty());
    debug_assert!(rows.len() <= PG_DHT_TORRENT_WRITE_CHUNK_LIMIT);
    let mut query = QueryBuilder::<Postgres>::new(
        "INSERT INTO torrent_file_summary (info_hash, file_count, total_size, largest_file_size, extensions, has_video, has_subtitle, has_audio, compressed_bytes, created_at, updated_at) ",
    );
    query.push_values(rows, |mut values, row| {
        let summary = row.row;
        values
            .push_bind(row.torrent.as_bytes().as_slice())
            .push_bind(row.file_count)
            .push_bind(summary.total_size)
            .push_bind(summary.largest_file_size)
            .push_bind(sqlx::types::Json(summary.extensions.as_slice()))
            .push_bind(summary.has_video)
            .push_bind(summary.has_subtitle)
            .push_bind(summary.has_audio)
            .push_bind(row.compressed_bytes)
            .push("CURRENT_TIMESTAMP")
            .push("CURRENT_TIMESTAMP");
    });
    query.push(
        " ON CONFLICT (info_hash) DO UPDATE SET file_count = EXCLUDED.file_count, total_size = EXCLUDED.total_size, largest_file_size = EXCLUDED.largest_file_size, extensions = EXCLUDED.extensions, has_video = EXCLUDED.has_video, has_subtitle = EXCLUDED.has_subtitle, has_audio = EXCLUDED.has_audio, compressed_bytes = COALESCE(EXCLUDED.compressed_bytes, CASE WHEN torrent_file_summary.file_count = EXCLUDED.file_count AND torrent_file_summary.extensions = EXCLUDED.extensions THEN torrent_file_summary.compressed_bytes ELSE NULL END), updated_at = EXCLUDED.updated_at",
    );
    query
}

fn build_sources_query(rows: &[PreparedTorrent<'_>]) -> QueryBuilder<Postgres> {
    debug_assert!(!rows.is_empty());
    debug_assert!(rows.len() <= PG_DHT_TORRENT_WRITE_CHUNK_LIMIT);
    let mut query = QueryBuilder::<Postgres>::new(
        "INSERT INTO torrents_torrent_sources (source, info_hash, import_id, seeders, leechers, published_at, seen_count, created_at, updated_at) ",
    );
    query.push_values(rows, |mut values, row| {
        values
            .push_bind(DHT_TORRENT_SOURCE)
            .push_bind(row.row.info_hash.as_bytes().as_slice())
            .push("NULL")
            .push("NULL")
            .push("NULL")
            .push("NULL")
            .push("1")
            .push("CURRENT_TIMESTAMP")
            .push("CURRENT_TIMESTAMP");
    });
    query.push(" ON CONFLICT DO NOTHING");
    query
}

fn build_pieces_query(rows: &[PreparedPieces<'_>]) -> QueryBuilder<Postgres> {
    debug_assert!(!rows.is_empty());
    debug_assert!(rows.len() <= PG_DHT_TORRENT_SMALL_WRITE_CHUNK_LIMIT);
    let mut query = QueryBuilder::<Postgres>::new(
        "INSERT INTO torrent_pieces (info_hash, piece_length, pieces, created_at) ",
    );
    query.push_values(rows, |mut values, row| {
        values
            .push_bind(row.torrent.as_bytes().as_slice())
            .push_bind(row.row.piece_length)
            .push_bind(row.row.pieces.as_slice())
            .push("CURRENT_TIMESTAMP");
    });
    query.push(" ON CONFLICT DO NOTHING");
    query
}

#[cfg(test)]
mod tests {
    use std::future::Future;
    use std::sync::Arc;

    use bitmagnet_campaign::prelude::*;
    use bitmagnet_campaign::{assert_seen, Refusal, Seen};
    use bitmagnet_db::BoundedError;
    use bitmagnet_model::FilesStatus;
    use serde_json::Value;
    use sqlx::postgres::PgPoolOptions;
    use sqlx::{Arguments, Execute, Type, TypeInfo};

    use super::*;
    use crate::batch_write::DhtBatchWriter;
    use crate::pg_save::PgSaveError;
    use crate::PgDhtTorrentBatchWriter;

    fn id(value: usize) -> InfoHash {
        let mut bytes = [0_u8; 20];
        bytes[12..].copy_from_slice(&(value as u64).to_be_bytes());
        InfoHash::from_slice(&bytes).unwrap()
    }

    fn torrent(value: usize) -> DhtTorrentWrite {
        DhtTorrentWrite {
            info_hash: id(value),
            info_hash_v1: Some(id(value)),
            info_hash_v2: None,
            meta_version: 1,
            name: format!("torrent-{value}"),
            size: u64::try_from(value + 1).unwrap(),
            private: value.is_multiple_of(2),
            files_status: FilesStatus::Multi,
            files_count: Some(1),
            files_data: Some(vec![u8::try_from(value % 255).unwrap(); value + 1]),
            file_extensions: Some(vec!["mkv".to_owned()]),
            files: vec![file(value)],
            summary: Some(summary(value)),
            pieces: Some(pieces_of(value)),
        }
    }

    fn file(value: usize) -> DhtTorrentFileWrite {
        DhtTorrentFileWrite {
            index: u32::try_from(value).unwrap(),
            path: format!("dir/file-{value}.mkv"),
            size: u64::try_from(value + 10).unwrap(),
        }
    }

    fn summary(value: usize) -> DhtTorrentFileSummaryWrite {
        DhtTorrentFileSummaryWrite {
            file_count: 1,
            total_size: i64::try_from(value + 10).unwrap(),
            largest_file_size: i64::try_from(value + 10).unwrap(),
            extensions: vec!["mkv".to_owned()],
            has_video: true,
            has_subtitle: false,
            has_audio: false,
            compressed_bytes: Some(u64::try_from(value + 1).unwrap()),
        }
    }

    fn pieces_of(value: usize) -> DhtTorrentPiecesWrite {
        DhtTorrentPiecesWrite {
            piece_length: 16_384,
            pieces: vec![u8::try_from(value % 255).unwrap(); 20],
        }
    }

    fn with_summary(value: usize, change: fn(&mut DhtTorrentFileSummaryWrite)) -> DhtTorrentWrite {
        let mut torrent = torrent(value);
        change(torrent.summary.as_mut().unwrap());
        torrent
    }

    fn inspect_query(mut builder: QueryBuilder<Postgres>) -> (String, usize, bool) {
        let sql = builder.sql().as_str().to_owned();
        let mut query = builder.build().persistent(false);
        let persistent = Execute::persistent(&query);
        let arguments = query
            .take_arguments()
            .unwrap()
            .expect("QueryBuilder supplies arguments");
        (sql, arguments.len(), persistent)
    }

    fn typed_source<E: std::error::Error + 'static>(error: &SaveError) -> &E {
        let (SaveError::Busy(source)
        | SaveError::Rejected(source)
        | SaveError::TooMuch(source)
        | SaveError::Failed(source)
        | SaveError::Unknown(source)) = error;
        source
            .downcast_ref()
            .expect("adapter preserves its typed source")
    }

    fn assert_send_sync<T: Send + Sync>() {}

    fn assert_send_future<F: Future + Send>(future: F) {
        drop(future);
    }

    #[test]
    fn the_limits_and_types_are_exact() {
        assert_eq!(PG_DHT_TORRENT_WRITE_CHUNK_LIMIT, 100);
        assert_eq!(PG_DHT_TORRENT_SMALL_WRITE_CHUNK_LIMIT, 10);
        assert_send_sync::<PgDhtTorrentBatchWriter>();
        assert_send_sync::<PgDhtTorrentBatchWriterError>();
        assert_eq!(<&str as Type<Postgres>>::type_info().name(), "TEXT");
        assert_eq!(<&[u8] as Type<Postgres>>::type_info().name(), "BYTEA");
        assert_eq!(<i16 as Type<Postgres>>::type_info().name(), "INT2");
        assert_eq!(<i32 as Type<Postgres>>::type_info().name(), "INT4");
        assert_eq!(<i64 as Type<Postgres>>::type_info().name(), "INT8");
        assert_eq!(<bool as Type<Postgres>>::type_info().name(), "BOOL");
        assert_eq!(
            <sqlx::types::Json<&[String]> as Type<Postgres>>::type_info().name(),
            "JSONB"
        );
    }

    #[test]
    fn all_queries_have_exact_sql_bind_counts_conflicts_and_clock_shape() {
        let torrents = [torrent(1)];
        let prepared = Prepared::of(&torrents).unwrap();
        let queries = [
            inspect_query(build_torrents_query(&prepared.torrents)),
            inspect_query(build_files_query(&prepared.files)),
            inspect_query(build_summaries_query(&prepared.summaries)),
            inspect_query(build_sources_query(&prepared.torrents)),
            inspect_query(build_pieces_query(&prepared.pieces)),
        ];
        assert_eq!(
            queries.iter().map(|query| query.1).collect::<Vec<_>>(),
            [11, 4, 9, 2, 3]
        );
        assert!(queries.iter().all(|query| !query.2));

        assert_eq!(
            queries[0].0,
            "INSERT INTO torrents (info_hash, info_hash_v1, info_hash_v2, meta_version, name, size, private, files_status, files_count, files_data, file_extensions, created_at, updated_at) VALUES ($1, $2, $3, $4, $5, $6, $7, $8::\"FilesStatus\", $9, $10, $11, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP) ON CONFLICT (info_hash) DO UPDATE SET name = EXCLUDED.name, updated_at = EXCLUDED.updated_at\
             , files_status = CASE WHEN torrents.files_status = 'multi' AND EXCLUDED.files_status = 'over_threshold' THEN COALESCE(torrents.files_status, EXCLUDED.files_status) ELSE EXCLUDED.files_status END\
             , files_count = CASE WHEN torrents.files_status = 'multi' AND EXCLUDED.files_status = 'over_threshold' THEN COALESCE(torrents.files_count, EXCLUDED.files_count) ELSE EXCLUDED.files_count END\
             , files_data = CASE WHEN torrents.files_status = 'multi' AND EXCLUDED.files_status = 'over_threshold' THEN COALESCE(torrents.files_data, EXCLUDED.files_data) WHEN torrents.files_status = 'multi' AND EXCLUDED.files_status = 'multi' AND EXCLUDED.files_data IS NULL AND (torrents.files_count IS NULL OR torrents.files_count = EXCLUDED.files_count) AND torrents.file_extensions = EXCLUDED.file_extensions THEN torrents.files_data ELSE EXCLUDED.files_data END\
             , file_extensions = CASE WHEN torrents.files_status = 'multi' AND EXCLUDED.files_status = 'over_threshold' THEN COALESCE(torrents.file_extensions, EXCLUDED.file_extensions) ELSE EXCLUDED.file_extensions END"
        );
        assert_eq!(
            queries[1].0,
            "INSERT INTO torrent_files (info_hash, index, path, size, created_at, updated_at) VALUES ($1, $2, $3, $4, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP) ON CONFLICT DO NOTHING"
        );
        assert_eq!(
            queries[2].0,
            "INSERT INTO torrent_file_summary (info_hash, file_count, total_size, largest_file_size, extensions, has_video, has_subtitle, has_audio, compressed_bytes, created_at, updated_at) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP) ON CONFLICT (info_hash) DO UPDATE SET file_count = EXCLUDED.file_count, total_size = EXCLUDED.total_size, largest_file_size = EXCLUDED.largest_file_size, extensions = EXCLUDED.extensions, has_video = EXCLUDED.has_video, has_subtitle = EXCLUDED.has_subtitle, has_audio = EXCLUDED.has_audio, compressed_bytes = COALESCE(EXCLUDED.compressed_bytes, CASE WHEN torrent_file_summary.file_count = EXCLUDED.file_count AND torrent_file_summary.extensions = EXCLUDED.extensions THEN torrent_file_summary.compressed_bytes ELSE NULL END), updated_at = EXCLUDED.updated_at"
        );
        assert_eq!(
            queries[3].0,
            "INSERT INTO torrents_torrent_sources (source, info_hash, import_id, seeders, leechers, published_at, seen_count, created_at, updated_at) VALUES ($1, $2, NULL, NULL, NULL, NULL, 1, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP) ON CONFLICT DO NOTHING"
        );
        assert_eq!(
            queries[4].0,
            "INSERT INTO torrent_pieces (info_hash, piece_length, pieces, created_at) VALUES ($1, $2, $3, CURRENT_TIMESTAMP) ON CONFLICT DO NOTHING"
        );

        let torrent_updates = queries[0].0.split_once("DO UPDATE SET").unwrap().1;
        for preserved in [
            "size =",
            "private =",
            "info_hash_v1 =",
            "info_hash_v2 =",
            "meta_version =",
            "created_at =",
        ] {
            assert!(!torrent_updates.contains(preserved));
        }
        let summary_updates = queries[2].0.split_once("DO UPDATE SET").unwrap().1;
        assert_eq!(summary_updates.matches(" = EXCLUDED.").count(), 10);
        assert!(summary_updates.contains("compressed_bytes = COALESCE(EXCLUDED.compressed_bytes,"));
        assert!(!summary_updates.contains("created_at ="));
        assert!(!queries.iter().any(|query| query.0.contains("RETURNING")));
    }

    #[test]
    fn nullable_blob_and_extension_normalization_are_exact() {
        let mut single = torrent(1);
        single.files_status = FilesStatus::Single;
        single.files_count = None;
        single.files_data = None;
        single.file_extensions = None;
        single.files.clear();
        single.summary = None;

        let mut empty_ext = torrent(2);
        empty_ext.files_data = Some(Vec::new());
        empty_ext.file_extensions = Some(Vec::new());
        empty_ext.summary.as_mut().unwrap().extensions = Vec::new();
        empty_ext.summary.as_mut().unwrap().compressed_bytes = Some(0);

        let mut fallback = torrent(3);
        fallback.files_data = None;
        fallback.file_extensions = Some(vec!["mkv".to_owned()]);
        fallback.summary.as_mut().unwrap().compressed_bytes = None;

        let rows = [single, empty_ext, fallback];
        let prepared = prepare_torrents(&rows.each_ref()).unwrap();

        assert!(prepared[0].row.files_data.is_none());
        assert!(prepared[1].row.files_data.as_ref().unwrap().is_empty());
        assert!(prepared[2].row.files_data.is_none());
        assert_eq!(prepared[0].file_extensions, &[] as &[String]);
        assert_eq!(prepared[1].file_extensions, &[] as &[String]);
        assert_eq!(prepared[2].file_extensions, ["mkv"]);
        let (sql, arguments, persistent) = inspect_query(build_torrents_query(&prepared));
        assert_eq!(arguments, 33);
        assert!(!persistent);
        assert!(sql.contains("$11, CURRENT_TIMESTAMP"));
        assert!(sql.contains("$22, CURRENT_TIMESTAMP"));
        assert!(sql.contains("$33, CURRENT_TIMESTAMP"));
        assert!(!sql.contains("::jsonb"));
    }

    #[test]
    fn blob_and_extension_presence_and_write_mode_durability_are_enforced() {
        // Multi-file torrent with blob but missing file_extensions is rejected.
        let mut blob_only_no_ext = torrent(1);
        blob_only_no_ext.file_extensions = None;
        assert!(matches!(
            prepare_torrents(&[&blob_only_no_ext]),
            Err(PgDhtTorrentBatchWriterError::BlobExtensionPresenceMismatch {
                torrent_index: 0,
                info_hash,
                files_data_present: true,
                file_extensions_present: false,
            }) if info_hash == id(1)
        ));

        // DualWrite fallback with legacy files but missing file_extensions (#800 bug) is rejected.
        let mut dual_fallback_missing_ext = torrent(2);
        dual_fallback_missing_ext.files_data = None;
        dual_fallback_missing_ext.file_extensions = None;
        dual_fallback_missing_ext
            .summary
            .as_mut()
            .unwrap()
            .compressed_bytes = None;
        assert!(matches!(
            prepare_torrents(&[&dual_fallback_missing_ext]),
            Err(PgDhtTorrentBatchWriterError::BlobExtensionPresenceMismatch {
                torrent_index: 0,
                info_hash,
                files_data_present: false,
                file_extensions_present: false,
            }) if info_hash == id(2)
        ));

        // DualWrite multi-file torrent with NEITHER blob NOR legacy files is rejected.
        let mut omitted_list = torrent(3);
        omitted_list.files_data = None;
        omitted_list.files.clear();
        omitted_list.summary.as_mut().unwrap().compressed_bytes = None;
        assert!(matches!(
            prepare_torrents(&[&omitted_list]),
            Err(PgDhtTorrentBatchWriterError::MissingDurableFileList {
                torrent_index: 0,
                info_hash,
                write_mode: FileListWriteMode::DualWrite,
                ..
            }) if info_hash == id(3)
        ));

        // BlobOnly rejects legacy torrent_files rows.
        let dual_row = torrent(4);
        assert!(matches!(
            Prepared::of_in_mode(&[dual_row], FileListWriteMode::BlobOnly),
            Err(PgDhtTorrentBatchWriterError::LegacyFilesNotAllowedInBlobOnlyMode {
                torrent_index: 0,
                info_hash,
                write_mode: FileListWriteMode::BlobOnly,
                file_count: 1,
            }) if info_hash == id(4)
        ));

        // BlobOnly rejects multi-file torrent with missing blob.
        let mut blob_only_missing_blob = torrent(5);
        blob_only_missing_blob.files.clear();
        blob_only_missing_blob.files_data = None;
        blob_only_missing_blob
            .summary
            .as_mut()
            .unwrap()
            .compressed_bytes = None;
        assert!(matches!(
            Prepared::of_in_mode(&[blob_only_missing_blob], FileListWriteMode::BlobOnly),
            Err(PgDhtTorrentBatchWriterError::MissingDurableFileList {
                torrent_index: 0,
                info_hash,
                write_mode: FileListWriteMode::BlobOnly,
                ..
            }) if info_hash == id(5)
        ));

        // Stale summary compressed_bytes or mismatched extensions are rejected in both modes.
        let mut stale_bytes = torrent(6);
        stale_bytes.files.clear();
        stale_bytes.summary.as_mut().unwrap().compressed_bytes = Some(999);
        assert!(matches!(
            Prepared::of_in_mode(&[stale_bytes.clone()], FileListWriteMode::BlobOnly),
            Err(PgDhtTorrentBatchWriterError::SummaryMismatch {
                torrent_index: 0,
                info_hash,
                ..
            }) if info_hash == id(6)
        ));
        assert!(matches!(
            Prepared::of_in_mode(&[stale_bytes], FileListWriteMode::DualWrite),
            Err(PgDhtTorrentBatchWriterError::SummaryMismatch {
                torrent_index: 0,
                info_hash,
                ..
            }) if info_hash == id(6)
        ));

        let mut stale_exts = torrent(7);
        stale_exts.files.clear();
        stale_exts.summary.as_mut().unwrap().extensions = vec!["srt".to_owned()];
        assert!(matches!(
            Prepared::of_in_mode(&[stale_exts], FileListWriteMode::BlobOnly),
            Err(PgDhtTorrentBatchWriterError::SummaryMismatch {
                torrent_index: 0,
                info_hash,
                ..
            }) if info_hash == id(7)
        ));

        // Valid BlobOnly multi-file torrent prepares cleanly and emits ZERO torrent_files statements.
        let mut valid_blob_only = torrent(8);
        valid_blob_only.files.clear();
        let batch = [valid_blob_only];
        let prepared = Prepared::of_in_mode(&batch, FileListWriteMode::BlobOnly).unwrap();
        let tables: Vec<_> = prepared.inserts().map(|insert| insert.table).collect();
        assert_eq!(tables, [TORRENTS, SUMMARIES, PIECES, SOURCES]);
    }

    #[test]
    fn extension_arrays_are_nonempty_lowercase_ascii_sorted_and_unique() {
        for (extensions, expected_value, expected_reason) in [
            (vec!["".to_owned()], "", "extension must be nonempty"),
            (
                vec!["MKV".to_owned()],
                "MKV",
                "extension must contain only lowercase ASCII letters and digits",
            ),
            (
                vec!["mk-v".to_owned()],
                "mk-v",
                "extension must contain only lowercase ASCII letters and digits",
            ),
        ] {
            let mut row = torrent(1);
            row.file_extensions = Some(extensions.clone());
            row.summary.as_mut().unwrap().extensions = extensions;
            assert!(matches!(
                prepare_torrents(&[&row]),
                Err(PgDhtTorrentBatchWriterError::InvalidExtension {
                    table: TORRENTS,
                    row_index: 0,
                    field: "file_extensions",
                    element_index: 0,
                    value,
                    reason,
                }) if value == expected_value && reason == expected_reason
            ));
        }

        let unsorted = with_summary(1, |summary| {
            summary.extensions = vec!["srt".to_owned(), "mkv".to_owned()];
        });
        assert!(matches!(
            prepare_summaries(&[&unsorted]),
            Err(PgDhtTorrentBatchWriterError::ExtensionsNotStrictlySorted {
                table: SUMMARIES,
                row_index: 0,
                field: "extensions",
                previous_index: 0,
                element_index: 1,
                previous,
                value,
            }) if previous == "srt" && value == "mkv"
        ));

        let mut duplicate = torrent(2);
        duplicate.file_extensions = Some(vec!["mkv".to_owned(), "mkv".to_owned()]);
        duplicate.summary.as_mut().unwrap().extensions = vec!["mkv".to_owned(), "mkv".to_owned()];
        assert!(matches!(
            prepare_torrents(&[&duplicate]),
            Err(PgDhtTorrentBatchWriterError::ExtensionsNotStrictlySorted {
                table: TORRENTS,
                row_index: 0,
                field: "file_extensions",
                previous_index: 0,
                element_index: 1,
                previous,
                value,
            }) if previous == "mkv" && value == "mkv"
        ));

        let mut valid_empty = torrent(3);
        valid_empty.files_data = Some(Vec::new());
        valid_empty.file_extensions = Some(Vec::new());
        valid_empty.summary.as_mut().unwrap().extensions = Vec::new();
        valid_empty.summary.as_mut().unwrap().compressed_bytes = Some(0);
        let mut valid_sorted = torrent(4);
        valid_sorted.file_extensions =
            Some(vec!["1080p".to_owned(), "mkv".to_owned(), "srt".to_owned()]);
        valid_sorted.summary.as_mut().unwrap().extensions =
            vec!["1080p".to_owned(), "mkv".to_owned(), "srt".to_owned()];
        let torrents = [valid_empty, valid_sorted];
        let prepared = prepare_torrents(&torrents.each_ref()).unwrap();
        assert!(prepared[0].file_extensions.is_empty());
        assert_eq!(prepared[1].file_extensions, ["1080p", "mkv", "srt"]);

        let empty_summary = with_summary(5, |summary| summary.extensions = Vec::new());
        let sorted_summary = with_summary(6, |summary| {
            summary.extensions = vec!["mp3".to_owned(), "srt".to_owned()];
        });
        assert_eq!(
            prepare_summaries(&[&empty_summary, &sorted_summary])
                .unwrap()
                .len(),
            2
        );
    }

    #[test]
    fn torrents_are_sorted_and_each_row_goes_to_its_torrent() {
        let mut bare = torrent(3);
        (bare.files, bare.summary, bare.pieces) = (vec![], None, None);
        let mut two_files = torrent(1);
        two_files.files.push(file(4));
        let torrents = [torrent(2), bare, two_files];
        let prepared = Prepared::of(&torrents).unwrap();

        let sorted = prepared.torrents.iter().map(|row| row.row.info_hash);
        assert_eq!(sorted.collect::<Vec<_>>(), [id(1), id(2), id(3)]);
        assert_eq!(prepared.torrents[0].meta_version, 1);
        assert_eq!(prepared.torrents[0].size, 2);
        assert_eq!(prepared.torrents[0].files_count, Some(1));
        assert_eq!(prepared.torrents[0].file_extensions, ["mkv"]);

        let files = prepared
            .files
            .iter()
            .map(|it| (it.torrent, it.index, it.size));
        assert_eq!(
            files.collect::<Vec<_>>(),
            [(id(2), 2, 12), (id(1), 1, 11), (id(1), 4, 14)]
        );
        let summaries = prepared.summaries.iter();
        assert_eq!(
            summaries
                .map(|it| (it.torrent, it.file_count, it.compressed_bytes))
                .collect::<Vec<_>>(),
            [(id(2), 1, Some(3)), (id(1), 1, Some(2))]
        );
        let pieces = prepared.pieces.iter().map(|it| (it.torrent, it.row));
        assert_eq!(
            pieces.collect::<Vec<_>>(),
            [(id(2), &pieces_of(2)), (id(1), &pieces_of(1))]
        );
    }

    /// The numbers of the statements' rows, for each table.
    #[test]
    fn every_row_goes_into_one_statement_of_a_limited_size() {
        let torrents: Vec<_> = (0..101).map(torrent).collect();
        let prepared = Prepared::of(&torrents).unwrap();
        let many = [(0, 100, 11), (100, 1, 11)];
        let mut expected: Vec<_> = many
            .map(|(first, rows, binds)| (TORRENTS, first, rows, binds))
            .into();
        for (table, binds) in [(FILES, 4), (SUMMARIES, 9)] {
            expected.extend([(table, 0, 100, binds), (table, 100, 1, binds)]);
        }
        expected.extend((0..11).map(|n| (PIECES, 10 * n, if n < 10 { 10 } else { 1 }, 3)));
        expected.extend([(SOURCES, 0, 100, 2), (SOURCES, 100, 1, 2)]);
        let mut inserts = prepared.inserts();
        for (table, first, rows, binds) in expected {
            let insert = inserts.next().expect("one more statement");
            assert_eq!((insert.table, insert.rows), (table, first..first + rows));
            let (sql, arguments, is_persistent) = inspect_query(insert.query);
            assert_eq!(arguments, rows * binds, "{table}");
            assert!(sql.contains(&format!("${arguments}")));
            assert!(!sql.contains(&format!("${}", arguments + 1)));
            assert!(!is_persistent);
        }
        assert!(inserts.next().is_none());
    }

    #[test]
    fn v1_pure_v2_and_both_hybrid_primary_identities_are_accepted() {
        let v1 = torrent(1);

        let mut pure_v2 = torrent(2);
        let mut pure_v2_hash = [0x22_u8; 32];
        pure_v2_hash[..20].copy_from_slice(id(2).as_bytes());
        pure_v2.info_hash_v1 = None;
        pure_v2.info_hash_v2 = Some(pure_v2_hash);
        pure_v2.meta_version = 2;

        let mut hybrid_v1_primary = torrent(3);
        hybrid_v1_primary.info_hash_v2 = Some([0x33; 32]);
        hybrid_v1_primary.meta_version = 2;

        let mut hybrid_v2_primary = torrent(4);
        let v1_identity = id(44);
        let mut hybrid_v2_hash = [0x44_u8; 32];
        hybrid_v2_hash[..20].copy_from_slice(id(4).as_bytes());
        hybrid_v2_primary.info_hash_v1 = Some(v1_identity);
        hybrid_v2_primary.info_hash_v2 = Some(hybrid_v2_hash);
        hybrid_v2_primary.meta_version = 2;

        let rows = [v1, pure_v2, hybrid_v1_primary, hybrid_v2_primary];
        let prepared = prepare_torrents(&rows.each_ref()).unwrap();
        assert_eq!(
            prepared
                .iter()
                .map(|row| row.meta_version)
                .collect::<Vec<_>>(),
            [1, 2, 2, 2]
        );
    }

    #[test]
    fn identity_version_duplicate_and_numeric_validation_are_exact() {
        let duplicate = [torrent(1), torrent(2), torrent(1)];
        assert!(matches!(
            prepare_torrents(&duplicate.each_ref()),
            Err(PgDhtTorrentBatchWriterError::DuplicateTorrentInfoHash {
                info_hash,
                first_index: 0,
                duplicate_index: 2,
            }) if info_hash == id(1)
        ));

        let mut invalid_version = torrent(3);
        invalid_version.meta_version = 0;
        assert!(matches!(
            prepare_torrents(&[&invalid_version]),
            Err(PgDhtTorrentBatchWriterError::InvalidMetaVersion {
                torrent_index: 0,
                meta_version: 0,
                ..
            })
        ));

        let mut invalid_v1 = torrent(4);
        invalid_v1.info_hash_v1 = None;
        assert!(matches!(
            prepare_torrents(&[&invalid_v1]),
            Err(PgDhtTorrentBatchWriterError::InvalidTorrentIdentity {
                torrent_index: 0,
                meta_version: 1,
                ..
            })
        ));

        let mut invalid_v2 = torrent(5);
        invalid_v2.meta_version = 2;
        invalid_v2.info_hash_v1 = None;
        invalid_v2.info_hash_v2 = None;
        assert!(matches!(
            prepare_torrents(&[&invalid_v2]),
            Err(PgDhtTorrentBatchWriterError::InvalidTorrentIdentity {
                torrent_index: 0,
                meta_version: 2,
                ..
            })
        ));

        let mut mismatch = torrent(6);
        mismatch.meta_version = 2;
        mismatch.info_hash_v1 = Some(id(66));
        mismatch.info_hash_v2 = Some([0x66; 32]);
        assert!(matches!(
            prepare_torrents(&[&mismatch]),
            Err(PgDhtTorrentBatchWriterError::InvalidTorrentIdentity {
                torrent_index: 0,
                meta_version: 2,
                ..
            })
        ));

        let too_large_i32 = i32::MAX as u32 + 1;
        let too_large_i64 = i64::MAX as u64 + 1;
        let mut cases = Vec::new();
        let mut torrent_size = torrent(1);
        torrent_size.size = too_large_i64;
        cases.push((torrent_size, TORRENTS, "size"));
        let mut torrent_count = torrent(1);
        torrent_count.files_count = Some(too_large_i32);
        cases.push((torrent_count, TORRENTS, "files_count"));
        let mut file_index = torrent(1);
        file_index.files[0].index = too_large_i32;
        cases.push((file_index, FILES, "index"));
        let mut file_size = torrent(1);
        file_size.files[0].size = too_large_i64;
        cases.push((file_size, FILES, "size"));
        let count = with_summary(1, |summary| summary.file_count = i32::MAX as u32 + 1);
        cases.push((count, SUMMARIES, "file_count"));
        for (torrent, expected_stage, expected_field) in cases {
            assert!(matches!(
                Prepared::of(&[torrent]),
                Err(PgDhtTorrentBatchWriterError::IntegerOutOfRange {
                    table,
                    row_index: 0,
                    field,
                    ..
                }) if table == expected_stage && field == expected_field
            ));
        }
        let packed = with_summary(1, |it| it.compressed_bytes = Some(i64::MAX as u64 + 1));
        assert!(matches!(
            prepare_summaries(&[&packed]),
            Err(PgDhtTorrentBatchWriterError::IntegerOutOfRange {
                table: SUMMARIES,
                row_index: 0,
                field: "compressed_bytes",
                ..
            })
        ));

        let mut maximum = with_summary(1, |summary| {
            summary.file_count = i32::MAX as u32;
        });
        maximum.size = i64::MAX as u64;
        maximum.files_count = Some(i32::MAX as u32);
        maximum.files[0].index = i32::MAX as u32;
        maximum.files[0].size = i64::MAX as u64;
        let maximum = [maximum];
        let prepared = Prepared::of(&maximum).unwrap();
        assert_eq!(prepared.torrents[0].size, i64::MAX);
        assert_eq!(prepared.torrents[0].files_count, Some(i32::MAX));
        assert_eq!(prepared.files[0].index, i32::MAX);
        assert_eq!(prepared.files[0].size, i64::MAX);
        assert_eq!(prepared.summaries[0].file_count, i32::MAX);
        assert_eq!(prepared.summaries[0].compressed_bytes, Some(2));
        let max_packed = with_summary(1, |summary| {
            summary.compressed_bytes = Some(i64::MAX as u64)
        });
        assert_eq!(
            prepare_summaries(&[&max_packed]).unwrap()[0].compressed_bytes,
            Some(i64::MAX)
        );
    }

    #[test]
    fn negative_and_text_validation_cover_every_owned_value_family() {
        let negative_total = with_summary(1, |summary| summary.total_size = -1);
        let negative_largest = with_summary(1, |summary| summary.largest_file_size = -2);
        let mut negative_pieces = torrent(1);
        // The signed piece length from the metadata is saved as it is, as in Go.
        negative_pieces.pieces.as_mut().unwrap().piece_length = -3;
        let batch = [negative_pieces];
        assert_eq!(Prepared::of(&batch).unwrap().pieces[0].row.piece_length, -3);
        for (torrent, table, field, value) in [
            (negative_total, SUMMARIES, "total_size", -1),
            (negative_largest, SUMMARIES, "largest_file_size", -2),
        ] {
            assert!(matches!(
                Prepared::of(&[torrent]),
                Err(PgDhtTorrentBatchWriterError::NegativeInteger {
                    table: actual_table,
                    row_index: 0,
                    field: actual_field,
                    value: actual_value,
                }) if actual_table == table && actual_field == field && actual_value == value
            ));
        }

        let mut nul_cases = Vec::new();
        let mut name = torrent(1);
        name.name = "bad\0name".to_owned();
        nul_cases.push((name, TORRENTS, "name", None));
        let mut file_extension = torrent(1);
        file_extension.file_extensions = Some(vec!["mk\0v".to_owned()]);
        file_extension.summary.as_mut().unwrap().extensions = vec!["mk\0v".to_owned()];
        nul_cases.push((file_extension, TORRENTS, "file_extensions", Some(0)));
        let mut path = torrent(1);
        path.files[0].path = "bad\0path".to_owned();
        nul_cases.push((path, FILES, "path", None));
        let extension = with_summary(1, |it| it.extensions = vec!["m\0kv".to_owned()]);
        assert!(matches!(
            prepare_summaries(&[&extension]),
            Err(PgDhtTorrentBatchWriterError::TextContainsNul {
                table: SUMMARIES,
                row_index: 0,
                field: "extensions",
                element_index: Some(0),
            })
        ));
        for (torrent, table, field, element_index) in nul_cases {
            assert!(matches!(
                Prepared::of(&[torrent]),
                Err(PgDhtTorrentBatchWriterError::TextContainsNul {
                    table: actual_table,
                    row_index: 0,
                    field: actual_field,
                    element_index: actual_element,
                }) if actual_table == table && actual_field == field && actual_element == element_index
            ));
        }
    }

    /// Each job in its own order, and the torrents in the order in which they are written.
    fn read_and_written(prepared: &Prepared<'_>) -> (Vec<Vec<String>>, Vec<String>) {
        let hashes = |job: &QueueJob| -> Vec<String> {
            let payload: Value = serde_json::from_str(&job.payload).unwrap();
            serde_json::from_value(payload["InfoHashes"].clone()).unwrap()
        };
        let read = prepared.jobs().iter().map(hashes).collect();
        let written = prepared.torrents.iter();
        (
            read,
            written.map(|it| it.row.info_hash.to_string()).collect(),
        )
    }

    /// Also after a batch is cut. No torrent is written twice, so each is read once.
    #[test]
    fn the_jobs_read_exactly_the_torrents_that_are_written() {
        let numbers = gens::vec(gens::int(0..=9_999usize)).len(0..=250);
        let config = Config::default()
            .name("crawler_jobs")
            .seed(20_261_225)
            .tests(300)
            .no_regressions();
        let report = bitmagnet_campaign::run(
            &config,
            (numbers, gens::int(0..=250usize)),
            |(mut numbers, cut): (Vec<usize>, usize)| {
                let mut known = std::collections::HashSet::new();
                numbers.retain(|number| known.insert(*number));
                let torrents: Vec<_> = numbers.into_iter().map(torrent).collect();
                let (first, second) = torrents.split_at(cut.min(torrents.len()));
                let mut seen = Seen::nothing();
                for part in [&torrents[..], first, second] {
                    let prepared = Prepared::of(part).unwrap();
                    // Each generated torrent has only its primary name.
                    let names = part.iter().map(|t| InfoHash::new(*t.info_hash.as_bytes()));
                    if !prepared.names().into_iter().eq(names) {
                        return Err(Refusal::new(
                            "the filter lost the original names",
                            format!("part of {} torrents", part.len()),
                        ));
                    }
                    let (groups, written) = read_and_written(&prepared);
                    let expected: Vec<_> = part
                        .chunks(100)
                        .map(|group| {
                            group
                                .iter()
                                .map(|t| t.info_hash.to_string())
                                .collect::<Vec<_>>()
                        })
                        .collect();
                    if groups != expected {
                        let shown = format!("jobs {groups:?}, expected {expected:?}");
                        return Err(Refusal::new("the jobs lost the original groups", shown));
                    }
                    let mut read: Vec<_> = groups.into_iter().flatten().collect();
                    read.sort();
                    if read != written || written.len() != part.len() {
                        let shown = format!("read {read:?}, written {written:?}");
                        return Err(Refusal::new("the jobs read other torrents", shown));
                    }
                    seen.mark(prepared.jobs.len() == 1, "one job");
                    seen.mark(prepared.jobs.len() > 1, "several jobs");
                }
                Ok(seen)
            },
        );
        assert_seen(&report, [("one job", 1), ("several jobs", 1)]);
    }

    #[test]
    fn blob_write_durability_campaign_covers_dual_write_and_blob_only_modes() {
        use std::net::{Ipv4Addr, SocketAddr};

        use bitmagnet_metainfo::CheckedInfo;
        use bitmagnet_model::{deserialize_files, serialize_files, BlobFile};
        use sha1::{Digest as _, Sha1};

        use crate::persist_torrent::{
            DhtResolvedExistingV2, DhtTorrentPlanConfig, DhtTorrentPlanner,
        };
        use crate::DhtPersistTorrentRequest;

        fn append_bytes(output: &mut Vec<u8>, value: &[u8]) {
            output.extend_from_slice(value.len().to_string().as_bytes());
            output.push(b':');
            output.extend_from_slice(value);
        }

        fn make_request(
            seed_id: u16,
            files: &[(&str, u64)],
            single_file: bool,
        ) -> DhtPersistTorrentRequest {
            let source = SocketAddr::from((Ipv4Addr::LOCALHOST, 6881));
            let name = format!("campaign-torrent-{seed_id:04}");
            let mut raw = b"d".to_vec();
            if single_file {
                raw.extend_from_slice(b"6:lengthi4096e4:name");
                append_bytes(&mut raw, name.as_bytes());
            } else {
                raw.extend_from_slice(b"5:filesl");
                for (path, size) in files {
                    raw.extend_from_slice(b"d6:lengthi");
                    raw.extend_from_slice(size.to_string().as_bytes());
                    raw.extend_from_slice(b"e4:pathl");
                    for part in path.split('/') {
                        append_bytes(&mut raw, part.as_bytes());
                    }
                    raw.extend_from_slice(b"ee");
                }
                raw.extend_from_slice(b"e4:name");
                append_bytes(&mut raw, name.as_bytes());
            }
            raw.extend_from_slice(b"12:piece lengthi16384e6:pieces20:");
            raw.extend_from_slice(&[u8::try_from(seed_id % 251 + 1).unwrap(); 20]);
            raw.push(b'e');
            let hash: [u8; 20] = Sha1::digest(&raw).into();
            let admitted = CheckedInfo::new(hash, &raw)
                .and_then(CheckedInfo::admit)
                .expect("valid synthetic metainfo");
            DhtPersistTorrentRequest {
                info_hash: InfoHash::from_slice(&hash).unwrap(),
                source_node_addr: source,
                meta_info: Arc::new(admitted.into()),
            }
        }

        #[derive(Clone, Debug)]
        struct CaseItem {
            kind: u8, // 0 = single, 1 = multi, 2 = dup paths, 3 = extensionless, 4 = over-threshold
            encode_fails: bool,
        }

        let item_gen = (gens::int(0..=4u8), gens::bool())
            .map(|(kind, encode_fails)| CaseItem { kind, encode_fails });
        let case_gen = (
            gens::bool(),
            gens::int(1..=3u64),
            gens::vec(item_gen).len(1..=6),
        );
        let config = Config::default()
            .name("crawler_blob_durability")
            .seed(20_261_230)
            .tests(300)
            .no_regressions();

        let report = bitmagnet_campaign::run(
            &config,
            case_gen,
            |(is_blob_only, threshold, items): (bool, u64, Vec<CaseItem>)| {
                let write_mode = if is_blob_only {
                    FileListWriteMode::BlobOnly
                } else {
                    FileListWriteMode::DualWrite
                };
                let mut requests = Vec::with_capacity(items.len());
                let mut failing_markers = std::collections::HashSet::new();
                for (index, item) in items.iter().enumerate() {
                    let id_num = u16::try_from(index + 1).unwrap();
                    let req = match item.kind {
                        0 => make_request(id_num, &[], true),
                        1 => make_request(
                            id_num,
                            &[("dir/video.mkv", 2_000), ("dir/subs.srt", 100)],
                            false,
                        ),
                        2 => make_request(
                            id_num,
                            &[("dir/dup.mkv", 1_000), ("dir/dup.mkv", 2_000)],
                            false,
                        ),
                        3 => make_request(id_num, &[("dir/README", 2_048)], false),
                        _ => make_request(
                            id_num,
                            &[
                                ("dir/a.mkv", 1_024),
                                ("dir/b.srt", 1_024),
                                ("dir/c.flac", 1_024),
                                ("dir/d.txt", 1_024),
                            ],
                            false,
                        ),
                    };
                    if item.encode_fails {
                        failing_markers.insert(req.info_hash);
                    }
                    requests.push(req);
                }

                let planner = DhtTorrentPlanner::new(DhtTorrentPlanConfig {
                    save_pieces: false,
                    save_files_threshold: threshold,
                    file_list_write_mode: write_mode,
                });

                let mut seen = Seen::nothing();
                let mut req_idx = 0usize;
                let mut encoder = |files: &[BlobFile]| {
                    // Find next multi-file retained request in input order.
                    while req_idx < requests.len() {
                        let req = &requests[req_idx];
                        req_idx += 1;
                        let info = req.meta_info.info();
                        if info.is_dir() && (info.files().count() as u64) <= threshold {
                            if failing_markers.contains(&req.info_hash) {
                                return Err("injected failure".to_owned());
                            }
                            return serialize_files(files).map_err(|error| error.to_string());
                        }
                    }
                    serialize_files(files).map_err(|error| error.to_string())
                };
                let plan = planner.plan_with_encoder(
                    &requests,
                    &DhtResolvedExistingV2::new(),
                    &mut encoder,
                );

                if !plan.counts.conserves() {
                    return Err(Refusal::new(
                        "planner counts did not conserve",
                        format!("{:?}", plan.counts),
                    ));
                }

                let prepared = Prepared::of_in_mode(&plan.torrents, write_mode).map_err(|err| {
                    Refusal::new(
                        "planned torrents failed writer prevalidation",
                        err.to_string(),
                    )
                })?;

                let insert_tables: Vec<_> = prepared.inserts().map(|ins| ins.table).collect();
                if write_mode == FileListWriteMode::BlobOnly && insert_tables.contains(&FILES) {
                    return Err(Refusal::new(
                        "BlobOnly mode emitted torrent_files insert",
                        format!("{insert_tables:?}"),
                    ));
                }

                for torrent in &plan.torrents {
                    if torrent.files_status == FilesStatus::Multi {
                        let Some(exts) = &torrent.file_extensions else {
                            return Err(Refusal::new(
                                "multi-file torrent missing file_extensions",
                                format!("{torrent:?}"),
                            ));
                        };
                        let Some(summary) = &torrent.summary else {
                            return Err(Refusal::new(
                                "multi-file torrent missing summary",
                                format!("{torrent:?}"),
                            ));
                        };
                        if exts != &summary.extensions {
                            return Err(Refusal::new(
                                "JSONB file_extensions disagrees with summary.extensions",
                                format!("{exts:?} vs {:?}", summary.extensions),
                            ));
                        }
                        if write_mode == FileListWriteMode::BlobOnly {
                            let Some(blob) = &torrent.files_data else {
                                return Err(Refusal::new(
                                    "BlobOnly planned a blob-less multi-file torrent",
                                    format!("{torrent:?}"),
                                ));
                            };
                            let decoded = deserialize_files(blob).map_err(|err| {
                                Refusal::new("BlobOnly blob failed to decode", err.to_string())
                            })?;
                            if decoded.len() != summary.file_count as usize {
                                return Err(Refusal::new(
                                    "decoded blob file count disagrees with summary",
                                    format!("{} vs {}", decoded.len(), summary.file_count),
                                ));
                            }
                            if summary.compressed_bytes != Some(blob.len() as u64) {
                                return Err(Refusal::new(
                                    "compressed_bytes disagrees with blob length",
                                    format!("{:?} vs {}", summary.compressed_bytes, blob.len()),
                                ));
                            }
                        } else if torrent.files_data.is_none() {
                            if torrent.files.is_empty() || summary.compressed_bytes.is_some() {
                                return Err(Refusal::new(
                                    "DualWrite fallback invariant broken",
                                    format!("{torrent:?}"),
                                ));
                            }
                            seen.mark(true, "dual-write fallback keeps legacy rows and JSONB");
                        }
                    }
                }

                seen.mark(
                    write_mode == FileListWriteMode::BlobOnly && plan.counts.projection_failed > 0,
                    "blob-only refused unencodable multi-file torrent",
                );
                seen.mark(
                    write_mode == FileListWriteMode::BlobOnly
                        && plan.counts.projection_failed > 0
                        && plan.counts.projected > 0,
                    "blob-only preserved unaffected siblings",
                );
                seen.mark(
                    plan.torrents
                        .iter()
                        .any(|t| t.files_status == FilesStatus::OverThreshold),
                    "over-threshold torrent keeps actual count without list",
                );
                seen.mark(
                    plan.torrents.iter().any(|t| {
                        t.files_data.as_deref().is_some_and(|blob| {
                            deserialize_files(blob)
                                .is_ok_and(|f| f.len() == 2 && f[0].path == f[1].path)
                        })
                    }),
                    "duplicate paths preserved in blob",
                );
                Ok(seen)
            },
        );
        assert_seen(
            &report,
            [
                ("dual-write fallback keeps legacy rows and JSONB", 1),
                ("blob-only refused unencodable multi-file torrent", 1),
                ("blob-only preserved unaffected siblings", 1),
                ("over-threshold torrent keeps actual count without list", 1),
                ("duplicate paths preserved in blob", 1),
            ],
        );
    }

    #[tokio::test]
    async fn validation_precedes_begin_and_empty_and_valid_batches_always_begin() {
        let pool = PgPoolOptions::new()
            .connect_lazy("postgres://postgres@127.0.0.1:1/unused")
            .unwrap();
        let adapter = PgDhtTorrentBatchWriter::new(pool.clone());
        let object: Arc<crate::DhtTorrentBatchWriter> = Arc::new(adapter.clone());
        let batch = vec![torrent(1)];
        assert_send_future(object.write_batch(&batch));

        pool.close().await;
        for batch in [vec![], batch] {
            let error = adapter.write_batch(&batch).await.unwrap_err();
            assert!(matches!(&error, SaveError::Busy(_)));
            assert!(matches!(
                typed_source::<PgSaveError>(&error),
                PgSaveError::Begin(BoundedError::Database(sqlx::Error::PoolClosed))
            ));
        }

        let mut invalid = torrent(1);
        invalid.size = i64::MAX as u64 + 1;
        let error = adapter.write_batch(&[invalid]).await.unwrap_err();
        assert!(matches!(&error, SaveError::Rejected(_)));
        assert!(matches!(
            typed_source::<PgDhtTorrentBatchWriterError>(&error),
            PgDhtTorrentBatchWriterError::IntegerOutOfRange {
                table: TORRENTS,
                row_index: 0,
                field: "size",
                ..
            }
        ));
    }
}
