//! Pure, deterministic planning for one already-resolved DHT torrent batch.
//!
//! This module performs no lookup, route intake, database write, queue insert,
//! scrape send, clock read, metric update, or lifecycle work. It projects an
//! ordered request slice and an already-resolved v2 snapshot into inert write,
//! classifier, and scrape values for later owned stages.

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use bitmagnet_dht::{DhtInfoHashTriageRequest, InfoHash};
use bitmagnet_metainfo::Admitted;
use bitmagnet_model::{file_extension_from_path, serialize_files, BlobFile, FileType, FilesStatus};
use bitmagnet_queue::{
    process_torrent_job, JobError, ProcessTorrentParams, ProtocolId, QueueJob, QueueJobOptions,
};
use bitmagnet_save_plan::{is_a_name_of, Batch, Found, Verdict};

use crate::batch_write::{OfTorrent, Saved};
use crate::chunks::chunks;
use crate::DhtPersistTorrentRequest;

/// The largest number of files with which a torrent keeps its list, as in Go.
pub(crate) const DHT_TORRENT_DEFAULT_SAVE_FILES_THRESHOLD: u64 = 100;
/// Go's exact classifier job payload limit.
pub const DHT_TORRENT_CLASSIFIER_BATCH_LIMIT: usize = 100;
/// Go delays classifier jobs by one minute so the first scrape can run.
pub(crate) const DHT_TORRENT_CLASSIFIER_DELAY: Duration = Duration::from_secs(60);
/// Source key seeded by the production migration.
pub(crate) const DHT_TORRENT_SOURCE: &str = "dht";

/// An already-resolved full-v2-to-primary snapshot supplied by a later lookup
/// adapter. The planner neither queries nor resolves conflicting database rows.
pub(crate) type DhtResolvedExistingV2 = BTreeMap<[u8; 32], InfoHash>;

/// Whether a torrent with so many files is saved with its list of files. The list is saved whole or not at
/// all, because whoever reads a torrent over the limit takes it to have none. The triage asks for such a
/// torrent again once this says yes.
pub(crate) const fn keeps_file_list(files: u64, limit: u64) -> bool {
    files <= limit
}

/// How a crawler persists multi-file lists for torrents within `save_files_threshold`.
///
/// This is a write-side capability boundary, intentionally separate from read-side flags
/// (such as `DropCompatibleReads`). During cutover an operator may read exclusively from
/// blobs while still dual-writing; switching to [`Self::BlobOnly`] stops writing to
/// `torrent_files` and requires a complete durable compressed blob for every retained
/// multi-file list.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum FileListWriteMode {
    /// Persist both the compressed `torrents.files_data` blob and legacy `torrent_files`
    /// rows. If blob encoding fails, commit the legacy `torrent_files` rows, matching
    /// `torrent_file_summary` (`compressed_bytes = NULL`), consistent `torrents.file_extensions`
    /// JSONB projection derived from the persisted file list, and same-transaction
    /// classification work atomically.
    #[default]
    DualWrite,
    /// Persist multi-file lists only in `torrents.files_data` (never inserting into
    /// `torrent_files`, working even when `torrent_files` is absent). If blob encoding fails,
    /// refuse that torrent atomically — preserving prior committed state on replacements and
    /// preserving unaffected batch members.
    BlobOnly,
}

/// Pure torrent-projection policy.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DhtTorrentPlanConfig {
    pub save_pieces: bool,
    pub save_files_threshold: u64,
    pub file_list_write_mode: FileListWriteMode,
}

impl Default for DhtTorrentPlanConfig {
    fn default() -> Self {
        Self {
            save_pieces: false,
            save_files_threshold: DHT_TORRENT_DEFAULT_SAVE_FILES_THRESHOLD,
            file_list_write_mode: FileListWriteMode::DualWrite,
        }
    }
}

/// Reusable, effect-free planner configured with one projection policy.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct DhtTorrentPlanner {
    config: DhtTorrentPlanConfig,
}

impl DhtTorrentPlanner {
    /// Construct a planner. This performs no lookup or other external effect.
    #[must_use]
    pub(crate) const fn new(config: DhtTorrentPlanConfig) -> Self {
        Self { config }
    }

    #[cfg(test)]
    pub(crate) const fn config(&self) -> DhtTorrentPlanConfig {
        self.config
    }

    /// Produce the sorted, unique full-v2 keys carried by identity-valid
    /// requests that a caller must resolve before invoking [`Self::plan`].
    /// Identity-invalid input never causes lookup I/O.
    #[must_use]
    pub(crate) fn v2_lookup_keys(&self, requests: &[DhtPersistTorrentRequest]) -> Vec<[u8; 32]> {
        requests
            .iter()
            .filter(|request| is_its_metadata(request))
            .filter_map(|request| request.meta_info.info_hash_v2())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect()
    }

    /// Plan one ordered batch from an already-resolved v2 snapshot.
    #[must_use]
    pub(crate) fn plan(
        &self,
        requests: &[DhtPersistTorrentRequest],
        existing_v2: &DhtResolvedExistingV2,
    ) -> DhtTorrentPersistPlan {
        self.plan_with_encoder(requests, existing_v2, &mut |files| {
            serialize_files(files).map_err(|error| error.to_string())
        })
    }

    /// Plan one ordered batch with an explicit blob encoder.
    #[must_use]
    pub(crate) fn plan_with_encoder(
        &self,
        requests: &[DhtPersistTorrentRequest],
        existing_v2: &DhtResolvedExistingV2,
        encode_blob: &mut BlobEncoder<'_>,
    ) -> DhtTorrentPersistPlan {
        plan_with(requests, existing_v2, self.config, encode_blob)
    }
}

/// All info hashes that the DHT knows a torrent under, first the one that we have asked for.
pub(crate) fn names(
    asked: InfoHash,
    v1: Option<InfoHash>,
    v2: Option<[u8; 32]>,
) -> impl Iterator<Item = InfoHash> {
    let short_v2 = v2.and_then(|hash| hash.first_chunk().copied().map(InfoHash::from));
    let others = [v1, short_v2].into_iter().flatten();
    std::iter::once(asked).chain(others.filter(move |hash| *hash != asked))
}

/// One torrent, with everything that is saved of it.
///
/// Its files, its summary and its pieces have no hash of their own, so none of them can go to another
/// torrent. That it was found in the DHT and that a job has to read it goes without saying: the writer
/// makes both from the torrent.
///
/// `file_extensions` is `None` when no file list is persisted (`Single`, `OverThreshold`, `NoInfo`),
/// and otherwise the sorted unique extensions derived from the exact persisted file list (including
/// in `DualWrite` fallback when `files_data` is `None` and legacy `torrent_files` rows carry the list,
/// and as `Some(vec![])` when a persisted multi-file list has no extractable extensions).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DhtTorrentWrite {
    pub info_hash: InfoHash,
    pub info_hash_v1: Option<InfoHash>,
    pub info_hash_v2: Option<[u8; 32]>,
    pub meta_version: u16,
    pub name: String,
    pub size: u64,
    pub private: bool,
    pub files_status: FilesStatus,
    pub files_count: Option<u32>,
    pub files_data: Option<Vec<u8>>,
    pub file_extensions: Option<Vec<String>>,
    pub files: Vec<DhtTorrentFileWrite>,
    pub summary: Option<DhtTorrentFileSummaryWrite>,
    pub pieces: Option<DhtTorrentPiecesWrite>,
}

/// One row of `torrent_files`. PostgreSQL makes its extension.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DhtTorrentFileWrite {
    pub index: u32,
    pub path: String,
    pub size: u64,
}

/// The row of `torrent_file_summary`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DhtTorrentFileSummaryWrite {
    pub file_count: u32,
    pub total_size: i64,
    pub largest_file_size: i64,
    pub extensions: Vec<String>,
    pub has_video: bool,
    pub has_subtitle: bool,
    pub has_audio: bool,
    pub compressed_bytes: Option<u64>,
}

/// The row of `torrent_pieces`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DhtTorrentPiecesWrite {
    pub piece_length: i64,
    pub pieces: Vec<u8>,
}

/// Stable planner diagnostics for blob encoding fallbacks and refusals.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum DhtTorrentPlanDiagnostic {
    /// Blob encoding failed: in `DualWrite` mode the legacy rows, summary, and consistent
    /// `file_extensions` projection are kept; in `BlobOnly` mode the torrent is refused.
    BlobEncodingFailed {
        input_index: u64,
        info_hash: InfoHash,
        error: String,
    },
}

/// Why a request could not be projected into a durable torrent write.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum DhtTorrentProjectionFailureReason {
    /// The metadata does not match the requested info hash.
    WrongMetadata,
    /// In `BlobOnly` mode, a required multi-file list could not be encoded into a durable blob.
    BlobEncodingFailed,
}

/// A request that could not be projected into a durable torrent write.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct DhtTorrentProjectionFailure {
    pub input_index: u64,
    pub info_hash: InfoHash,
    pub reason: DhtTorrentProjectionFailureReason,
}

/// Exact planner conservation counters.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct DhtTorrentPlanCounts {
    pub input: u64,
    pub v2_dropped: u64,
    pub primary_dropped: u64,
    pub projected: u64,
    pub projection_failed: u64,
}

impl DhtTorrentPlanCounts {
    /// Every input has exactly one terminal planner disposition.
    #[must_use]
    pub(crate) const fn conserves(self) -> bool {
        let Some(total) = self.v2_dropped.checked_add(self.primary_dropped) else {
            return false;
        };
        let Some(total) = total.checked_add(self.projected) else {
            return false;
        };
        let Some(total) = total.checked_add(self.projection_failed) else {
            return false;
        };
        self.input == total
    }
}

impl DhtTorrentWrite {
    /// Somebody can have blocked it under any of these.
    pub(crate) fn names(&self) -> impl Iterator<Item = InfoHash> {
        names(self.info_hash, self.info_hash_v1, self.info_hash_v2)
    }
}

impl OfTorrent for DhtTorrentWrite {
    /// The rows are the same, and a job that waits already is not added once more.
    const TWICE_IS_THE_SAME: bool = true;

    fn torrent(&self) -> InfoHash {
        self.info_hash
    }
}

/// A torrent to scrape once its batch is saved.
#[derive(Debug)]
struct Scrape {
    request: DhtInfoHashTriageRequest,
    /// Whether the batch has a row for it.
    is_planned: bool,
}

/// All inert outputs of one pure planning call.
#[derive(Debug, Default)]
pub(crate) struct DhtTorrentPersistPlan {
    pub torrents: Vec<DhtTorrentWrite>,
    /// Deterministic first-primary input order. Go sends the same set through
    /// map iteration, whose order is unspecified. The way to them is [`Scrapes::of`].
    pub scrapes: Scrapes,
    pub projection_failures: Vec<DhtTorrentProjectionFailure>,
    pub diagnostics: Vec<DhtTorrentPlanDiagnostic>,
    pub counts: DhtTorrentPlanCounts,
}

/// The torrents of a batch that wait for their scrape.
#[derive(Debug, Default)]
pub(crate) struct Scrapes(Vec<Scrape>);

impl Scrapes {
    /// Takes out those that are saved. The scrape finds nothing to update before.
    ///
    /// Those that the batch has no row for go with the first part of it that is saved. As in Go: they may
    /// be in the database all the same.
    pub(crate) fn of(&mut self, saved: &Saved) -> Vec<DhtInfoHashTriageRequest> {
        self.release(|key| saved.has(key))
    }

    fn release(&mut self, confirmed: impl Fn(&InfoHash) -> bool) -> Vec<DhtInfoHashTriageRequest> {
        self.0
            .extract_if(.., |it| !it.is_planned || confirmed(&it.request.info_hash))
            .map(|it| it.request)
            .collect()
    }
}

pub(crate) type BlobEncoder<'a> = dyn FnMut(&[BlobFile]) -> Result<Vec<u8>, String> + 'a;

fn plan_with(
    requests: &[DhtPersistTorrentRequest],
    existing_v2: &DhtResolvedExistingV2,
    config: DhtTorrentPlanConfig,
    encode_blob: &mut BlobEncoder<'_>,
) -> DhtTorrentPersistPlan {
    let mut plan = DhtTorrentPersistPlan::default();
    plan.counts.input = u64::try_from(requests.len()).expect("usize fits in u64");
    let mut batch = Batch::empty();

    for (input_index, request) in requests.iter().enumerate() {
        let primary = request.info_hash;
        let is_its_metadata = match batch.find(&found(request, existing_v2)) {
            Verdict::HasAnotherName => {
                plan.counts.v2_dropped += 1;
                continue;
            }
            Verdict::Again => {
                plan.counts.primary_dropped += 1;
                continue;
            }
            Verdict::WrongMetadata => false,
            Verdict::Save => true,
        };

        let scrape_request = DhtInfoHashTriageRequest {
            info_hash: primary,
            source_node_addr: request.source_node_addr,
        };
        let input_index = u64::try_from(input_index).expect("usize fits in u64");
        if !is_its_metadata {
            plan.scrapes.0.push(Scrape {
                request: scrape_request,
                is_planned: false,
            });
            plan.projection_failures.push(DhtTorrentProjectionFailure {
                input_index,
                info_hash: primary,
                reason: DhtTorrentProjectionFailureReason::WrongMetadata,
            });
            plan.counts.projection_failed += 1;
            continue;
        }
        let (torrent, diagnostic) = project_request(input_index, request, config, encode_blob);
        plan.diagnostics.extend(diagnostic);
        let Some(torrent) = torrent else {
            // In BlobOnly mode an unencodable multi-file list is explicitly refused without
            // queuing a write or scrape, preserving prior committed state and unaffected siblings.
            plan.projection_failures.push(DhtTorrentProjectionFailure {
                input_index,
                info_hash: primary,
                reason: DhtTorrentProjectionFailureReason::BlobEncodingFailed,
            });
            plan.counts.projection_failed += 1;
            continue;
        };
        plan.scrapes.0.push(Scrape {
            request: scrape_request,
            is_planned: true,
        });
        plan.torrents.push(torrent);
        plan.counts.projected += 1;
    }
    debug_assert!(plan.counts.conserves());
    debug_assert!(
        u64::try_from(plan.scrapes.0.len()).expect("usize fits in u64")
            <= plan
                .counts
                .projected
                .checked_add(plan.counts.projection_failed)
                .expect("terminal counts cannot exceed input")
    );
    plan
}

/// What the decision about a request needs to know of it.
fn found(request: &DhtPersistTorrentRequest, existing_v2: &DhtResolvedExistingV2) -> Found {
    let v2 = request.meta_info.info_hash_v2();
    let stored = v2.and_then(|v2| existing_v2.get(&v2));
    Found {
        name: *request.info_hash.as_bytes(),
        v1: request.meta_info.info_hash_v1(),
        v2,
        stored: stored.map(|stored| *stored.as_bytes()),
    }
}

pub(crate) fn is_its_metadata(request: &DhtPersistTorrentRequest) -> bool {
    let parsed = &request.meta_info;
    is_a_name_of(
        request.info_hash.as_bytes(),
        &parsed.info_hash_v1(),
        &parsed.info_hash_v2(),
    )
}

/// The jobs that read the torrents: each torrent is in one of them.
pub(crate) fn classifier_jobs(torrents: &[&DhtTorrentWrite]) -> Result<Vec<QueueJob>, JobError> {
    chunks(torrents, DHT_TORRENT_CLASSIFIER_BATCH_LIMIT)
        .map(|(_, group)| {
            let hashes = group.iter().map(|torrent| *torrent.info_hash.as_bytes());
            let params = ProcessTorrentParams {
                info_hashes: hashes.map(ProtocolId::from_bytes).collect(),
                ..ProcessTorrentParams::default()
            };
            let options = QueueJobOptions::default().with_delay(DHT_TORRENT_CLASSIFIER_DELAY);
            process_torrent_job(&params, options)
        })
        .collect()
}

/// The rows of a torrent. Its metadata is admitted, so its names are text, and its numbers fit into their columns.
/// Returns `None` in [`FileListWriteMode::BlobOnly`] when a required multi-file list cannot be encoded into a durable blob.
fn project_request(
    input_index: u64,
    request: &DhtPersistTorrentRequest,
    config: DhtTorrentPlanConfig,
    encode_blob: &mut BlobEncoder<'_>,
) -> (Option<DhtTorrentWrite>, Option<DhtTorrentPlanDiagnostic>) {
    let parsed: &Admitted = &request.meta_info;
    let primary = request.info_hash;
    let v1 = parsed.info_hash_v1().map(|hash| {
        InfoHash::from_slice(&hash).expect("ParsedInfo v1 identity is statically twenty bytes")
    });
    let v2 = parsed.info_hash_v2();
    let info = parsed.info();
    let name = text(info.name()).into_owned();
    let size = parsed.size();
    let write_legacy_files = config.file_list_write_mode == FileListWriteMode::DualWrite;

    let mut files_status = FilesStatus::Single;
    let mut files_count = None;
    let mut file_writes = Vec::new();
    let mut blob_files = Vec::new();
    if info.is_dir() {
        // They are not kept in a list, which could need more memory than the info itself.
        let count = info.files().count();
        let v2_single = v2.is_some() && count == 1 && info.files().all(|file| file.path.len() <= 1);
        if !v2_single {
            files_count = Some(u32::try_from(count).expect("the rules allow fewer files"));
            let has_list = keeps_file_list(count as u64, config.save_files_threshold);
            files_status = if has_list {
                FilesStatus::Multi
            } else {
                FilesStatus::OverThreshold
            };
            let listed = if has_list { count } else { 0 };
            for (index, file) in (0..).zip(info.files().take(listed)) {
                let length: usize = file.path.iter().map(|component| component.len() + 1).sum();
                let mut path = String::with_capacity(length);
                for (component_index, component) in file.path.iter().enumerate() {
                    if component_index > 0 {
                        path.push('/');
                    }
                    path.push_str(&text(component));
                }
                if write_legacy_files {
                    file_writes.push(DhtTorrentFileWrite {
                        index,
                        path: path.clone(),
                        size: file.length,
                    });
                }
                blob_files.push(BlobFile {
                    index,
                    extension: file_extension_from_path(&path).unwrap_or_default(),
                    path,
                    size: file.length,
                });
            }
        }
    }

    let mut files_data = None;
    let mut file_extensions = None;
    let mut diagnostic = None;
    let mut summary = None;
    if !blob_files.is_empty() {
        let mut counted = file_summary(size, &blob_files);
        match encode_blob(&blob_files) {
            Ok(blob) => {
                let length = u64::try_from(blob.len()).expect("usize fits in u64");
                file_extensions = Some(counted.extensions.clone());
                files_data = Some(blob);
                counted.compressed_bytes = Some(length);
                summary = Some(counted);
            }
            Err(error) => {
                diagnostic = Some(DhtTorrentPlanDiagnostic::BlobEncodingFailed {
                    input_index,
                    info_hash: primary,
                    error,
                });
                match config.file_list_write_mode {
                    FileListWriteMode::DualWrite => {
                        // Preserve consistent JSONB file_extensions alongside legacy torrent_files
                        // rows and summary (with compressed_bytes = NULL) so JSONB and fallback
                        // readers agree 100%.
                        file_extensions = Some(counted.extensions.clone());
                        counted.compressed_bytes = None;
                        summary = Some(counted);
                    }
                    FileListWriteMode::BlobOnly => {
                        // Never acknowledge or write a multi-file torrent without a complete
                        // durable blob when torrent_files is not written.
                        return (None, diagnostic);
                    }
                }
            }
        }
    }

    let pieces = if config.save_pieces {
        Some(DhtTorrentPiecesWrite {
            piece_length: info.piece_length(),
            pieces: info.pieces().to_vec(),
        })
    } else {
        None
    };
    let torrent = DhtTorrentWrite {
        info_hash: primary,
        info_hash_v1: v1,
        info_hash_v2: v2,
        meta_version: u16::from(parsed.meta_version().as_u8()),
        name,
        size,
        private: info.private().unwrap_or(false),
        files_status,
        files_count,
        files_data,
        file_extensions,
        files: file_writes,
        summary,
        pieces,
    };
    (Some(torrent), diagnostic)
}

/// A name of admitted metadata, which is text already.
fn text(name: &[u8]) -> Cow<'_, str> {
    String::from_utf8_lossy(name)
}

/// The summary of all files of a torrent, which has `size` bytes.
fn file_summary(size: u64, files: &[BlobFile]) -> DhtTorrentFileSummaryWrite {
    let fits = "the rules allow fewer bytes";
    let file_count = u32::try_from(files.len()).expect("the rules allow fewer files");
    let largest = files.iter().map(|file| file.size).max().unwrap_or(0);
    let total_size = i64::try_from(size).expect(fits);
    let largest_file_size = i64::try_from(largest).expect(fits);

    let extensions: Vec<_> = files
        .iter()
        .filter_map(|file| file_extension_from_path(&file.path))
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    let has_video = extensions
        .iter()
        .any(|extension| FileType::from_extension(extension) == Some(FileType::Video));
    let has_subtitle = extensions
        .iter()
        .any(|extension| FileType::from_extension(extension) == Some(FileType::Subtitles));
    let has_audio = extensions
        .iter()
        .any(|extension| FileType::from_extension(extension) == Some(FileType::Audio));
    DhtTorrentFileSummaryWrite {
        file_count,
        total_size,
        largest_file_size,
        extensions,
        has_video,
        has_subtitle,
        has_audio,
        compressed_bytes: None,
    }
}

#[cfg(kani)]
mod proofs;

#[cfg(test)]
#[path = "persist_torrent_cost.rs"]
mod cost;

#[cfg(test)]
mod tests {
    use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV6};
    use std::sync::Arc;

    use bitmagnet_metainfo::CheckedInfo;
    use bitmagnet_model::{deserialize_files, FileType};
    use bitmagnet_queue::{QueueJobStatus, DEFAULT_ARCHIVAL_DURATION};
    use serde_json::Value;
    use sha1::Sha1;
    use sha2::{Digest, Sha256};

    use super::*;

    const FIXTURE: &str = include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../../testdata/parity/dht/dht_crawler_persist_torrents.jsonl"
    ));

    fn fixture_rows() -> Vec<Value> {
        FIXTURE
            .lines()
            .map(|line| serde_json::from_str(line).expect("fixture row is valid JSON"))
            .collect()
    }

    fn id(value: &str) -> InfoHash {
        value
            .parse::<InfoHash>()
            .expect("fixture primary hash is valid")
    }

    fn full_hash(value: &str) -> [u8; 32] {
        decode_hex(value)
            .try_into()
            .expect("fixture v2 hash is 32 bytes")
    }

    fn decode_hex(value: &str) -> Vec<u8> {
        fn nibble(byte: u8) -> u8 {
            match byte {
                b'0'..=b'9' => byte - b'0',
                b'a'..=b'f' => byte - b'a' + 10,
                _ => panic!("fixture hex is lowercase"),
            }
        }

        assert_eq!(value.len() % 2, 0);
        value
            .as_bytes()
            .as_chunks::<2>()
            .0
            .iter()
            .map(|pair| (nibble(pair[0]) << 4) | nibble(pair[1]))
            .collect()
    }

    fn text<'a>(value: &'a Value, key: &str) -> &'a str {
        value[key]
            .as_str()
            .unwrap_or_else(|| panic!("{key} is text"))
    }

    fn number(value: &Value, key: &str) -> u64 {
        value[key]
            .as_u64()
            .unwrap_or_else(|| panic!("{key} is unsigned"))
    }

    fn fixture_request(case: &Value, source_node_addr: SocketAddr) -> DhtPersistTorrentRequest {
        let raw = decode_hex(text(case, "rawInfoHex"));
        let info_hash = id(text(case, "requestedInfoHash"));
        let parsed = CheckedInfo::new(*info_hash.as_bytes(), &raw)
            .and_then(CheckedInfo::admit)
            .unwrap_or_else(|error| panic!("fixture metainfo must parse: {error}"));
        DhtPersistTorrentRequest {
            info_hash,
            source_node_addr,
            meta_info: Arc::new(parsed.into()),
        }
    }

    fn fixture_config(case: &Value) -> DhtTorrentPlanConfig {
        DhtTorrentPlanConfig {
            save_pieces: case["savePieces"].as_bool().expect("savePieces is bool"),
            save_files_threshold: number(case, "saveFilesThreshold"),
            file_list_write_mode: FileListWriteMode::DualWrite,
        }
    }

    fn optional_id(value: &str) -> Option<InfoHash> {
        (!value.is_empty()).then(|| id(value))
    }

    fn optional_full_hash(value: &str) -> Option<[u8; 32]> {
        (!value.is_empty()).then(|| full_hash(value))
    }

    fn strings(value: &Value) -> Vec<String> {
        value
            .as_array()
            .expect("string list is an array")
            .iter()
            .map(|item| item.as_str().expect("list member is text").to_owned())
            .collect()
    }

    fn assert_fixture_projection(row: &Value) -> DhtTorrentPersistPlan {
        let cases = row["input"]["cases"].as_array().expect("cases array");
        assert!(!cases.is_empty());
        let source_node_addr = SocketAddr::from((Ipv4Addr::new(192, 0, 2, 44), 6881));
        let requests: Vec<_> = cases
            .iter()
            .map(|case| fixture_request(case, source_node_addr))
            .collect();
        let planner = DhtTorrentPlanner::new(fixture_config(&cases[0]));
        let plan = planner.plan(&requests, &DhtResolvedExistingV2::new());
        let expected = row["expected"]["models"].as_array().expect("models array");

        assert_eq!(plan.counts.input, expected.len() as u64);
        assert_eq!(plan.counts.projected, expected.len() as u64);
        assert_eq!(plan.counts.v2_dropped, 0);
        assert_eq!(plan.counts.primary_dropped, 0);
        assert_eq!(plan.counts.projection_failed, 0);
        assert!(plan.counts.conserves());
        assert!(plan.projection_failures.is_empty());
        assert!(plan.diagnostics.is_empty());
        assert_eq!(plan.torrents.len(), expected.len());
        assert_eq!(plan.scrapes.0.len(), expected.len());
        assert_eq!(jobs_of(&plan.torrents).len(), 1);

        for (index, model) in expected.iter().enumerate() {
            let torrent = &plan.torrents[index];
            let expected_hash = id(text(model, "infoHash"));
            assert_eq!(torrent.info_hash, expected_hash);
            assert_eq!(torrent.info_hash_v1, optional_id(text(model, "infoHashV1")));
            assert_eq!(
                torrent.info_hash_v2,
                optional_full_hash(text(model, "infoHashV2"))
            );
            assert_eq!(torrent.meta_version, number(model, "metaVersion") as u16);
            assert_eq!(torrent.name, text(model, "name"));
            assert_eq!(torrent.size, number(model, "size"));
            assert_eq!(
                torrent.private,
                model["private"].as_bool().expect("private is bool")
            );
            assert_eq!(torrent.files_status.as_str(), text(model, "filesStatus"));
            let expected_count = model["filesCountValid"]
                .as_bool()
                .expect("filesCountValid is bool")
                .then(|| number(model, "filesCount") as u32);
            assert_eq!(torrent.files_count, expected_count);

            let expected_files = model["files"].as_array();
            let actual_files = &torrent.files;
            match expected_files {
                None => assert!(actual_files.is_empty()),
                Some(files) => {
                    assert_eq!(actual_files.len(), files.len());
                    for (actual, expected_file) in actual_files.iter().zip(files) {
                        assert_eq!(u64::from(actual.index), number(expected_file, "index"));
                        assert_eq!(actual.path, text(expected_file, "path"));
                        assert_eq!(actual.size, number(expected_file, "size"));
                    }
                }
            }

            let expected_decoded = model["decodedFiles"].as_array();
            match expected_decoded {
                None => assert!(torrent.files_data.is_none()),
                Some(files) => {
                    let blob = torrent.files_data.as_deref().expect("blob is present");
                    let decoded = deserialize_files(blob).expect("Rust blob decodes");
                    assert_eq!(decoded.len(), files.len());
                    for (actual, expected_file) in decoded.iter().zip(files) {
                        assert_eq!(u64::from(actual.index), number(expected_file, "index"));
                        assert_eq!(actual.path, text(expected_file, "path"));
                        assert_eq!(actual.extension, text(expected_file, "extension"));
                        assert_eq!(actual.size, number(expected_file, "size"));
                    }
                }
            }
            let expected_extensions = model["fileExtensions"]
                .as_array()
                .map(|_| strings(&model["fileExtensions"]));
            assert_eq!(torrent.file_extensions, expected_extensions);

            assert_eq!(plan.scrapes.0[index].request.info_hash, expected_hash);
            assert_eq!(
                plan.scrapes.0[index].request.source_node_addr,
                source_node_addr
            );

            let pieces = torrent.pieces.as_ref();
            if model["pieces"]["present"]
                .as_bool()
                .expect("pieces present marker")
            {
                let pieces = pieces.expect("pieces row is present");
                assert_eq!(
                    pieces.piece_length,
                    model["pieces"]["pieceLength"].as_i64().unwrap()
                );
                assert_eq!(
                    pieces.pieces,
                    decode_hex(text(&model["pieces"], "piecesHex"))
                );
            } else {
                assert!(pieces.is_none());
            }

            let summary = torrent.summary.as_ref();
            if let Some(expected_decoded) = model["decodedFiles"]
                .as_array()
                .filter(|files| !files.is_empty())
            {
                let summary = summary.expect("summary is present");
                let derived_total: u64 = expected_decoded
                    .iter()
                    .map(|file| number(file, "size"))
                    .sum();
                let derived_largest = expected_decoded
                    .iter()
                    .map(|file| number(file, "size"))
                    .max()
                    .unwrap();
                let derived_extensions: Vec<_> = expected_decoded
                    .iter()
                    .map(|file| text(file, "extension"))
                    .filter(|extension| !extension.is_empty())
                    .map(str::to_owned)
                    .collect::<BTreeSet<_>>()
                    .into_iter()
                    .collect();
                assert_eq!(u64::from(summary.file_count), expected_decoded.len() as u64);
                assert_eq!(summary.total_size, i64::try_from(derived_total).unwrap());
                assert_eq!(
                    summary.largest_file_size,
                    i64::try_from(derived_largest).unwrap()
                );
                assert_eq!(summary.extensions, derived_extensions);
                assert_eq!(
                    summary.has_video,
                    summary
                        .extensions
                        .iter()
                        .any(|extension| FileType::from_extension(extension)
                            == Some(FileType::Video))
                );
                assert_eq!(
                    summary.has_subtitle,
                    summary.extensions.iter().any(|extension| {
                        FileType::from_extension(extension) == Some(FileType::Subtitles)
                    })
                );
                assert_eq!(
                    summary.has_audio,
                    summary
                        .extensions
                        .iter()
                        .any(|extension| FileType::from_extension(extension)
                            == Some(FileType::Audio))
                );
                assert_eq!(
                    summary.compressed_bytes,
                    torrent
                        .files_data
                        .as_ref()
                        .map(|blob| u64::try_from(blob.len()).expect("usize fits u64"))
                );
                if let Some(expected_summary) =
                    model.get("summary").filter(|value| !value.is_null())
                {
                    assert_eq!(
                        u64::from(summary.file_count),
                        number(expected_summary, "fileCount")
                    );
                    assert_eq!(
                        summary.total_size,
                        expected_summary["totalSize"].as_i64().unwrap()
                    );
                    assert_eq!(
                        summary.largest_file_size,
                        expected_summary["largestFileSize"].as_i64().unwrap()
                    );
                    assert_eq!(summary.extensions, strings(&expected_summary["extensions"]));
                    assert_eq!(summary.has_video, expected_summary["hasVideo"]);
                    assert_eq!(summary.has_subtitle, expected_summary["hasSubtitle"]);
                    assert_eq!(summary.has_audio, expected_summary["hasAudio"]);
                }
            } else {
                assert!(summary.is_none());
            }
        }

        plan
    }

    fn append_bytes(output: &mut Vec<u8>, value: &[u8]) {
        output.extend_from_slice(value.len().to_string().as_bytes());
        output.push(b':');
        output.extend_from_slice(value);
    }

    fn raw_single(name: &[u8]) -> Vec<u8> {
        raw_single_fields(name, 16_384, &[0x22; 20])
    }

    fn raw_single_fields(name: &[u8], piece_length: i64, pieces: &[u8]) -> Vec<u8> {
        let mut raw = b"d6:lengthi4096e4:name".to_vec();
        append_bytes(&mut raw, name);
        raw.extend_from_slice(b"12:piece lengthi");
        raw.extend_from_slice(piece_length.to_string().as_bytes());
        raw.extend_from_slice(b"e6:pieces");
        append_bytes(&mut raw, pieces);
        raw.push(b'e');
        raw
    }

    fn raw_multi(path_component: &[u8]) -> Vec<u8> {
        let mut raw = b"d5:filesld6:lengthi1024e4:pathl".to_vec();
        append_bytes(&mut raw, path_component);
        raw.extend_from_slice(b"eee4:name9:some root12:piece lengthi16384e6:pieces20:");
        raw.extend_from_slice(&[0x33; 20]);
        raw.push(b'e');
        raw
    }

    /// A torrent of version 1 or 2, with so many files of 1 KiB in a directory. By itself, one file of
    /// version 2 would be no list.
    fn request_with_files(count: u64, is_v2: bool) -> DhtPersistTorrentRequest {
        let source = SocketAddr::from((Ipv4Addr::LOCALHOST, 6881));
        let names = (0..count).map(|n| format!("{n:06}.mkv"));
        if !is_v2 {
            let mut raw = b"d5:filesl".to_vec();
            for name in names {
                raw.extend_from_slice(b"d6:lengthi1024e4:pathl3:dir");
                append_bytes(&mut raw, name.as_bytes());
                raw.extend_from_slice(b"ee");
            }
            raw.extend_from_slice(b"e4:name9:some root12:piece lengthi16384e6:pieces20:");
            raw.extend_from_slice(&[0x33; 20]);
            raw.push(b'e');
            return request_from_raw(raw, source);
        }
        let mut raw = b"d9:file treed3:dird".to_vec();
        for name in names {
            append_bytes(&mut raw, name.as_bytes());
            raw.extend_from_slice(b"d0:d6:lengthi1024e11:pieces root32:");
            raw.extend_from_slice(&[0x11; 32]);
            raw.extend_from_slice(b"ee");
        }
        raw.extend_from_slice(b"ee12:meta versioni2e4:name9:some root12:piece lengthi16384ee");
        let info_hash: [u8; 20] = Sha256::digest(&raw)[..20].try_into().unwrap();
        DhtPersistTorrentRequest {
            info_hash: InfoHash::from_slice(&info_hash).unwrap(),
            source_node_addr: source,
            meta_info: Arc::new(
                CheckedInfo::new(info_hash, &raw)
                    .and_then(CheckedInfo::admit)
                    .expect("a torrent that may be saved")
                    .into(),
            ),
        }
    }

    fn request_from_raw(raw: Vec<u8>, source_node_addr: SocketAddr) -> DhtPersistTorrentRequest {
        let requested: [u8; 20] = Sha1::digest(&raw).into();
        let parsed = CheckedInfo::new(requested, &raw)
            .and_then(CheckedInfo::admit)
            .expect("a torrent that may be saved");
        DhtPersistTorrentRequest {
            info_hash: InfoHash::from_slice(&requested).unwrap(),
            source_node_addr,
            meta_info: Arc::new(parsed.into()),
        }
    }

    fn id_from_number(value: u64) -> InfoHash {
        let mut bytes = [0_u8; 20];
        bytes[12..].copy_from_slice(&value.to_be_bytes());
        InfoHash::from_slice(&bytes).unwrap()
    }

    #[test]
    fn defaults_public_traits_empty_lookup_and_conservation() {
        fn assert_send_sync<T: Send + Sync>() {}
        assert_send_sync::<DhtTorrentPlanner>();
        assert_send_sync::<DhtTorrentPersistPlan>();
        assert_send_sync::<DhtTorrentWrite>();

        let planner = DhtTorrentPlanner::default();
        assert_eq!(
            planner.config(),
            DhtTorrentPlanConfig {
                save_pieces: false,
                save_files_threshold: 100,
                file_list_write_mode: FileListWriteMode::DualWrite,
            }
        );
        assert_eq!(DHT_TORRENT_CLASSIFIER_BATCH_LIMIT, 100);
        assert_eq!(DHT_TORRENT_CLASSIFIER_DELAY, Duration::from_secs(60));
        assert_eq!(DHT_TORRENT_SOURCE, "dht");
        assert!(planner.v2_lookup_keys(&[]).is_empty());

        let plan = planner.plan(&[], &DhtResolvedExistingV2::new());
        assert_eq!(plan.counts, DhtTorrentPlanCounts::default());
        assert!(plan.counts.conserves());
        assert!(plan.torrents.is_empty());
        assert!(jobs_of(&plan.torrents).is_empty());
        assert!(plan.scrapes.0.is_empty());
        assert!(plan.projection_failures.is_empty());
        assert!(plan.diagnostics.is_empty());
    }

    #[test]
    fn fixture_rows_two_through_four_project_exact_models() {
        let rows = fixture_rows();
        for row in &rows[1..4] {
            assert_fixture_projection(row);
        }

        let cases = rows[3]["input"]["cases"].as_array().unwrap();
        let requests: Vec<_> = cases
            .iter()
            .map(|case| fixture_request(case, "[fe80::1%7]:6881".parse().unwrap()))
            .collect();
        let planner = DhtTorrentPlanner::default();
        let keys = planner.v2_lookup_keys(&[
            requests[1].clone(),
            requests[0].clone(),
            requests[1].clone(),
        ]);
        assert_eq!(keys.len(), 2);
        assert!(keys.windows(2).all(|pair| pair[0] < pair[1]));

        assert_eq!(requests[0].meta_info.info().files().count(), 1);
    }

    #[test]
    fn fixture_row_five_v2_filter_cases_are_exact_and_stable() {
        let rows = fixture_rows();
        let row = &rows[4];
        let cases = row["input"]["dedupCases"].as_array().unwrap();
        let expected = row["expected"]["dedupCases"].as_array().unwrap();
        for (case, expected) in cases.iter().zip(expected) {
            let existing: DhtResolvedExistingV2 = case["existing"]
                .as_array()
                .unwrap()
                .iter()
                .map(|item| {
                    (
                        full_hash(text(item, "infoHashV2")),
                        id(text(item, "primaryInfoHash")),
                    )
                })
                .collect();
            let mut batch = Batch::empty();
            let mut kept = Vec::new();
            let mut dropped = 0_u64;
            for item in case["items"].as_array().unwrap() {
                let primary = id(text(item, "primaryInfoHash"));
                let v2 = text(item, "infoHashV2");
                let v2 = (!v2.is_empty()).then(|| full_hash(v2));
                let verdict = batch.find(&Found {
                    name: *primary.as_bytes(),
                    v1: Some(*primary.as_bytes()),
                    v2,
                    stored: v2.and_then(|v2| existing.get(&v2)).map(|it| *it.as_bytes()),
                });
                if verdict == Verdict::HasAnotherName {
                    dropped += 1;
                } else {
                    kept.push(primary);
                }
            }
            let expected_kept: Vec<_> = expected["keptPrimaryInfoHashes"]
                .as_array()
                .unwrap()
                .iter()
                .map(|value| id(value.as_str().unwrap()))
                .collect();
            assert_eq!(kept, expected_kept, "{}", text(case, "label"));
            assert_eq!(dropped, number(expected, "dropped"));
        }
    }

    #[test]
    fn failed_first_is_reserved_scraped_and_suppresses_later_primary() {
        let source = SocketAddr::V6(SocketAddrV6::new(Ipv6Addr::LOCALHOST, 6881, 19, 7));
        let mut request = request_from_raw(raw_single(b"some name"), source);
        request.info_hash = InfoHash::ZERO;
        let plan = DhtTorrentPlanner::default()
            .plan(&[request.clone(), request], &DhtResolvedExistingV2::new());

        assert_eq!(
            plan.counts,
            DhtTorrentPlanCounts {
                input: 2,
                primary_dropped: 1,
                projection_failed: 1,
                ..DhtTorrentPlanCounts::default()
            }
        );
        assert!(plan.counts.conserves());
        assert_eq!(plan.scrapes.0.len(), 1);
        assert_eq!(plan.scrapes.0[0].request.source_node_addr, source);
        let failure = DhtTorrentProjectionFailure {
            input_index: 0,
            info_hash: InfoHash::ZERO,
            reason: DhtTorrentProjectionFailureReason::WrongMetadata,
        };
        assert_eq!(plan.projection_failures, [failure]);
        assert!(plan.torrents.is_empty());
    }

    /// Two orders of the same finds give the same counts, but a different last job.
    #[test]
    fn the_first_metadata_for_a_name_decides_the_last_classifier_job() {
        let planner = DhtTorrentPlanner::default();
        let source = SocketAddr::from((Ipv4Addr::LOCALHOST, 6881));
        let prefix: Vec<_> = (0..100)
            .map(|n| request_from_raw(raw_single(format!("worker-v1-{n}.bin").as_bytes()), source))
            .collect();
        let [a, b, mut wrong_a, mut wrong_b] = [2_u16, 3, 4, 5].map(|count| {
            let mut request = request_with_files(u64::from(count), true);
            request.source_node_addr.set_port(8000 + count);
            request
        });
        wrong_a.info_hash = a.info_hash;
        wrong_b.info_hash = b.info_hash;

        let mut keys = [&a, &b].map(|r| r.meta_info.info_hash_v2().unwrap());
        keys.sort_unstable();
        let first: Vec<_> = prefix.iter().map(|r| r.info_hash.to_string()).collect();
        for (tail, kept, failed, input_index) in [
            ([&a, &wrong_a, &wrong_b, &b], &a, &wrong_b, 102),
            ([&wrong_a, &b, &wrong_b, &a], &b, &wrong_a, 100),
        ] {
            let mut requests = prefix.clone();
            requests.extend(tail.into_iter().cloned());
            assert_eq!(
                planner.v2_lookup_keys(&requests),
                keys,
                "ask only for matching metadata"
            );
            let plan = planner.plan(&requests, &BTreeMap::new());
            assert_eq!(
                plan.counts,
                DhtTorrentPlanCounts {
                    input: 104,
                    primary_dropped: 2,
                    projected: 101,
                    projection_failed: 1,
                    v2_dropped: 0,
                },
                "a later request cannot replace the first"
            );
            assert_eq!(
                plan.projection_failures,
                [DhtTorrentProjectionFailure {
                    input_index,
                    info_hash: failed.info_hash,
                    reason: DhtTorrentProjectionFailureReason::WrongMetadata,
                }],
                "the failure names the original input"
            );
            assert_eq!(plan.torrents.len(), 101);
            let last = &plan.torrents[100];
            assert_eq!(last.info_hash, kept.info_hash);
            assert_eq!(last.size, kept.meta_info.size());
            assert_eq!(
                last.info_hash_v2,
                kept.meta_info.info_hash_v2(),
                "the metadata belongs to the planned name"
            );
            assert_eq!(plan.scrapes.0.len(), 102);
            for request in [kept, failed] {
                let scrape = plan
                    .scrapes
                    .0
                    .iter()
                    .find(|s| s.request.info_hash == request.info_hash)
                    .unwrap();
                assert_eq!(
                    scrape.request.source_node_addr, request.source_node_addr,
                    "the first supplier keeps the scrape"
                );
                assert_eq!(scrape.is_planned, request.info_hash == kept.info_hash);
            }
            let jobs = jobs_of(&plan.torrents);
            assert_eq!(jobs.len(), 2, "the last classifier job is required");
            assert_eq!(hashes_of(&jobs[0]), first);
            assert_eq!(
                hashes_of(&jobs[1]),
                [kept.info_hash.to_string()],
                "only the planned name is in the last job"
            );
        }
    }

    #[test]
    fn fixture_row_six_classifier_groups_and_jobs_are_exact() {
        let rows = fixture_rows();
        let expected = &rows[5]["expected"]["classifier"];
        let torrents: Vec<_> = (1..=101)
            .map(|number| torrent(id_from_number(number)))
            .collect();
        let jobs = jobs_of(&torrents);
        assert_eq!(jobs.len(), 2);
        let groups = expected["classifierGroups"].as_array().unwrap();
        for (job, group) in jobs.iter().zip(groups) {
            assert_eq!(hashes_of(job), strings(group));
        }

        for (actual, expected) in jobs.iter().zip(expected["queueJobs"].as_array().unwrap()) {
            assert_eq!(actual.queue, text(expected, "queue"));
            assert_eq!(actual.payload, text(expected, "payload"));
            assert_eq!(actual.fingerprint, text(expected, "fingerprint"));
            assert_eq!(actual.status, QueueJobStatus::Pending);
            assert_eq!(actual.status.as_str(), text(expected, "status"));
            assert_eq!(
                u64::from(actual.max_retries),
                number(expected, "maxRetries")
            );
            assert_eq!(
                i64::from(actual.priority),
                expected["priority"].as_i64().unwrap()
            );
            assert_eq!(actual.archival_duration, DEFAULT_ARCHIVAL_DURATION);
            assert_eq!(
                actual.archival_duration.as_nanos(),
                u128::from(number(expected, "archivalDurationNanoseconds"))
            );
            assert_eq!(
                actual.delay.as_millis(),
                u128::from(number(expected, "delayMillis"))
            );
        }
    }

    #[test]
    fn blob_failure_keeps_relational_projection_consistent_jsonb_and_classifier() {
        let rows = fixture_rows();
        let case = &rows[2]["input"]["cases"][0];
        let request = fixture_request(case, "127.0.0.1:6881".parse().unwrap());
        let mut encoder = |_files: &[BlobFile]| Err("scripted encoder failure".to_owned());
        let plan = plan_with(
            &[request],
            &DhtResolvedExistingV2::new(),
            fixture_config(case),
            &mut encoder,
        );

        assert_eq!(plan.torrents.len(), 1);
        let torrent = &plan.torrents[0];
        assert_eq!(torrent.files.len(), 3);
        assert!(torrent.pieces.is_some());
        assert!(torrent.files_data.is_none());
        let summary = torrent.summary.as_ref().unwrap();
        assert_eq!(summary.compressed_bytes, None);
        // Critical #800 invariant: DualWrite fallback must keep torrents.file_extensions
        // identical to summary.extensions and legacy torrent_files extensions so JSONB
        // and fallback readers agree 100%.
        assert_eq!(torrent.file_extensions, Some(summary.extensions.clone()));
        assert!(!summary.extensions.is_empty());
        assert_eq!(jobs_of(&plan.torrents).len(), 1);
        assert_eq!(plan.counts.projected, 1);
        assert!(matches!(
            &plan.diagnostics[..],
            [DhtTorrentPlanDiagnostic::BlobEncodingFailed { error, .. }]
                if error == "scripted encoder failure"
        ));
    }

    #[test]
    fn blob_only_encoder_failure_refuses_atomically_and_preserves_unaffected_siblings() {
        let source = SocketAddr::from((Ipv4Addr::LOCALHOST, 6881));
        let failing = request_from_raw(raw_multi(b"broken.mkv"), source);
        let healthy = request_from_raw(raw_multi(b"healthy.srt"), source);
        let single = request_from_raw(raw_single(b"single.mp4"), source);
        let config = DhtTorrentPlanConfig {
            file_list_write_mode: FileListWriteMode::BlobOnly,
            ..DhtTorrentPlanConfig::default()
        };
        let mut encoder = |files: &[BlobFile]| {
            if files.iter().any(|file| file.path.contains("broken")) {
                Err("scripted blob-only failure".to_owned())
            } else {
                serialize_files(files).map_err(|error| error.to_string())
            }
        };

        let plan = plan_with(
            &[failing.clone(), healthy.clone(), single.clone()],
            &DhtResolvedExistingV2::new(),
            config,
            &mut encoder,
        );

        assert!(plan.counts.conserves());
        assert_eq!(plan.counts.input, 3);
        assert_eq!(plan.counts.projected, 2);
        assert_eq!(plan.counts.projection_failed, 1);
        assert_eq!(
            plan.projection_failures,
            [DhtTorrentProjectionFailure {
                input_index: 0,
                info_hash: failing.info_hash,
                reason: DhtTorrentProjectionFailureReason::BlobEncodingFailed,
            }]
        );
        assert_eq!(plan.diagnostics.len(), 1);

        // Only healthy multi-file and single-file torrents are planned and scraped.
        assert_eq!(plan.torrents.len(), 2);
        assert_eq!(plan.torrents[0].info_hash, healthy.info_hash);
        assert!(
            plan.torrents[0].files.is_empty(),
            "BlobOnly never populates legacy torrent_files rows"
        );
        let blob = plan.torrents[0]
            .files_data
            .as_deref()
            .expect("durable blob");
        assert_eq!(
            plan.torrents[0].summary.as_ref().unwrap().compressed_bytes,
            Some(blob.len() as u64)
        );
        assert_eq!(
            plan.torrents[0].file_extensions,
            Some(vec!["srt".to_owned()])
        );
        assert_eq!(plan.torrents[1].info_hash, single.info_hash);
        assert!(plan.torrents[1].files_data.is_none());
        assert!(plan.torrents[1].file_extensions.is_none());

        assert_eq!(plan.scrapes.0.len(), 2);
        assert!(plan
            .scrapes
            .0
            .iter()
            .all(|scrape| scrape.request.info_hash != failing.info_hash));
        let jobs = jobs_of(&plan.torrents);
        assert_eq!(jobs.len(), 1);
        assert_eq!(
            hashes_of(&jobs[0]),
            [healthy.info_hash.to_string(), single.info_hash.to_string()]
        );
    }

    #[test]
    fn successful_extensionless_blob_preserves_nonnil_empty_extensions() {
        let request = request_from_raw(
            raw_multi(b"README"),
            SocketAddr::from((Ipv4Addr::LOCALHOST, 6881)),
        );
        let plan = DhtTorrentPlanner::default().plan(&[request], &BTreeMap::new());
        let torrent = &plan.torrents[0];
        assert_eq!(torrent.files.len(), 1);
        assert!(torrent.files_data.is_some());
        assert_eq!(torrent.file_extensions, Some(Vec::new()));
        let summary = torrent.summary.as_ref().unwrap();
        assert!(summary.extensions.is_empty());
    }

    #[test]
    fn identity_invalid_v2_does_not_poison_later_valid_primary() {
        let rows = fixture_rows();
        let case = &rows[3]["input"]["cases"][0];
        let source = "[fe80::1%7]:6881".parse().unwrap();
        let valid = fixture_request(case, source);
        let mut invalid = valid.clone();
        let another_hash = id("0101010101010101010101010101010101010101");
        invalid.info_hash = another_hash;

        let planner = DhtTorrentPlanner::default();
        assert!(planner
            .v2_lookup_keys(std::slice::from_ref(&invalid))
            .is_empty());
        assert_eq!(
            planner.v2_lookup_keys(&[invalid.clone(), valid.clone()]),
            vec![valid.meta_info.info_hash_v2().unwrap()]
        );

        let plan = planner.plan(&[invalid, valid.clone()], &BTreeMap::new());
        assert_eq!(
            plan.counts,
            DhtTorrentPlanCounts {
                input: 2,
                projected: 1,
                projection_failed: 1,
                ..DhtTorrentPlanCounts::default()
            }
        );
        assert!(plan.counts.conserves());
        assert_eq!(plan.counts.v2_dropped, 0);
        let failure = DhtTorrentProjectionFailure {
            input_index: 0,
            info_hash: another_hash,
            reason: DhtTorrentProjectionFailureReason::WrongMetadata,
        };
        assert_eq!(plan.projection_failures, [failure]);
        assert_eq!(plan.torrents.len(), 1);
        assert_eq!(plan.torrents[0].info_hash, valid.info_hash);
        assert_eq!(plan.scrapes.0.len(), 2);
        assert_eq!(plan.scrapes.0[0].request.source_node_addr, source);
        assert_eq!(plan.scrapes.0[1].request.source_node_addr, source);
    }

    fn torrent(info_hash: InfoHash) -> DhtTorrentWrite {
        DhtTorrentWrite {
            info_hash,
            info_hash_v1: Some(info_hash),
            info_hash_v2: None,
            meta_version: 1,
            name: String::new(),
            size: 0,
            private: false,
            files_status: FilesStatus::Single,
            files_count: None,
            files_data: None,
            file_extensions: None,
            files: vec![],
            summary: None,
            pieces: None,
        }
    }

    fn jobs_of(torrents: &[DhtTorrentWrite]) -> Vec<QueueJob> {
        classifier_jobs(&torrents.iter().collect::<Vec<_>>()).unwrap()
    }

    /// The hashes that a job reads, as text.
    fn hashes_of(job: &QueueJob) -> Vec<String> {
        let payload: Value = serde_json::from_str(&job.payload).unwrap();
        strings(&payload["InfoHashes"])
    }

    #[test]
    fn each_torrent_is_in_one_job_and_they_keep_their_order() {
        for count in [0, 1, 99, 100, 101, 205] {
            let torrents: Vec<_> = (0..count).map(id_from_number).map(torrent).collect();
            let hashes = |torrents: &[DhtTorrentWrite]| -> Vec<_> {
                let hashes = torrents.iter().map(|torrent| torrent.info_hash);
                hashes.map(|hash| hash.to_string()).collect()
            };
            let read = |torrents: &[DhtTorrentWrite]| -> Vec<_> {
                let jobs = jobs_of(torrents);
                jobs.iter().flat_map(hashes_of).collect()
            };
            assert_eq!(read(&torrents), hashes(&torrents), "{count}");
        }
    }

    #[test]
    fn zero_threshold_accepts_multi_file_projection_without_retained_rows() {
        let request = request_from_raw(
            raw_multi(b"retained-at-positive-threshold.mkv"),
            SocketAddr::from((Ipv4Addr::LOCALHOST, 6881)),
        );
        let config = DhtTorrentPlanConfig {
            save_files_threshold: 0,
            ..DhtTorrentPlanConfig::default()
        };
        let plan = DhtTorrentPlanner::new(config).plan(&[request], &BTreeMap::new());

        assert_eq!(plan.counts.projected, 1);
        assert!(plan.counts.conserves());
        assert_eq!(plan.torrents.len(), 1);
        let torrent = &plan.torrents[0];
        assert_eq!(torrent.files_status, FilesStatus::OverThreshold);
        assert_eq!(torrent.files_count, Some(1));
        assert!(torrent.files.is_empty());
        assert!(torrent.summary.is_none());
        assert!(torrent.files_data.is_none());
        assert!(torrent.file_extensions.is_none());
    }

    /// Over the limit, a torrent has no list of files, and not the first part of one. The rest is as for any
    /// other.
    #[test]
    fn a_list_of_files_is_saved_whole_or_not_at_all() {
        let of_each = |is_v2| (0..=12).map(move |limit| (is_v2, limit));
        for (is_v2, limit) in of_each(false).chain(of_each(true)) {
            let planner = DhtTorrentPlanner::new(DhtTorrentPlanConfig {
                save_files_threshold: limit,
                ..DhtTorrentPlanConfig::default()
            });
            let below = limit.saturating_sub(1).max(1);
            for count in [below, limit.max(1), limit + 1, limit + 2, 10 * limit + 100] {
                let case = format!("{count} files, limit {limit}, v2 {is_v2}");
                let plan = planner.plan(&[request_with_files(count, is_v2)], &BTreeMap::new());
                let [torrent] = &plan.torrents[..] else {
                    panic!("{case}: {:?}", plan.projection_failures);
                };
                assert_eq!(
                    (torrent.name.as_str(), torrent.size),
                    ("some root", 1_024 * count),
                    "{case}"
                );
                assert_eq!(torrent.files_count.map(u64::from), Some(count), "{case}");
                assert_eq!(plan.scrapes.0.len(), 1, "{case}");

                let is_over = count > limit;
                let status = match is_over {
                    true => FilesStatus::OverThreshold,
                    false => FilesStatus::Multi,
                };
                assert_eq!(torrent.files_status, status, "{case}");
                let list: Vec<_> = (0..if is_over { 0 } else { count })
                    .map(|n| format!("dir/{n:06}.mkv"))
                    .collect();
                let files = torrent.files.iter().map(|file| file.path.clone());
                let files: Vec<_> = files.collect();
                assert_eq!(files, list, "{case}");
                let data = torrent.files_data.as_deref().map(|data| {
                    let files = deserialize_files(data).expect("the list unpacks");
                    files.into_iter().map(|file| file.path).collect::<Vec<_>>()
                });
                assert_eq!(data, (!is_over).then_some(list), "{case}");
                let extensions = (!is_over).then(|| vec!["mkv".to_owned()]);
                assert_eq!(torrent.file_extensions, extensions, "{case}");
                let counted = torrent.summary.as_ref().map(|it| u64::from(it.file_count));
                assert_eq!(counted, (!is_over).then_some(count), "{case}");
            }
        }
    }

    #[test]
    fn save_pieces_keeps_empty_bytes_and_any_piece_length() {
        let source = SocketAddr::from((Ipv4Addr::LOCALHOST, 6881));
        let config = DhtTorrentPlanConfig {
            save_pieces: true,
            ..DhtTorrentPlanConfig::default()
        };
        let empty = request_from_raw(raw_single_fields(b"empty-pieces", 0, &[]), source);
        let plan = DhtTorrentPlanner::new(config).plan(&[empty], &BTreeMap::new());
        assert_eq!(plan.counts.projected, 1);
        let pieces = plan.torrents[0].pieces.as_ref().unwrap();
        assert_eq!(pieces.piece_length, 0);
        assert!(pieces.pieces.is_empty());

        let negative =
            request_from_raw(raw_single_fields(b"negative-piece-length", -1, &[]), source);
        let plan =
            DhtTorrentPlanner::default().plan(std::slice::from_ref(&negative), &BTreeMap::new());
        assert_eq!(plan.counts.projected, 1);
        assert!(plan.torrents[0].pieces.is_none());

        let plan = DhtTorrentPlanner::new(config).plan(&[negative], &BTreeMap::new());
        assert_eq!(plan.counts.projected, 1);
        assert_eq!(plan.torrents[0].pieces.as_ref().unwrap().piece_length, -1);
    }
}
