//! Bounded L3-candidate plus L1 exact-refine orchestration.
//!
//! The composer is a decorator: when the index fails, or its candidates can't be
//! read, it declines, so that the caller can let PostgreSQL search. Once it reads
//! candidates, the time limit and the memory caps end the reading, and the answer
//! has what was read and names what is missing. If nothing was read in time, or
//! there was no turn to read, that is an error and not an empty answer: a second
//! search in PostgreSQL would only add to the load.

use std::cmp::Ordering;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::future::Future;
use std::sync::Arc;

use bitmagnet_model::{BlobError, BlobFile, InfoHash, Torrent};
use bitmagnet_proto::v1::{PathCandidatesRequest, SortBy, SuggestRequest};
use bitmagnet_search_query::one_row_for_each_torrent;
use tokio::sync::{Semaphore, SemaphorePermit};
use tokio::time::{timeout_at, Instant};

use crate::answer::{Missing, PathAnswer, Reason, Trust};
use crate::api::SearchServe;
use crate::candidates::{CandidateSource, HealthGate};
use crate::config::{ComposerConfig, DEFAULT_MAX_CANDIDATES, DEFAULT_MAX_DECODE_CANDIDATES};
use crate::filters::{FileOrder, FileOrderBy, FilePage, FileRow, Filters, PathGroup, PathGroups};
use crate::metrics::{PathsearchMetrics, PathsearchPhase, RouteResult};
use crate::pg::{
    empty_result, Aggregations, HydrateOptions, PgSearchBackend, QueryOptions, RefineMetadata,
    SearchRequest, SearchResult, SearchResultItem,
};
use crate::refine::{
    file_extension, files_for_refine_bounded, match_file, paginate, torrent_token_match,
    BoundedRefineFiles, RefinePredicate,
};

// Tiny candidate chunks are cheaper as one bounded SQL statement. Splitting a
// two-ID chunk into concurrent singletons doubles statement/pool overhead while
// providing little blob-transfer overlap. Larger chunks retain the two-half
// overlap that benefits real multi-blob hydration.
const MIN_PARALLEL_HYDRATE_IDS: usize = 4;

/// L3 path candidate composer backed by Lane-S PostgreSQL hydration.
///
/// [`PgSearchBackend`] is the real Lane-S adapter seam. Candidate shaping
/// preserves structured query controls while removing inherited pagination.
/// The file-count limits are conservative contract bounds, not allocator
/// acceptance evidence; Rust heap sizing under production-shaped blobs remains
/// a required load-measurement gate.
pub struct Composer {
    candidates: Arc<dyn CandidateSource>,
    pg: Arc<dyn PgSearchBackend>,
    config: ComposerConfig,
    health: Option<HealthGate>,
    refine_slots: Arc<Semaphore>,
    metrics: Option<Arc<PathsearchMetrics>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RefineCap {
    None,
    OversizedCandidate,
    RetainedFiles,
    DecodedBytes,
    RetainedBytes,
    Deadline,
}

impl RefineCap {
    /// What an answer lacks because of this cap.
    fn missing(self) -> Option<Missing> {
        match self {
            Self::None => None,
            Self::OversizedCandidate => Some(Missing::LargeTorrents),
            Self::RetainedFiles | Self::DecodedBytes | Self::RetainedBytes => Some(Missing::Memory),
            Self::Deadline => Some(Missing::Time),
        }
    }
}

/// `work`, or [`Error::TimedOut`](crate::Error::TimedOut) at `deadline`.
async fn within<T>(
    deadline: Instant,
    work: impl Future<Output = crate::Result<T>>,
) -> crate::Result<T> {
    timeout_at(deadline, work)
        .await
        .unwrap_or(Err(crate::Error::TimedOut))
}

/// Why the route ends without an answer of its own: PostgreSQL searches, or the search fails.
enum Refused {
    Unsuited,
    Declined(Reason),
    Failed(crate::Error),
}

impl Refused {
    fn answer<T>(self) -> crate::Result<PathAnswer<T>> {
        match self {
            Self::Unsuited => Ok(PathAnswer::Unsuited),
            Self::Declined(reason) => Ok(PathAnswer::Declined(reason)),
            Self::Failed(error) => Err(error),
        }
    }
}

/// Files that match, in the order of the candidates.
#[derive(Default)]
struct Matching {
    files: Vec<MatchingFile>,
    /// The index named more torrents than were read.
    more_match: bool,
    missing: BTreeSet<Missing>,
}

struct RefineAccum<'a> {
    refined: &'a mut Vec<SearchResultItem>,
    retained_files: &'a mut u64,
    retained_bytes: &'a mut u64,
    chunk_decoded_bytes: &'a mut u64,
    missing: &'a mut BTreeSet<Missing>,
}

/// One exact-matching file retained by the shared C4 visitor.
///
/// The hydrated item is shared across all of its matching files while the
/// composer sorts or groups them. The raw blob and full decoded file list are
/// deliberately not retained here: the file row itself is the public file
/// payload, and the request-wide retained-file budget therefore bounds the
/// live C4 result set independently of matches per torrent.
struct MatchingFile {
    file: BlobFile,
    extension: String,
    torrent_content: Arc<SearchResultItem>,
}

struct TypeaheadBucket {
    text: String,
    first_seen: usize,
    torrents: HashSet<InfoHash>,
}

impl Composer {
    /// Creates a bounded composer. A missing health gate preserves the Go
    /// contract that trusts an empty L3 result; a wired false gate fails closed.
    #[must_use]
    pub fn new(
        candidates: Arc<dyn CandidateSource>,
        pg: Arc<dyn PgSearchBackend>,
        config: ComposerConfig,
        health: Option<HealthGate>,
    ) -> Self {
        let max_concurrent_refines = config
            .resolved_max_concurrent_refines()
            .clamp(1, Semaphore::MAX_PERMITS);
        Self {
            candidates,
            pg,
            config: config.normalized(),
            health,
            refine_slots: Arc::new(Semaphore::new(max_concurrent_refines)),
            metrics: None,
        }
    }

    /// Attaches the canonical C6 composer metrics facade.
    ///
    /// The constructor remains usable without metrics for focused tests and
    /// disabled composition roots. Production should pass the value returned by
    /// [`PathsearchMetrics::register`].
    #[must_use]
    pub fn with_metrics(mut self, metrics: Arc<PathsearchMetrics>) -> Self {
        self.metrics = Some(metrics);
        self
    }

    fn inc_route(&self, result: RouteResult) {
        if let Some(metrics) = &self.metrics {
            metrics.inc_route(result);
        }
    }

    fn phase_timer(&self, phase: PathsearchPhase) -> Option<prometheus::HistogramTimer> {
        self.metrics
            .as_ref()
            .map(|metrics| metrics.start_phase_timer(phase))
    }

    fn record_refine_cap(&self, cap: RefineCap) {
        let Some(metrics) = &self.metrics else {
            return;
        };
        match cap {
            RefineCap::RetainedFiles | RefineCap::DecodedBytes | RefineCap::RetainedBytes => {
                metrics.inc_refine_retained_capped();
            }
            RefineCap::Deadline => metrics.inc_refine_deadline_capped(),
            RefineCap::None | RefineCap::OversizedCandidate => {}
        }
    }

    fn bounded_files_for_refine(
        &self,
        torrent: &Torrent,
        chunk_decoded_bytes: &mut u64,
    ) -> Result<Option<BoundedRefineFiles>, RefineCap> {
        let remaining = self
            .config
            .refine_decoded_byte_budget
            .saturating_sub(*chunk_decoded_bytes);
        if remaining == 0 {
            return Err(RefineCap::DecodedBytes);
        }
        // MessagePack contains every decoded path/extension byte, so capping
        // raw output at half of the remaining allocation budget guarantees
        // raw + owned strings fit before the post-decode accounting check.
        let max_decompressed_bytes = self.config.max_refine_decompressed_bytes.min(remaining / 2);
        let max_decompressed_bytes = usize::try_from(max_decompressed_bytes).unwrap_or(usize::MAX);
        let max_owned_string_bytes = self.config.max_refine_decompressed_bytes.min(remaining);
        let max_owned_string_bytes = usize::try_from(max_owned_string_bytes).unwrap_or(usize::MAX);
        let max_files = usize::try_from(self.effective_file_cap()).unwrap_or(usize::MAX);

        match files_for_refine_bounded(
            torrent,
            max_decompressed_bytes,
            max_owned_string_bytes,
            max_files,
        ) {
            Ok(Some(decoded)) => {
                let decompressed_bytes =
                    u64::try_from(decoded.decompressed_bytes).unwrap_or(u64::MAX);
                let owned_string_bytes =
                    u64::try_from(decoded.owned_string_bytes).unwrap_or(u64::MAX);
                let decoded_allocation_bytes =
                    decompressed_bytes.saturating_add(owned_string_bytes);
                if owned_string_bytes > self.config.max_refine_decompressed_bytes
                    || chunk_decoded_bytes.saturating_add(decoded_allocation_bytes)
                        > self.config.refine_decoded_byte_budget
                {
                    tracing::warn!(
                        decompressed_bytes,
                        owned_string_bytes,
                        "pathsearch candidate reached the decoded allocation budget"
                    );
                    return Err(RefineCap::DecodedBytes);
                }
                *chunk_decoded_bytes = chunk_decoded_bytes.saturating_add(decoded_allocation_bytes);
                Ok(Some(decoded))
            }
            Ok(None) => Ok(None),
            Err(error @ BlobError::FileCountLimitExceeded { .. }) => {
                if let Some(metrics) = &self.metrics {
                    metrics.inc_refine_declined_oversized();
                }
                tracing::warn!(%error, "pathsearch candidate exceeded the decoded file-count ceiling");
                Err(RefineCap::OversizedCandidate)
            }
            Err(
                error @ (BlobError::DecompressedLimitExceeded { .. }
                | BlobError::OwnedStringLimitExceeded { .. }),
            ) => {
                tracing::warn!(%error, "pathsearch candidate reached a bounded decode ceiling");
                Err(RefineCap::DecodedBytes)
            }
            Err(error) => {
                tracing::warn!(%error, "pathsearch candidate blob decode failed");
                Err(RefineCap::None)
            }
        }
    }

    /// Whether the text is long enough for the index.
    fn eligible(&self, query: &str) -> bool {
        query.trim().len() >= usize::try_from(self.config.min_query_length).unwrap_or(usize::MAX)
    }

    fn trust(&self) -> Trust {
        self.health.as_ref().map_or(Trust::Trusted, |gate| gate())
    }

    /// Counts why there is no answer from here.
    fn declines(&self, route: RouteResult, reason: Reason) -> Refused {
        self.inc_route(route);
        Refused::Declined(reason)
    }

    /// Counts a search that ends with an error.
    fn fails(&self, error: crate::Error) -> Refused {
        self.inc_route(RouteResult::Error);
        Refused::Failed(error)
    }

    /// Whether this search may ask the index at all.
    fn admit(&self, filters: &Filters, predicate: &RefinePredicate) -> Result<(), Refused> {
        if predicate.is_empty_substr() || !self.eligible(&filters.query) {
            self.inc_route(RouteResult::Ineligible);
            return Err(Refused::Unsuited);
        }
        match self.trust().declined() {
            Some(reason) => Err(self.declines(RouteResult::Fallback, reason)),
            None => Ok(()),
        }
    }

    fn empty_estimate() -> SearchResult {
        let mut result = empty_result();
        result.total_count_is_estimate = true;
        result
    }

    // Effective hard decode ceiling (0/unset → DEFAULT_MAX_CANDIDATES): the most
    // candidates the route will ever decode for one request. Deep pagination cannot
    // serve past it, so `has_next_page` uses it as the honesty ceiling. Mirrors Go
    // `maxCandidatesCap`.
    fn max_candidates_cap(&self) -> u32 {
        if self.config.max_candidates == 0 {
            DEFAULT_MAX_CANDIDATES
        } else {
            self.config.max_candidates
        }
    }

    // Effective shallow-page decode ceiling (0/unset → DEFAULT_MAX_DECODE_CANDIDATES).
    // Also bounds the id set fed to the facet aggregation (`facet_ids`). Mirrors Go
    // `decodeLatencyCap`.
    fn decode_latency_cap(&self) -> u32 {
        if self.config.max_decode_candidates == 0 {
            DEFAULT_MAX_DECODE_CANDIDATES
        } else {
            self.config.max_decode_candidates
        }
    }

    // Decode budget = (offset+limit) * oversample, capped for latency/memory (F5).
    // The latency floor (`max_decode_candidates`) applies ONLY to SHALLOW pages
    // whose window fits within it — today's ~200-decode fast first page. A DEEP page
    // (need > max_decode) LIFTS that floor so the window can grow to REACH the
    // requested offset (otherwise a deep page is served empty), bounded above by the
    // hard memory ceiling `max_candidates`. Exact facet-count parity is NO LONGER
    // held by this clamp; it is held by bounding the facet-aggregation input to the
    // shallow ceiling in `facet_ids`, so this budget can grow without flipping Go's
    // `budgeted_count` to an estimate. Mirrors Go `candidateBudget`.
    fn candidate_budget(&self, limit: u32, offset: u32) -> u32 {
        let need = u64::from(offset).saturating_add(u64::from(limit)).max(1);
        let max_cands = u64::from(self.max_candidates_cap());
        let max_decode = u64::from(self.decode_latency_cap());
        let mut budget = need
            .saturating_mul(u64::from(self.config.oversample_factor))
            .min(max_cands);
        if need <= max_decode && budget > max_decode {
            budget = max_decode;
        }
        budget.try_into().unwrap_or(u32::MAX)
    }

    /// How many torrents a search for files reads, whatever page it wants.
    ///
    /// Files are put in order after they were read. With more torrents for a later page, as Go has it,
    /// each page would come from another list: some files would be on two pages, and some on none.
    fn files_budget(&self) -> u32 {
        self.decode_latency_cap().min(self.max_candidates_cap())
    }

    // Bounds the refined id set fed to the decode-free facet aggregation to the
    // shallow decode ceiling. Deep pagination lets `refined` grow toward
    // `max_candidates`, but Go's facet path costs an EXPLAIN over an IN(refined)
    // list whose planner cost crosses the fixed aggregation budget (5000) once the
    // list is large — flipping Go counts to planner ESTIMATES while the Rust grouped
    // path stays exact, diverging the shadow gate. Capping the facet input here
    // keeps facet cost (and the exact counts) identical to before deep pagination
    // existed, so Go and Rust stay byte-identical. Mirrors Go `facetIDs`. (F5)
    fn facet_ids(&self, refined: &[SearchResultItem]) -> Vec<InfoHash> {
        let cap = self.decode_latency_cap() as usize;
        refined
            .iter()
            .take(cap)
            .map(|item| item.info_hash)
            .collect()
    }

    fn effective_file_cap(&self) -> u32 {
        self.config
            .max_refine_files
            .min(self.config.refine_file_budget)
            .min(self.config.retained_file_budget)
    }

    fn route_deadline(&self, now: Instant) -> Instant {
        now.checked_add(self.config.route_timeout)
            .unwrap_or_else(|| {
                tracing::warn!(
                    ?self.config.route_timeout,
                    "pathsearch route timeout exceeds Instant range; using immediate safe deadline"
                );
                now
            })
    }

    fn slot_deadline(&self, now: Instant, route_deadline: Instant) -> Instant {
        self.config
            .slot_wait
            .and_then(|wait| now.checked_add(wait))
            .map_or(route_deadline, |deadline| route_deadline.min(deadline))
    }

    async fn candidate_ids(
        &self,
        filters: &Filters,
        budget: u32,
        sorts: Vec<SortBy>,
        deadline: Instant,
    ) -> Result<(Vec<InfoHash>, u64), Refused> {
        let request = PathCandidatesRequest {
            query: filters.query.clone(),
            limit: budget,
            oversample: 0,
            sort: sorts,
        };
        let response = within(deadline, self.candidates.path_candidates(request))
            .await
            .map_err(|error| {
                tracing::warn!(%error, "pathsearch candidate call failed; falling back to PostgreSQL");
                let reason = match error {
                    crate::Error::TimedOut => Reason::IndexTimedOut,
                    _ => Reason::IndexFailed,
                };
                self.declines(RouteResult::Error, reason)
            })?;

        let ids = response
            .candidates
            .into_iter()
            .take(usize::try_from(budget).unwrap_or(usize::MAX))
            .filter_map(|candidate| match InfoHash::from_slice(&candidate.info_hash) {
                Ok(info_hash) => Some(info_hash),
                Err(error) => {
                    tracing::debug!(%error, "pathsearch returned malformed candidate info hash; skipping");
                    None
                }
            })
            .collect::<Vec<_>>();

        // The verdict can have changed while the index worked. Then its candidates are still worth
        // reading, as PostgreSQL has the last word on each, but that there are none is not.
        if ids.is_empty() {
            if let Some(reason) = self.trust().declined() {
                return Err(self.declines(RouteResult::Fallback, reason));
            }
        }
        Ok((ids, response.candidate_total))
    }

    /// The size of each candidate's list of files.
    async fn refine_metadata(
        &self,
        ids: &[InfoHash],
        deadline: Instant,
    ) -> Result<HashMap<InfoHash, RefineMetadata>, Refused> {
        let _refine_metadata = self.phase_timer(PathsearchPhase::RefineMetadata);
        within(deadline, self.pg.refine_metadata(ids, deadline))
            .await
            .map_err(|error| {
                tracing::warn!(%error, "pathsearch file-count probe failed; falling back to PostgreSQL");
                let reason = match error {
                    crate::Error::TimedOut => Reason::IndexTimedOut,
                    _ => Reason::CandidatesUnreadable,
                };
                self.declines(RouteResult::Error, reason)
            })
    }

    fn compressed_blob_cap(&self) -> u64 {
        self.config
            .max_refine_decompressed_bytes
            .min(self.config.refine_decoded_byte_budget)
    }

    fn file_count_of(&self, id: &InfoHash, metadata: &HashMap<InfoHash, RefineMetadata>) -> u64 {
        let cap = self.effective_file_cap();
        match metadata.get(id).and_then(|value| value.file_count) {
            Some(count) if count <= 0 => 0,
            Some(count) => u64::try_from(count).unwrap_or(u64::MAX).min(u64::from(cap)),
            None => u64::from(cap),
        }
    }

    fn decline_oversized(
        &self,
        ids: Vec<InfoHash>,
        metadata: &HashMap<InfoHash, RefineMetadata>,
    ) -> (Vec<InfoHash>, bool) {
        let file_cap = self.effective_file_cap();
        let compressed_cap = self.compressed_blob_cap();
        let mut byte_capped = false;
        let kept = ids
            .into_iter()
            .filter(|id| {
                let candidate = metadata.get(id).copied().unwrap_or_default();
                if let Some(count) = candidate
                    .file_count
                    .filter(|count| *count > i64::from(file_cap))
                {
                    if let Some(metrics) = &self.metrics {
                        metrics.inc_refine_declined_oversized();
                    }
                    tracing::warn!(
                        info_hash = %id,
                        file_count = count,
                        cap = file_cap,
                        "pathsearch declining oversized candidate"
                    );
                    return false;
                }

                if let Some(bytes) = candidate
                    .compressed_bytes
                    .filter(|bytes| *bytes > compressed_cap)
                {
                    byte_capped = true;
                    tracing::warn!(
                        info_hash = %id,
                        compressed_bytes = bytes,
                        cap = compressed_cap,
                        "pathsearch declining candidate above the compressed blob ceiling"
                    );
                    return false;
                }

                true
            })
            .collect();
        (kept, byte_capped)
    }

    fn chunk_by_file_budget(
        &self,
        ids: Vec<InfoHash>,
        metadata: &HashMap<InfoHash, RefineMetadata>,
    ) -> Vec<Vec<InfoHash>> {
        let mut chunks = Vec::new();
        let mut current = Vec::new();
        // SQL IN semantics collapse duplicate candidate hashes. Preserve the
        // first L3 occurrence here so a duplicate can never straddle the two
        // concurrent halves and be hydrated/refined twice.
        let mut seen = HashSet::with_capacity(ids.len());
        let mut current_files = 0_u64;
        let mut current_compressed_bytes = 0_u64;
        let max_torrents = usize::try_from(self.config.max_chunk_torrents)
            .unwrap_or(usize::MAX)
            .max(1);
        let file_budget = u64::from(self.config.refine_file_budget);
        let compressed_budget = self.config.refine_decoded_byte_budget;

        for id in ids {
            if !seen.insert(id) {
                continue;
            }
            let files = self.file_count_of(&id, metadata);
            let compressed_bytes = metadata
                .get(&id)
                .and_then(|value| value.compressed_bytes)
                .unwrap_or(0);
            if !current.is_empty()
                && (current.len() >= max_torrents
                    || current_files.saturating_add(files) > file_budget
                    || current_compressed_bytes.saturating_add(compressed_bytes)
                        > compressed_budget)
            {
                chunks.push(std::mem::take(&mut current));
                current_files = 0;
                current_compressed_bytes = 0;
            }
            current.push(id);
            current_files = current_files.saturating_add(files);
            current_compressed_bytes = current_compressed_bytes.saturating_add(compressed_bytes);
        }
        if !current.is_empty() {
            chunks.push(current);
        }
        chunks
    }

    async fn acquire_refine_slot(&self, deadline: Instant) -> Result<SemaphorePermit<'_>, Refused> {
        let _refine_slot_wait = self.phase_timer(PathsearchPhase::RefineSlotWait);
        let slot_deadline = self.slot_deadline(Instant::now(), deadline);
        match timeout_at(slot_deadline, self.refine_slots.acquire()).await {
            Ok(Ok(permit)) => Ok(permit),
            Ok(Err(_)) | Err(_) => {
                if let Some(metrics) = &self.metrics {
                    metrics.inc_refine_shed();
                }
                tracing::warn!("pathsearch had no turn to read candidates; the search is shed");
                Err(self.fails(crate::Error::Busy))
            }
        }
    }

    /// Counts a cap that ended the reading, and turns it into an error if nothing was read.
    fn capped(&self, cap: RefineCap, matches: usize, retained_bytes: u64) -> Result<(), Refused> {
        if cap == RefineCap::None {
            return Ok(());
        }
        self.record_refine_cap(cap);
        tracing::warn!(
            ?cap,
            matches,
            retained_bytes,
            "pathsearch stopped reading candidates"
        );
        if cap == RefineCap::Deadline && matches == 0 {
            return Err(self.fails(crate::Error::TimedOut));
        }
        Ok(())
    }

    fn ordered_chunk_items(
        &self,
        mut result: SearchResult,
        ids: &[InfoHash],
    ) -> Vec<SearchResultItem> {
        let mut ranks = HashMap::with_capacity(ids.len());
        for (rank, id) in ids.iter().copied().enumerate() {
            ranks.entry(id).or_insert(rank);
        }
        result
            .items
            .retain(|item| ranks.contains_key(&item.info_hash));
        result
            .items
            .sort_by_key(|item| ranks.get(&item.info_hash).copied().unwrap_or(usize::MAX));
        result.items
    }

    async fn hydrate_chunk(
        &self,
        request: &SearchRequest,
        ids: &[InfoHash],
        deadline: Instant,
    ) -> Result<Vec<SearchResultItem>, RefineCap> {
        let request = request.for_hydration_candidates(
            ids,
            HydrateOptions {
                files_data: true,
                max_files_data_bytes: Some(self.compressed_blob_cap()),
            },
        );
        match within(
            deadline,
            self.pg.candidate_torrent_content(request, deadline),
        )
        .await
        {
            Ok(result) => Ok(self.ordered_chunk_items(result, ids)),
            Err(crate::Error::TimedOut) => Err(RefineCap::Deadline),
            Err(error) => {
                tracing::warn!(%error, "pathsearch candidate hydration failed; falling back to PostgreSQL");
                Err(RefineCap::None)
            }
        }
    }

    /// Hydrate one already-bounded logical chunk through one or two reads.
    ///
    /// Chunks below [`MIN_PARALLEL_HYDRATE_IDS`] stay in one statement so a
    /// common two-ID file-budget chunk does not become two singleton queries.
    /// Larger chunks split into contiguous halves whose union contains exactly
    /// the original IDs and compressed blobs, so the file-count and byte envelope
    /// is unchanged. The reads overlap PostgreSQL/blob transfer, while
    /// concatenating left then right preserves L3 relevance order.
    async fn hydrate_bounded_chunk(
        &self,
        request: &SearchRequest,
        ids: &[InfoHash],
        deadline: Instant,
    ) -> Result<Vec<SearchResultItem>, RefineCap> {
        if ids.len() < MIN_PARALLEL_HYDRATE_IDS {
            return self.hydrate_chunk(request, ids, deadline).await;
        }

        let midpoint = ids.len().div_ceil(2);
        let (left_ids, right_ids) = ids.split_at(midpoint);
        let (mut left, right) = tokio::try_join!(
            self.hydrate_chunk(request, left_ids, deadline),
            self.hydrate_chunk(request, right_ids, deadline),
        )?;
        left.extend(right);
        Ok(left)
    }

    /// Runs the bounded candidate + chunked hydrate pipeline and retains every
    /// exact-matching file in L3 candidate order.
    ///
    /// This is the Rust port of Go's `visitMatchingFiles`. Collapse, file rows,
    /// and typeahead all share this path so none can bypass the candidate,
    /// per-torrent, chunk, retained, concurrency, or whole-route bounds.
    /// The files that match, of the torrents that the index names first. Those of one torrent are in the
    /// order of their paths, as in Go.
    async fn collect_matching_files(
        &self,
        filters: &Filters,
        options: &QueryOptions,
    ) -> Result<Matching, Refused> {
        let predicate = filters.predicate();
        self.admit(filters, &predicate)?;
        let deadline = self.route_deadline(Instant::now());
        let (ids, candidate_total) = self
            .candidate_ids(filters, self.files_budget(), Vec::new(), deadline)
            .await?;
        if ids.is_empty() {
            self.inc_route(RouteResult::Served);
            return Ok(Matching::default());
        }

        let read = ids.len();
        let more_match = candidate_total > u64::try_from(read).unwrap_or(u64::MAX);
        let mut missing = BTreeSet::new();
        let metadata = self.refine_metadata(&ids, deadline).await?;
        let (kept, preflight_byte_capped) = self.decline_oversized(ids, &metadata);
        if kept.len() < read {
            missing.insert(Missing::LargeTorrents);
        }
        if kept.is_empty() {
            if preflight_byte_capped {
                self.record_refine_cap(RefineCap::DecodedBytes);
            }
            self.inc_route(RouteResult::Served);
            return Ok(Matching {
                files: Vec::new(),
                more_match,
                missing,
            });
        }
        let chunks = self.chunk_by_file_budget(kept, &metadata);
        let _permit = self.acquire_refine_slot(deadline).await?;

        let retained_budget = u64::from(self.config.retained_file_budget);
        let retained_byte_budget = self.config.retained_byte_budget;
        let file_cap = u64::from(self.effective_file_cap());
        let mut matching = Vec::new();
        let mut retained_bytes = 0_u64;
        let mut cap = RefineCap::None;

        'refine: for chunk in chunks {
            let mut chunk_decoded_bytes = 0_u64;
            if Instant::now() >= deadline {
                cap = RefineCap::Deadline;
                break;
            }
            let items = match self
                .hydrate_chunk(options.refine_request(), &chunk, deadline)
                .await
            {
                Ok(items) => items,
                Err(RefineCap::Deadline) => {
                    cap = RefineCap::Deadline;
                    break;
                }
                Err(_) => {
                    return Err(self.declines(RouteResult::Error, Reason::CandidatesUnreadable));
                }
            };

            for mut item in one_row_for_each_torrent(items) {
                if Instant::now() >= deadline {
                    cap = RefineCap::Deadline;
                    break 'refine;
                }
                let decoded = match self
                    .bounded_files_for_refine(&item.torrent, &mut chunk_decoded_bytes)
                {
                    Ok(Some(decoded)) => decoded,
                    Err(RefineCap::OversizedCandidate) => {
                        missing.insert(Missing::LargeTorrents);
                        continue;
                    }
                    Ok(None) | Err(RefineCap::None) => {
                        tracing::warn!(
                            info_hash = %item.info_hash,
                            "pathsearch file-row candidate files unobtainable; falling back to PostgreSQL"
                        );
                        return Err(
                            self.declines(RouteResult::Fallback, Reason::CandidatesUnreadable)
                        );
                    }
                    Err(reason) => {
                        cap = reason;
                        break 'refine;
                    }
                };
                let mut files = decoded.files;
                let file_count = u64::try_from(files.len()).unwrap_or(u64::MAX);
                if file_count > file_cap {
                    if let Some(metrics) = &self.metrics {
                        metrics.inc_refine_declined_oversized();
                    }
                    tracing::warn!(
                        info_hash = %item.info_hash,
                        file_count,
                        cap = file_cap,
                        "pathsearch declining file-row candidate whose decoded file count exceeds cap"
                    );
                    missing.insert(Missing::LargeTorrents);
                    continue;
                }

                // The file row is the file payload. Drop the raw blob and do
                // not retain a second full decoded vector on every row.
                item.torrent.files_data = None;
                item.refine_files.clear();
                let item = Arc::new(item);
                files.sort_unstable_by(|left, right| {
                    let compared = left.path.cmp(&right.path);
                    compared.then(left.index.cmp(&right.index))
                });
                for file in files {
                    if Instant::now() >= deadline {
                        cap = RefineCap::Deadline;
                        break 'refine;
                    }
                    if !match_file(&file, &predicate) {
                        continue;
                    }
                    let extension = file_extension(&file);
                    let file_bytes =
                        u64::try_from(file.owned_string_bytes().saturating_add(extension.len()))
                            .unwrap_or(u64::MAX);
                    if retained_bytes.saturating_add(file_bytes) > retained_byte_budget {
                        cap = RefineCap::RetainedBytes;
                        break 'refine;
                    }
                    matching.push(MatchingFile {
                        file,
                        extension,
                        torrent_content: Arc::clone(&item),
                    });
                    retained_bytes = retained_bytes.saturating_add(file_bytes);
                    if u64::try_from(matching.len()).unwrap_or(u64::MAX) >= retained_budget {
                        cap = RefineCap::RetainedFiles;
                        break 'refine;
                    }
                }
            }
        }

        if cap == RefineCap::None && preflight_byte_capped {
            self.record_refine_cap(RefineCap::DecodedBytes);
        }
        self.capped(cap, matching.len(), retained_bytes)?;
        missing.extend(cap.missing());
        self.inc_route(RouteResult::Served);
        Ok(Matching {
            files: matching,
            more_match,
            missing,
        })
    }

    fn refine_chunk(
        &self,
        items: Vec<SearchResultItem>,
        predicate: &RefinePredicate,
        retain_refine_files: bool,
        deadline: Instant,
        accum: RefineAccum<'_>,
    ) -> Result<RefineCap, ()> {
        let file_cap = u64::from(self.effective_file_cap());
        for mut item in items {
            if Instant::now() >= deadline {
                return Ok(RefineCap::Deadline);
            }
            let decoded = match self
                .bounded_files_for_refine(&item.torrent, accum.chunk_decoded_bytes)
            {
                Ok(Some(decoded)) => decoded,
                Err(RefineCap::OversizedCandidate) => {
                    accum.missing.insert(Missing::LargeTorrents);
                    continue;
                }
                Ok(None) | Err(RefineCap::None) => {
                    tracing::warn!(info_hash = %item.info_hash, "pathsearch candidate files unobtainable; falling back to PostgreSQL");
                    return Err(());
                }
                Err(reason) => return Ok(reason),
            };
            let file_owned_bytes = u64::try_from(decoded.owned_string_bytes).unwrap_or(u64::MAX);
            let files = decoded.files;
            let file_count = u64::try_from(files.len()).unwrap_or(u64::MAX);
            if file_count > file_cap {
                if let Some(metrics) = &self.metrics {
                    metrics.inc_refine_declined_oversized();
                }
                tracing::warn!(
                    info_hash = %item.info_hash,
                    file_count,
                    cap = file_cap,
                    "pathsearch declining candidate whose decoded file count exceeds cap"
                );
                accum.missing.insert(Missing::LargeTorrents);
                continue;
            }
            if !torrent_token_match(&files, &item.torrent.name, predicate) {
                // L3 false positive: some query token matches nowhere (F11).
                continue;
            }
            if retain_refine_files {
                if !accum.refined.is_empty()
                    && accum.retained_files.saturating_add(file_count)
                        > u64::from(self.config.retained_file_budget)
                {
                    return Ok(RefineCap::RetainedFiles);
                }
                if accum.retained_bytes.saturating_add(file_owned_bytes)
                    > self.config.retained_byte_budget
                {
                    return Ok(RefineCap::RetainedBytes);
                }
                *accum.retained_files = accum.retained_files.saturating_add(file_count);
                *accum.retained_bytes = accum.retained_bytes.saturating_add(file_owned_bytes);
                item.refine_files = files;
            } else {
                item.refine_files.clear();
            }
            item.torrent.files_data = None;
            accum.refined.push(item);
        }
        Ok(RefineCap::None)
    }

    /// The facets of what was read, or `None` if they were asked for and there are none.
    async fn refined_aggregations(
        &self,
        request: &SearchRequest,
        refined: &[SearchResultItem],
        deadline: Instant,
    ) -> Option<Aggregations> {
        let asked = request.options.facets.iter().any(|facet| facet.aggregate);
        if refined.is_empty() || !asked {
            return Some(Aggregations::new());
        }
        if Instant::now() >= deadline {
            return None;
        }
        let ids = self.facet_ids(refined);
        let request = request.for_candidates(
            &ids,
            HydrateOptions {
                files_data: false,
                max_files_data_bytes: None,
            },
        );
        // The dedicated aggregation entry point consumes only facets: it never
        // runs membership or hydration, and folds each scalar single-column
        // facet into one grouped count instead of one statement per value.
        // No timer is emitted for the no-ops above. This phase
        // measures an aggregation backend attempt, excluding request shaping.
        let _aggregations = self.phase_timer(PathsearchPhase::Aggregations);
        match within(deadline, self.pg.refined_aggregations(request, deadline)).await {
            Ok(aggregations) => Some(aggregations),
            Err(error) => {
                if let Some(metrics) = &self.metrics {
                    metrics.inc_refine_agg_error();
                }
                tracing::warn!(%error, "pathsearch refined-set aggregation failed; serving without facets");
                None
            }
        }
    }

    async fn compose_torrent_content(
        &self,
        filters: Filters,
        options: QueryOptions,
        limit: u32,
        offset: u32,
        sorts: Vec<SortBy>,
    ) -> crate::Result<PathAnswer<SearchResult>> {
        // The RAII timer deliberately wraps the inner method so every terminal
        // return, including ineligible, fallback, and error paths, is observed.
        let _route_total = self.phase_timer(PathsearchPhase::RouteTotal);
        match self
            .compose_torrent_content_inner(filters, options, limit, offset, sorts)
            .await
        {
            Ok((result, missing)) => Ok(PathAnswer::Served { result, missing }),
            Err(refused) => refused.answer(),
        }
    }

    async fn compose_torrent_content_inner(
        &self,
        filters: Filters,
        options: QueryOptions,
        limit: u32,
        offset: u32,
        sorts: Vec<SortBy>,
    ) -> Result<(SearchResult, BTreeSet<Missing>), Refused> {
        let predicate = filters.predicate();
        self.admit(&filters, &predicate)?;
        let deadline = self.route_deadline(Instant::now());
        let (ids, candidate_total) = {
            let _candidate_ids = self.phase_timer(PathsearchPhase::CandidateIds);
            let budget = self.candidate_budget(limit, offset);
            self.candidate_ids(&filters, budget, sorts, deadline)
                .await?
        };
        let mut missing = BTreeSet::new();
        if ids.is_empty() {
            self.inc_route(RouteResult::Served);
            return Ok((Self::empty_estimate(), missing));
        }
        let metadata = self.refine_metadata(&ids, deadline).await?;
        let (kept, preflight_byte_capped) = self.decline_oversized(ids.clone(), &metadata);
        if kept.len() < ids.len() {
            missing.insert(Missing::LargeTorrents);
        }
        if kept.is_empty() {
            if preflight_byte_capped {
                self.record_refine_cap(RefineCap::DecodedBytes);
            }
            self.inc_route(RouteResult::Served);
            return Ok((Self::empty_estimate(), missing));
        }
        let chunks = self.chunk_by_file_budget(kept, &metadata);
        let _permit = self.acquire_refine_slot(deadline).await?;

        let mut refined = Vec::new();
        let mut retained_files = 0_u64;
        let mut retained_bytes = 0_u64;
        let mut cap = RefineCap::None;
        for chunk in chunks {
            let mut chunk_decoded_bytes = 0_u64;
            if Instant::now() >= deadline {
                cap = RefineCap::Deadline;
                break;
            }
            // Hydrate records every attempted bounded chunk. Exact refine records
            // only after that chunk hydrates successfully.
            let hydrate_result = {
                let _hydrate_chunk = self.phase_timer(PathsearchPhase::HydrateChunk);
                self.hydrate_bounded_chunk(options.refine_request(), &chunk, deadline)
                    .await
            };
            let items = match hydrate_result {
                Ok(items) => items,
                Err(RefineCap::Deadline) => {
                    cap = RefineCap::Deadline;
                    break;
                }
                Err(_) => {
                    return Err(self.declines(RouteResult::Error, Reason::CandidatesUnreadable));
                }
            };
            let refine_result = {
                let _refine_chunk = self.phase_timer(PathsearchPhase::RefineChunk);
                self.refine_chunk(
                    items,
                    &predicate,
                    options.retain_refine_files,
                    deadline,
                    RefineAccum {
                        refined: &mut refined,
                        retained_files: &mut retained_files,
                        retained_bytes: &mut retained_bytes,
                        chunk_decoded_bytes: &mut chunk_decoded_bytes,
                        missing: &mut missing,
                    },
                )
            };
            match refine_result {
                Ok(RefineCap::None) => {}
                Ok(reason) => {
                    cap = reason;
                    break;
                }
                Err(()) => {
                    return Err(self.declines(RouteResult::Fallback, Reason::CandidatesUnreadable));
                }
            }
        }
        if cap == RefineCap::None && preflight_byte_capped {
            self.record_refine_cap(RefineCap::DecodedBytes);
        }
        self.capped(cap, refined.len(), retained_bytes)?;
        missing.extend(cap.missing());

        let aggregations = self
            .refined_aggregations(&options.agg, &refined, deadline)
            .await;
        if aggregations.is_none() {
            missing.insert(Missing::Facets);
        }
        let refined_count = u64::try_from(refined.len()).unwrap_or(u64::MAX);
        let total_count = if candidate_total > u64::try_from(ids.len()).unwrap_or(u64::MAX)
            && candidate_total > refined_count
        {
            candidate_total
        } else {
            refined_count
        };
        let page = paginate(refined, offset, limit);
        let consumed =
            u64::from(offset).saturating_add(u64::try_from(page.len()).unwrap_or(u64::MAX));
        // Honest HasNextPage (F5): more refined rows remain in THIS decoded window,
        // OR the window was budget-truncated (more candidates exist than we decoded)
        // AND we are still below the hard decode ceiling (a deeper page can grow its
        // budget toward max_candidates and surface them). At the ceiling honesty
        // demands false — the route never serves past max_candidates. `ids.len()`
        // equals the decode budget when truncated, so `< max_candidates_cap` is
        // exactly "budget can still grow". Mirrors Go `hasNextPage`.
        let decoded = u64::try_from(ids.len()).unwrap_or(u64::MAX);
        let has_next_page = consumed < refined_count
            || (candidate_total > decoded && decoded < u64::from(self.max_candidates_cap()));
        self.inc_route(RouteResult::Served);
        Ok((
            SearchResult {
                items: page,
                total_count,
                total_count_is_estimate: true,
                has_next_page,
                aggregations: aggregations.unwrap_or_default(),
            },
            missing,
        ))
    }
}

fn compare_matching_file(left: &MatchingFile, right: &MatchingFile, by: FileOrderBy) -> Ordering {
    let (left_torrent, right_torrent) = (&left.torrent_content, &right.torrent_content);
    match by {
        FileOrderBy::Size => left.file.size.cmp(&right.file.size),
        FileOrderBy::Path => left.file.path.cmp(&right.file.path),
        FileOrderBy::Extension => left.extension.cmp(&right.extension),
        FileOrderBy::Index => left.file.index.cmp(&right.file.index),
        FileOrderBy::InfoHash => left_torrent.info_hash.cmp(&right_torrent.info_hash),
        FileOrderBy::LastSeen => left_torrent
            .dht_last_seen_at
            .cmp(&right_torrent.dht_last_seen_at),
        FileOrderBy::Seeders => left_torrent
            .torrent_content
            .seeders
            .cmp(&right_torrent.torrent_content.seeders),
        FileOrderBy::PublishedAt => left_torrent.published_at.cmp(&right_torrent.published_at),
        FileOrderBy::UpdatedAt => left_torrent
            .torrent_content_updated_at
            .cmp(&right_torrent.torrent_content_updated_at),
    }
}

fn compare_matching_file_tie(left: &MatchingFile, right: &MatchingFile) -> Ordering {
    left.file
        .path
        .cmp(&right.file.path)
        .then_with(|| {
            left.torrent_content
                .info_hash
                .cmp(&right.torrent_content.info_hash)
        })
        .then_with(|| left.file.index.cmp(&right.file.index))
}

fn sort_matching_file_rows(rows: &mut [MatchingFile], order: &[FileOrder]) {
    const LARGEST_FIRST: FileOrder = FileOrder {
        by: FileOrderBy::Size,
        descending: true,
    };
    let order: &[FileOrder] = if order.is_empty() {
        &[LARGEST_FIRST]
    } else {
        order
    };
    rows.sort_by(|left, right| {
        let compared = order.iter().map(|order| {
            let compared = compare_matching_file(left, right, order.by);
            if order.descending {
                compared.reverse()
            } else {
                compared
            }
        });
        compared
            .fold(Ordering::Equal, Ordering::then)
            .then_with(|| compare_matching_file_tie(left, right))
    });
}

/// One page of `rows`, and whether there is another one.
fn page<T>(rows: Vec<T>, offset: u32, limit: u32) -> (Vec<T>, bool) {
    let end = u64::from(offset) + u64::from(limit);
    let has_next_page = u64::try_from(rows.len()).unwrap_or(u64::MAX) > end;
    (paginate(rows, offset, limit), has_next_page)
}

fn next_path_segment(prefix: &str, path: &str) -> Option<String> {
    let prefix = prefix.trim();
    if prefix.is_empty() || path.is_empty() {
        return None;
    }
    let lower_path = path.to_lowercase();
    let lower_prefix = prefix.to_lowercase();
    let start = lower_path.find(&lower_prefix)?;

    let mut segment_start = start;
    if let Some(slash) = prefix.rfind('/') {
        segment_start = start.checked_add(slash)?.checked_add(1)?;
    } else if let Some(slash) = path.get(..start)?.rfind('/') {
        segment_start = slash + 1;
    }
    let after_prefix = start.checked_add(prefix.len())?;
    if prefix.ends_with('/') {
        segment_start = after_prefix;
    }
    let suffix = path.get(after_prefix..)?;
    let segment_end = suffix
        .find('/')
        .map_or(path.len(), |slash| after_prefix + slash);
    if segment_end < segment_start {
        return None;
    }
    let segment = path.get(segment_start..segment_end)?;
    (!segment.is_empty()).then(|| segment.to_owned())
}

#[async_trait::async_trait]
impl SearchServe for Composer {
    async fn torrent_content(
        &self,
        filters: Filters,
        options: QueryOptions,
        limit: u32,
        offset: u32,
        sorts: Vec<SortBy>,
    ) -> crate::Result<PathAnswer<SearchResult>> {
        self.compose_torrent_content(filters, options, limit, offset, sorts)
            .await
    }

    async fn path_groups(
        &self,
        filters: Filters,
        options: QueryOptions,
        limit: u32,
        offset: u32,
    ) -> crate::Result<PathAnswer<PathGroups>> {
        let Matching {
            files,
            more_match,
            missing,
        } = match self.collect_matching_files(&filters, &options).await {
            Ok(matching) => matching,
            Err(refused) => return refused.answer(),
        };

        let mut groups = Vec::<PathGroup>::new();
        let mut group_index = HashMap::<String, usize>::new();
        let mut seen_torrent_path = HashSet::<(String, InfoHash)>::new();
        for row in files {
            let info_hash = row.torrent_content.info_hash;
            let path = row.file.path;
            if !seen_torrent_path.insert((path.clone(), info_hash)) {
                continue;
            }
            let index = if let Some(index) = group_index.get(&path).copied() {
                index
            } else {
                let index = groups.len();
                group_index.insert(path.clone(), index);
                groups.push(PathGroup {
                    path,
                    info_hashes: Vec::new(),
                });
                index
            };
            groups[index].info_hashes.push(info_hash);
        }

        let (groups, has_next_page) = page(groups, offset, limit);
        Ok(PathAnswer::Served {
            result: PathGroups {
                groups,
                has_next_page,
                more_match,
            },
            missing,
        })
    }

    async fn files(
        &self,
        filters: Filters,
        options: QueryOptions,
        limit: u32,
        offset: u32,
        order: Vec<FileOrder>,
    ) -> crate::Result<PathAnswer<FilePage>> {
        let Matching {
            mut files,
            more_match,
            missing,
        } = match self.collect_matching_files(&filters, &options).await {
            Ok(matching) => matching,
            Err(refused) => return refused.answer(),
        };

        sort_matching_file_rows(&mut files, &order);
        let total_count = u64::try_from(files.len()).unwrap_or(u64::MAX);
        let (rows, has_next_page) = page(files, offset, limit);
        let rows = rows
            .into_iter()
            .map(|row| FileRow {
                info_hash: row.torrent_content.info_hash,
                index: row.file.index,
                path: row.file.path,
                extension: row.extension,
                size: row.file.size,
                torrent_content: (*row.torrent_content).clone(),
            })
            .collect();

        Ok(PathAnswer::Served {
            result: FilePage {
                rows,
                // Go has the number of torrents here.
                total_count,
                total_count_is_estimate: more_match || !missing.is_empty(),
                has_next_page,
                more_match,
            },
            missing,
        })
    }

    async fn path_typeahead(
        &self,
        prefix: String,
        options: QueryOptions,
        limit: u32,
    ) -> crate::Result<PathAnswer<Vec<String>>> {
        let filters = Filters {
            query: prefix.clone(),
            ..Filters::default()
        };
        let matching = match self.collect_matching_files(&filters, &options).await {
            Ok(matching) => matching,
            Err(refused) => return refused.answer(),
        };

        let mut buckets = Vec::<TypeaheadBucket>::new();
        let mut bucket_index = HashMap::<String, usize>::new();
        for row in matching.files {
            let Some(segment) = next_path_segment(&prefix, &row.file.path) else {
                continue;
            };
            let key = segment.to_lowercase();
            let index = if let Some(index) = bucket_index.get(&key).copied() {
                index
            } else {
                let index = buckets.len();
                bucket_index.insert(key, index);
                buckets.push(TypeaheadBucket {
                    text: segment,
                    first_seen: index,
                    torrents: HashSet::new(),
                });
                index
            };
            buckets[index]
                .torrents
                .insert(row.torrent_content.info_hash);
        }
        buckets.sort_by(|left, right| {
            right
                .torrents
                .len()
                .cmp(&left.torrents.len())
                .then_with(|| left.first_seen.cmp(&right.first_seen))
                .then_with(|| left.text.cmp(&right.text))
        });
        buckets.truncate(usize::try_from(limit).unwrap_or(usize::MAX));

        Ok(PathAnswer::Served {
            result: buckets.into_iter().map(|bucket| bucket.text).collect(),
            missing: matching.missing,
        })
    }

    async fn suggest(&self, prefix: String, limit: u32) -> crate::Result<PathAnswer<Vec<String>>> {
        if let Some(reason) = self.trust().declined() {
            return Ok(PathAnswer::Declined(reason));
        }
        match self
            .candidates
            .suggest(SuggestRequest { prefix, limit })
            .await
        {
            Ok(response) => {
                let suggestions = response.suggestions.into_iter();
                Ok(PathAnswer::Served {
                    result: suggestions.map(|suggestion| suggestion.value).collect(),
                    missing: BTreeSet::new(),
                })
            }
            Err(error) => {
                tracing::warn!(%error, "pathsearch suggest failed; declining route");
                Ok(PathAnswer::Declined(Reason::IndexFailed))
            }
        }
    }

    fn typeahead_enabled(&self) -> bool {
        self.config.typeahead_enabled
    }

    fn file_search_route_text_enabled(&self) -> bool {
        self.config.file_search_route_text
    }

    fn collapse_enabled(&self) -> bool {
        self.config.collapse_enabled
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet, HashSet};
    use std::sync::atomic::{AtomicU32, Ordering};
    use std::sync::Mutex;
    use std::time::Duration;

    use bitmagnet_model::{serialize_files, BlobFile, FilesStatus, Torrent, UnixMicros};
    use bitmagnet_proto::v1::{
        PathCandidate, PathCandidatesResponse, PathSearchHealth, SuggestResponse,
    };

    use super::*;
    use bitmagnet_search_query::{
        AggregationGroup, AggregationItem, FacetLogic, FacetRequest, TorrentContentFacet,
    };

    use crate::pg::{Criteria, SearchOptions};

    struct FakeCandidates {
        response: PathCandidatesResponse,
        fail: bool,
        delay: Duration,
        requested_limit: AtomicU32,
    }

    impl FakeCandidates {
        fn returning(ids: &[InfoHash], candidate_total: u64) -> Self {
            Self {
                response: PathCandidatesResponse {
                    candidates: ids
                        .iter()
                        .map(|id| PathCandidate {
                            info_hash: id.as_slice().to_vec(),
                            ..PathCandidate::default()
                        })
                        .collect(),
                    candidate_total,
                    estimated: true,
                },
                fail: false,
                delay: Duration::ZERO,
                requested_limit: AtomicU32::new(0),
            }
        }
    }

    #[async_trait::async_trait]
    impl CandidateSource for FakeCandidates {
        async fn path_candidates(
            &self,
            request: PathCandidatesRequest,
        ) -> crate::Result<PathCandidatesResponse> {
            self.requested_limit.store(request.limit, Ordering::Relaxed);
            if !self.delay.is_zero() {
                tokio::time::sleep(self.delay).await;
            }
            if self.fail {
                Err(crate::Error::Candidate("candidate failure".into()))
            } else {
                Ok(self.response.clone())
            }
        }

        async fn suggest(&self, _request: SuggestRequest) -> crate::Result<SuggestResponse> {
            Ok(SuggestResponse::default())
        }

        async fn health_check(&self) -> crate::Result<PathSearchHealth> {
            Ok(PathSearchHealth::default())
        }
    }

    struct FakePg {
        items: Vec<SearchResultItem>,
        counts: HashMap<InfoHash, i64>,
        calls: Mutex<Vec<SearchRequest>>,
        agg_calls: Mutex<Vec<SearchRequest>>,
        active_hydrations: AtomicU32,
        max_active_hydrations: AtomicU32,
        delayed_ids: HashSet<InfoHash>,
        delay: Duration,
        fail_counts: bool,
        fail_search: bool,
        fail_on_search_call: Option<usize>,
        fail_aggregations: bool,
    }

    impl FakePg {
        fn new(items: Vec<SearchResultItem>, counts: HashMap<InfoHash, i64>) -> Self {
            Self {
                items,
                counts,
                calls: Mutex::new(Vec::new()),
                agg_calls: Mutex::new(Vec::new()),
                active_hydrations: AtomicU32::new(0),
                max_active_hydrations: AtomicU32::new(0),
                delayed_ids: HashSet::new(),
                delay: Duration::ZERO,
                fail_counts: false,
                fail_search: false,
                fail_on_search_call: None,
                fail_aggregations: false,
            }
        }

        fn calls(&self) -> Vec<SearchRequest> {
            self.calls.lock().expect("calls mutex poisoned").clone()
        }

        fn agg_calls(&self) -> Vec<SearchRequest> {
            self.agg_calls
                .lock()
                .expect("agg_calls mutex poisoned")
                .clone()
        }

        fn max_active_hydrations(&self) -> u32 {
            self.max_active_hydrations.load(Ordering::Relaxed)
        }
    }

    struct ActiveHydration<'a>(&'a AtomicU32);

    impl Drop for ActiveHydration<'_> {
        fn drop(&mut self) {
            self.0.fetch_sub(1, Ordering::Relaxed);
        }
    }

    #[async_trait::async_trait]
    impl PgSearchBackend for FakePg {
        async fn candidate_torrent_content(
            &self,
            request: SearchRequest,
            _until: Instant,
        ) -> crate::Result<SearchResult> {
            let search_call = {
                let mut calls = self.calls.lock().expect("calls mutex poisoned");
                calls.push(request.clone());
                calls.len()
            };
            if self.fail_search || self.fail_on_search_call == Some(search_call) {
                return Err(crate::Error::Pg("search failure".into()));
            }
            let candidate_ids = candidate_ids(&request.options.filter);
            let _active_hydration = request.hydrate.files_data.then(|| {
                let active = self.active_hydrations.fetch_add(1, Ordering::Relaxed) + 1;
                self.max_active_hydrations
                    .fetch_max(active, Ordering::Relaxed);
                ActiveHydration(&self.active_hydrations)
            });
            if request.hydrate.files_data
                && candidate_ids.iter().any(|id| self.delayed_ids.contains(id))
            {
                tokio::time::sleep(self.delay).await;
            }

            // Deliberately reverse the PG-natural row order: the composer must
            // restore the L3 relevance order before exact refine.
            let selected: HashSet<InfoHash> = candidate_ids.iter().copied().collect();
            let mut items: Vec<_> = self
                .items
                .iter()
                .rev()
                .filter(|item| selected.contains(&item.info_hash))
                .cloned()
                .collect();
            if !request.hydrate.files_data {
                for item in &mut items {
                    item.torrent.files_data = None;
                }
            } else if let Some(limit) = request.hydrate.max_files_data_bytes {
                for item in &mut items {
                    if item
                        .torrent
                        .files_data
                        .as_ref()
                        .is_some_and(|blob| u64::try_from(blob.len()).unwrap_or(u64::MAX) > limit)
                    {
                        item.torrent.files_data = None;
                    }
                }
            }
            let aggregations = if request.options.facets.iter().any(|facet| facet.aggregate) {
                Aggregations::from([(
                    "content_type".into(),
                    AggregationGroup {
                        label: "Content type".into(),
                        logic: FacetLogic::Or,
                        items: BTreeMap::from([(
                            "movie".into(),
                            AggregationItem {
                                label: "Movie".into(),
                                count: u64::try_from(items.len()).unwrap_or(u64::MAX),
                                is_estimate: false,
                            },
                        )]),
                    },
                )])
            } else {
                Aggregations::new()
            };
            Ok(SearchResult {
                items,
                total_count: 0,
                total_count_is_estimate: false,
                has_next_page: false,
                aggregations,
            })
        }

        async fn refine_metadata(
            &self,
            ids: &[InfoHash],
            _until: Instant,
        ) -> crate::Result<HashMap<InfoHash, RefineMetadata>> {
            if self.fail_counts {
                return Err(crate::Error::Pg("file-count failure".into()));
            }
            let mut metadata = HashMap::new();
            for id in ids {
                let file_count = self.counts.get(id).copied();
                let compressed_bytes = self
                    .items
                    .iter()
                    .find(|item| item.info_hash == *id)
                    .and_then(|item| item.torrent.files_data.as_ref())
                    .map(|blob| u64::try_from(blob.len()).unwrap_or(u64::MAX));
                if file_count.is_some() || compressed_bytes.is_some() {
                    metadata.insert(
                        *id,
                        RefineMetadata {
                            file_count,
                            compressed_bytes,
                        },
                    );
                }
            }
            Ok(metadata)
        }

        async fn refined_aggregations(
            &self,
            request: SearchRequest,
            _until: Instant,
        ) -> crate::Result<Aggregations> {
            self.agg_calls
                .lock()
                .expect("agg_calls mutex poisoned")
                .push(request.clone());
            if self.fail_aggregations {
                return Err(crate::Error::Pg("aggregation failure".into()));
            }
            if !request.options.facets.iter().any(|facet| facet.aggregate) {
                return Ok(Aggregations::new());
            }
            // Stand in for the grouped fast path: one content_type/movie bucket
            // whose count is the size of the refined candidate set.
            let count =
                u64::try_from(candidate_ids(&request.options.filter).len()).unwrap_or(u64::MAX);
            Ok(Aggregations::from([(
                "content_type".into(),
                AggregationGroup {
                    label: "Content type".into(),
                    logic: FacetLogic::Or,
                    items: BTreeMap::from([(
                        "movie".into(),
                        AggregationItem {
                            label: "Movie".into(),
                            count,
                            is_estimate: false,
                        },
                    )]),
                },
            )]))
        }
    }

    fn id(byte: u8) -> InfoHash {
        InfoHash::new([byte; bitmagnet_model::INFO_HASH_LEN])
    }

    fn candidate_ids(filter: &Option<Criteria>) -> Vec<InfoHash> {
        fn visit(criteria: &Criteria, out: &mut Vec<InfoHash>) {
            match criteria {
                Criteria::TorrentContentInfoHashIn(ids) => out.extend(ids.iter().copied()),
                Criteria::And(children) | Criteria::Or(children) => {
                    for child in children {
                        visit(child, out);
                    }
                }
                Criteria::Not(child) => visit(child, out),
                _ => {}
            }
        }

        let mut ids = Vec::new();
        if let Some(filter) = filter {
            visit(filter, &mut ids);
        }
        ids
    }

    fn files(count: usize, matches: bool) -> Vec<BlobFile> {
        (0..count)
            .map(|index| BlobFile {
                index: u32::try_from(index).unwrap_or(u32::MAX),
                path: if matches {
                    format!("inception/part-{index}.mkv")
                } else {
                    format!("interstellar/part-{index}.mkv")
                },
                extension: "mkv".into(),
                size: 100,
            })
            .collect()
    }

    fn item(byte: u8, file_count: usize, matches: bool) -> SearchResultItem {
        let info_hash = id(byte);
        let mut item = SearchResultItem::for_test(info_hash, format!("torrent-{byte}"), 100);
        item.torrent = Torrent {
            info_hash,
            name: format!("torrent-{byte}"),
            size: 100,
            private: false,
            files_status: FilesStatus::Multi,
            extension: None,
            files_count: u32::try_from(file_count).ok(),
            files_data: Some(serialize_files(&files(file_count, matches)).unwrap()),
            file_extensions: vec!["mkv".into()],
        };
        item.title = format!("preserved-title-{byte}");
        item
    }

    fn file(index: u32, path: &str, extension: &str, size: u64) -> BlobFile {
        BlobFile {
            index,
            path: path.to_owned(),
            extension: extension.to_owned(),
            size,
        }
    }

    fn item_with_files(byte: u8, files: Vec<BlobFile>) -> SearchResultItem {
        let mut result = item(byte, files.len(), true);
        result.torrent.files_data = Some(serialize_files(&files).unwrap());
        result
    }

    fn decompressed_blob_len(item: &SearchResultItem) -> u64 {
        u64::try_from(
            bitmagnet_model::deserialize_files_bounded(
                item.torrent.files_data.as_deref().unwrap(),
                usize::MAX,
                usize::MAX,
            )
            .unwrap()
            .decompressed_bytes,
        )
        .unwrap()
    }

    fn query_options() -> QueryOptions {
        let aggregate_facet = FacetRequest {
            facet: TorrentContentFacet::ContentType,
            aggregate: true,
            logic: None,
            filter: Default::default(),
        };
        QueryOptions {
            combined: SearchRequest::new(
                SearchOptions::default().with_facets([aggregate_facet.clone()]),
                HydrateOptions {
                    files_data: true,
                    max_files_data_bytes: None,
                },
            ),
            refine: Some(SearchRequest::new(
                SearchOptions::default(),
                HydrateOptions {
                    files_data: true,
                    max_files_data_bytes: None,
                },
            )),
            agg: SearchRequest::new(
                SearchOptions::default().with_facets([aggregate_facet]),
                HydrateOptions::default(),
            ),
            retain_refine_files: true,
        }
    }

    fn config() -> ComposerConfig {
        ComposerConfig {
            max_concurrent_refines: 1,
            ..ComposerConfig::default()
        }
    }

    async fn ask(
        composer: &Composer,
        limit: u32,
        offset: u32,
    ) -> crate::Result<PathAnswer<SearchResult>> {
        composer
            .torrent_content(
                Filters {
                    query: "inception".into(),
                    ..Filters::default()
                },
                query_options(),
                limit,
                offset,
                Vec::new(),
            )
            .await
    }

    async fn search(composer: &Composer, limit: u32, offset: u32) -> (SearchResult, Vec<Missing>) {
        served(ask(composer, limit, offset).await)
    }

    async fn assert_declined(composer: &Composer, reason: Reason) {
        let answer = ask(composer, 10, 0).await.expect("an answer");
        assert_eq!(answer, PathAnswer::Declined(reason));
    }

    fn served<T: std::fmt::Debug>(answer: crate::Result<PathAnswer<T>>) -> (T, Vec<Missing>) {
        match answer.expect("an answer") {
            PathAnswer::Served { result, missing } => (result, missing.into_iter().collect()),
            other => panic!("not served: {other:?}"),
        }
    }

    #[tokio::test]
    async fn restores_l3_order_refines_then_paginates_and_reaggregates_without_decode() {
        let candidate_source = Arc::new(FakeCandidates::returning(&[id(3), id(1), id(2)], 3));
        let pg = Arc::new(FakePg::new(
            vec![item(1, 1, false), item(2, 1, true), item(3, 1, true)],
            HashMap::from([(id(1), 1), (id(2), 1), (id(3), 1)]),
        ));
        let composer = Composer::new(candidate_source, pg.clone(), config(), None);

        let (result, missing) = search(&composer, 1, 0).await;

        assert_eq!(missing, []);
        assert_eq!(result.items.len(), 1);
        assert_eq!(result.items[0].info_hash, id(3));
        assert_eq!(result.items[0].title, "preserved-title-3");
        assert!(result.items[0].torrent.files_data.is_none());
        assert_eq!(result.items[0].refine_files.len(), 1);
        assert_eq!(result.items[0].refine_files[0].path, "inception/part-0.mkv");
        assert_eq!(result.total_count, 2);
        assert!(result.total_count_is_estimate);
        assert!(result.has_next_page);
        assert_eq!(result.aggregations["content_type"].items["movie"].count, 2);
        let calls = pg.calls();
        assert_eq!(
            calls.len(),
            1,
            "a three-ID logical chunk stays in one bounded statement"
        );
        assert!(calls.iter().all(|call| call.hydrate.files_data));
        assert!(calls.iter().all(|call| {
            call.hydrate.max_files_data_bytes == Some(composer.config.max_refine_decompressed_bytes)
        }));
        assert!(
            calls.iter().all(|call| call.options.facets.is_empty()),
            "even a one-chunk route must use refine, not candidate-set combined facets"
        );
        // Aggregation now routes through the dedicated grouped entry point over
        // the refined candidate set, not a second membership query.
        let agg_calls = pg.agg_calls();
        assert_eq!(agg_calls.len(), 1);
        assert!(!agg_calls[0].hydrate.files_data);
        assert!(agg_calls[0].options.facets[0].aggregate);
        assert_eq!(
            candidate_ids(&agg_calls[0].options.filter),
            vec![id(3), id(2)]
        );
    }

    /// As in PostgreSQL. Someone can ask for no rows to learn the count.
    #[tokio::test]
    async fn a_page_of_no_torrents_has_none() {
        let candidates = Arc::new(FakeCandidates::returning(&[id(1), id(2)], 2));
        let pg = Arc::new(FakePg::new(
            vec![item(1, 1, true), item(2, 1, true)],
            HashMap::from([(id(1), 1), (id(2), 1)]),
        ));
        let composer = Composer::new(candidates, pg, config(), None);

        let (result, _) = search(&composer, 0, 0).await;

        assert_eq!(result.items.len(), 0);
        assert_eq!(result.total_count, 2);
        assert!(result.has_next_page);
    }

    #[test]
    fn refine_retains_decoded_files_only_for_matches_and_clears_raw_blob() {
        let candidates = Arc::new(FakeCandidates::returning(&[], 0));
        let pg = Arc::new(FakePg::new(Vec::new(), HashMap::new()));
        let composer = Composer::new(candidates, pg, config(), None);
        let predicate = Filters {
            query: "inception".into(),
            ..Filters::default()
        }
        .predicate();
        let mut refined = Vec::new();
        let mut retained_files = 0;
        let mut retained_bytes = 0;
        let mut chunk_decoded_bytes = 0;
        let deadline = Instant::now()
            .checked_add(Duration::from_secs(1))
            .expect("small deadline must fit");

        let cap = composer
            .refine_chunk(
                vec![item(1, 2, false), item(2, 3, true)],
                &predicate,
                true,
                deadline,
                RefineAccum {
                    refined: &mut refined,
                    retained_files: &mut retained_files,
                    retained_bytes: &mut retained_bytes,
                    chunk_decoded_bytes: &mut chunk_decoded_bytes,
                    missing: &mut BTreeSet::new(),
                },
            )
            .unwrap();

        assert_eq!(cap, RefineCap::None);
        assert_eq!(retained_files, 3);
        assert!(retained_bytes > 0);
        assert!(chunk_decoded_bytes > retained_bytes);
        assert_eq!(refined.len(), 1, "the nonmatch must not be retained");
        assert_eq!(refined[0].info_hash, id(2));
        assert!(refined[0].torrent.files_data.is_none());
        assert_eq!(refined[0].refine_files.len(), 3);
    }

    #[tokio::test]
    async fn candidate_window_is_hard_capped_and_uses_sidecar_total_when_truncated() {
        let candidate_source = Arc::new(FakeCandidates::returning(
            &[id(1), id(2), id(3), id(4)],
            10_000,
        ));
        let pg = Arc::new(FakePg::new(
            vec![item(1, 1, true), item(2, 1, true), item(3, 1, true)],
            HashMap::from([(id(1), 1), (id(2), 1), (id(3), 1)]),
        ));
        let mut cfg = config();
        cfg.max_candidates = 3;
        cfg.max_decode_candidates = 2;
        let composer = Composer::new(candidate_source.clone(), pg, cfg, None);

        let (result, missing) = search(&composer, u32::MAX, u32::MAX).await;

        assert_eq!(missing, []);
        // F5: this window is DEEP (need = u32::MAX+u32::MAX > max_decode_candidates),
        // so the latency floor (2) no longer binds — the window grows to the hard
        // MEMORY ceiling max_candidates (3). It is still hard-capped, just at the
        // memory cap rather than the shallow latency cap.
        assert_eq!(candidate_source.requested_limit.load(Ordering::Relaxed), 3);
        assert_eq!(result.total_count, 10_000);
    }

    fn budget_composer(cfg: ComposerConfig) -> Composer {
        Composer::new(
            Arc::new(FakeCandidates::returning(&[], 0)),
            Arc::new(FakePg::new(Vec::new(), HashMap::new())),
            cfg,
            None,
        )
    }

    #[test]
    fn candidate_budget_deep_pagination_grows() {
        // Parity with Go TestComposer_CandidateBudget_DeepPaginationGrows.
        // config(): oversample 4, max_candidates 2000, max_decode_candidates 200.
        let composer = budget_composer(config());

        // Shallow: unchanged (need <= max_decode keeps the ~200 fast-path floor).
        assert_eq!(composer.candidate_budget(20, 0), 80);
        assert_eq!(composer.candidate_budget(50, 0), 200);
        assert_eq!(composer.candidate_budget(100, 0), 200);
        assert_eq!(composer.candidate_budget(20, 40), 200);
        // Deep: need > max_decode lifts the floor, growing toward the memory ceiling.
        assert_eq!(composer.candidate_budget(50, 400), 1800); // need 450 -> 1800
        assert_eq!(composer.candidate_budget(50, 1000), 2000); // need 1050 -> capped 2000
        assert_eq!(composer.candidate_budget(20, 400), 1680); // need 420 -> 1680 (was 200)
    }

    #[test]
    fn facet_ids_bounded_to_decode_cap() {
        // The facet-aggregation input is capped at the shallow decode ceiling so
        // deep pagination cannot enlarge it (which would flip Go's budgeted_count to
        // an estimate while Rust stays exact — a shadow-gate divergence).
        let mut cfg = config();
        cfg.max_decode_candidates = 3;
        let composer = budget_composer(cfg);

        let refined: Vec<SearchResultItem> = (1..=5).map(|b| item(b, 1, true)).collect();
        let ids = composer.facet_ids(&refined);
        assert_eq!(
            ids,
            vec![id(1), id(2), id(3)],
            "facet input bounded to the cap"
        );
        // A refined set already within the cap is untouched (no-op today).
        assert_eq!(composer.facet_ids(&refined[..2]).len(), 2);
    }

    #[tokio::test]
    async fn has_next_page_honest_on_truncation_and_ceiling() {
        // Parity with Go TestComposer_TorrentContent_HasNextPageHonestOnTruncation.
        // 8 matching candidates, full-corpus candidate_total 5000; the page
        // (offset 6, limit 2) consumes the whole 8-row window.
        let ids: Vec<InfoHash> = (1..=8).map(id).collect();
        let mk_pg = || {
            FakePg::new(
                (1..=8).map(|b| item(b, 1, true)).collect(),
                (1..=8).map(|b| (id(b), 1i64)).collect(),
            )
        };

        // Below the ceiling (max_candidates 2000): window fully consumed, but
        // candidate_total 5000 > 8 decoded AND 8 < 2000 → honest true.
        let below = Composer::new(
            Arc::new(FakeCandidates::returning(&ids, 5000)),
            Arc::new(mk_pg()),
            config(),
            None,
        );
        let (result, missing) = search(&below, 2, 6).await;
        assert_eq!(missing, []);
        assert!(
            result.has_next_page,
            "truncated window below the ceiling must report has_next_page=true"
        );

        // At the ceiling (max_candidates 8 == decoded): no deeper page can grow, so
        // honesty demands false even though candidate_total is larger.
        let mut cfg = config();
        cfg.max_candidates = 8;
        let ceiling = Composer::new(
            Arc::new(FakeCandidates::returning(&ids, 5000)),
            Arc::new(mk_pg()),
            cfg,
            None,
        );
        let (result, missing) = search(&ceiling, 2, 6).await;
        assert_eq!(missing, []);
        assert!(
            !result.has_next_page,
            "at the decode ceiling has_next_page must be false"
        );
    }

    #[tokio::test]
    async fn declines_oversized_before_decode_and_chunks_within_both_bounds() {
        let candidate_source = Arc::new(FakeCandidates::returning(&[id(1), id(2), id(3)], 3));
        let pg = Arc::new(FakePg::new(
            vec![item(1, 4, true), item(2, 2, true), item(3, 2, true)],
            HashMap::from([(id(1), 4), (id(2), 2), (id(3), 2)]),
        ));
        let mut cfg = config();
        cfg.max_refine_files = 3;
        cfg.refine_file_budget = 2;
        cfg.max_chunk_torrents = 1;
        let metrics = Arc::new(PathsearchMetrics::new());
        let composer = Composer::new(candidate_source, pg.clone(), cfg, None)
            .with_metrics(Arc::clone(&metrics));

        let (result, missing) = search(&composer, 10, 0).await;

        assert_eq!(missing, [Missing::LargeTorrents]);
        assert_eq!(
            result
                .items
                .iter()
                .map(|item| item.info_hash)
                .collect::<Vec<_>>(),
            vec![id(2), id(3)]
        );
        let hydrate_calls: Vec<_> = pg
            .calls()
            .into_iter()
            .filter(|call| call.hydrate.files_data)
            .collect();
        assert_eq!(hydrate_calls.len(), 2);
        assert!(hydrate_calls
            .iter()
            .all(|call| candidate_ids(&call.options.filter).len() == 1));
        assert!(hydrate_calls
            .iter()
            .all(|call| !candidate_ids(&call.options.filter).contains(&id(1))));
        assert_eq!(metrics.refine_declined_count(), 1);
        assert_eq!(metrics.route_count(RouteResult::Served), 1);
        assert_eq!(metrics.phase_sample_count(PathsearchPhase::CandidateIds), 1);
        assert_eq!(
            metrics.phase_sample_count(PathsearchPhase::RefineMetadata),
            1
        );
        assert_eq!(
            metrics.phase_sample_count(PathsearchPhase::RefineSlotWait),
            1
        );
        assert_eq!(
            metrics.phase_sample_count(PathsearchPhase::HydrateChunk),
            2,
            "hydrate timing is one observation per attempted bounded chunk"
        );
        assert_eq!(
            metrics.phase_sample_count(PathsearchPhase::RefineChunk),
            2,
            "exact-refine timing follows each successfully hydrated bounded chunk"
        );
        assert_eq!(metrics.phase_sample_count(PathsearchPhase::Aggregations), 1);
        assert_eq!(metrics.phase_sample_count(PathsearchPhase::RouteTotal), 1);
    }

    #[tokio::test]
    async fn tiny_bounded_chunk_stays_in_one_statement_in_l3_order() {
        let candidate_source =
            Arc::new(FakeCandidates::returning(&[id(1), id(1), id(2), id(3)], 4));
        let mut fake_pg = FakePg::new(
            vec![item(1, 1, true), item(2, 1, true), item(3, 1, true)],
            HashMap::from([(id(1), 1), (id(2), 1), (id(3), 1)]),
        );
        fake_pg.delayed_ids.extend([id(1), id(2), id(3)]);
        fake_pg.delay = Duration::from_millis(25);
        let pg = Arc::new(fake_pg);
        let mut cfg = config();
        cfg.max_chunk_torrents = 3;
        cfg.refine_file_budget = 3;
        let metrics = Arc::new(PathsearchMetrics::new());
        let composer = Composer::new(candidate_source, pg.clone(), cfg, None)
            .with_metrics(Arc::clone(&metrics));

        let (result, missing) = search(&composer, 10, 0).await;

        assert_eq!(missing, []);
        assert_eq!(
            result
                .items
                .iter()
                .map(|item| item.info_hash)
                .collect::<Vec<_>>(),
            vec![id(1), id(2), id(3)],
            "duplicate candidates collapse without changing L3 order"
        );
        assert_eq!(pg.max_active_hydrations(), 1);
        let hydrate_calls = pg
            .calls()
            .into_iter()
            .filter(|call| call.hydrate.files_data)
            .collect::<Vec<_>>();
        assert_eq!(hydrate_calls.len(), 1);
        assert_eq!(candidate_ids(&hydrate_calls[0].options.filter).len(), 3);
        assert_eq!(
            metrics.phase_sample_count(PathsearchPhase::HydrateChunk),
            1,
            "one statement remains one bounded logical-chunk observation"
        );
        assert_eq!(metrics.phase_sample_count(PathsearchPhase::RefineChunk), 1);
    }

    #[tokio::test]
    async fn four_id_bounded_chunk_hydrates_two_halves_concurrently_in_l3_order() {
        let candidate_source =
            Arc::new(FakeCandidates::returning(&[id(1), id(2), id(3), id(4)], 4));
        let mut fake_pg = FakePg::new(
            vec![
                item(1, 1, true),
                item(2, 1, true),
                item(3, 1, true),
                item(4, 1, true),
            ],
            (1..=4).map(|value| (id(value), 1)).collect(),
        );
        fake_pg.delayed_ids.extend((1..=4).map(id));
        fake_pg.delay = Duration::from_millis(25);
        let pg = Arc::new(fake_pg);
        let mut cfg = config();
        cfg.max_chunk_torrents = 4;
        cfg.refine_file_budget = 4;
        let metrics = Arc::new(PathsearchMetrics::new());
        let composer = Composer::new(candidate_source, pg.clone(), cfg, None)
            .with_metrics(Arc::clone(&metrics));

        let (result, missing) = search(&composer, 10, 0).await;

        assert_eq!(missing, []);
        assert_eq!(
            result
                .items
                .iter()
                .map(|item| item.info_hash)
                .collect::<Vec<_>>(),
            vec![id(1), id(2), id(3), id(4)]
        );
        assert_eq!(pg.max_active_hydrations(), 2);
        let hydrate_calls = pg
            .calls()
            .into_iter()
            .filter(|call| call.hydrate.files_data)
            .collect::<Vec<_>>();
        assert_eq!(hydrate_calls.len(), 2);
        assert!(hydrate_calls
            .iter()
            .all(|call| candidate_ids(&call.options.filter).len() == 2));
        assert_eq!(metrics.phase_sample_count(PathsearchPhase::HydrateChunk), 1);
        assert_eq!(metrics.phase_sample_count(PathsearchPhase::RefineChunk), 1);
    }

    #[tokio::test]
    async fn production_ranked_window_keeps_two_id_chunks_batched() {
        let ids: Vec<InfoHash> = (1..=80).map(id).collect();
        let candidate_source = Arc::new(FakeCandidates::returning(&ids, 80));
        let pg = Arc::new(FakePg::new(
            (1..=80).map(|value| item(value, 1, true)).collect(),
            (1..=80).map(|value| (id(value), 150_000)).collect(),
        ));
        let metrics = Arc::new(PathsearchMetrics::new());
        let composer = Composer::new(candidate_source.clone(), pg.clone(), config(), None)
            .with_metrics(Arc::clone(&metrics));

        let (result, missing) = search(&composer, 20, 0).await;

        assert_eq!(missing, []);
        assert_eq!(result.items.len(), 20);
        assert_eq!(candidate_source.requested_limit.load(Ordering::Relaxed), 80);
        let hydrate_calls = pg
            .calls()
            .into_iter()
            .filter(|call| call.hydrate.files_data)
            .collect::<Vec<_>>();
        assert_eq!(hydrate_calls.len(), 40);
        assert!(hydrate_calls
            .iter()
            .all(|call| candidate_ids(&call.options.filter).len() == 2));
        assert_eq!(
            hydrate_calls
                .iter()
                .flat_map(|call| candidate_ids(&call.options.filter))
                .collect::<Vec<_>>(),
            ids,
            "all 80 candidates hydrate once in exact L3 order"
        );
        assert_eq!(
            metrics.phase_sample_count(PathsearchPhase::HydrateChunk),
            40,
            "40 two-ID logical chunks remain 40 timing observations"
        );
    }

    #[tokio::test]
    async fn retained_file_budget_serves_top_relevance_prefix() {
        let candidate_source = Arc::new(FakeCandidates::returning(&[id(1), id(2)], 2));
        let pg = Arc::new(FakePg::new(
            vec![item(1, 2, true), item(2, 2, true)],
            HashMap::from([(id(1), 2), (id(2), 2)]),
        ));
        let mut cfg = config();
        cfg.refine_file_budget = 2;
        cfg.retained_file_budget = 2;
        let metrics = Arc::new(PathsearchMetrics::new());
        let composer = Composer::new(candidate_source, pg.clone(), cfg, None)
            .with_metrics(Arc::clone(&metrics));

        let (result, missing) = search(&composer, 10, 0).await;

        assert_eq!(missing, [Missing::Memory]);
        assert_eq!(result.items.len(), 1);
        assert_eq!(result.items[0].info_hash, id(1));
        let agg_calls = pg.agg_calls();
        assert_eq!(
            candidate_ids(&agg_calls.last().unwrap().options.filter),
            vec![id(1)]
        );
        assert!(!agg_calls.last().unwrap().hydrate.files_data);
        assert_eq!(metrics.retained_capped_count(), 1);
        assert_eq!(metrics.route_count(RouteResult::Served), 1);
    }

    #[tokio::test]
    async fn unselected_files_are_not_retained_or_charged_to_retained_budgets() {
        let candidate_source = Arc::new(FakeCandidates::returning(&[id(1), id(2)], 2));
        let pg = Arc::new(FakePg::new(
            vec![item(1, 1, true), item(2, 1, true)],
            HashMap::from([(id(1), 1), (id(2), 1)]),
        ));
        let mut cfg = config();
        cfg.retained_file_budget = 1;
        cfg.retained_byte_budget = 1;
        let composer = Composer::new(candidate_source, pg, cfg, None);
        let mut options = query_options();
        options.retain_refine_files = false;

        let answer = composer
            .torrent_content(
                Filters {
                    query: "inception".to_owned(),
                    ..Filters::default()
                },
                options,
                10,
                0,
                Vec::new(),
            )
            .await;
        let (result, missing) = served(answer);

        assert_eq!(missing, []);
        assert_eq!(result.items.len(), 2);
        assert!(result.items.iter().all(|item| item.refine_files.is_empty()));
        assert!(result
            .items
            .iter()
            .all(|item| item.torrent.files_data.is_none()));
    }

    #[tokio::test]
    async fn retained_byte_budget_accepts_exact_boundary_and_caps_plus_one() {
        let files = vec![file(0, "inception/movie.mkv", "mkv", 1)];
        let retained_bytes = u64::try_from(files[0].owned_string_bytes()).unwrap();

        for (budget, expected_items, expected_caps) in [
            (retained_bytes, 1, 0),
            (retained_bytes.saturating_sub(1), 0, 1),
        ] {
            let candidates = Arc::new(FakeCandidates::returning(&[id(1)], 1));
            let pg = Arc::new(FakePg::new(
                vec![item_with_files(1, files.clone())],
                HashMap::from([(id(1), 1)]),
            ));
            let metrics = Arc::new(PathsearchMetrics::new());
            let mut cfg = config();
            cfg.retained_byte_budget = budget;
            let composer =
                Composer::new(candidates, pg, cfg, None).with_metrics(Arc::clone(&metrics));

            let (result, missing) = search(&composer, 10, 0).await;

            let capped = expected_caps > 0;
            assert_eq!(missing.contains(&Missing::Memory), capped);
            assert_eq!(missing.len(), usize::from(capped));
            assert_eq!(result.items.len(), expected_items);
            assert_eq!(metrics.retained_capped_count(), expected_caps);
        }
    }

    #[tokio::test]
    async fn decoded_byte_budget_charges_nonmatches_before_later_candidates() {
        let first_path = "x".repeat(128);
        let second_path = format!("inception{}", "y".repeat(119));
        let first = item_with_files(1, vec![file(0, &first_path, "mkv", 1)]);
        let second = item_with_files(2, vec![file(0, &second_path, "mkv", 1)]);
        let raw_len = decompressed_blob_len(&first);
        assert_eq!(raw_len, decompressed_blob_len(&second));

        for (budget, expected_items, expected_caps) in [(raw_len * 2, 0, 1), (raw_len * 4, 1, 0)] {
            let candidates = Arc::new(FakeCandidates::returning(&[id(1), id(2)], 2));
            let pg = Arc::new(FakePg::new(
                vec![first.clone(), second.clone()],
                HashMap::from([(id(1), 1), (id(2), 1)]),
            ));
            let metrics = Arc::new(PathsearchMetrics::new());
            let mut cfg = config();
            cfg.max_refine_decompressed_bytes = raw_len;
            cfg.refine_decoded_byte_budget = budget;
            let composer =
                Composer::new(candidates, pg, cfg, None).with_metrics(Arc::clone(&metrics));

            let (result, missing) = search(&composer, 10, 0).await;

            let capped = expected_caps > 0;
            assert_eq!(missing.contains(&Missing::Memory), capped);
            assert_eq!(missing.len(), usize::from(capped));
            assert_eq!(result.items.len(), expected_items);
            assert_eq!(metrics.retained_capped_count(), expected_caps);
        }
    }

    #[tokio::test]
    async fn decompression_ceiling_bounds_a_high_expansion_candidate() {
        let files = vec![file(
            0,
            &format!("inception/{}", "x".repeat(8_192)),
            "mkv",
            1,
        )];
        let candidates = Arc::new(FakeCandidates::returning(&[id(1)], 1));
        let pg = Arc::new(FakePg::new(
            vec![item_with_files(1, files)],
            HashMap::from([(id(1), 1)]),
        ));
        let metrics = Arc::new(PathsearchMetrics::new());
        let mut cfg = config();
        cfg.max_refine_decompressed_bytes = 128;
        cfg.refine_decoded_byte_budget = 1_024;
        let composer = Composer::new(candidates, pg, cfg, None).with_metrics(Arc::clone(&metrics));

        let (result, missing) = search(&composer, 10, 0).await;

        assert_eq!(missing, [Missing::Memory]);
        assert!(result.items.is_empty());
        assert!(result.total_count_is_estimate);
        assert_eq!(metrics.retained_capped_count(), 1);
    }

    #[tokio::test]
    async fn compressed_blob_ceiling_declines_before_sqlx_hydration() {
        let mut oversized = item(1, 1, true);
        oversized.torrent.files_data = Some(vec![0_u8; 129]);
        let candidates = Arc::new(FakeCandidates::returning(&[id(1)], 1));
        let pg = Arc::new(FakePg::new(vec![oversized], HashMap::from([(id(1), 1)])));
        let metrics = Arc::new(PathsearchMetrics::new());
        let mut cfg = config();
        cfg.max_refine_decompressed_bytes = 128;
        cfg.refine_decoded_byte_budget = 1_024;
        let backend: Arc<dyn PgSearchBackend> = pg.clone();
        let composer =
            Composer::new(candidates, backend, cfg, None).with_metrics(Arc::clone(&metrics));

        let (result, missing) = search(&composer, 10, 0).await;

        assert_eq!(missing, [Missing::LargeTorrents]);
        assert!(result.items.is_empty());
        assert!(result.total_count_is_estimate);
        assert!(
            pg.calls().is_empty(),
            "oversized bytea must not be selected"
        );
        assert_eq!(metrics.retained_capped_count(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn route_deadline_serves_accumulated_prefix_not_pg_fallback() {
        let candidate_source = Arc::new(FakeCandidates::returning(&[id(1), id(2)], 2));
        let mut fake_pg = FakePg::new(
            vec![item(1, 1, true), item(2, 1, true)],
            HashMap::from([(id(1), 1), (id(2), 1)]),
        );
        fake_pg.delayed_ids.insert(id(2));
        fake_pg.delay = Duration::from_millis(100);
        let pg = Arc::new(fake_pg);
        let mut cfg = config();
        cfg.max_chunk_torrents = 1;
        cfg.route_timeout = Duration::from_millis(20);
        let metrics = Arc::new(PathsearchMetrics::new());
        let composer =
            Composer::new(candidate_source, pg, cfg, None).with_metrics(Arc::clone(&metrics));

        let (result, missing) = search(&composer, 10, 0).await;

        assert_eq!(missing, [Missing::Time, Missing::Facets]);
        assert_eq!(result.items.len(), 1);
        assert_eq!(result.items[0].info_hash, id(1));
        assert!(result.total_count_is_estimate);
        assert_eq!(metrics.deadline_capped_count(), 1);
        assert_eq!(metrics.route_count(RouteResult::Served), 1);
        assert_eq!(
            metrics.phase_sample_count(PathsearchPhase::Aggregations),
            0,
            "an expired route deadline must not emit an aggregation observation"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_time_limit_without_any_row_is_an_error() {
        let candidates = Arc::new(FakeCandidates::returning(&[id(1)], 1));
        let mut fake_pg = FakePg::new(vec![item(1, 1, true)], HashMap::from([(id(1), 1)]));
        fake_pg.delayed_ids.insert(id(1));
        fake_pg.delay = Duration::from_millis(100);
        let mut cfg = config();
        cfg.route_timeout = Duration::from_millis(20);
        let metrics = Arc::new(PathsearchMetrics::new());
        let composer = Composer::new(candidates, Arc::new(fake_pg), cfg, None)
            .with_metrics(Arc::clone(&metrics));

        assert!(matches!(
            ask(&composer, 10, 0).await,
            Err(crate::Error::TimedOut)
        ));
        let rows = composer
            .files(
                Filters {
                    query: "inception".to_owned(),
                    ..Filters::default()
                },
                query_options(),
                10,
                0,
                Vec::new(),
            )
            .await;
        assert!(matches!(rows, Err(crate::Error::TimedOut)));
        assert_eq!(metrics.route_count(RouteResult::Error), 2);
        assert_eq!(metrics.deadline_capped_count(), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn an_index_that_is_too_slow_declines() {
        let mut candidates = FakeCandidates::returning(&[id(1)], 1);
        candidates.delay = Duration::from_millis(100);
        let pg = Arc::new(FakePg::new(
            vec![item(1, 1, true)],
            HashMap::from([(id(1), 1)]),
        ));
        let mut cfg = config();
        cfg.route_timeout = Duration::from_millis(20);
        let composer = Composer::new(Arc::new(candidates), pg, cfg, None);
        assert_declined(&composer, Reason::IndexTimedOut).await;
    }

    #[tokio::test]
    async fn saturated_refine_slot_sheds_multi_and_single_chunk_routes() {
        let candidates = Arc::new(FakeCandidates::returning(&[id(1), id(2)], 2));
        let pg = Arc::new(FakePg::new(
            vec![item(1, 1, true), item(2, 1, true)],
            HashMap::from([(id(1), 1), (id(2), 1)]),
        ));
        let mut cfg = config();
        cfg.max_chunk_torrents = 1;
        cfg.slot_wait = Some(Duration::from_millis(1));
        let metrics = Arc::new(PathsearchMetrics::new());
        let composer = Composer::new(candidates, pg, cfg, None).with_metrics(Arc::clone(&metrics));
        let held = composer.refine_slots.acquire().await.unwrap();

        assert!(matches!(
            ask(&composer, 10, 0).await,
            Err(crate::Error::Busy)
        ));

        assert_eq!(metrics.shed_count(), 1);
        assert_eq!(metrics.route_count(RouteResult::Error), 1);
        assert_eq!(
            metrics.phase_sample_count(PathsearchPhase::RefineSlotWait),
            1
        );
        drop(held);

        let candidates = Arc::new(FakeCandidates::returning(&[id(1), id(2)], 2));
        let pg = Arc::new(FakePg::new(
            vec![item(1, 1, true), item(2, 1, true)],
            HashMap::from([(id(1), 1), (id(2), 1)]),
        ));
        let mut cfg = config();
        cfg.max_chunk_torrents = 2;
        cfg.slot_wait = Some(Duration::from_millis(1));
        let composer = Composer::new(candidates, pg, cfg, None).with_metrics(Arc::clone(&metrics));
        let held = composer.refine_slots.acquire().await.unwrap();

        assert!(matches!(
            ask(&composer, 10, 0).await,
            Err(crate::Error::Busy)
        ));

        assert_eq!(metrics.shed_count(), 2);
        assert_eq!(metrics.route_count(RouteResult::Error), 2);
        assert_eq!(metrics.route_count(RouteResult::Served), 0);
        assert_eq!(
            metrics.phase_sample_count(PathsearchPhase::RefineSlotWait),
            2
        );

        // The other routes read candidates in the same slots.
        let filters = Filters {
            query: "inception".to_owned(),
            ..Filters::default()
        };
        let rows = composer
            .files(filters.clone(), query_options(), 10, 0, Vec::new())
            .await;
        assert!(matches!(rows, Err(crate::Error::Busy)));
        let paths = composer.path_groups(filters, query_options(), 10, 0).await;
        assert!(matches!(paths, Err(crate::Error::Busy)));
        drop(held);

        // Without a wait, a free slot is still taken.
        let candidates = Arc::new(FakeCandidates::returning(&[id(1)], 1));
        let pg = Arc::new(FakePg::new(
            vec![item(1, 1, true)],
            HashMap::from([(id(1), 1)]),
        ));
        let mut cfg = config();
        cfg.slot_wait = Some(Duration::ZERO);
        let composer = Composer::new(candidates, pg, cfg, None);
        let (result, _) = search(&composer, 10, 0).await;
        assert_eq!(result.items.len(), 1);
    }

    #[tokio::test]
    async fn empty_refined_set_skips_aggregation_backend_and_phase_observation() {
        let candidates = Arc::new(FakeCandidates::returning(&[id(1)], 1));
        let pg = Arc::new(FakePg::new(
            vec![item(1, 1, false)],
            HashMap::from([(id(1), 1)]),
        ));
        let metrics = Arc::new(PathsearchMetrics::new());
        let composer = Composer::new(candidates, pg.clone(), config(), None)
            .with_metrics(Arc::clone(&metrics));

        let (result, missing) = search(&composer, 10, 0).await;

        assert_eq!(missing, []);
        assert!(result.items.is_empty());
        assert!(result.aggregations.is_empty());
        assert_eq!(pg.calls().len(), 1, "only the hydrate backend should run");
        assert!(
            pg.agg_calls().is_empty(),
            "an empty refined set must not reach the grouped aggregation backend"
        );
        assert_eq!(
            metrics.phase_sample_count(PathsearchPhase::Aggregations),
            0,
            "an empty refined set must not emit an aggregation observation"
        );
        assert_eq!(metrics.phase_sample_count(PathsearchPhase::HydrateChunk), 1);
        assert_eq!(metrics.phase_sample_count(PathsearchPhase::RefineChunk), 1);
    }

    #[tokio::test]
    async fn refined_aggregation_error_serves_items_and_is_observable() {
        let candidates = Arc::new(FakeCandidates::returning(&[id(1)], 1));
        let mut fake_pg = FakePg::new(vec![item(1, 1, true)], HashMap::from([(id(1), 1)]));
        fake_pg.fail_aggregations = true;
        let metrics = Arc::new(PathsearchMetrics::new());
        let composer = Composer::new(candidates, Arc::new(fake_pg), config(), None)
            .with_metrics(Arc::clone(&metrics));

        let (result, missing) = search(&composer, 10, 0).await;

        assert_eq!(missing, [Missing::Facets]);
        assert_eq!(result.items.len(), 1);
        assert!(result.aggregations.is_empty());
        assert_eq!(metrics.agg_error_count(), 1);
        assert_eq!(metrics.route_count(RouteResult::Served), 1);
        assert_eq!(metrics.route_count(RouteResult::Error), 0);
    }

    #[tokio::test]
    async fn large_candidate_load_has_zero_unbounded_refines() {
        const CANDIDATES: usize = 200;
        const FILES_EACH: usize = 5;
        const CHUNK_FILE_BUDGET: u32 = 25;
        const RETAINED_FILE_BUDGET: u32 = 100;

        let ids = (1..=CANDIDATES)
            .map(|value| id(u8::try_from(value).expect("candidate id fits in u8")))
            .collect::<Vec<_>>();
        let items = (1..=CANDIDATES)
            .map(|value| {
                item(
                    u8::try_from(value).expect("candidate id fits in u8"),
                    FILES_EACH,
                    true,
                )
            })
            .collect::<Vec<_>>();
        let counts = ids
            .iter()
            .copied()
            .map(|info_hash| (info_hash, i64::try_from(FILES_EACH).unwrap()))
            .collect::<HashMap<_, _>>();
        let candidate_source = Arc::new(FakeCandidates::returning(&ids, 1_000_000));
        let pg = Arc::new(FakePg::new(items, counts.clone()));
        let metrics = Arc::new(PathsearchMetrics::new());
        let mut cfg = config();
        cfg.max_candidates = u32::try_from(CANDIDATES).unwrap();
        cfg.max_decode_candidates = u32::try_from(CANDIDATES).unwrap();
        cfg.max_refine_files = CHUNK_FILE_BUDGET;
        cfg.refine_file_budget = CHUNK_FILE_BUDGET;
        cfg.max_chunk_torrents = u32::try_from(CANDIDATES).unwrap();
        cfg.retained_file_budget = RETAINED_FILE_BUDGET;
        let composer = Composer::new(candidate_source.clone(), pg.clone(), cfg, None)
            .with_metrics(Arc::clone(&metrics));

        let (result, missing) = search(&composer, 50, 0).await;

        assert_eq!(missing, [Missing::Memory]);
        assert!(result.total_count_is_estimate);
        assert_eq!(
            candidate_source.requested_limit.load(Ordering::Relaxed),
            200
        );
        assert_eq!(result.items.len(), 20);
        assert_eq!(
            result
                .items
                .iter()
                .map(|item| item.refine_files.len())
                .sum::<usize>(),
            usize::try_from(RETAINED_FILE_BUDGET).unwrap()
        );
        assert!(result
            .items
            .iter()
            .all(|item| item.torrent.files_data.is_none()));

        let hydrate_calls = pg
            .calls()
            .into_iter()
            .filter(|call| call.hydrate.files_data)
            .collect::<Vec<_>>();
        assert_eq!(
            hydrate_calls.len(),
            10,
            "five bounded logical chunks each hydrate through two concurrent halves"
        );
        for call in &hydrate_calls {
            let ids = candidate_ids(&call.options.filter);
            let files = ids.iter().map(|info_hash| counts[info_hash]).sum::<i64>();
            assert!(
                files <= i64::from(CHUNK_FILE_BUDGET),
                "one hydration decoded {files} files above the chunk budget"
            );
            assert!(ids.len() <= 3);
        }
        assert_eq!(
            hydrate_calls
                .iter()
                .map(|call| candidate_ids(&call.options.filter).len())
                .sum::<usize>(),
            25,
            "the route must stop after one bounded lookahead chunk, not refine all 200 candidates"
        );
        assert_eq!(metrics.retained_capped_count(), 1);
        assert_eq!(metrics.deadline_capped_count(), 0);
        assert_eq!(metrics.shed_count(), 0);
        assert_eq!(metrics.route_count(RouteResult::Served), 1);
    }

    #[tokio::test]
    async fn unknown_summary_count_is_budgeted_at_cap_and_post_decode_guarded() {
        let candidates = Arc::new(FakeCandidates::returning(&[id(1), id(2)], 2));
        let pg = Arc::new(FakePg::new(
            vec![item(1, 4, true), item(2, 1, true)],
            HashMap::from([(id(2), 1)]),
        ));
        let mut cfg = config();
        cfg.max_refine_files = 3;
        cfg.refine_file_budget = 3;
        let metrics = Arc::new(PathsearchMetrics::new());
        let composer = Composer::new(candidates, pg, cfg, None).with_metrics(Arc::clone(&metrics));

        let (result, missing) = search(&composer, 10, 0).await;

        assert_eq!(missing, [Missing::LargeTorrents]);
        assert_eq!(result.items.len(), 1);
        assert_eq!(result.items[0].info_hash, id(2));
        assert_eq!(metrics.refine_declined_count(), 1);
        assert_eq!(metrics.route_count(RouteResult::Served), 1);
    }

    #[test]
    fn effective_per_torrent_cap_cannot_exceed_transient_or_retained_budgets() {
        let candidates = Arc::new(FakeCandidates::returning(&[], 0));
        let pg = Arc::new(FakePg::new(Vec::new(), HashMap::new()));
        let mut cfg = config();
        cfg.max_refine_files = 100;
        cfg.refine_file_budget = 50;
        cfg.retained_file_budget = 25;
        let composer = Composer::new(candidates, pg, cfg, None);

        assert_eq!(composer.effective_file_cap(), 25);
    }

    #[test]
    fn hostile_permit_and_duration_values_are_clamped_without_panicking() {
        let candidates = Arc::new(FakeCandidates::returning(&[], 0));
        let pg = Arc::new(FakePg::new(Vec::new(), HashMap::new()));
        let mut cfg = config();
        cfg.max_concurrent_refines = usize::MAX;
        cfg.route_timeout = Duration::MAX;
        cfg.slot_wait = Some(Duration::MAX);
        let composer = Composer::new(candidates, pg, cfg, None);

        assert_eq!(
            composer.refine_slots.available_permits(),
            Semaphore::MAX_PERMITS
        );
        let now = Instant::now();
        assert!(now.checked_add(Duration::MAX).is_none());
        assert_eq!(composer.route_deadline(now), now);
        let route_deadline = now
            .checked_add(Duration::from_secs(1))
            .expect("small deadline must fit");
        assert_eq!(composer.slot_deadline(now, route_deadline), route_deadline);

        let candidates = Arc::new(FakeCandidates::returning(&[], 0));
        let pg = Arc::new(FakePg::new(Vec::new(), HashMap::new()));
        let mut cfg = config();
        cfg.max_concurrent_refines = 0;
        let composer = Composer::new(candidates, pg, cfg, None);
        assert!(composer.refine_slots.available_permits() >= 1);
    }

    #[tokio::test]
    async fn dependency_errors_and_unobtainable_files_fail_safe_to_pg() {
        let mut failing_l3 = FakeCandidates::returning(&[id(1)], 1);
        failing_l3.fail = true;
        let pg = Arc::new(FakePg::new(
            vec![item(1, 1, true)],
            HashMap::from([(id(1), 1)]),
        ));
        let metrics = Arc::new(PathsearchMetrics::new());
        let composer = Composer::new(Arc::new(failing_l3), pg, config(), None)
            .with_metrics(Arc::clone(&metrics));
        assert_declined(&composer, Reason::IndexFailed).await;
        assert_eq!(metrics.phase_sample_count(PathsearchPhase::CandidateIds), 1);
        assert_eq!(
            metrics.phase_sample_count(PathsearchPhase::RouteTotal),
            1,
            "RAII route timing must survive an early candidate error return"
        );
        for phase in [
            PathsearchPhase::RefineMetadata,
            PathsearchPhase::RefineSlotWait,
            PathsearchPhase::HydrateChunk,
            PathsearchPhase::RefineChunk,
            PathsearchPhase::Aggregations,
        ] {
            assert_eq!(metrics.phase_sample_count(phase), 0);
        }

        let candidates = Arc::new(FakeCandidates::returning(&[id(1)], 1));
        let mut failing_counts = FakePg::new(vec![item(1, 1, true)], HashMap::new());
        failing_counts.fail_counts = true;
        let composer = Composer::new(candidates, Arc::new(failing_counts), config(), None);
        assert_declined(&composer, Reason::CandidatesUnreadable).await;

        let candidates = Arc::new(FakeCandidates::returning(&[id(1)], 1));
        let mut missing = item(1, 1, true);
        missing.torrent.files_data = None;
        let pg = Arc::new(FakePg::new(vec![missing], HashMap::from([(id(1), 1)])));
        let composer = Composer::new(candidates, pg, config(), None);
        assert_declined(&composer, Reason::CandidatesUnreadable).await;

        let candidates = Arc::new(FakeCandidates::returning(&[id(1)], 1));
        let mut failing_search = FakePg::new(vec![item(1, 1, true)], HashMap::from([(id(1), 1)]));
        failing_search.fail_search = true;
        let metrics = Arc::new(PathsearchMetrics::new());
        let composer = Composer::new(candidates, Arc::new(failing_search), config(), None)
            .with_metrics(Arc::clone(&metrics));
        assert_declined(&composer, Reason::CandidatesUnreadable).await;
        assert_eq!(metrics.phase_sample_count(PathsearchPhase::HydrateChunk), 1);
        assert_eq!(
            metrics.phase_sample_count(PathsearchPhase::RefineChunk),
            0,
            "failed hydration must not emit an exact-refine observation"
        );
        assert_eq!(metrics.phase_sample_count(PathsearchPhase::Aggregations), 0);
    }

    #[tokio::test]
    async fn zero_candidates_are_authoritative_only_while_health_gate_is_healthy() {
        let pg = Arc::new(FakePg::new(Vec::new(), HashMap::new()));
        let unhealthy: HealthGate = Arc::new(|| Trust::Unavailable);
        let composer = Composer::new(
            Arc::new(FakeCandidates::returning(&[], 0)),
            pg.clone(),
            config(),
            Some(unhealthy),
        );
        assert_declined(&composer, Reason::IndexUnavailable).await;

        // It is trusted when the search starts, and not any more when the index has replied.
        let asked = AtomicU32::new(0);
        let falls_behind: HealthGate =
            Arc::new(move || match asked.fetch_add(1, Ordering::Relaxed) {
                0 => Trust::Trusted,
                _ => Trust::Behind,
            });
        let composer = Composer::new(
            Arc::new(FakeCandidates::returning(&[], 0)),
            pg.clone(),
            config(),
            Some(falls_behind),
        );
        assert_declined(&composer, Reason::IndexBehind).await;

        let healthy: HealthGate = Arc::new(|| Trust::Trusted);
        let composer = Composer::new(
            Arc::new(FakeCandidates::returning(&[], 0)),
            pg,
            config(),
            Some(healthy),
        );
        let (result, missing) = search(&composer, 10, 0).await;
        assert_eq!(missing, []);
        assert!(result.items.is_empty());
        assert!(result.total_count_is_estimate);
    }

    #[tokio::test]
    async fn files_are_checked_ordered_paged_and_counted() {
        let candidates = Arc::new(FakeCandidates::returning(&[id(1), id(2), id(3)], 3));
        let pg = Arc::new(FakePg::new(
            vec![
                item_with_files(
                    1,
                    vec![
                        file(0, "Movies/Zeta/movie.mkv", "mkv", 900),
                        file(1, "Movies/Zeta/movie.txt", "txt", 1_200),
                        file(2, "Movies/Zeta/tiny-movie.mkv", "mkv", 100),
                    ],
                ),
                item_with_files(2, vec![file(0, "Shows/Other/other.mkv", "mkv", 800)]),
                item_with_files(3, vec![file(0, "Movies/Alpha/movie.mkv", "", 500)]),
            ],
            HashMap::from([(id(1), 3), (id(2), 1), (id(3), 1)]),
        ));
        let composer = Composer::new(candidates.clone(), pg, config(), None);

        let answer = composer
            .files(
                Filters {
                    query: "movie".to_owned(),
                    extensions: vec!["MKV".to_owned()],
                    min_size: 200,
                    max_size: Some(1_000),
                },
                query_options(),
                1,
                0,
                vec![FileOrder {
                    by: FileOrderBy::Path,
                    descending: false,
                }],
            )
            .await;

        let (result, missing) = served(answer);
        assert_eq!(missing, []);
        assert_eq!(result.total_count, 2);
        assert!(!result.total_count_is_estimate);
        assert!(!result.more_match);
        assert!(result.has_next_page);
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0].info_hash, id(3));
        assert_eq!(result.rows[0].path, "Movies/Alpha/movie.mkv");
        assert_eq!(result.rows[0].extension, "mkv");
        assert_eq!(result.rows[0].size, 500);
        assert!(result.rows[0].torrent_content.torrent.files_data.is_none());
        assert!(result.rows[0].torrent_content.refine_files.is_empty());
        // The page has one file, and still all torrents are read that may be.
        assert_eq!(
            candidates.requested_limit.load(Ordering::Relaxed),
            config().max_decode_candidates
        );
    }

    /// Pages of files, one after the other, are the one list.
    #[tokio::test]
    async fn all_pages_of_files_and_paths_come_from_the_same_torrents() {
        let numbers: Vec<u8> = (1..=9).collect();
        let ids: Vec<_> = numbers.iter().map(|number| id(*number)).collect();
        let torrents = numbers.iter().map(|number| {
            // The later the index names a torrent, the larger is its file, and so it comes earlier.
            let path = format!("movie-{number}.mkv");
            item_with_files(*number, vec![file(0, &path, "mkv", u64::from(*number))])
        });
        let pg = FakePg::new(
            torrents.collect(),
            ids.iter().map(|hash| (*hash, 1)).collect(),
        );
        let mut cfg = config();
        cfg.max_decode_candidates = 7;
        let candidates = Arc::new(FakeCandidates::returning(&ids, 9));
        let composer = Composer::new(candidates, Arc::new(pg), cfg, None);
        let filters = Filters {
            query: "movie".to_owned(),
            ..Filters::default()
        };

        let (mut files, mut paths) = (Vec::new(), Vec::new());
        for offset in [0, 3, 6, 9] {
            let answer = composer.files(filters.clone(), query_options(), 3, offset, Vec::new());
            let (page, missing) = served(answer.await);
            assert_eq!(missing, []);
            assert_eq!((page.total_count, page.total_count_is_estimate), (7, true));
            assert!(page.more_match);
            assert_eq!(page.has_next_page, offset < 6, "after {offset} files");
            files.extend(page.rows.into_iter().map(|row| row.size));

            let answer = composer.path_groups(filters.clone(), query_options(), 3, offset);
            let (page, missing) = served(answer.await);
            assert_eq!(missing, []);
            assert!(page.more_match);
            assert_eq!(page.has_next_page, offset < 6, "after {offset} paths");
            paths.extend(page.groups.into_iter().map(|group| group.info_hashes));
        }
        assert_eq!(files, [7, 6, 5, 4, 3, 2, 1]);
        let read = ids[..7].iter().map(|hash| vec![*hash]);
        assert_eq!(paths, read.collect::<Vec<_>>());
    }

    /// It has a row for each of them, with the same files.
    #[tokio::test]
    async fn the_files_of_a_torrent_with_two_contents_are_there_once() {
        let files = || {
            vec![
                file(0, "movie-1.mkv", "mkv", 2),
                file(1, "movie-2.mkv", "mkv", 1),
            ]
        };
        let row = |title: &str, saved| {
            let mut row = item_with_files(1, files());
            row.title = title.to_owned();
            row.torrent_content_updated_at = UnixMicros(saved);
            row
        };
        let rows = vec![row("first", 1), row("last", 3), row("second", 2)];
        let pg = FakePg::new(rows, HashMap::from([(id(1), 2)]));
        let candidates = Arc::new(FakeCandidates::returning(&[id(1)], 1));
        let composer = Composer::new(candidates, Arc::new(pg), config(), None);
        let filters = Filters {
            query: "movie".to_owned(),
            ..Filters::default()
        };
        let answer = composer.files(filters, query_options(), 10, 0, Vec::new());
        let (page, _) = served(answer.await);
        let rows: Vec<_> = page
            .rows
            .iter()
            .map(|row| (row.path.as_str(), row.torrent_content.title.as_str()))
            .collect();
        assert_eq!(rows, [("movie-1.mkv", "last"), ("movie-2.mkv", "last")]);
        assert_eq!(page.total_count, 2);
    }

    #[tokio::test]
    async fn files_have_an_order_by_themselves_and_by_their_torrents() {
        let mut missing = item_with_files(1, vec![file(0, "movie-missing.mkv", "mkv", 100)]);
        // The numbers of the sources would give the opposite order.
        missing.torrent_content.seeders = None;
        missing.max_source_seeders = Some(100);
        missing.published_at = UnixMicros(10);
        missing.torrent_content_updated_at = UnixMicros(30);
        missing.dht_last_seen_at = None;
        let mut newest = item_with_files(2, vec![file(0, "movie-new.mkv", "mkv", 900)]);
        newest.torrent_content.seeders = Some(19);
        newest.max_source_seeders = Some(1);
        newest.published_at = UnixMicros(30);
        newest.torrent_content_updated_at = UnixMicros(10);
        newest.dht_last_seen_at = Some(UnixMicros(30));
        let mut older = item_with_files(3, vec![file(0, "movie-old.mkv", "mkv", 500)]);
        older.torrent_content.seeders = Some(8);
        older.max_source_seeders = Some(50);
        older.published_at = UnixMicros(20);
        older.torrent_content_updated_at = UnixMicros(20);
        older.dht_last_seen_at = Some(UnixMicros(20));

        let candidates = Arc::new(FakeCandidates::returning(&[id(1), id(2), id(3)], 3));
        let pg = Arc::new(FakePg::new(
            vec![missing, newest, older],
            HashMap::from([(id(1), 1), (id(2), 1), (id(3), 1)]),
        ));
        let composer = Composer::new(candidates, pg, config(), None);
        let filters = Filters {
            query: "movie".to_owned(),
            ..Filters::default()
        };

        let (default, _) = served(
            composer
                .files(filters.clone(), query_options(), 3, 0, Vec::new())
                .await,
        );
        assert_eq!(
            default
                .rows
                .iter()
                .map(|row| row.info_hash)
                .collect::<Vec<_>>(),
            vec![id(2), id(3), id(1)]
        );

        for (by, expected) in [
            (FileOrderBy::LastSeen, vec![id(2), id(3), id(1)]),
            (FileOrderBy::Seeders, vec![id(2), id(3), id(1)]),
            (FileOrderBy::PublishedAt, vec![id(2), id(3), id(1)]),
            (FileOrderBy::UpdatedAt, vec![id(1), id(3), id(2)]),
        ] {
            let order = vec![FileOrder {
                by,
                descending: true,
            }];
            let answer = composer.files(filters.clone(), query_options(), 3, 0, order);
            let (result, _) = served(answer.await);
            assert_eq!(
                result
                    .rows
                    .iter()
                    .map(|row| row.info_hash)
                    .collect::<Vec<_>>(),
                expected,
                "ordered by {by:?}"
            );
        }
    }

    #[tokio::test]
    async fn collapse_groups_exact_paths_across_chunks_in_candidate_order() {
        let candidates = Arc::new(FakeCandidates::returning(&[id(1), id(2), id(3)], 3));
        let pg = Arc::new(FakePg::new(
            vec![
                item_with_files(
                    1,
                    vec![
                        file(0, "a/Movie.mkv", "mkv", 1),
                        file(1, "a/sample.txt", "txt", 1),
                        file(2, "a/Movie.mkv", "mkv", 1),
                    ],
                ),
                item_with_files(
                    2,
                    vec![
                        file(0, "c/movie.mkv", "mkv", 2),
                        file(1, "b/movie.mkv", "mkv", 2),
                    ],
                ),
                item_with_files(3, vec![file(0, "a/Movie.mkv", "mkv", 3)]),
            ],
            HashMap::from([(id(1), 3), (id(2), 2), (id(3), 1)]),
        ));
        let mut cfg = config();
        cfg.max_chunk_torrents = 1;
        let composer = Composer::new(candidates, pg, cfg, None);

        let answer = composer
            .path_groups(
                Filters {
                    query: "movie".to_owned(),
                    ..Filters::default()
                },
                query_options(),
                10,
                0,
            )
            .await;

        let (PathGroups { groups, .. }, missing) = served(answer);
        assert_eq!(missing, []);
        let paths: Vec<_> = groups.iter().map(|group| group.path.as_str()).collect();
        assert_eq!(paths, ["a/Movie.mkv", "b/movie.mkv", "c/movie.mkv"]);
        assert_eq!(groups[0].info_hashes, vec![id(1), id(3)]);
        assert_eq!(groups[1].info_hashes, vec![id(2)]);
    }

    #[tokio::test]
    async fn path_typeahead_dedupes_case_insensitively_and_counts_torrents() {
        let candidates = Arc::new(FakeCandidates::returning(&[id(1), id(2), id(3)], 3));
        let pg = Arc::new(FakePg::new(
            vec![
                item_with_files(
                    1,
                    vec![
                        file(0, "Movies/Inception/movie.mkv", "mkv", 1),
                        file(1, "Movies/INCEPTION/sample.mkv", "mkv", 1),
                    ],
                ),
                item_with_files(2, vec![file(0, "Movies/Interstellar/movie.mkv", "mkv", 1)]),
                item_with_files(3, vec![file(0, "Movies/Inception/bonus.mkv", "mkv", 1)]),
            ],
            HashMap::from([(id(1), 2), (id(2), 1), (id(3), 1)]),
        ));
        let composer = Composer::new(candidates, pg, config(), None);

        let answer = composer
            .path_typeahead("Movies/I".to_owned(), query_options(), 2)
            .await;

        let (suggestions, missing) = served(answer);
        assert_eq!(missing, []);
        // Capital letters come first.
        assert_eq!(suggestions, vec!["INCEPTION", "Interstellar"]);
        assert_eq!(
            next_path_segment("Movies/", "Movies/Inception/movie.mkv"),
            Some("Inception".to_owned())
        );
        assert_eq!(
            next_path_segment("ception", "Movies/Inception/movie.mkv"),
            Some("Inception".to_owned())
        );
    }

    #[tokio::test]
    async fn c4_retained_budget_stops_after_one_bounded_lookahead_chunk() {
        let candidates = Arc::new(FakeCandidates::returning(&[id(1), id(2), id(3)], 3));
        let pg = Arc::new(FakePg::new(
            vec![item(1, 4, true), item(2, 4, true), item(3, 4, true)],
            HashMap::from([(id(1), 4), (id(2), 4), (id(3), 4)]),
        ));
        let metrics = Arc::new(PathsearchMetrics::new());
        let mut cfg = config();
        cfg.refine_file_budget = 4;
        cfg.max_chunk_torrents = 1;
        cfg.retained_file_budget = 5;
        let composer =
            Composer::new(candidates, pg.clone(), cfg, None).with_metrics(Arc::clone(&metrics));

        let answer = composer
            .files(
                Filters {
                    query: "inception".to_owned(),
                    ..Filters::default()
                },
                query_options(),
                20,
                0,
                Vec::new(),
            )
            .await;

        let (result, missing) = served(answer);
        assert_eq!(missing, [Missing::Memory]);
        assert_eq!(result.rows.len(), 5);
        assert!(result.total_count_is_estimate);
        let hydrate_calls = pg
            .calls()
            .into_iter()
            .filter(|call| call.hydrate.files_data)
            .collect::<Vec<_>>();
        assert_eq!(hydrate_calls.len(), 2);
        assert!(hydrate_calls
            .iter()
            .all(|call| candidate_ids(&call.options.filter).len() == 1));
        assert_eq!(metrics.retained_capped_count(), 1);
        assert_eq!(metrics.route_count(RouteResult::Served), 1);
    }

    #[tokio::test]
    async fn each_answer_says_that_there_was_no_memory_for_all() {
        let candidates = Arc::new(FakeCandidates::returning(&[id(1)], 1));
        let pg = Arc::new(FakePg::new(
            vec![item_with_files(
                1,
                vec![file(0, "inception/long-path.mkv", "mkv", 1)],
            )],
            HashMap::from([(id(1), 1)]),
        ));
        let metrics = Arc::new(PathsearchMetrics::new());
        let mut cfg = config();
        cfg.retained_byte_budget = 1;
        let composer = Composer::new(candidates, pg, cfg, None).with_metrics(Arc::clone(&metrics));
        let filters = Filters {
            query: "inception".to_owned(),
            ..Filters::default()
        };

        let answer = composer.files(filters.clone(), query_options(), 10, 0, Vec::new());
        let (files, missing) = served(answer.await);
        assert_eq!(missing, [Missing::Memory]);
        assert!(files.rows.is_empty());
        assert!(files.total_count_is_estimate);

        let answer = composer.path_groups(filters, query_options(), 10, 0);
        let (paths, missing) = served(answer.await);
        assert_eq!(missing, [Missing::Memory]);
        assert_eq!(paths, PathGroups::default());

        let answer = composer.path_typeahead("inception".to_owned(), query_options(), 10);
        let (suggestions, missing) = served(answer.await);
        assert_eq!(missing, [Missing::Memory]);
        assert!(suggestions.is_empty());

        assert_eq!(metrics.retained_capped_count(), 3);
        assert_eq!(metrics.route_count(RouteResult::Served), 3);
    }

    #[tokio::test(start_paused = true)]
    async fn c4_deadline_serves_accumulated_prefix_and_dependency_failure_falls_back() {
        let candidates = Arc::new(FakeCandidates::returning(&[id(1), id(2)], 2));
        let mut fake_pg = FakePg::new(
            vec![item(1, 1, true), item(2, 1, true)],
            HashMap::from([(id(1), 1), (id(2), 1)]),
        );
        fake_pg.delayed_ids.insert(id(2));
        fake_pg.delay = Duration::from_millis(100);
        let metrics = Arc::new(PathsearchMetrics::new());
        let mut cfg = config();
        cfg.max_chunk_torrents = 1;
        cfg.route_timeout = Duration::from_millis(20);
        let composer = Composer::new(candidates, Arc::new(fake_pg), cfg, None)
            .with_metrics(Arc::clone(&metrics));

        let answer = composer
            .files(
                Filters {
                    query: "inception".to_owned(),
                    ..Filters::default()
                },
                query_options(),
                10,
                0,
                Vec::new(),
            )
            .await;
        let (result, missing) = served(answer);
        assert_eq!(missing, [Missing::Time]);
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0].info_hash, id(1));
        assert_eq!(metrics.deadline_capped_count(), 1);

        let mut failed = FakeCandidates::returning(&[id(1)], 1);
        failed.fail = true;
        let composer = Composer::new(
            Arc::new(failed),
            Arc::new(FakePg::new(
                vec![item(1, 1, true)],
                HashMap::from([(id(1), 1)]),
            )),
            config(),
            None,
        );
        let answer = composer
            .path_typeahead("inception".to_owned(), query_options(), 10)
            .await;
        assert_eq!(
            answer.expect("no error"),
            PathAnswer::Declined(Reason::IndexFailed)
        );
    }
}
