//! Authoritative pure exact top-k early-termination decision, mode separation,
//! and offline candidate-plan evaluator for ranked search (#806).
//!
//! This module keeps the four search regimes structurally separate:
//! - [`SearchRankingMode::ExactRelevance`]: exact `ts_rank_cd` ranking over all
//!   eligible rows; NEVER applies an arbitrary newest-N cutoff; may only stop
//!   early when a proven upper bound on unseen rows strictly loses to the
//!   `(offset + limit + lookahead)`-th best buffered row under the complete
//!   total order (`order.rs` L118-186).
//! - [`SearchRankingMode::ExplicitOrder`]: explicit non-relevance order
//!   (`published_at`, `seeders`, `size`, etc.) backed by ordering indexes;
//!   supports competing plans (`Racer`) when filters are present.
//! - [`SearchRankingMode::PathSearch`]: sidecar path-index search with its own
//!   freshness and fallback contract (`search_route.spock`).
//! - [`SearchRankingMode::BoundedTorznabNewest`]: Torznab's explicit bounded
//!   newest-N contract (`newest.rs`), which filters eligible rows BEFORE
//!   applying the newest-N cutoff.
//!
//! The core early-termination rule [`TopKScanState::can_early_stop`] and
//! [`exact_top_k_scan`] mirror the formally verified Lean 4 specification in
//! `bitmagnet-lean/Bitmagnet/StorageOpt/ExactTopK.lean`.

use std::cmp::Ordering;
use std::num::NonZeroU32;

use serde::{Deserialize, Serialize};

use crate::order::{TorrentContentOrder, TorrentContentOrderField};

/// Structural separation of search ranking regimes (#806).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SearchRankingMode {
    /// Exact relevance ranking over all eligible rows. Never cuts off by newest-N;
    /// early stop is allowed only with a proven unseen upper bound.
    ExactRelevance,
    /// Explicit index-orderable sort (`published_at`, `seeders`, `size`, etc.).
    ExplicitOrder,
    /// Path-index sidecar candidate search (separate freshness/fallback contract).
    #[cfg(test)]
    #[allow(dead_code)]
    PathSearch,
    /// Deliberately bounded Torznab newest-N ranking (filter BEFORE cutoff).
    BoundedTorznabNewest {
        #[cfg_attr(not(test), allow(dead_code))]
        ranked: NonZeroU32,
    },
}

impl SearchRankingMode {
    /// Classify a Phase-2 GraphQL search order list.
    ///
    /// Empty orders default to `published_at DESC` (explicit order). Any search
    /// whose primary order is `Relevance` is strictly [`Self::ExactRelevance`].
    #[must_use]
    pub(crate) fn from_search_orders(orders: &[TorrentContentOrder]) -> Self {
        match orders.first() {
            Some(order) if order.field == TorrentContentOrderField::Relevance => {
                Self::ExactRelevance
            }
            _ => Self::ExplicitOrder,
        }
    }

    /// Classify a Torznab search request with an explicit `ranked` window.
    #[must_use]
    pub(crate) fn from_torznab_order(
        order: Option<TorrentContentOrder>,
        ranked: NonZeroU32,
    ) -> Self {
        match order {
            Some(order) if order.field == TorrentContentOrderField::Relevance => {
                Self::BoundedTorznabNewest { ranked }
            }
            _ => Self::ExplicitOrder,
        }
    }

    /// Whether competing order-index vs all-hits statements (`both_ways`) can help.
    ///
    /// Only [`Self::ExplicitOrder`] with conditions has an ordering index to race
    /// against an all-hits plan. Exact relevance has no `ts_rank_cd` ordering index.
    #[must_use]
    pub(crate) const fn supports_competing_order_plan(self, has_conditions: bool) -> bool {
        has_conditions && matches!(self, Self::ExplicitOrder)
    }

    /// Whether an arbitrary newest-N cutoff is permitted under this mode's contract.
    #[must_use]
    pub(crate) const fn allows_newest_cutoff(self) -> bool {
        matches!(self, Self::BoundedTorznabNewest { .. })
    }
}

/// Bijective IEEE-754 `f32` to `u32` mapping that preserves [`f32::total_cmp`].
///
/// Handles `-0.0 < +0.0`, subnormals, infinities, and NaN without floating-point
/// precision loss or partial-order gaps.
#[cfg(test)]
#[must_use]
pub(crate) const fn f32_to_sortable_u32(value: f32) -> u32 {
    let bits = value.to_bits();
    if (bits & 0x8000_0000) != 0 {
        !bits
    } else {
        bits ^ 0x8000_0000
    }
}

/// A search candidate row carrying its complete total-order key `(score, tie_secondary, row_id)`,
/// publication timestamp `published_at`, and filter eligibility `eligible`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct RankedHit {
    /// Primary rank key (larger is better; for `f32` `ts_rank_cd`, encode with
    /// [`f32_to_sortable_u32`]).
    pub score: u32,
    /// Secondary ordering tie-breaker (e.g. `info_hash` / secondary column key).
    pub tie_secondary: u64,
    /// Unique `torrent_contents.id` tie-breaker (`order.rs` L118-186).
    pub row_id: u64,
    /// Publication timestamp (seconds/days; used by Torznab newest-N comparison).
    pub published_at: i64,
    /// Whether this row satisfies all query, filter, and facet predicates.
    pub eligible: bool,
}

impl RankedHit {
    /// Complete lexicographic key `(score, tie_secondary, row_id)` matching `order.rs`.
    #[must_use]
    pub const fn order_key(&self) -> (u32, u64, u64) {
        (self.score, self.tie_secondary, self.row_id)
    }

    /// Strict precedence in descending complete order (`self` comes strictly before `other`).
    #[must_use]
    pub(crate) const fn precedes(&self, other: &Self) -> bool {
        if self.score != other.score {
            self.score > other.score
        } else if self.tie_secondary != other.tie_secondary {
            self.tie_secondary > other.tie_secondary
        } else {
            self.row_id > other.row_id
        }
    }

    /// Compare two hits in descending complete order (`Ordering::Less` means `self` appears earlier).
    #[must_use]
    pub fn cmp_rank(&self, other: &Self) -> Ordering {
        other.order_key().cmp(&self.order_key())
    }

    /// Compare two hits in newest-first order (`published_at DESC, row_id DESC`), matching `newest.rs`.
    #[must_use]
    pub(crate) fn cmp_newest(&self, other: &Self) -> Ordering {
        (other.published_at, other.row_id).cmp(&(self.published_at, self.row_id))
    }
}

/// Requested pagination window including optional `+1` `has_next_page` lookahead.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct PageWindow {
    pub offset: usize,
    pub limit: usize,
    pub want_next_page: bool,
}

impl PageWindow {
    /// Exact number of top-ranked hits needed to answer `(offset, limit, want_next_page)`.
    #[must_use]
    pub const fn needed(self) -> usize {
        self.offset
            .saturating_add(self.limit)
            .saturating_add(if self.want_next_page { 1 } else { 0 })
    }
}

/// Proven upper bound on every unseen eligible row remaining in a candidate stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum UnseenBound {
    /// No valid upper bound is established. Exact evaluation MUST NOT early-stop.
    Unestablished,
    /// Every unseen eligible row `u` satisfies `u.score <= max_score`.
    ScoreOnly { max_score: u32 },
    /// Every unseen eligible row `u` satisfies `u.order_key() <= (max_score, max_secondary, max_row_id)`.
    WithTie {
        max_score: u32,
        max_secondary: u64,
        max_row_id: u64,
    },
}

#[cfg(test)]
impl UnseenBound {
    /// Verify whether this bound validly upper-bounds an unseen eligible row `hit`.
    #[must_use]
    pub(crate) const fn is_valid_for(&self, hit: &RankedHit) -> bool {
        if !hit.eligible {
            return true;
        }
        match *self {
            Self::Unestablished => true,
            Self::ScoreOnly { max_score } => hit.score <= max_score,
            Self::WithTie {
                max_score,
                max_secondary,
                max_row_id,
            } => {
                if hit.score != max_score {
                    hit.score < max_score
                } else if hit.tie_secondary != max_secondary {
                    hit.tie_secondary < max_secondary
                } else {
                    hit.row_id <= max_row_id
                }
            }
        }
    }

    /// Verify whether this bound validly upper-bounds every eligible row in `unseen`.
    #[must_use]
    pub(crate) fn is_valid_for_all(&self, unseen: &[RankedHit]) -> bool {
        unseen.iter().all(|hit| self.is_valid_for(hit))
    }
}

/// Observable page answer `(items, has_next_page)`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExactPage {
    pub items: Vec<RankedHit>,
    pub has_next_page: bool,
}

/// Observable outcome of an exact top-k early-stopping scan.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExactTopKOutcome {
    pub page: ExactPage,
    pub stopped_early: bool,
    pub scanned: usize,
    pub skipped: usize,
}

/// Streaming top-`k` state machine enforcing the Lean-verified early-stop condition.
#[derive(Debug, Clone)]
pub(crate) struct TopKScanState {
    window: PageWindow,
    needed: usize,
    /// Descending-sorted buffer of at most `needed` eligible hits.
    buf: Vec<RankedHit>,
    scanned: usize,
}

impl TopKScanState {
    #[must_use]
    pub(crate) fn new(window: PageWindow) -> Self {
        let needed = window.needed();
        Self {
            window,
            needed,
            buf: Vec::with_capacity(needed.min(1024)),
            scanned: 0,
        }
    }

    /// Insert one scanned candidate (eligible or ineligible) into the bounded top-`k` buffer.
    pub(crate) fn push(&mut self, hit: RankedHit) {
        self.scanned += 1;
        if !hit.eligible || self.needed == 0 {
            return;
        }
        let pos = self
            .buf
            .iter()
            .position(|existing| hit.precedes(existing))
            .unwrap_or(self.buf.len());
        if pos < self.needed {
            self.buf.insert(pos, hit);
            if self.buf.len() > self.needed {
                self.buf.truncate(self.needed);
            }
        }
    }

    /// Weakest buffered hit (the `needed`-th best hit once full).
    #[must_use]
    pub(crate) fn threshold(&self) -> Option<&RankedHit> {
        if self.buf.len() < self.needed || self.needed == 0 {
            None
        } else {
            self.buf.last()
        }
    }

    /// Authoritative exact early-stop decision matching Lean `ExactTopK.canEarlyStop`.
    ///
    /// - Returns `true` immediately when `needed == 0` (`offset == 0 && limit == 0 && !want_next_page`).
    /// - Returns `false` if the buffer has fewer than `needed` hits.
    /// - Returns `false` whenever `bound` is [`UnseenBound::Unestablished`].
    /// - For [`UnseenBound::ScoreOnly`], requires STRICT `thresh.score > max_score`
    ///   so tied scores with better tie-breakers cannot be missed.
    /// - For [`UnseenBound::WithTie`], requires strict dominance under the complete
    ///   total order `(score, tie_secondary, row_id)`.
    #[must_use]
    pub(crate) fn can_early_stop(&self, bound: &UnseenBound) -> bool {
        if self.needed == 0 {
            return true;
        }
        let Some(thresh) = self.threshold() else {
            return false;
        };
        match *bound {
            UnseenBound::Unestablished => false,
            UnseenBound::ScoreOnly { max_score } => thresh.score > max_score,
            UnseenBound::WithTie {
                max_score,
                max_secondary,
                max_row_id,
            } => thresh.order_key() > (max_score, max_secondary, max_row_id),
        }
    }

    /// Extract `(items, has_next_page)` from the current buffer and record skipped count.
    #[must_use]
    pub(crate) fn finish(self, skipped: usize) -> ExactTopKOutcome {
        let page = extract_page(&self.buf, self.window);
        ExactTopKOutcome {
            page,
            stopped_early: skipped > 0,
            scanned: self.scanned,
            skipped,
        }
    }
}

/// Extract `(items, has_next_page)` from a descending-sorted slice of eligible hits.
#[must_use]
pub(crate) fn extract_page(sorted: &[RankedHit], window: PageWindow) -> ExactPage {
    let start = window.offset.min(sorted.len());
    let end = window.offset.saturating_add(window.limit).min(sorted.len());
    let items = sorted[start..end].to_vec();
    let has_next_page =
        window.want_next_page && sorted.len() > window.offset.saturating_add(window.limit);
    ExactPage {
        items,
        has_next_page,
    }
}

/// Exhaustive full-scan reference answer over all rows in `rows`.
#[must_use]
pub fn full_scan_reference(rows: &[RankedHit], window: PageWindow) -> ExactPage {
    let mut eligible: Vec<RankedHit> = Vec::new();
    for &hit in rows {
        if !hit.eligible {
            continue;
        }
        let pos = eligible
            .iter()
            .position(|existing| hit.precedes(existing))
            .unwrap_or(eligible.len());
        eligible.insert(pos, hit);
    }
    extract_page(&eligible, window)
}

/// Stepwise exact top-k scan with proven early termination, matching Lean `scanWithEarlyStop`.
#[must_use]
pub fn exact_top_k_scan(
    steps: &[(RankedHit, UnseenBound)],
    window: PageWindow,
) -> ExactTopKOutcome {
    let mut state = TopKScanState::new(window);
    if window.needed() == 0 {
        return state.finish(steps.len());
    }
    for (idx, &(hit, bound_after)) in steps.iter().enumerate() {
        state.push(hit);
        if state.can_early_stop(&bound_after) {
            let skipped = steps.len() - (idx + 1);
            return state.finish(skipped);
        }
    }
    state.finish(0)
}

/// Torznab bounded newest-N reference (`newest.rs`): filter eligible FIRST, take newest `ranked`
/// by `(published_at DESC, row_id DESC)`, then rank by exact relevance order.
#[must_use]
pub fn torznab_newest_reference(
    rows: &[RankedHit],
    ranked: usize,
    window: PageWindow,
) -> ExactPage {
    let mut eligible: Vec<RankedHit> = rows.iter().copied().filter(|hit| hit.eligible).collect();
    eligible.sort_by(RankedHit::cmp_newest);
    eligible.truncate(ranked);
    full_scan_reference(&eligible, window)
}

/// Representative query classes from `#806` and `docs/dev/psx-campaign-RESULTS.md`.
#[cfg(test)]
#[allow(dead_code)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum WorkloadClass {
    RareTerm,
    BroadCommonTerm,
    CommonWithZeroFilteredResults,
    EpisodeQuery,
    ExplicitOrderBrowse,
    StaleSidecarPathSearch,
}

/// Candidate execution strategy evaluated offline.
#[cfg(test)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum CandidatePlan {
    /// Baseline full-match-set rank + top-N sort.
    FullScanExactRelevance,
    /// Existing competing plans (`both_ways` via `Racer`: order index vs all-hits).
    CompetingPlansBothWays,
    /// Push selective filters before ranking/cutoff.
    SelectiveFilterPushdown,
    /// Rank lean `(id, tsv/keys)` first, hydrate only final `limit` rows.
    LateHydration,
    /// Exact top-k scan with proven unseen upper bound.
    ExactTopKWithBound,
    /// Torznab bounded newest-N subset (NOT exact for relevance).
    BoundedTorznabNewest,
}

/// Semantic equivalence verdict relative to exhaustive exact relevance.
#[cfg(test)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum EquivalenceVerdict {
    Exact,
    RequiresProductDecision,
}

/// Honest performance & soundness finding for a candidate plan.
#[cfg(test)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum CandidateFinding {
    VerifiedSpeedup,
    HonestNoImprovement,
    RequiresProductDecision,
}

/// Synthetic workload probe for offline candidate comparison.
#[cfg(test)]
#[allow(dead_code)]
#[derive(Debug, Clone)]
pub(crate) struct WorkloadSample {
    pub class: WorkloadClass,
    pub mode: SearchRankingMode,
    pub window: PageWindow,
    pub steps: Vec<(RankedHit, UnseenBound)>,
    pub deadline_us: u64,
    pub rank_cost_per_row_us: u64,
    pub hydrate_cost_per_row_us: u64,
    pub index_filter_cost_per_row_us: u64,
    pub cancel_overhead_us: u64,
}

/// Per-plan evaluation report capturing exact skipped work, connection/cancellation cost,
/// latency quantiles, timeout fraction, and honest equivalence findings.
#[cfg(test)]
#[allow(dead_code)]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(crate) struct CandidatePlanReport {
    pub class: WorkloadClass,
    pub plan: CandidatePlan,
    pub equivalence: EquivalenceVerdict,
    pub finding: CandidateFinding,
    pub exact_mismatches: usize,
    pub total_candidates: usize,
    pub scanned_candidates: usize,
    pub skipped_candidates: usize,
    pub work_skipped_pct: f64,
    pub db_connections: u8,
    pub cancels_losing_statement: bool,
    pub extra_index_maintenance: bool,
    pub p50_us: u64,
    pub p95_us: u64,
    pub p99_us: u64,
    pub timeout_fraction: f64,
}

#[cfg(test)]
fn quantile(sorted: &[u64], num: usize, den: usize) -> u64 {
    if sorted.is_empty() {
        return 0;
    }
    let idx = (sorted.len().saturating_sub(1) * num) / den;
    sorted[idx]
}

/// Evaluate candidate execution plans across a slice of workload samples of one class.
///
/// Explicitly separates exact verified speedups, honest no-improvement findings
/// (e.g. when no upper bound is established on `ts_rank_cd`), and policy-changing
/// approximations (`BoundedTorznabNewest`).
#[cfg(test)]
#[must_use]
pub(crate) fn evaluate_candidates(
    class: WorkloadClass,
    samples: &[WorkloadSample],
) -> Vec<CandidatePlanReport> {
    let plans = [
        CandidatePlan::FullScanExactRelevance,
        CandidatePlan::CompetingPlansBothWays,
        CandidatePlan::SelectiveFilterPushdown,
        CandidatePlan::LateHydration,
        CandidatePlan::ExactTopKWithBound,
        CandidatePlan::BoundedTorznabNewest,
    ];

    let mut reports = Vec::with_capacity(plans.len());

    for plan in plans {
        let mut latencies = Vec::with_capacity(samples.len());
        let mut timeouts = 0usize;
        let mut exact_mismatches = 0usize;
        let mut total_candidates = 0usize;
        let mut scanned_candidates = 0usize;
        let mut skipped_candidates = 0usize;
        let mut baseline_total_us = 0u64;
        let mut plan_total_us = 0u64;

        for sample in samples {
            let raw_rows: Vec<RankedHit> = sample.steps.iter().map(|(hit, _)| *hit).collect();
            let reference = full_scan_reference(&raw_rows, sample.window);
            let eligible_count = raw_rows.iter().filter(|h| h.eligible).count();
            total_candidates += raw_rows.len();

            let baseline_us = (raw_rows.len() as u64)
                .saturating_mul(sample.rank_cost_per_row_us + sample.hydrate_cost_per_row_us);
            baseline_total_us = baseline_total_us.saturating_add(baseline_us);

            let (page, scanned, skipped, est_us) = match plan {
                CandidatePlan::FullScanExactRelevance => {
                    (reference.clone(), raw_rows.len(), 0, baseline_us)
                }
                CandidatePlan::CompetingPlansBothWays => {
                    if sample.mode.supports_competing_order_plan(true) {
                        let out = exact_top_k_scan(&sample.steps, sample.window);
                        let est = (out.scanned as u64)
                            .saturating_mul(sample.index_filter_cost_per_row_us)
                            .saturating_add(
                                (out.page.items.len() as u64)
                                    .saturating_mul(sample.hydrate_cost_per_row_us),
                            )
                            .saturating_add(sample.cancel_overhead_us);
                        (out.page, out.scanned, out.skipped, est)
                    } else {
                        // Competing plans do not apply to exact relevance; single statement runs.
                        (reference.clone(), raw_rows.len(), 0, baseline_us)
                    }
                }
                CandidatePlan::SelectiveFilterPushdown => {
                    let est = (raw_rows.len() as u64)
                        .saturating_mul(sample.index_filter_cost_per_row_us)
                        .saturating_add((eligible_count as u64).saturating_mul(
                            sample.rank_cost_per_row_us + sample.hydrate_cost_per_row_us,
                        ));
                    let skipped = raw_rows.len().saturating_sub(eligible_count);
                    (reference.clone(), eligible_count, skipped, est)
                }
                CandidatePlan::LateHydration => {
                    let est = (eligible_count as u64)
                        .saturating_mul(sample.rank_cost_per_row_us)
                        .saturating_add(
                            (raw_rows.len() as u64)
                                .saturating_mul(sample.index_filter_cost_per_row_us),
                        )
                        .saturating_add(
                            (reference.items.len() as u64)
                                .saturating_mul(sample.hydrate_cost_per_row_us),
                        );
                    (reference.clone(), raw_rows.len(), 0, est)
                }
                CandidatePlan::ExactTopKWithBound => {
                    let out = exact_top_k_scan(&sample.steps, sample.window);
                    let est = (out.scanned as u64)
                        .saturating_mul(
                            sample.index_filter_cost_per_row_us + sample.rank_cost_per_row_us,
                        )
                        .saturating_add(
                            (out.page.items.len() as u64)
                                .saturating_mul(sample.hydrate_cost_per_row_us),
                        );
                    (out.page, out.scanned, out.skipped, est)
                }
                CandidatePlan::BoundedTorznabNewest => {
                    let cap = match sample.mode {
                        SearchRankingMode::BoundedTorznabNewest { ranked } => ranked.get() as usize,
                        _ => 10_000,
                    };
                    let page = torznab_newest_reference(&raw_rows, cap, sample.window);
                    let bounded_scanned = eligible_count.min(cap);
                    let skipped = raw_rows.len().saturating_sub(bounded_scanned);
                    let est = (bounded_scanned as u64)
                        .saturating_mul(sample.rank_cost_per_row_us)
                        .saturating_add(
                            (page.items.len() as u64)
                                .saturating_mul(sample.hydrate_cost_per_row_us),
                        )
                        .saturating_add(sample.cancel_overhead_us);
                    (page, bounded_scanned, skipped, est)
                }
            };

            if page != reference {
                exact_mismatches += 1;
            }
            scanned_candidates += scanned;
            skipped_candidates += skipped;
            plan_total_us = plan_total_us.saturating_add(est_us);
            if est_us > sample.deadline_us {
                timeouts += 1;
            }
            latencies.push(est_us);
        }

        latencies.sort_unstable();
        let equivalence = if plan == CandidatePlan::BoundedTorznabNewest || exact_mismatches > 0 {
            EquivalenceVerdict::RequiresProductDecision
        } else {
            EquivalenceVerdict::Exact
        };

        let finding = match equivalence {
            EquivalenceVerdict::RequiresProductDecision => {
                CandidateFinding::RequiresProductDecision
            }
            EquivalenceVerdict::Exact => {
                if plan_total_us < baseline_total_us
                    && (skipped_candidates > 0 || plan == CandidatePlan::LateHydration)
                {
                    CandidateFinding::VerifiedSpeedup
                } else {
                    CandidateFinding::HonestNoImprovement
                }
            }
        };

        let work_skipped_pct = if total_candidates == 0 {
            0.0
        } else {
            (skipped_candidates as f64) * 100.0 / (total_candidates as f64)
        };
        let timeout_fraction = if samples.is_empty() {
            0.0
        } else {
            (timeouts as f64) / (samples.len() as f64)
        };

        let (db_connections, cancels_losing_statement) = match plan {
            CandidatePlan::CompetingPlansBothWays | CandidatePlan::BoundedTorznabNewest => {
                (2, true)
            }
            _ => (1, false),
        };

        reports.push(CandidatePlanReport {
            class,
            plan,
            equivalence,
            finding,
            exact_mismatches,
            total_candidates,
            scanned_candidates,
            skipped_candidates,
            work_skipped_pct,
            db_connections,
            cancels_losing_statement,
            extra_index_maintenance: false,
            p50_us: quantile(&latencies, 50, 100),
            p95_us: quantile(&latencies, 95, 100),
            p99_us: quantile(&latencies, 99, 100),
            timeout_fraction,
        });
    }

    reports
}

#[cfg(test)]
mod tests {
    use super::*;
    use bitmagnet_campaign::prelude::*;
    use bitmagnet_campaign::{assert_seen, run, Refusal, Seen};

    fn hit(
        score: u32,
        tie_secondary: u64,
        row_id: u64,
        published_at: i64,
        eligible: bool,
    ) -> RankedHit {
        RankedHit {
            score,
            tie_secondary,
            row_id,
            published_at,
            eligible,
        }
    }

    /// Build valid suffix bounds for a stream according to `mode`:
    /// - 0: all `Unestablished`
    /// - 1: exact `ScoreOnly` max of remaining eligible scores
    /// - 2: exact `WithTie` max complete key of remaining eligible rows
    /// - 3: loose `ScoreOnly` (max + slack) or intermittent `Unestablished`
    fn annotate_valid_bounds(rows: &[RankedHit], bound_mode: u8) -> Vec<(RankedHit, UnseenBound)> {
        let n = rows.len();
        let mut suffix_max_key: Vec<Option<(u32, u64, u64)>> = vec![None; n + 1];
        for i in (0..n).rev() {
            let cur = rows[i].eligible.then(|| rows[i].order_key());
            suffix_max_key[i] = match (cur, suffix_max_key[i + 1]) {
                (Some(a), Some(b)) => Some(a.max(b)),
                (Some(a), None) => Some(a),
                (None, Some(b)) => Some(b),
                (None, None) => None,
            };
        }
        rows.iter()
            .enumerate()
            .map(|(i, &h)| {
                let bound = match (bound_mode, suffix_max_key[i + 1]) {
                    (0, _) => UnseenBound::Unestablished,
                    (1, Some((s, _, _))) => UnseenBound::ScoreOnly { max_score: s },
                    (1, None) => UnseenBound::ScoreOnly { max_score: 0 },
                    (2, Some((s, sec, id))) => UnseenBound::WithTie {
                        max_score: s,
                        max_secondary: sec,
                        max_row_id: id,
                    },
                    (2, None) => UnseenBound::WithTie {
                        max_score: 0,
                        max_secondary: 0,
                        max_row_id: 0,
                    },
                    (_, Some((s, _, _))) => {
                        if i % 2 == 0 {
                            UnseenBound::Unestablished
                        } else {
                            UnseenBound::ScoreOnly {
                                max_score: s.saturating_add(1),
                            }
                        }
                    }
                    (_, None) => UnseenBound::Unestablished,
                };
                debug_assert!(bound.is_valid_for_all(&rows[i + 1..]));
                (h, bound)
            })
            .collect()
    }

    #[derive(Debug, Clone)]
    struct DiffCase {
        rows: Vec<RankedHit>,
        bound_mode: u8,
        window: PageWindow,
    }

    fn gen_case(g: &mut Source) -> DiffCase {
        let len = g.draw(&gens::int(0..=36usize));
        let score_domain = g.draw(&gens::int(0..=3u32));
        let mut rows = Vec::with_capacity(len);
        for i in 0..len {
            let score = match score_domain {
                0 => 10, // all scores equal (pure tie-breaking stress)
                1 => g.draw(&gens::int(0..=2u32)),
                2 => (len - i) as u32 / 3, // upper-bound monotone chunks with ties
                _ => g.draw(&gens::int(0..=20u32)),
            };
            let tie_secondary = g.draw(&gens::int(0..=3u64));
            let published_at = g.draw(&gens::int(0..=5i64));
            let eligible = g.draw(&gens::int(0..=4u32)) > 0;
            // Unique row_id matching `torrent_contents.id`
            let row_id = ((i as u64) * 17 + 3) % 10_000 + 1;
            rows.push(RankedHit {
                score,
                tie_secondary,
                row_id,
                published_at,
                eligible,
            });
        }
        let bound_mode = g.draw(&gens::int(0..=3u8));
        let offset = g.draw(&gens::int(0..=10usize));
        let limit = g.draw(&gens::int(0..=6usize));
        let want_next_page = g.draw(&gens::bool());
        DiffCase {
            rows,
            bound_mode,
            window: PageWindow {
                offset,
                limit,
                want_next_page,
            },
        }
    }

    #[test]
    fn ephyra_exact_top_k_matches_full_scan_reference() {
        let config = Config::default()
            .name("exact_top_k_unit")
            .seed(20_260_806)
            .tests(2_000)
            .no_regressions();
        let report = run(
            &config,
            gen_case,
            |case: DiffCase| -> Result<Seen, Refusal> {
                let steps = annotate_valid_bounds(&case.rows, case.bound_mode);
                let full = full_scan_reference(&case.rows, case.window);
                let early = exact_top_k_scan(&steps, case.window);
                if early.page != full {
                    return Err(Refusal::new(
                        "early stop diverged from full scan",
                        format!("early={:?} full={:?}", early.page, full),
                    ));
                }
                if early.scanned + early.skipped != steps.len() {
                    return Err(Refusal::new(
                        "accounting mismatch",
                        format!(
                            "scanned={} skipped={} len={}",
                            early.scanned,
                            early.skipped,
                            steps.len()
                        ),
                    ));
                }
                if case.bound_mode == 0 && case.window.needed() > 0 && early.skipped != 0 {
                    return Err(Refusal::new(
                        "stopped early with unestablished bound",
                        format!("skipped={}", early.skipped),
                    ));
                }

                let mut seen = Seen::nothing();
                seen.mark(early.stopped_early, "stopped early");
                seen.mark(!early.stopped_early && !steps.is_empty(), "scanned to end");
                seen.mark(
                    case.bound_mode == 0 && case.window.needed() > 0,
                    "unestablished bound",
                );
                seen.mark(
                    case.bound_mode == 1 && early.stopped_early,
                    "score_only stop",
                );
                seen.mark(case.bound_mode == 2 && early.stopped_early, "with_tie stop");
                seen.mark(
                    case.window.offset > 0 && !full.items.is_empty(),
                    "deep offset",
                );
                seen.mark(full.has_next_page, "has_next_page true");
                seen.mark(
                    case.window.want_next_page && !full.has_next_page,
                    "has_next_page false",
                );
                seen.mark(
                    case.window.limit == 0 && !case.window.want_next_page,
                    "zero limit no probe",
                );
                seen.mark(
                    full.items.is_empty() && !case.rows.is_empty(),
                    "zero filtered or past offset",
                );
                // Detect tie right on the last row of the page vs lookahead row.
                let mut all_elig: Vec<RankedHit> =
                    case.rows.iter().copied().filter(|h| h.eligible).collect();
                all_elig.sort_by(RankedHit::cmp_rank);
                if case.window.limit > 0 {
                    let last_idx = case.window.offset + case.window.limit - 1;
                    if let (Some(last), Some(next)) =
                        (all_elig.get(last_idx), all_elig.get(last_idx + 1))
                    {
                        seen.mark(last.score == next.score, "tie on last row of page");
                    }
                }
                Ok(seen)
            },
        );
        assert_seen(
            &report,
            [
                ("stopped early", 100),
                ("scanned to end", 100),
                ("unestablished bound", 100),
                ("score_only stop", 50),
                ("with_tie stop", 50),
                ("deep offset", 100),
                ("has_next_page true", 100),
                ("has_next_page false", 100),
                ("zero limit no probe", 20),
                ("zero filtered or past offset", 50),
                ("tie on last row of page", 100),
            ],
        );
    }

    #[test]
    fn f32_sortable_u32_preserves_total_cmp_precision() {
        let samples = [
            f32::NEG_INFINITY,
            -1e10,
            -1.0,
            -f32::MIN_POSITIVE,
            -f32::from_bits(1),
            -0.0,
            0.0,
            f32::from_bits(1),
            f32::MIN_POSITIVE,
            0.099999994,
            0.1,
            0.10000001,
            1.0,
            f32::MAX,
            f32::INFINITY,
        ];
        for pair in samples.windows(2) {
            let (a, b) = (pair[0], pair[1]);
            assert_eq!(a.total_cmp(&b), Ordering::Less);
            assert!(
                f32_to_sortable_u32(a) < f32_to_sortable_u32(b),
                "{a:?} vs {b:?}"
            );
        }
    }

    #[test]
    fn boundary_counts_9999_10000_10001_and_winning_older_hit() {
        // Test 9,999 / 10,000 / 10,001 hits with a winning older hit at index 10,000 (oldest!).
        for total in [9_999usize, 10_000, 10_001] {
            let mut rows = Vec::with_capacity(total);
            for i in 0..total {
                let is_oldest_winner = i == total - 1;
                rows.push(RankedHit {
                    score: if is_oldest_winner { 1_000 } else { 50 },
                    tie_secondary: 1,
                    row_id: (total - i) as u64,
                    published_at: (total - i) as i64,
                    eligible: true,
                });
            }
            let window = PageWindow {
                offset: 0,
                limit: 1,
                want_next_page: true,
            };
            let exact = full_scan_reference(&rows, window);
            let newest = torznab_newest_reference(&rows, 10_000, window);

            // Up to 10,000 hits, Torznab newest-10,000 matches exact relevance.
            if total <= 10_000 {
                assert_eq!(newest, exact, "total={total}");
                assert_eq!(exact.items[0].score, 1_000);
            } else {
                // At 10,001 hits, the winning older hit is outside newest-10,000:
                // exact relevance returns it; bounded Torznab deliberately drops it!
                assert_eq!(exact.items[0].score, 1_000);
                assert_eq!(newest.items[0].score, 50);
                assert_ne!(newest, exact);
            }
        }
    }

    #[test]
    fn negative_control_tie_without_tiebreak_dominance_is_caught() {
        let seen_hit = hit(50, 1, 1, 10, true);
        let better_tied = hit(50, 2, 2, 9, true);
        let window = PageWindow {
            offset: 0,
            limit: 1,
            want_next_page: false,
        };
        let bound = UnseenBound::ScoreOnly { max_score: 50 };
        assert!(bound.is_valid_for(&better_tied));

        // Authoritative predicate refuses to stop on score equality without tie dominance.
        let mut state = TopKScanState::new(window);
        state.push(seen_hit);
        assert!(!state.can_early_stop(&bound));

        // Buggy predicate (`>=`) WOULD stop and drop `better_tied`!
        let thresh = state.threshold().unwrap();
        let buggy_stops = thresh.score >= 50;
        assert!(buggy_stops);
        let buggy_page = state.finish(1).page;
        let full = full_scan_reference(&[seen_hit, better_tied], window);
        assert_ne!(buggy_page, full);

        // Exact scan finishes and returns `better_tied`.
        let exact = exact_top_k_scan(
            &[(seen_hit, bound), (better_tied, UnseenBound::Unestablished)],
            window,
        );
        assert_eq!(exact.page, full);
        assert_eq!(exact.page.items[0], better_tied);
    }

    #[test]
    fn negative_control_filter_after_torznab_cutoff_is_caught() {
        let newer_ineligible = hit(10, 1, 2, 200, false);
        let older_eligible = hit(50, 1, 1, 100, true);
        let rows = [newer_ineligible, older_eligible];
        let window = PageWindow {
            offset: 0,
            limit: 1,
            want_next_page: false,
        };
        let correct = torznab_newest_reference(&rows, 1, window);

        // Buggy: cut newest 1 BEFORE applying eligibility filter.
        let mut newest_unfiltered = rows.to_vec();
        newest_unfiltered.sort_by(RankedHit::cmp_newest);
        newest_unfiltered.truncate(1);
        let buggy = full_scan_reference(&newest_unfiltered, window);

        assert_eq!(correct.items, vec![older_eligible]);
        assert!(buggy.items.is_empty());
        assert_ne!(buggy, correct);
    }

    #[test]
    fn negative_control_omitting_lookahead_breaks_has_next_page() {
        let first = hit(100, 1, 1, 10, true);
        let second = hit(10, 1, 2, 9, true);
        let steps = [
            (first, UnseenBound::ScoreOnly { max_score: 50 }),
            (second, UnseenBound::Unestablished),
        ];
        // Correct window with lookahead needs 2 items, so cannot stop after 1 item.
        let exact = exact_top_k_scan(
            &steps,
            PageWindow {
                offset: 0,
                limit: 1,
                want_next_page: true,
            },
        );
        assert!(exact.page.has_next_page);
        assert!(!exact.stopped_early);

        // Buggy: build buffer with `want_next_page = false` (k=1), stop early, then compute
        // `has_next_page` from the 1-element buffer -> falsely says `false`!
        let mut buggy_state = TopKScanState::new(PageWindow {
            offset: 0,
            limit: 1,
            want_next_page: false,
        });
        buggy_state.push(first);
        assert!(buggy_state.can_early_stop(&UnseenBound::ScoreOnly { max_score: 50 }));
        let buggy_page = extract_page(
            &buggy_state.buf,
            PageWindow {
                offset: 0,
                limit: 1,
                want_next_page: true,
            },
        );
        assert!(!buggy_page.has_next_page);
        assert_ne!(buggy_page, exact.page);
    }

    #[test]
    fn negative_control_stopping_without_established_bound_is_refused() {
        let first = hit(100, 1, 1, 10, true);
        let hidden_winner = hit(200, 1, 2, 9, true);
        let steps = [
            (first, UnseenBound::Unestablished),
            (hidden_winner, UnseenBound::Unestablished),
        ];
        let window = PageWindow {
            offset: 0,
            limit: 1,
            want_next_page: false,
        };
        let out = exact_top_k_scan(&steps, window);
        assert!(!out.stopped_early);
        assert_eq!(out.skipped, 0);
        assert_eq!(out.page.items, vec![hidden_winner]);
    }

    #[test]
    fn negative_control_common_term_zero_filtered_results_and_episode_ties() {
        // Common term with 0 filtered results: every row ineligible -> never stops early, empty page.
        let ineligible: Vec<(RankedHit, UnseenBound)> = (0..50)
            .map(|i| {
                (
                    hit(100 - i as u32, 1, i as u64 + 1, i as i64, false),
                    UnseenBound::ScoreOnly {
                        max_score: 100 - i as u32,
                    },
                )
            })
            .collect();
        let window = PageWindow {
            offset: 0,
            limit: 10,
            want_next_page: true,
        };
        let out = exact_top_k_scan(&ineligible, window);
        assert!(!out.stopped_early);
        assert_eq!(out.scanned, 50);
        assert!(out.page.items.is_empty());
        assert!(!out.page.has_next_page);

        // Episode query: selective filter + ties at page boundary.
        let episode_rows: Vec<RankedHit> = (0..25)
            .map(|i| hit(50, (i % 3) as u64, i as u64 + 1, i as i64, i % 4 == 0))
            .collect();
        let steps = annotate_valid_bounds(&episode_rows, 2);
        let ep_window = PageWindow {
            offset: 2,
            limit: 2,
            want_next_page: true,
        };
        let exact = exact_top_k_scan(&steps, ep_window);
        let reference = full_scan_reference(&episode_rows, ep_window);
        assert_eq!(exact.page, reference);
    }

    #[test]
    fn offline_candidate_evaluator_distinguishes_verified_speedup_honest_no_improvement_and_policy_change(
    ) {
        // 1. Broad exact-relevance query with NO established bound on ts_rank_cd:
        //    ExactTopKWithBound MUST honestly report HonestNoImprovement (0 skipped)!
        let mut broad_rows = Vec::new();
        for i in 0..200 {
            broad_rows.push(hit(
                if i == 199 { 999 } else { (i % 10) as u32 },
                1,
                i as u64 + 1,
                (200 - i) as i64,
                true,
            ));
        }
        let unestablished_steps: Vec<(RankedHit, UnseenBound)> = broad_rows
            .iter()
            .map(|&h| (h, UnseenBound::Unestablished))
            .collect();
        let broad_sample = WorkloadSample {
            class: WorkloadClass::BroadCommonTerm,
            mode: SearchRankingMode::ExactRelevance,
            window: PageWindow {
                offset: 0,
                limit: 10,
                want_next_page: true,
            },
            steps: unestablished_steps,
            deadline_us: 5_000,
            rank_cost_per_row_us: 20,
            hydrate_cost_per_row_us: 10,
            index_filter_cost_per_row_us: 1,
            cancel_overhead_us: 50,
        };
        let broad_reports = evaluate_candidates(WorkloadClass::BroadCommonTerm, &[broad_sample]);
        let top_k_report = broad_reports
            .iter()
            .find(|r| r.plan == CandidatePlan::ExactTopKWithBound)
            .unwrap();
        assert_eq!(top_k_report.equivalence, EquivalenceVerdict::Exact);
        assert_eq!(top_k_report.finding, CandidateFinding::HonestNoImprovement);
        assert_eq!(top_k_report.skipped_candidates, 0);

        let late_hydration = broad_reports
            .iter()
            .find(|r| r.plan == CandidatePlan::LateHydration)
            .unwrap();
        assert_eq!(late_hydration.equivalence, EquivalenceVerdict::Exact);
        assert_eq!(late_hydration.finding, CandidateFinding::VerifiedSpeedup);

        let torznab = broad_reports
            .iter()
            .find(|r| r.plan == CandidatePlan::BoundedTorznabNewest)
            .unwrap();
        assert_eq!(
            torznab.equivalence,
            EquivalenceVerdict::RequiresProductDecision
        );
        assert_eq!(torznab.finding, CandidateFinding::RequiresProductDecision);

        // 2. Upper-bound monotone stream (e.g. proven score bound from index/postings):
        //    ExactTopKWithBound skips work and reports VerifiedSpeedup with 0 mismatches!
        let monotone_rows: Vec<RankedHit> = (0..200)
            .map(|i| hit(1_000 - i as u32 * 4, 1, 200 - i as u64, i as i64, true))
            .collect();
        let bounded_sample = WorkloadSample {
            class: WorkloadClass::ExplicitOrderBrowse,
            mode: SearchRankingMode::ExplicitOrder,
            window: PageWindow {
                offset: 0,
                limit: 10,
                want_next_page: true,
            },
            steps: annotate_valid_bounds(&monotone_rows, 1),
            deadline_us: 5_000,
            rank_cost_per_row_us: 20,
            hydrate_cost_per_row_us: 10,
            index_filter_cost_per_row_us: 1,
            cancel_overhead_us: 50,
        };
        let bounded_reports =
            evaluate_candidates(WorkloadClass::ExplicitOrderBrowse, &[bounded_sample]);
        let bounded_top_k = bounded_reports
            .iter()
            .find(|r| r.plan == CandidatePlan::ExactTopKWithBound)
            .unwrap();
        assert_eq!(bounded_top_k.equivalence, EquivalenceVerdict::Exact);
        assert_eq!(bounded_top_k.finding, CandidateFinding::VerifiedSpeedup);
        assert_eq!(bounded_top_k.exact_mismatches, 0);
        assert!(bounded_top_k.skipped_candidates > 150);
    }

    #[test]
    fn mode_classification_keeps_regimes_strictly_separate() {
        let rel = TorrentContentOrder::relevance_desc();
        let pub_at = TorrentContentOrder::published_at_desc();
        let ranked = NonZeroU32::new(10_000).unwrap();

        let exact_rel = SearchRankingMode::from_search_orders(&[rel]);
        assert_eq!(exact_rel, SearchRankingMode::ExactRelevance);
        assert!(!exact_rel.supports_competing_order_plan(true));
        assert!(!exact_rel.allows_newest_cutoff());

        let explicit = SearchRankingMode::from_search_orders(&[pub_at]);
        assert_eq!(explicit, SearchRankingMode::ExplicitOrder);
        assert!(explicit.supports_competing_order_plan(true));
        assert!(!explicit.supports_competing_order_plan(false));
        assert!(!explicit.allows_newest_cutoff());

        let torznab_rel = SearchRankingMode::from_torznab_order(Some(rel), ranked);
        assert_eq!(
            torznab_rel,
            SearchRankingMode::BoundedTorznabNewest { ranked }
        );
        assert!(torznab_rel.allows_newest_cutoff());

        let torznab_date = SearchRankingMode::from_torznab_order(Some(pub_at), ranked);
        assert_eq!(torznab_date, SearchRankingMode::ExplicitOrder);
        assert!(!torznab_date.allows_newest_cutoff());
    }
}
