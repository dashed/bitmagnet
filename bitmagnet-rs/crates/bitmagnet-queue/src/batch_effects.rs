//! Authoritative effects boundary for `process_torrent_batch` planning.
//!
//! Batch planning is granted ONLY `CAP_DB_READ | CAP_CLOCK`, making `CAP_DB_WRITE`
//! and `CAP_ENQUEUE` structurally unexecutable during planning.

use bitmagnet_effects::{
    AsyncEffectHandler, CapMask, EffectBudget, EffectRuntime, EffectSpec, HandlerOutcome,
    CAP_CLOCK, CAP_DB_READ,
};
use chrono::{DateTime, Utc};

use crate::batch_pg::execute_batch_page_select;
use crate::{BatchSelection, ProtocolId, QueuePgError, QueueStore};

/// Explicit effect descriptor for read-only batch page selection.
pub(crate) const SELECT_PAGE_SPEC: EffectSpec = EffectSpec {
    required_cap: CapMask::from_bits(CAP_DB_READ),
    permits: 1,
    retryable: false,
    is_cleanup: false,
};

/// Explicit effect descriptor for reading the planning timestamp clock.
pub(crate) const READ_CLOCK_SPEC: EffectSpec = EffectSpec {
    required_cap: CapMask::from_bits(CAP_CLOCK),
    permits: 1,
    retryable: false,
    is_cleanup: false,
};

/// Typed effects performed by `QueueStore::plan_process_torrent_batch_with_clock`.
pub(crate) enum BatchPlanEffect {
    SelectPage(BatchSelection),
    ReadClock,
}

/// Typed outputs returned by [`BatchPlanEffectHandler`].
pub(crate) enum BatchPlanEffectOutput {
    Page(Vec<ProtocolId>),
    Timestamp(DateTime<Utc>),
}

/// The sole handler authorized by Semguard (`effects-chokepoint.dl`) to invoke
/// `batch_pg::execute_batch_page_select` for production batch planning.
pub(crate) struct BatchPlanEffectHandler<'a, C> {
    store: &'a QueueStore,
    now: C,
}

impl<C> AsyncEffectHandler<BatchPlanEffect, BatchPlanEffectOutput, QueuePgError>
    for BatchPlanEffectHandler<'_, C>
where
    C: FnMut() -> DateTime<Utc>,
{
    async fn handle_async(
        &mut self,
        _effect_id: u64,
        _spec: EffectSpec,
        request: &BatchPlanEffect,
    ) -> HandlerOutcome<BatchPlanEffectOutput, QueuePgError> {
        match request {
            BatchPlanEffect::SelectPage(selection) => {
                match execute_batch_page_select(self.store, selection).await {
                    Ok(page) => HandlerOutcome::Succeeded(BatchPlanEffectOutput::Page(page)),
                    Err(err) => HandlerOutcome::PermanentFailed(err),
                }
            }
            BatchPlanEffect::ReadClock => {
                HandlerOutcome::Succeeded(BatchPlanEffectOutput::Timestamp((self.now)()))
            }
        }
    }
}

/// Build the capability-restricted, budget-bounded [`EffectRuntime`] for planning one batch chunk.
pub(crate) fn batch_plan_runtime<C>(
    store: &QueueStore,
    now: C,
    chunk_size: u64,
) -> EffectRuntime<BatchPlanEffectHandler<'_, C>>
where
    C: FnMut() -> DateTime<Utc>,
{
    let granted = CapMask::from_bits(CAP_DB_READ).union(CapMask::from_bits(CAP_CLOCK));
    let max_total_dispatched = chunk_size.saturating_mul(2).saturating_add(2);
    let budget = EffectBudget {
        max_in_flight: 1,
        max_permits: 1,
        max_total_dispatched,
        max_retries: 0,
    };
    EffectRuntime::new(granted, budget, BatchPlanEffectHandler { store, now })
}
