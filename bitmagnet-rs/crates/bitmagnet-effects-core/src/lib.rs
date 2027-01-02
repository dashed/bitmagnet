//! Pure capability, budget, lifecycle, and conservation kernel for the effects system.
//!
//! This crate has zero dependencies, no I/O, no clock, no closures, and no trait objects
//! so Charon and Aeneas can translate every function cleanly into Lean for refinement proofs.
//!
//! [`EffectKernel`] is the single authoritative state machine governing:
//! - explicit capability checks and monotonic attenuation ([`CapMask`]),
//! - bounded in-flight concurrency, permit weight, and total dispatch budgets ([`EffectBudget`]),
//! - lifecycle phase fences (`Running -> Draining -> Stopped`) with cleanup-only admission while draining,
//! - retry authority revalidation and retry ceilings,
//! - explicit uncertainty attribution (aborted/uncertain effects never masquerade as succeeded),
//! - exact conservation accounting ([`EffectLedger`]) across every reachable transition:
//!   `submitted == in_flight + succeeded + failed + cancelled + denied + uncertain`.

#![forbid(unsafe_code)]

#[cfg(kani)]
mod kani_proofs;

/// Read-only database access capability bit.
pub const CAP_DB_READ: u32 = 1;
/// Database mutation capability bit.
pub const CAP_DB_WRITE: u32 = 2;
/// Queue job enqueue capability bit.
pub const CAP_ENQUEUE: u32 = 4;
/// Clock read capability bit.
pub const CAP_CLOCK: u32 = 8;
/// Outbound network access capability bit.
pub const CAP_NETWORK: u32 = 16;
/// Metrics emission capability bit.
pub const CAP_METRICS: u32 = 32;
/// Resource cleanup capability bit.
pub const CAP_CLEANUP: u32 = 64;

/// Explicit bitmask of granted or required capabilities.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CapMask {
    bits: u32,
}

impl CapMask {
    /// Empty capability set (no capabilities granted).
    #[must_use]
    pub const fn empty() -> Self {
        Self { bits: 0 }
    }

    /// Construct a capability mask from raw capability bits.
    #[must_use]
    pub const fn from_bits(bits: u32) -> Self {
        Self { bits }
    }

    /// Raw capability bits.
    #[must_use]
    pub const fn bits(self) -> u32 {
        self.bits
    }

    /// Union of two capability sets.
    #[must_use]
    pub const fn union(self, other: Self) -> Self {
        Self {
            bits: self.bits | other.bits,
        }
    }

    /// Returns `true` iff every bit in `required` is present in `self`.
    #[must_use]
    pub const fn contains(self, required: Self) -> bool {
        (self.bits & required.bits) == required.bits
    }

    /// Monotonic capability narrowing: `self & allowed` can never add bits.
    #[must_use]
    pub const fn attenuate(self, allowed: Self) -> Self {
        Self {
            bits: self.bits & allowed.bits,
        }
    }
}

/// Static descriptor of an effect submitted to [`EffectKernel`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EffectSpec {
    pub required_cap: CapMask,
    pub permits: u64,
    pub retryable: bool,
    pub is_cleanup: bool,
}

/// Bounded concurrency, permit, dispatch, and retry limits.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EffectBudget {
    pub max_in_flight: u64,
    pub max_permits: u64,
    pub max_total_dispatched: u64,
    pub max_retries: u32,
}

/// Why a runtime began draining or stopped.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StopReason {
    ExternalStop,
    InternalFailure,
    BudgetExhausted,
}

/// Enclosing lifecycle phase of an [`EffectKernel`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Phase {
    Running,
    Draining(StopReason),
    Stopped(StopReason),
}

/// One in-flight effect currently tracked by [`EffectKernel`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ActiveEffect {
    pub id: u64,
    pub spec: EffectSpec,
    pub attempts: u32,
}

/// Exact conservation ledger maintained across every transition.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EffectLedger {
    pub submitted: u64,
    pub dispatched: u64,
    pub in_flight: u64,
    pub succeeded: u64,
    pub failed: u64,
    pub cancelled: u64,
    pub denied: u64,
    pub uncertain: u64,
    pub retried: u64,
    pub permits_held: u64,
    pub abandoned: u64,
}

impl EffectLedger {
    /// Zero-initialized ledger.
    #[must_use]
    pub const fn empty() -> Self {
        Self {
            submitted: 0,
            dispatched: 0,
            in_flight: 0,
            succeeded: 0,
            failed: 0,
            cancelled: 0,
            denied: 0,
            uncertain: 0,
            retried: 0,
            permits_held: 0,
            abandoned: 0,
        }
    }
}

/// Why [`EffectKernel::submit`] refused an effect.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RefusalReason {
    AlreadyStopped,
    Draining,
    MissingCapability,
    InvalidPermit,
    BudgetExceeded,
}

/// Decision returned by [`EffectKernel::submit`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SubmitDecision {
    Dispatch(u64),
    Refuse(RefusalReason),
}

/// Observed outcome of one dispatched attempt.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EffectOutcome {
    Succeeded,
    TransientFailed,
    PermanentFailed,
    Cancelled,
    Uncertain,
}

/// Decision returned by [`EffectKernel::settle`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SettleDecision {
    Completed,
    Retry(u64),
    UnknownEffect,
}

/// Final exit verdict returned by [`EffectKernel::finish`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExitVerdict {
    StillActive,
    Clean,
    Unclean,
}

/// Pure, total, authoritative effects state machine.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EffectKernel {
    granted: CapMask,
    budget: EffectBudget,
    phase: Phase,
    next_id: u64,
    active: Vec<ActiveEffect>,
    ledger: EffectLedger,
}

impl EffectKernel {
    /// Create a new running kernel with granted capabilities and explicit bounds.
    #[must_use]
    pub const fn new(granted: CapMask, budget: EffectBudget) -> Self {
        Self {
            granted,
            budget,
            phase: Phase::Running,
            next_id: 1,
            active: Vec::new(),
            ledger: EffectLedger::empty(),
        }
    }

    #[must_use]
    pub const fn granted(&self) -> CapMask {
        self.granted
    }

    #[must_use]
    pub const fn budget(&self) -> EffectBudget {
        self.budget
    }

    #[must_use]
    pub const fn phase(&self) -> Phase {
        self.phase
    }

    #[must_use]
    pub const fn ledger(&self) -> EffectLedger {
        self.ledger
    }

    #[must_use]
    pub fn active(&self) -> &[ActiveEffect] {
        &self.active
    }

    /// Narrow granted capabilities monotonically (`granted' = granted & allowed`).
    pub fn attenuate_caps(&mut self, allowed: CapMask) {
        self.granted = self.granted.attenuate(allowed);
    }

    /// Admit or refuse a new effect submission, updating the conservation ledger.
    pub fn submit(&mut self, spec: EffectSpec) -> SubmitDecision {
        if let Some(reason) = self.check_refusal(spec) {
            self.record_refusal();
            return SubmitDecision::Refuse(reason);
        }

        let id = self.next_id;
        self.next_id += 1;
        self.active.push(ActiveEffect {
            id,
            spec,
            attempts: 0,
        });
        self.ledger.submitted += 1;
        self.ledger.dispatched += 1;
        self.ledger.in_flight += 1;
        self.ledger.permits_held += spec.permits;
        SubmitDecision::Dispatch(id)
    }

    /// Settle an active effect by ID, either completing it or scheduling a bounded retry.
    pub fn settle(&mut self, id: u64, outcome: EffectOutcome) -> SettleDecision {
        let Some(index) = find_active_index(&self.active, id) else {
            return SettleDecision::UnknownEffect;
        };
        let entry = self.active[index];

        match outcome {
            EffectOutcome::TransientFailed => {
                if self.can_retry(entry) {
                    self.active[index] = ActiveEffect {
                        id: entry.id,
                        spec: entry.spec,
                        attempts: entry.attempts + 1,
                    };
                    self.ledger.dispatched += 1;
                    self.ledger.retried += 1;
                    return SettleDecision::Retry(id);
                }
                self.release_active(index, entry.spec.permits);
                self.ledger.failed += 1;
                SettleDecision::Completed
            }
            EffectOutcome::Succeeded => {
                self.release_active(index, entry.spec.permits);
                self.ledger.succeeded += 1;
                SettleDecision::Completed
            }
            EffectOutcome::PermanentFailed => {
                self.release_active(index, entry.spec.permits);
                self.ledger.failed += 1;
                SettleDecision::Completed
            }
            EffectOutcome::Cancelled => {
                self.release_active(index, entry.spec.permits);
                self.ledger.cancelled += 1;
                SettleDecision::Completed
            }
            EffectOutcome::Uncertain => {
                self.release_active(index, entry.spec.permits);
                self.ledger.uncertain += 1;
                self.ledger.abandoned += 1;
                SettleDecision::Completed
            }
        }
    }

    /// Transition `Running -> Draining(reason)`. First stop reason wins.
    pub fn begin_drain(&mut self, reason: StopReason) -> bool {
        match self.phase {
            Phase::Running => {
                self.phase = Phase::Draining(reason);
                true
            }
            Phase::Draining(_) | Phase::Stopped(_) => false,
        }
    }

    /// Abort every remaining active effect as `Uncertain` and release all held permits.
    pub fn abort_in_flight(&mut self) -> u64 {
        let count = self.ledger.in_flight;
        if count == 0 {
            return 0;
        }
        self.active = Vec::new();
        self.ledger.in_flight = 0;
        self.ledger.permits_held = 0;
        self.ledger.uncertain += count;
        self.ledger.abandoned += count;
        count
    }

    /// Finalize the kernel once all active effects have settled or been aborted.
    pub fn finish(&mut self) -> ExitVerdict {
        if self.ledger.in_flight > 0 {
            return ExitVerdict::StillActive;
        }
        let reason = match self.phase {
            Phase::Running => {
                self.phase = Phase::Stopped(StopReason::InternalFailure);
                StopReason::InternalFailure
            }
            Phase::Draining(reason) => {
                self.phase = Phase::Stopped(reason);
                reason
            }
            Phase::Stopped(reason) => reason,
        };
        verdict_for(reason, self.ledger)
    }

    const fn check_refusal(&self, spec: EffectSpec) -> Option<RefusalReason> {
        match self.phase {
            Phase::Stopped(_) => return Some(RefusalReason::AlreadyStopped),
            Phase::Draining(_) => {
                if !spec.is_cleanup {
                    return Some(RefusalReason::Draining);
                }
            }
            Phase::Running => {}
        }
        if !self.granted.contains(spec.required_cap) {
            return Some(RefusalReason::MissingCapability);
        }
        if spec.permits == 0 {
            return Some(RefusalReason::InvalidPermit);
        }
        if self.ledger.in_flight >= self.budget.max_in_flight {
            return Some(RefusalReason::BudgetExceeded);
        }
        if !fits_add(
            self.ledger.permits_held,
            spec.permits,
            self.budget.max_permits,
        ) {
            return Some(RefusalReason::BudgetExceeded);
        }
        if self.ledger.dispatched >= self.budget.max_total_dispatched {
            return Some(RefusalReason::BudgetExceeded);
        }
        if self.ledger.submitted == u64::MAX || self.next_id == u64::MAX {
            return Some(RefusalReason::BudgetExceeded);
        }
        None
    }

    fn record_refusal(&mut self) {
        if self.ledger.submitted < u64::MAX && self.ledger.denied < u64::MAX {
            self.ledger.submitted += 1;
            self.ledger.denied += 1;
        }
    }

    const fn can_retry(&self, entry: ActiveEffect) -> bool {
        if !is_running(self.phase) {
            return false;
        }
        if !entry.spec.retryable {
            return false;
        }
        if entry.attempts >= self.budget.max_retries {
            return false;
        }
        if !self.granted.contains(entry.spec.required_cap) {
            return false;
        }
        if self.ledger.dispatched >= self.budget.max_total_dispatched {
            return false;
        }
        if self.ledger.retried == u64::MAX {
            return false;
        }
        self.ledger.permits_held <= self.budget.max_permits
    }

    fn release_active(&mut self, index: usize, permits: u64) {
        self.active = remove_at(&self.active, index);
        self.ledger.in_flight -= 1;
        self.ledger.permits_held -= permits;
    }
}

const fn is_running(phase: Phase) -> bool {
    matches!(phase, Phase::Running)
}

const fn fits_add(current: u64, delta: u64, limit: u64) -> bool {
    current <= limit && delta <= limit - current
}

const fn verdict_for(reason: StopReason, ledger: EffectLedger) -> ExitVerdict {
    if matches!(reason, StopReason::ExternalStop)
        && ledger.in_flight == 0
        && ledger.permits_held == 0
        && ledger.abandoned == 0
        && ledger.uncertain == 0
        && ledger.failed == 0
    {
        ExitVerdict::Clean
    } else {
        ExitVerdict::Unclean
    }
}

fn find_active_index(active: &[ActiveEffect], id: u64) -> Option<usize> {
    let mut index = 0;
    while index < active.len() {
        if active[index].id == id {
            return Some(index);
        }
        index += 1;
    }
    None
}

fn remove_at(active: &[ActiveEffect], remove_index: usize) -> Vec<ActiveEffect> {
    let mut next = Vec::new();
    let mut index = 0;
    while index < active.len() {
        if index != remove_index {
            next.push(active[index]);
        }
        index += 1;
    }
    next
}

#[cfg(test)]
mod tests {
    use super::*;

    fn assert_invariants(kernel: &EffectKernel) {
        let l = kernel.ledger();
        let b = kernel.budget();
        assert_eq!(
            l.submitted,
            l.in_flight + l.succeeded + l.failed + l.cancelled + l.denied + l.uncertain,
            "conservation invariant violated: {l:?}"
        );
        assert!(l.in_flight <= b.max_in_flight);
        assert!(l.permits_held <= b.max_permits);
        assert!(l.dispatched <= b.max_total_dispatched);
        assert_eq!(l.in_flight, kernel.active().len() as u64);
        let permit_sum: u64 = kernel.active().iter().map(|e| e.spec.permits).sum();
        assert_eq!(l.permits_held, permit_sum);
    }

    fn default_budget() -> EffectBudget {
        EffectBudget {
            max_in_flight: 2,
            max_permits: 4,
            max_total_dispatched: 10,
            max_retries: 2,
        }
    }

    #[test]
    fn cap_mask_attenuation_is_monotonic_and_never_escalates() {
        let parent = CapMask::from_bits(CAP_DB_READ).union(CapMask::from_bits(CAP_CLOCK));
        assert!(parent.contains(CapMask::from_bits(CAP_DB_READ)));
        assert!(!parent.contains(CapMask::from_bits(CAP_DB_WRITE)));
        assert!(parent.contains(CapMask::empty()));

        let child = parent.attenuate(CapMask::from_bits(CAP_DB_READ | CAP_DB_WRITE | CAP_ENQUEUE));
        assert_eq!(child.bits(), CAP_DB_READ);
        assert!(parent.contains(child));
        assert!(!child.contains(CapMask::from_bits(CAP_DB_WRITE)));
        assert!(!child.contains(CapMask::from_bits(CAP_CLOCK)));
    }

    #[test]
    fn submit_enforces_capabilities_permits_and_budgets() {
        let mut kernel = EffectKernel::new(CapMask::from_bits(CAP_DB_READ), default_budget());
        assert_invariants(&kernel);

        // Missing capability
        let write_spec = EffectSpec {
            required_cap: CapMask::from_bits(CAP_DB_WRITE),
            permits: 1,
            retryable: false,
            is_cleanup: false,
        };
        assert_eq!(
            kernel.submit(write_spec),
            SubmitDecision::Refuse(RefusalReason::MissingCapability)
        );
        assert_invariants(&kernel);

        // Zero permits
        let zero_spec = EffectSpec {
            required_cap: CapMask::from_bits(CAP_DB_READ),
            permits: 0,
            retryable: false,
            is_cleanup: false,
        };
        assert_eq!(
            kernel.submit(zero_spec),
            SubmitDecision::Refuse(RefusalReason::InvalidPermit)
        );
        assert_invariants(&kernel);

        // Permits exceeding max_permits
        let huge_spec = EffectSpec {
            required_cap: CapMask::from_bits(CAP_DB_READ),
            permits: 5,
            retryable: false,
            is_cleanup: false,
        };
        assert_eq!(
            kernel.submit(huge_spec),
            SubmitDecision::Refuse(RefusalReason::BudgetExceeded)
        );
        assert_invariants(&kernel);

        // Dispatch two effects totaling 4 permits
        let read_two = EffectSpec {
            required_cap: CapMask::from_bits(CAP_DB_READ),
            permits: 2,
            retryable: false,
            is_cleanup: false,
        };
        let id1 = match kernel.submit(read_two) {
            SubmitDecision::Dispatch(id) => id,
            other => panic!("expected dispatch, got {other:?}"),
        };
        let id2 = match kernel.submit(read_two) {
            SubmitDecision::Dispatch(id) => id,
            other => panic!("expected dispatch, got {other:?}"),
        };
        assert_ne!(id1, id2);
        assert_invariants(&kernel);

        // Third exceeds max_in_flight & max_permits
        assert_eq!(
            kernel.submit(read_two),
            SubmitDecision::Refuse(RefusalReason::BudgetExceeded)
        );
        assert_invariants(&kernel);

        assert_eq!(
            kernel.settle(id1, EffectOutcome::Succeeded),
            SettleDecision::Completed
        );
        assert_eq!(
            kernel.settle(id2, EffectOutcome::Succeeded),
            SettleDecision::Completed
        );
        assert_eq!(
            kernel.settle(id2, EffectOutcome::Succeeded),
            SettleDecision::UnknownEffect
        );
        assert_invariants(&kernel);
    }

    #[test]
    fn retry_revalidates_capability_phase_and_limits() {
        let mut kernel = EffectKernel::new(
            CapMask::from_bits(CAP_NETWORK | CAP_CLEANUP),
            EffectBudget {
                max_in_flight: 2,
                max_permits: 4,
                max_total_dispatched: 5,
                max_retries: 2,
            },
        );
        let net = EffectSpec {
            required_cap: CapMask::from_bits(CAP_NETWORK),
            permits: 2,
            retryable: true,
            is_cleanup: false,
        };
        let SubmitDecision::Dispatch(id) = kernel.submit(net) else {
            panic!("expected dispatch");
        };
        assert_eq!(
            kernel.settle(id, EffectOutcome::TransientFailed),
            SettleDecision::Retry(id)
        );
        assert_eq!(kernel.ledger().retried, 1);
        assert_eq!(kernel.ledger().dispatched, 2);
        assert_eq!(kernel.ledger().permits_held, 2);
        assert_invariants(&kernel);

        // Attenuate away CAP_NETWORK before next transient failure: retry MUST be refused!
        kernel.attenuate_caps(CapMask::from_bits(CAP_CLEANUP));
        assert_eq!(
            kernel.settle(id, EffectOutcome::TransientFailed),
            SettleDecision::Completed
        );
        assert_eq!(kernel.ledger().failed, 1);
        assert_eq!(kernel.ledger().in_flight, 0);
        assert_eq!(kernel.ledger().permits_held, 0);
        assert_invariants(&kernel);
    }

    #[test]
    fn draining_blocks_normal_work_and_retries_but_permits_cleanup() {
        let mut kernel = EffectKernel::new(
            CapMask::from_bits(CAP_DB_READ | CAP_CLEANUP),
            default_budget(),
        );
        let work = EffectSpec {
            required_cap: CapMask::from_bits(CAP_DB_READ),
            permits: 1,
            retryable: true,
            is_cleanup: false,
        };
        let cleanup = EffectSpec {
            required_cap: CapMask::from_bits(CAP_CLEANUP),
            permits: 1,
            retryable: false,
            is_cleanup: true,
        };

        let SubmitDecision::Dispatch(work_id) = kernel.submit(work) else {
            panic!("expected dispatch");
        };
        assert!(kernel.begin_drain(StopReason::ExternalStop));
        // First stop reason wins
        assert!(!kernel.begin_drain(StopReason::InternalFailure));
        assert_eq!(kernel.phase(), Phase::Draining(StopReason::ExternalStop));

        // Normal work refused during draining
        assert_eq!(
            kernel.submit(work),
            SubmitDecision::Refuse(RefusalReason::Draining)
        );
        // Cleanup work admitted during draining
        let SubmitDecision::Dispatch(clean_id) = kernel.submit(cleanup) else {
            panic!("expected cleanup dispatch");
        };
        // Cannot finish while effects are active
        assert_eq!(kernel.finish(), ExitVerdict::StillActive);
        assert_eq!(kernel.phase(), Phase::Draining(StopReason::ExternalStop));

        // Transient failure while draining MUST NOT retry
        assert_eq!(
            kernel.settle(work_id, EffectOutcome::TransientFailed),
            SettleDecision::Completed
        );
        assert_eq!(
            kernel.settle(clean_id, EffectOutcome::Succeeded),
            SettleDecision::Completed
        );
        // Failed > 0 => Unclean verdict
        assert_eq!(kernel.finish(), ExitVerdict::Unclean);
        assert_eq!(kernel.phase(), Phase::Stopped(StopReason::ExternalStop));
        assert_eq!(
            kernel.submit(cleanup),
            SubmitDecision::Refuse(RefusalReason::AlreadyStopped)
        );
        assert_invariants(&kernel);
    }

    #[test]
    fn abort_and_uncertain_force_unclean_verdict_and_clean_stop_succeeds() {
        let mut clean_kernel = EffectKernel::new(CapMask::from_bits(CAP_METRICS), default_budget());
        let metric = EffectSpec {
            required_cap: CapMask::from_bits(CAP_METRICS),
            permits: 1,
            retryable: false,
            is_cleanup: false,
        };
        let SubmitDecision::Dispatch(id) = clean_kernel.submit(metric) else {
            panic!("expected dispatch");
        };
        assert_eq!(
            clean_kernel.settle(id, EffectOutcome::Succeeded),
            SettleDecision::Completed
        );
        assert!(clean_kernel.begin_drain(StopReason::ExternalStop));
        assert_eq!(clean_kernel.finish(), ExitVerdict::Clean);
        assert_invariants(&clean_kernel);

        let mut aborted_kernel =
            EffectKernel::new(CapMask::from_bits(CAP_METRICS), default_budget());
        let _ = aborted_kernel.submit(metric);
        assert!(aborted_kernel.begin_drain(StopReason::ExternalStop));
        assert_eq!(aborted_kernel.abort_in_flight(), 1);
        assert_eq!(aborted_kernel.ledger().uncertain, 1);
        assert_eq!(aborted_kernel.ledger().abandoned, 1);
        assert_eq!(aborted_kernel.finish(), ExitVerdict::Unclean);
        assert_invariants(&aborted_kernel);
    }
}
