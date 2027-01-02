//! Structured trace recording and JSONL export for `spock trace` and `everystate conform`.

use serde::Serialize;
use serde_json::{json, Value};

use bitmagnet_effects_core::{
    ActiveEffect, CapMask, EffectLedger, EffectOutcome, EffectSpec, ExitVerdict, Phase, StopReason,
    CAP_CLEANUP, CAP_CLOCK, CAP_DB_READ, CAP_DB_WRITE, CAP_ENQUEUE, CAP_METRICS, CAP_NETWORK,
};

use crate::handler::{AsyncEffectHandler, EffectHandler, HandlerOutcome};

/// Convert a [`CapMask`] into canonical capability names matching `effects_runtime.spock` and `EffectsRuntime.tla`.
#[must_use]
pub fn cap_mask_names(mask: CapMask) -> Vec<&'static str> {
    let bits = mask.bits();
    let mut names = Vec::new();
    if (bits & CAP_DB_READ) != 0 {
        names.push("DbRead");
    }
    if (bits & CAP_DB_WRITE) != 0 {
        names.push("DbWrite");
    }
    if (bits & CAP_ENQUEUE) != 0 {
        names.push("Enqueue");
    }
    if (bits & CAP_CLOCK) != 0 {
        names.push("Clock");
    }
    if (bits & CAP_NETWORK) != 0 {
        names.push("Network");
    }
    if (bits & CAP_METRICS) != 0 {
        names.push("Metrics");
    }
    if (bits & CAP_CLEANUP) != 0 {
        names.push("Cleanup");
    }
    names
}

/// Convert a single capability name into its bitmask.
#[must_use]
pub fn cap_mask_from_name(name: &str) -> CapMask {
    match name {
        "DbRead" => CapMask::from_bits(CAP_DB_READ),
        "DbWrite" => CapMask::from_bits(CAP_DB_WRITE),
        "Enqueue" => CapMask::from_bits(CAP_ENQUEUE),
        "Clock" => CapMask::from_bits(CAP_CLOCK),
        "Network" => CapMask::from_bits(CAP_NETWORK),
        "Metrics" => CapMask::from_bits(CAP_METRICS),
        "Cleanup" => CapMask::from_bits(CAP_CLEANUP),
        _ => CapMask::empty(),
    }
}

/// Canonical string name for a [`Phase`].
#[must_use]
pub const fn phase_name(phase: Phase) -> &'static str {
    match phase {
        Phase::Running => "Running",
        Phase::Draining(_) => "Draining",
        Phase::Stopped(_) => "Stopped",
    }
}

/// Canonical string name for a [`Phase`]'s stop reason (`"NoReason"` while running).
#[must_use]
pub const fn stop_reason_name(phase: Phase) -> &'static str {
    match phase {
        Phase::Running => "NoReason",
        Phase::Draining(reason) | Phase::Stopped(reason) => match reason {
            StopReason::ExternalStop => "ExternalStop",
            StopReason::InternalFailure => "InternalFailure",
            StopReason::BudgetExhausted => "BudgetExhausted",
        },
    }
}

/// Canonical string name for an optional [`ExitVerdict`].
#[must_use]
pub const fn exit_verdict_name(verdict: Option<ExitVerdict>) -> &'static str {
    match verdict {
        None => "None",
        Some(ExitVerdict::StillActive) => "StillActive",
        Some(ExitVerdict::Clean) => "Clean",
        Some(ExitVerdict::Unclean) => "Unclean",
    }
}

/// Observed kernel state after one transition.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct KernelSnapshot {
    pub granted: Vec<&'static str>,
    pub phase: &'static str,
    pub stop_reason: &'static str,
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
    pub exit_verdict: &'static str,
    pub active_ids: Vec<u64>,
}

impl KernelSnapshot {
    #[must_use]
    pub(crate) fn from_parts(
        granted: CapMask,
        phase: Phase,
        ledger: EffectLedger,
        active: &[ActiveEffect],
        verdict: Option<ExitVerdict>,
    ) -> Self {
        Self {
            granted: cap_mask_names(granted),
            phase: phase_name(phase),
            stop_reason: stop_reason_name(phase),
            submitted: ledger.submitted,
            dispatched: ledger.dispatched,
            in_flight: ledger.in_flight,
            succeeded: ledger.succeeded,
            failed: ledger.failed,
            cancelled: ledger.cancelled,
            denied: ledger.denied,
            uncertain: ledger.uncertain,
            retried: ledger.retried,
            permits_held: ledger.permits_held,
            abandoned: ledger.abandoned,
            exit_verdict: exit_verdict_name(verdict),
            active_ids: active.iter().map(|entry| entry.id).collect(),
        }
    }

    /// Project into the JSON state object understood by both `spock trace` and `everystate conform`.
    #[must_use]
    fn to_spec_state_json(&self) -> Value {
        json!({
            "granted": self.granted,
            "phase": self.phase,
            "stop_reason": self.stop_reason,
            "submitted": self.submitted,
            "dispatched": self.dispatched,
            "in_flight": self.in_flight,
            "succeeded": self.succeeded,
            "failed": self.failed,
            "cancelled": self.cancelled,
            "denied": self.denied,
            "uncertain": self.uncertain,
            "retried": self.retried,
            "permits_held": self.permits_held,
            "abandoned": self.abandoned,
            "exit_verdict": self.exit_verdict,
        })
    }
}

/// One recorded transition on an [`crate::EffectRuntime`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TraceAction {
    Init,
    AttenuateCaps {
        allowed: CapMask,
    },
    Submit {
        spec: EffectSpec,
        dispatched_id: Option<u64>,
    },
    Settle {
        id: u64,
        outcome: EffectOutcome,
        retried: bool,
    },
    BeginDrain {
        reason: StopReason,
        transitioned: bool,
    },
    AbortInFlight {
        aborted: u64,
    },
    Finish {
        verdict: ExitVerdict,
    },
}

/// Structured trace event pairing an action with the resulting [`KernelSnapshot`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TraceEvent {
    pub action: TraceAction,
    pub snapshot: KernelSnapshot,
}

impl TraceEvent {
    /// Emit one NDJSON line formatted for `spock trace` against `effects_runtime.spock`.
    #[must_use]
    fn to_spock_json(&self) -> Value {
        let state = self.snapshot.to_spec_state_json();
        match self.action {
            TraceAction::Init => json!({ "state": state }),
            TraceAction::AttenuateCaps { allowed } => json!({
                "action": "attenuate_caps",
                "args": [cap_mask_names(allowed)],
                "state": state,
            }),
            TraceAction::Submit { dispatched_id, .. } => {
                let action = if dispatched_id.is_some() {
                    "submit_admit"
                } else {
                    "submit_refuse"
                };
                json!({ "action": action, "state": state })
            }
            TraceAction::Settle {
                outcome, retried, ..
            } => {
                let action = match outcome {
                    EffectOutcome::Succeeded => "settle_succeeded",
                    EffectOutcome::TransientFailed if retried => "settle_retry",
                    EffectOutcome::TransientFailed => "settle_transient_exhausted",
                    EffectOutcome::PermanentFailed => "settle_permanent_failed",
                    EffectOutcome::Cancelled => "settle_cancelled",
                    EffectOutcome::Uncertain => "settle_uncertain",
                };
                json!({ "action": action, "state": state })
            }
            TraceAction::BeginDrain { .. } => json!({
                "action": "begin_drain",
                "state": state,
            }),
            TraceAction::AbortInFlight { .. } => json!({
                "action": "abort_in_flight",
                "state": state,
            }),
            TraceAction::Finish { .. } => json!({
                "action": "finish",
                "state": state,
            }),
        }
    }

    /// Emit one NDJSON line formatted for `everystate conform` against `EffectsRuntime.tla`.
    #[must_use]
    fn to_everystate_json(&self) -> Value {
        let state = self.snapshot.to_spec_state_json();
        match self.action {
            TraceAction::Init => json!({ "state": state }),
            TraceAction::AttenuateCaps { .. } => json!({
                "action": "AttenuateCaps",
                "state": state,
            }),
            TraceAction::Submit { dispatched_id, .. } => {
                let action = if dispatched_id.is_some() {
                    "SubmitAdmit"
                } else {
                    "SubmitRefuse"
                };
                json!({ "action": action, "state": state })
            }
            TraceAction::Settle {
                outcome, retried, ..
            } => {
                let action = match outcome {
                    EffectOutcome::Succeeded => "SettleSucceeded",
                    EffectOutcome::TransientFailed if retried => "SettleRetry",
                    EffectOutcome::TransientFailed => "SettleTransientExhausted",
                    EffectOutcome::PermanentFailed => "SettlePermanentFailed",
                    EffectOutcome::Cancelled => "SettleCancelled",
                    EffectOutcome::Uncertain => "SettleUncertain",
                };
                json!({ "action": action, "state": state })
            }
            TraceAction::BeginDrain { .. } => json!({
                "action": "BeginDrain",
                "state": state,
            }),
            TraceAction::AbortInFlight { .. } => json!({
                "action": "AbortInFlight",
                "state": state,
            }),
            TraceAction::Finish { .. } => json!({
                "action": "Finish",
                "state": state,
            }),
        }
    }
}

/// Sink that receives structured [`TraceEvent`] values.
pub trait TraceSink {
    fn record(&mut self, event: TraceEvent);
}

/// In-memory trace sink that exports both `spock trace` and `everystate conform` NDJSON logs.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct MemoryTraceSink {
    events: Vec<TraceEvent>,
}

impl MemoryTraceSink {
    #[must_use]
    pub const fn new() -> Self {
        Self { events: Vec::new() }
    }

    #[must_use]
    pub fn events(&self) -> &[TraceEvent] {
        &self.events
    }

    /// Serialize all events as NDJSON for `spock trace`.
    #[must_use]
    pub fn to_spock_jsonl(&self) -> String {
        self.events
            .iter()
            .map(|event| format!("{}\n", event.to_spock_json()))
            .collect()
    }

    /// Serialize all events as JSON values for `everystate conform`.
    #[must_use]
    pub fn to_everystate_values(&self) -> Vec<Value> {
        self.events
            .iter()
            .map(TraceEvent::to_everystate_json)
            .collect()
    }

    /// Serialize all events as NDJSON for `everystate conform -trace`.
    #[must_use]
    pub fn to_everystate_jsonl(&self) -> String {
        self.to_everystate_values()
            .into_iter()
            .map(|line| format!("{line}\n"))
            .collect()
    }
}

impl TraceSink for MemoryTraceSink {
    fn record(&mut self, event: TraceEvent) {
        self.events.push(event);
    }
}

/// Record of one handler invocation observed by [`TracedHandler`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct HandlerCallRecord {
    pub effect_id: u64,
    pub spec: EffectSpec,
    pub outcome: EffectOutcome,
}

/// Higher-order handler combinator that logs every dispatched handler call and its outcome.
#[derive(Clone, Debug)]
pub struct TracedHandler<H> {
    inner: H,
    calls: Vec<HandlerCallRecord>,
}

impl<H> TracedHandler<H> {
    #[must_use]
    pub const fn new(inner: H) -> Self {
        Self {
            inner,
            calls: Vec::new(),
        }
    }

    #[must_use]
    pub fn calls(&self) -> &[HandlerCallRecord] {
        &self.calls
    }

    #[must_use]
    pub fn inner(&self) -> &H {
        &self.inner
    }
}

impl<H, Req, Res, Err> EffectHandler<Req, Res, Err> for TracedHandler<H>
where
    H: EffectHandler<Req, Res, Err>,
{
    fn handle(
        &mut self,
        effect_id: u64,
        spec: EffectSpec,
        request: &Req,
    ) -> HandlerOutcome<Res, Err> {
        let outcome = self.inner.handle(effect_id, spec, request);
        self.calls.push(HandlerCallRecord {
            effect_id,
            spec,
            outcome: outcome.effect_outcome(),
        });
        outcome
    }
}

impl<H, Req, Res, Err> AsyncEffectHandler<Req, Res, Err> for TracedHandler<H>
where
    H: AsyncEffectHandler<Req, Res, Err>,
{
    async fn handle_async(
        &mut self,
        effect_id: u64,
        spec: EffectSpec,
        request: &Req,
    ) -> HandlerOutcome<Res, Err> {
        let outcome = self.inner.handle_async(effect_id, spec, request).await;
        self.calls.push(HandlerCallRecord {
            effect_id,
            spec,
            outcome: outcome.effect_outcome(),
        });
        outcome
    }
}
