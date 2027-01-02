//! Authoritative effects runtime, higher-order algebraic effect programs,
//! deterministic simulation handler, and trace conformance.

#![forbid(unsafe_code)]

mod handler;
mod program;
mod runtime;
mod sim;
mod trace;

pub use bitmagnet_effects_core::{
    ActiveEffect, CapMask, EffectBudget, EffectLedger, EffectOutcome, EffectSpec, ExitVerdict,
    Phase, RefusalReason, SettleDecision, StopReason, SubmitDecision, CAP_CLEANUP, CAP_CLOCK,
    CAP_DB_READ, CAP_DB_WRITE, CAP_ENQUEUE, CAP_METRICS, CAP_NETWORK,
};
pub use handler::{AsyncEffectHandler, EffectHandler, ExecuteError, HandlerOutcome};
pub use program::EffectProgram;
pub use runtime::EffectRuntime;
pub use sim::SimHandler;
pub use trace::{
    cap_mask_from_name, cap_mask_names, exit_verdict_name, phase_name, stop_reason_name,
    HandlerCallRecord, KernelSnapshot, MemoryTraceSink, TraceAction, TraceEvent, TraceSink,
    TracedHandler,
};
