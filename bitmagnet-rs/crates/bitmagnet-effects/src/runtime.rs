//! Authoritative choke point (`EffectRuntime`) wrapping [`EffectKernel`].
//!
//! Semguard (`effects-chokepoint.dl`) enforces that this file is the sole owner
//! of `bitmagnet_effects_core::EffectKernel` outside `bitmagnet-effects-core`.

use std::future::Future;
use std::pin::Pin;

use bitmagnet_effects_core::{
    ActiveEffect, CapMask, EffectBudget, EffectKernel, EffectLedger, EffectOutcome, EffectSpec,
    ExitVerdict, Phase, SettleDecision, StopReason, SubmitDecision,
};

use crate::handler::{AsyncEffectHandler, EffectHandler, ExecuteError, HandlerOutcome};
use crate::program::{AsyncProgramRunner, EffectProgram, SyncProgramRunner};
use crate::trace::{KernelSnapshot, MemoryTraceSink, TraceAction, TraceEvent, TraceSink};

/// Single authoritative runtime choke point for capability, budget, retry,
/// drain, uncertainty, and conservation enforcement.
#[derive(Clone, Debug)]
pub struct EffectRuntime<H> {
    kernel: EffectKernel,
    handler: H,
    last_verdict: Option<ExitVerdict>,
    trace: Option<MemoryTraceSink>,
}

impl<H> EffectRuntime<H> {
    /// Construct a new runtime with granted capabilities, bounded budget, and handler.
    #[must_use]
    pub const fn new(granted: CapMask, budget: EffectBudget, handler: H) -> Self {
        Self {
            kernel: EffectKernel::new(granted, budget),
            handler,
            last_verdict: None,
            trace: None,
        }
    }

    /// Construct a new runtime that records every transition into a [`MemoryTraceSink`].
    #[must_use]
    pub fn with_tracing(granted: CapMask, budget: EffectBudget, handler: H) -> Self {
        let mut runtime = Self::new(granted, budget, handler);
        let mut sink = MemoryTraceSink::new();
        sink.record(TraceEvent {
            action: TraceAction::Init,
            snapshot: runtime.snapshot(),
        });
        runtime.trace = Some(sink);
        runtime
    }

    /// Create a capability-attenuated, budget-clamped child runtime scope.
    ///
    /// The child can never hold a capability outside `self.granted()` or exceed
    /// any numeric bound of `self.budget()`.
    #[must_use]
    pub const fn scoped_runtime<H2>(
        &self,
        allowed: CapMask,
        child_budget: EffectBudget,
        handler: H2,
    ) -> EffectRuntime<H2> {
        let parent_budget = self.kernel.budget();
        let clamped = EffectBudget {
            max_in_flight: min_u64(child_budget.max_in_flight, parent_budget.max_in_flight),
            max_permits: min_u64(child_budget.max_permits, parent_budget.max_permits),
            max_total_dispatched: min_u64(
                child_budget.max_total_dispatched,
                parent_budget.max_total_dispatched,
            ),
            max_retries: min_u32(child_budget.max_retries, parent_budget.max_retries),
        };
        EffectRuntime::new(self.kernel.granted().attenuate(allowed), clamped, handler)
    }

    #[must_use]
    pub const fn granted(&self) -> CapMask {
        self.kernel.granted()
    }

    #[must_use]
    pub const fn budget(&self) -> EffectBudget {
        self.kernel.budget()
    }

    #[must_use]
    pub const fn phase(&self) -> Phase {
        self.kernel.phase()
    }

    #[must_use]
    pub const fn ledger(&self) -> EffectLedger {
        self.kernel.ledger()
    }

    #[must_use]
    pub fn active(&self) -> &[ActiveEffect] {
        self.kernel.active()
    }

    #[must_use]
    pub const fn handler(&self) -> &H {
        &self.handler
    }

    #[must_use]
    pub const fn trace(&self) -> Option<&MemoryTraceSink> {
        self.trace.as_ref()
    }

    #[must_use]
    pub fn snapshot(&self) -> KernelSnapshot {
        KernelSnapshot::from_parts(
            self.kernel.granted(),
            self.kernel.phase(),
            self.kernel.ledger(),
            self.kernel.active(),
            self.last_verdict,
        )
    }

    /// Monotonically narrow granted capabilities (`granted' = granted & allowed`).
    pub fn attenuate_caps(&mut self, allowed: CapMask) {
        self.kernel.attenuate_caps(allowed);
        self.record(TraceAction::AttenuateCaps { allowed });
    }

    /// Submit one effect specification to the kernel.
    pub fn submit(&mut self, spec: EffectSpec) -> SubmitDecision {
        let decision = self.kernel.submit(spec);
        let dispatched_id = match decision {
            SubmitDecision::Dispatch(id) => Some(id),
            SubmitDecision::Refuse(_) => None,
        };
        self.record(TraceAction::Submit {
            spec,
            dispatched_id,
        });
        decision
    }

    /// Settle an active effect by ID.
    pub fn settle(&mut self, id: u64, outcome: EffectOutcome) -> SettleDecision {
        let decision = self.kernel.settle(id, outcome);
        if !matches!(decision, SettleDecision::UnknownEffect) {
            self.record(TraceAction::Settle {
                id,
                outcome,
                retried: matches!(decision, SettleDecision::Retry(_)),
            });
        }
        decision
    }

    /// Begin draining the runtime with `reason`. Returns `true` iff `Running -> Draining`.
    pub fn begin_drain(&mut self, reason: StopReason) -> bool {
        let transitioned = self.kernel.begin_drain(reason);
        if transitioned {
            self.record(TraceAction::BeginDrain {
                reason,
                transitioned,
            });
        }
        transitioned
    }

    /// Abort all active effects as `Uncertain` and release their permits.
    pub fn abort_in_flight(&mut self) -> u64 {
        let aborted = self.kernel.abort_in_flight();
        if aborted > 0 {
            self.record(TraceAction::AbortInFlight { aborted });
        }
        aborted
    }

    /// Finalize the runtime once all active effects have settled or been aborted.
    pub fn finish(&mut self) -> ExitVerdict {
        let verdict = self.kernel.finish();
        if !matches!(verdict, ExitVerdict::StillActive) {
            self.last_verdict = Some(verdict);
            self.record(TraceAction::Finish { verdict });
        }
        verdict
    }

    /// Synchronously submit, execute, retry-if-authorized, and settle one effect.
    pub fn execute<Req, Res, Err>(
        &mut self,
        spec: EffectSpec,
        request: &Req,
    ) -> Result<Res, ExecuteError<Err>>
    where
        H: EffectHandler<Req, Res, Err>,
    {
        let mut effect_id = match self.submit(spec) {
            SubmitDecision::Dispatch(id) => id,
            SubmitDecision::Refuse(reason) => return Err(ExecuteError::Refused(reason)),
        };

        loop {
            let outcome = self.handler.handle(effect_id, spec, request);
            match outcome {
                HandlerOutcome::Succeeded(value) => {
                    let _ = self.settle(effect_id, EffectOutcome::Succeeded);
                    return Ok(value);
                }
                HandlerOutcome::TransientFailed(err) => {
                    match self.settle(effect_id, EffectOutcome::TransientFailed) {
                        SettleDecision::Retry(next_id) => {
                            effect_id = next_id;
                        }
                        SettleDecision::Completed | SettleDecision::UnknownEffect => {
                            return Err(ExecuteError::Failed(err));
                        }
                    }
                }
                HandlerOutcome::PermanentFailed(err) => {
                    let _ = self.settle(effect_id, EffectOutcome::PermanentFailed);
                    return Err(ExecuteError::Failed(err));
                }
                HandlerOutcome::Cancelled => {
                    let _ = self.settle(effect_id, EffectOutcome::Cancelled);
                    return Err(ExecuteError::Cancelled);
                }
                HandlerOutcome::Uncertain(err) => {
                    let _ = self.settle(effect_id, EffectOutcome::Uncertain);
                    return Err(ExecuteError::Uncertain(err));
                }
            }
        }
    }

    /// Asynchronously submit, execute, retry-if-authorized, and settle one effect.
    pub async fn execute_async<Req, Res, Err>(
        &mut self,
        spec: EffectSpec,
        request: &Req,
    ) -> Result<Res, ExecuteError<Err>>
    where
        H: AsyncEffectHandler<Req, Res, Err>,
    {
        let mut effect_id = match self.submit(spec) {
            SubmitDecision::Dispatch(id) => id,
            SubmitDecision::Refuse(reason) => return Err(ExecuteError::Refused(reason)),
        };

        loop {
            let outcome = self.handler.handle_async(effect_id, spec, request).await;
            match outcome {
                HandlerOutcome::Succeeded(value) => {
                    let _ = self.settle(effect_id, EffectOutcome::Succeeded);
                    return Ok(value);
                }
                HandlerOutcome::TransientFailed(err) => {
                    match self.settle(effect_id, EffectOutcome::TransientFailed) {
                        SettleDecision::Retry(next_id) => {
                            effect_id = next_id;
                        }
                        SettleDecision::Completed | SettleDecision::UnknownEffect => {
                            return Err(ExecuteError::Failed(err));
                        }
                    }
                }
                HandlerOutcome::PermanentFailed(err) => {
                    let _ = self.settle(effect_id, EffectOutcome::PermanentFailed);
                    return Err(ExecuteError::Failed(err));
                }
                HandlerOutcome::Cancelled => {
                    let _ = self.settle(effect_id, EffectOutcome::Cancelled);
                    return Err(ExecuteError::Cancelled);
                }
                HandlerOutcome::Uncertain(err) => {
                    let _ = self.settle(effect_id, EffectOutcome::Uncertain);
                    return Err(ExecuteError::Uncertain(err));
                }
            }
        }
    }

    /// Execute a composable [`EffectProgram`] synchronously through this runtime.
    pub fn run_program<Req: 'static, Res: 'static, Out: 'static, Err: 'static>(
        &mut self,
        program: EffectProgram<Req, Res, Out, Err>,
    ) -> Result<Out, ExecuteError<Err>>
    where
        H: EffectHandler<Req, Res, Err>,
    {
        program.eval_sync(self)
    }

    /// Execute a composable [`EffectProgram`] asynchronously through this runtime.
    pub async fn run_async_program<Req: 'static, Res: 'static, Out: 'static, Err: 'static>(
        &mut self,
        program: EffectProgram<Req, Res, Out, Err>,
    ) -> Result<Out, ExecuteError<Err>>
    where
        H: AsyncEffectHandler<Req, Res, Err>,
    {
        program.eval_async(self).await
    }

    fn record(&mut self, action: TraceAction) {
        if self.trace.is_some() {
            let snapshot = self.snapshot();
            if let Some(sink) = self.trace.as_mut() {
                sink.record(TraceEvent { action, snapshot });
            }
        }
    }
}

impl<H, Req, Res, Err> SyncProgramRunner<Req, Res, Err> for EffectRuntime<H>
where
    H: EffectHandler<Req, Res, Err>,
{
    fn execute_sync(&mut self, spec: EffectSpec, req: &Req) -> Result<Res, ExecuteError<Err>> {
        self.execute(spec, req)
    }

    fn attenuate_sync(&mut self, allowed: CapMask) {
        self.attenuate_caps(allowed);
    }

    fn begin_drain_sync(&mut self, reason: StopReason) -> bool {
        self.begin_drain(reason)
    }
}

impl<H, Req, Res: 'static, Err: 'static> AsyncProgramRunner<Req, Res, Err> for EffectRuntime<H>
where
    H: AsyncEffectHandler<Req, Res, Err>,
{
    fn execute_boxed<'a>(
        &'a mut self,
        spec: EffectSpec,
        req: &'a Req,
    ) -> Pin<Box<dyn Future<Output = Result<Res, ExecuteError<Err>>> + 'a>> {
        Box::pin(self.execute_async(spec, req))
    }

    fn attenuate_async(&mut self, allowed: CapMask) {
        self.attenuate_caps(allowed);
    }

    fn begin_drain_async(&mut self, reason: StopReason) -> bool {
        self.begin_drain(reason)
    }
}

const fn min_u64(a: u64, b: u64) -> u64 {
    if a < b {
        a
    } else {
        b
    }
}

const fn min_u32(a: u32, b: u32) -> u32 {
    if a < b {
        a
    } else {
        b
    }
}
