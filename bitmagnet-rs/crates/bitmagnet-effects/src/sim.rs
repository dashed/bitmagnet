//! Deterministic fault-injecting simulator handler for testing and conformance.

use std::collections::VecDeque;
use std::fmt;

use bitmagnet_effects_core::EffectSpec;

use crate::handler::{AsyncEffectHandler, EffectHandler, HandlerOutcome};

type FallbackFn<Req, Res, Err> = Box<dyn FnMut(u64, EffectSpec, &Req) -> HandlerOutcome<Res, Err>>;

/// Deterministic handler that replays scripted [`HandlerOutcome`]s and records every request.
pub struct SimHandler<Req, Res, Err> {
    script: VecDeque<HandlerOutcome<Res, Err>>,
    fallback: FallbackFn<Req, Res, Err>,
    dispatched: Vec<(u64, EffectSpec, Req)>,
}

impl<Req: fmt::Debug, Res: fmt::Debug, Err: fmt::Debug> fmt::Debug for SimHandler<Req, Res, Err> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SimHandler")
            .field("script_len", &self.script.len())
            .field("dispatched", &self.dispatched)
            .finish()
    }
}

impl<Req, Res, Err> SimHandler<Req, Res, Err>
where
    Req: Clone,
{
    /// Construct a simulator that pops outcomes from `script` in order, then delegates to `fallback`.
    pub fn new<F>(script: impl IntoIterator<Item = HandlerOutcome<Res, Err>>, fallback: F) -> Self
    where
        F: FnMut(u64, EffectSpec, &Req) -> HandlerOutcome<Res, Err> + 'static,
    {
        Self {
            script: script.into_iter().collect(),
            fallback: Box::new(fallback),
            dispatched: Vec::new(),
        }
    }

    /// Every `(effect_id, spec, request)` dispatched to this handler in order.
    #[must_use]
    pub fn dispatched(&self) -> &[(u64, EffectSpec, Req)] {
        &self.dispatched
    }
}

impl<Req, Res, Err> EffectHandler<Req, Res, Err> for SimHandler<Req, Res, Err>
where
    Req: Clone,
{
    fn handle(
        &mut self,
        effect_id: u64,
        spec: EffectSpec,
        request: &Req,
    ) -> HandlerOutcome<Res, Err> {
        self.dispatched.push((effect_id, spec, request.clone()));
        if let Some(outcome) = self.script.pop_front() {
            outcome
        } else {
            (self.fallback)(effect_id, spec, request)
        }
    }
}

impl<Req, Res, Err> AsyncEffectHandler<Req, Res, Err> for SimHandler<Req, Res, Err>
where
    Req: Clone,
{
    async fn handle_async(
        &mut self,
        effect_id: u64,
        spec: EffectSpec,
        request: &Req,
    ) -> HandlerOutcome<Res, Err> {
        self.handle(effect_id, spec, request)
    }
}
