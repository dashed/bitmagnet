//! Effect handler traits and typed execution outcomes.

use std::fmt;
use std::future::Future;

use bitmagnet_effects_core::{EffectOutcome, EffectSpec, RefusalReason};

/// Failure returned when an admitted or refused effect cannot produce a result.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ExecuteError<Err> {
    Refused(RefusalReason),
    Failed(Err),
    Cancelled,
    Uncertain(Err),
    CleanupFailed {
        body_err: Option<Box<Self>>,
        cleanup_err: Box<Self>,
    },
}

impl<Err: fmt::Display> fmt::Display for ExecuteError<Err> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Refused(reason) => write!(f, "effect refused: {reason:?}"),
            Self::Failed(err) => write!(f, "effect failed: {err}"),
            Self::Cancelled => write!(f, "effect cancelled"),
            Self::Uncertain(err) => write!(f, "effect outcome uncertain: {err}"),
            Self::CleanupFailed {
                body_err: Some(body),
                cleanup_err,
            } => write!(
                f,
                "effect failed ({body}) and cleanup failed ({cleanup_err})"
            ),
            Self::CleanupFailed {
                body_err: None,
                cleanup_err,
            } => write!(f, "effect cleanup failed: {cleanup_err}"),
        }
    }
}

impl<Err: fmt::Debug + fmt::Display> std::error::Error for ExecuteError<Err> {}

/// Typed outcome returned by an [`EffectHandler`] or [`AsyncEffectHandler`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum HandlerOutcome<Res, Err> {
    Succeeded(Res),
    TransientFailed(Err),
    PermanentFailed(Err),
    Cancelled,
    Uncertain(Err),
}

impl<Res, Err> HandlerOutcome<Res, Err> {
    /// Project the handler outcome into the pure kernel [`EffectOutcome`].
    #[must_use]
    pub(crate) const fn effect_outcome(&self) -> EffectOutcome {
        match self {
            Self::Succeeded(_) => EffectOutcome::Succeeded,
            Self::TransientFailed(_) => EffectOutcome::TransientFailed,
            Self::PermanentFailed(_) => EffectOutcome::PermanentFailed,
            Self::Cancelled => EffectOutcome::Cancelled,
            Self::Uncertain(_) => EffectOutcome::Uncertain,
        }
    }
}

/// Synchronous handler for admitted effects.
pub trait EffectHandler<Req, Res, Err> {
    fn handle(
        &mut self,
        effect_id: u64,
        spec: EffectSpec,
        request: &Req,
    ) -> HandlerOutcome<Res, Err>;
}

/// Asynchronous handler for admitted effects.
pub trait AsyncEffectHandler<Req, Res, Err> {
    fn handle_async(
        &mut self,
        effect_id: u64,
        spec: EffectSpec,
        request: &Req,
    ) -> impl Future<Output = HandlerOutcome<Res, Err>>;
}
