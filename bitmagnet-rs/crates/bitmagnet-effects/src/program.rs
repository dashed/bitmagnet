//! Pure, composable, higher-order algebraic effect programs.

use std::future::Future;
use std::pin::Pin;

use bitmagnet_effects_core::{CapMask, EffectSpec, StopReason};

use crate::handler::ExecuteError;

type BoxedCont<Req, Res, In, Out, Err> = Box<dyn FnOnce(In) -> EffectProgram<Req, Res, Out, Err>>;

pub(crate) trait SyncProgramRunner<Req, Res, Err> {
    fn execute_sync(&mut self, spec: EffectSpec, req: &Req) -> Result<Res, ExecuteError<Err>>;
    fn attenuate_sync(&mut self, allowed: CapMask);
    fn begin_drain_sync(&mut self, reason: StopReason) -> bool;
}

pub(crate) trait AsyncProgramRunner<Req, Res, Err> {
    fn execute_boxed<'a>(
        &'a mut self,
        spec: EffectSpec,
        req: &'a Req,
    ) -> Pin<Box<dyn Future<Output = Result<Res, ExecuteError<Err>>> + 'a>>;
    fn attenuate_async(&mut self, allowed: CapMask);
    fn begin_drain_async(&mut self, reason: StopReason) -> bool;
}

/// A pure description of a sequence of effects, transformations, capability scopes,
/// and guaranteed-cleanup brackets executed through [`crate::EffectRuntime`].
pub struct EffectProgram<Req, Res, Out, Err> {
    node: ProgramNode<Req, Res, Out, Err>,
}

enum ProgramNode<Req, Res, Out, Err> {
    Pure(Out),
    Perform {
        spec: EffectSpec,
        request: Req,
        transform: Box<dyn FnOnce(Res) -> Out>,
    },
    BeginDrain {
        reason: StopReason,
        transform: Box<dyn FnOnce(bool) -> Out>,
    },
    WithCaps {
        allowed: CapMask,
        inner: Box<EffectProgram<Req, Res, Out, Err>>,
    },
    Step(Box<dyn StepExec<Req, Res, Out, Err>>),
}

trait StepExec<Req, Res, Out, Err> {
    fn run_sync(
        self: Box<Self>,
        runner: &mut dyn SyncProgramRunner<Req, Res, Err>,
    ) -> Result<Out, ExecuteError<Err>>;

    fn run_async<'a>(
        self: Box<Self>,
        runner: &'a mut dyn AsyncProgramRunner<Req, Res, Err>,
    ) -> Pin<Box<dyn Future<Output = Result<Out, ExecuteError<Err>>> + 'a>>
    where
        Self: 'a;
}

struct BindStep<Req, Res, Mid, Out, Err> {
    first: EffectProgram<Req, Res, Mid, Err>,
    next: BoxedCont<Req, Res, Mid, Out, Err>,
}

impl<Req: 'static, Res: 'static, Mid: 'static, Out: 'static, Err: 'static>
    StepExec<Req, Res, Out, Err> for BindStep<Req, Res, Mid, Out, Err>
{
    fn run_sync(
        self: Box<Self>,
        runner: &mut dyn SyncProgramRunner<Req, Res, Err>,
    ) -> Result<Out, ExecuteError<Err>> {
        let mid = self.first.eval_sync(runner)?;
        let second = (self.next)(mid);
        second.eval_sync(runner)
    }

    fn run_async<'a>(
        self: Box<Self>,
        runner: &'a mut dyn AsyncProgramRunner<Req, Res, Err>,
    ) -> Pin<Box<dyn Future<Output = Result<Out, ExecuteError<Err>>> + 'a>>
    where
        Self: 'a,
    {
        Box::pin(async move {
            let mid = self.first.eval_async(runner).await?;
            let second = (self.next)(mid);
            second.eval_async(runner).await
        })
    }
}

struct BracketStep<Req, Res, Out, Err> {
    acquire_spec: EffectSpec,
    acquire_req: Req,
    use_fn: BoxedCont<Req, Res, Res, Out, Err>,
    release_spec: EffectSpec,
    release_fn: Box<dyn FnOnce(Res) -> Req>,
}

impl<Req: 'static, Res: Clone + 'static, Out: 'static, Err: 'static> StepExec<Req, Res, Out, Err>
    for BracketStep<Req, Res, Out, Err>
{
    fn run_sync(
        self: Box<Self>,
        runner: &mut dyn SyncProgramRunner<Req, Res, Err>,
    ) -> Result<Out, ExecuteError<Err>> {
        let resource = runner.execute_sync(self.acquire_spec, &self.acquire_req)?;
        let body_result = (self.use_fn)(resource.clone()).eval_sync(runner);
        let cleanup_spec = EffectSpec {
            is_cleanup: true,
            ..self.release_spec
        };
        let cleanup_req = (self.release_fn)(resource);
        let cleanup_result = runner.execute_sync(cleanup_spec, &cleanup_req);
        combine_bracket(body_result, cleanup_result)
    }

    fn run_async<'a>(
        self: Box<Self>,
        runner: &'a mut dyn AsyncProgramRunner<Req, Res, Err>,
    ) -> Pin<Box<dyn Future<Output = Result<Out, ExecuteError<Err>>> + 'a>>
    where
        Self: 'a,
    {
        Box::pin(async move {
            let resource = runner
                .execute_boxed(self.acquire_spec, &self.acquire_req)
                .await?;
            let body_result = (self.use_fn)(resource.clone()).eval_async(runner).await;
            let cleanup_spec = EffectSpec {
                is_cleanup: true,
                ..self.release_spec
            };
            let cleanup_req = (self.release_fn)(resource);
            let cleanup_result = runner.execute_boxed(cleanup_spec, &cleanup_req).await;
            combine_bracket(body_result, cleanup_result)
        })
    }
}

fn combine_bracket<Out, Res, Err>(
    body_result: Result<Out, ExecuteError<Err>>,
    cleanup_result: Result<Res, ExecuteError<Err>>,
) -> Result<Out, ExecuteError<Err>> {
    match (body_result, cleanup_result) {
        (Ok(out), Ok(_)) => Ok(out),
        (Err(body_err), Ok(_)) => Err(body_err),
        (Ok(_), Err(cleanup_err)) => Err(ExecuteError::CleanupFailed {
            body_err: None,
            cleanup_err: Box::new(cleanup_err),
        }),
        (Err(body_err), Err(cleanup_err)) => Err(ExecuteError::CleanupFailed {
            body_err: Some(Box::new(body_err)),
            cleanup_err: Box::new(cleanup_err),
        }),
    }
}

impl<Req: 'static, Res: 'static, Out: 'static, Err: 'static> EffectProgram<Req, Res, Out, Err> {
    /// Lift a pure value into an effect program without dispatching any effect.
    #[must_use]
    pub fn pure(value: Out) -> Self {
        Self {
            node: ProgramNode::Pure(value),
        }
    }

    /// Map the output of an effect program purely.
    #[must_use]
    pub fn map<Out2: 'static>(
        self,
        f: impl FnOnce(Out) -> Out2 + 'static,
    ) -> EffectProgram<Req, Res, Out2, Err> {
        self.and_then(move |val| EffectProgram::pure(f(val)))
    }

    /// Sequence a dependent effect program after `self`.
    #[must_use]
    pub fn and_then<Out2: 'static>(
        self,
        f: impl FnOnce(Out) -> EffectProgram<Req, Res, Out2, Err> + 'static,
    ) -> EffectProgram<Req, Res, Out2, Err> {
        EffectProgram {
            node: ProgramNode::Step(Box::new(BindStep {
                first: self,
                next: Box::new(f),
            })),
        }
    }

    /// Narrow runtime capabilities monotonically before executing `inner`.
    #[must_use]
    pub fn with_caps(allowed: CapMask, inner: Self) -> Self {
        Self {
            node: ProgramNode::WithCaps {
                allowed,
                inner: Box::new(inner),
            },
        }
    }

    pub(crate) fn eval_sync(
        self,
        runner: &mut dyn SyncProgramRunner<Req, Res, Err>,
    ) -> Result<Out, ExecuteError<Err>> {
        match self.node {
            ProgramNode::Pure(val) => Ok(val),
            ProgramNode::Perform {
                spec,
                request,
                transform,
            } => {
                let res = runner.execute_sync(spec, &request)?;
                Ok(transform(res))
            }
            ProgramNode::BeginDrain { reason, transform } => {
                Ok(transform(runner.begin_drain_sync(reason)))
            }
            ProgramNode::WithCaps { allowed, inner } => {
                runner.attenuate_sync(allowed);
                inner.eval_sync(runner)
            }
            ProgramNode::Step(step) => step.run_sync(runner),
        }
    }

    pub(crate) fn eval_async<'a>(
        self,
        runner: &'a mut dyn AsyncProgramRunner<Req, Res, Err>,
    ) -> Pin<Box<dyn Future<Output = Result<Out, ExecuteError<Err>>> + 'a>> {
        Box::pin(async move {
            match self.node {
                ProgramNode::Pure(val) => Ok(val),
                ProgramNode::Perform {
                    spec,
                    request,
                    transform,
                } => {
                    let res = runner.execute_boxed(spec, &request).await?;
                    Ok(transform(res))
                }
                ProgramNode::BeginDrain { reason, transform } => {
                    Ok(transform(runner.begin_drain_async(reason)))
                }
                ProgramNode::WithCaps { allowed, inner } => {
                    runner.attenuate_async(allowed);
                    inner.eval_async(runner).await
                }
                ProgramNode::Step(step) => step.run_async(runner).await,
            }
        })
    }
}

impl<Req: 'static, Res: 'static, Err: 'static> EffectProgram<Req, Res, Res, Err> {
    /// Perform one effect described by `spec` and `request`.
    #[must_use]
    pub fn perform(spec: EffectSpec, request: Req) -> Self {
        Self {
            node: ProgramNode::Perform {
                spec,
                request,
                transform: Box::new(|res| res),
            },
        }
    }
}

impl<Req: 'static, Res: 'static, Err: 'static> EffectProgram<Req, Res, bool, Err> {
    /// Transition the enclosing runtime into `Draining(reason)`.
    #[must_use]
    pub fn begin_drain(reason: StopReason) -> Self {
        Self {
            node: ProgramNode::BeginDrain {
                reason,
                transform: Box::new(|changed| changed),
            },
        }
    }
}

impl<Req: 'static, Res: Clone + 'static, Out: 'static, Err: 'static>
    EffectProgram<Req, Res, Out, Err>
{
    /// Guaranteed-cleanup combinator: acquires a resource, runs `use_fn`, and always
    /// dispatches the `is_cleanup = true` release effect even when the body fails or
    /// the runtime enters `Draining`.
    #[must_use]
    pub fn bracket(
        acquire_spec: EffectSpec,
        acquire_req: Req,
        use_fn: impl FnOnce(Res) -> Self + 'static,
        release_spec: EffectSpec,
        release_fn: impl FnOnce(Res) -> Req + 'static,
    ) -> Self {
        Self {
            node: ProgramNode::Step(Box::new(BracketStep {
                acquire_spec,
                acquire_req,
                use_fn: Box::new(use_fn),
                release_spec,
                release_fn: Box::new(release_fn),
            })),
        }
    }
}
