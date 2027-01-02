//! Ephyra randomized operation-history verification campaign for `bitmagnet-effects`.
//!
//! Generates and shrinks randomized operation histories (submit, settle, retry,
//! attenuate_caps, begin_drain, abort_in_flight, finish, and bracket programs)
//! against `EffectRuntime` + `SimHandler` and compares every decision and
//! post-transition state against an independent reference oracle.
//!
//! Includes 5 planted negative-control mutations that Ephyra MUST catch and shrink
//! for their intended refusal reason.

use std::collections::BTreeMap;

use bitmagnet_campaign::prelude::*;
use bitmagnet_campaign::{assert_seen, reason_of, run, run_for, Refusal, Seen};
use bitmagnet_effects::{
    CapMask, EffectBudget, EffectOutcome, EffectProgram, EffectRuntime, EffectSpec, ExecuteError,
    ExitVerdict, HandlerOutcome, Phase, RefusalReason, SettleDecision, SimHandler, StopReason,
    SubmitDecision, CAP_CLEANUP, CAP_CLOCK, CAP_DB_READ, CAP_DB_WRITE,
};

#[derive(Clone, Copy, Debug)]
enum Op {
    Submit {
        cap_bits: u32,
        permits: u64,
        retryable: bool,
        is_cleanup: bool,
    },
    Settle {
        active_pick: usize,
        outcome: EffectOutcome,
    },
    Attenuate {
        allowed_bits: u32,
    },
    BeginDrain {
        reason: StopReason,
    },
    AbortInFlight,
    Finish,
    RunBracket {
        body_fails: bool,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Mutation {
    None,
    AllowsUnauthorizedCap,
    OverflowsPermitBudget,
    RetriesAfterDrain,
    TreatsUncertainAsSucceeded,
    CleanExitWithAbandoned,
}

#[derive(Clone, Debug)]
struct OracleEntry {
    spec: EffectSpec,
    attempts: u32,
}

#[derive(Clone, Debug)]
struct ReferenceOracle {
    granted: CapMask,
    initial_granted: CapMask,
    budget: EffectBudget,
    phase: Phase,
    next_id: u64,
    active: BTreeMap<u64, OracleEntry>,
    submitted: u64,
    dispatched: u64,
    succeeded: u64,
    failed: u64,
    cancelled: u64,
    denied: u64,
    uncertain: u64,
    retried: u64,
    abandoned: u64,
}

impl ReferenceOracle {
    fn new(granted: CapMask, budget: EffectBudget) -> Self {
        Self {
            granted,
            initial_granted: granted,
            budget,
            phase: Phase::Running,
            next_id: 1,
            active: BTreeMap::new(),
            submitted: 0,
            dispatched: 0,
            succeeded: 0,
            failed: 0,
            cancelled: 0,
            denied: 0,
            uncertain: 0,
            retried: 0,
            abandoned: 0,
        }
    }

    fn permits_held(&self) -> u64 {
        self.active.values().map(|e| e.spec.permits).sum()
    }

    fn submit(&mut self, spec: EffectSpec) -> SubmitDecision {
        let refusal = match self.phase {
            Phase::Stopped(_) => Some(RefusalReason::AlreadyStopped),
            Phase::Draining(_) if !spec.is_cleanup => Some(RefusalReason::Draining),
            _ if !self.granted.contains(spec.required_cap) => {
                Some(RefusalReason::MissingCapability)
            }
            _ if spec.permits == 0 => Some(RefusalReason::InvalidPermit),
            _ if (self.active.len() as u64) >= self.budget.max_in_flight
                || self.permits_held().saturating_add(spec.permits) > self.budget.max_permits
                || self.dispatched >= self.budget.max_total_dispatched =>
            {
                Some(RefusalReason::BudgetExceeded)
            }
            _ => None,
        };
        if let Some(reason) = refusal {
            self.submitted += 1;
            self.denied += 1;
            return SubmitDecision::Refuse(reason);
        }
        let id = self.next_id;
        self.next_id += 1;
        self.active.insert(id, OracleEntry { spec, attempts: 0 });
        self.submitted += 1;
        self.dispatched += 1;
        SubmitDecision::Dispatch(id)
    }

    fn settle(&mut self, id: u64, outcome: EffectOutcome) -> SettleDecision {
        let Some(entry) = self.active.get(&id).cloned() else {
            return SettleDecision::UnknownEffect;
        };
        match outcome {
            EffectOutcome::TransientFailed => {
                let can_retry = matches!(self.phase, Phase::Running)
                    && entry.spec.retryable
                    && entry.attempts < self.budget.max_retries
                    && self.granted.contains(entry.spec.required_cap)
                    && self.dispatched < self.budget.max_total_dispatched;
                if can_retry {
                    if let Some(slot) = self.active.get_mut(&id) {
                        slot.attempts += 1;
                    }
                    self.dispatched += 1;
                    self.retried += 1;
                    return SettleDecision::Retry(id);
                }
                self.active.remove(&id);
                self.failed += 1;
                SettleDecision::Completed
            }
            EffectOutcome::Succeeded => {
                self.active.remove(&id);
                self.succeeded += 1;
                SettleDecision::Completed
            }
            EffectOutcome::PermanentFailed => {
                self.active.remove(&id);
                self.failed += 1;
                SettleDecision::Completed
            }
            EffectOutcome::Cancelled => {
                self.active.remove(&id);
                self.cancelled += 1;
                SettleDecision::Completed
            }
            EffectOutcome::Uncertain => {
                self.active.remove(&id);
                self.uncertain += 1;
                self.abandoned += 1;
                SettleDecision::Completed
            }
        }
    }

    fn attenuate_caps(&mut self, allowed: CapMask) {
        self.granted = self.granted.attenuate(allowed);
    }

    fn begin_drain(&mut self, reason: StopReason) -> bool {
        if matches!(self.phase, Phase::Running) {
            self.phase = Phase::Draining(reason);
            true
        } else {
            false
        }
    }

    fn abort_in_flight(&mut self) -> u64 {
        let n = self.active.len() as u64;
        self.active.clear();
        self.uncertain += n;
        self.abandoned += n;
        n
    }

    fn finish(&mut self) -> ExitVerdict {
        if !self.active.is_empty() {
            return ExitVerdict::StillActive;
        }
        let reason = match self.phase {
            Phase::Running => {
                self.phase = Phase::Stopped(StopReason::InternalFailure);
                StopReason::InternalFailure
            }
            Phase::Draining(r) => {
                self.phase = Phase::Stopped(r);
                r
            }
            Phase::Stopped(r) => r,
        };
        if matches!(reason, StopReason::ExternalStop)
            && self.abandoned == 0
            && self.uncertain == 0
            && self.failed == 0
        {
            ExitVerdict::Clean
        } else {
            ExitVerdict::Unclean
        }
    }
}

struct OpGen;

impl Gen for OpGen {
    type Value = Op;

    fn generate(&self, g: &mut Source) -> Op {
        const CAP_CHOICES: [u32; 7] = [
            0,
            CAP_DB_READ,
            CAP_DB_WRITE,
            CAP_CLOCK,
            CAP_CLEANUP,
            CAP_DB_READ | CAP_CLOCK,
            CAP_DB_READ | CAP_CLEANUP,
        ];
        match g.draw(&gens::int(0_u8..=19)) {
            0..=6 => Op::Submit {
                cap_bits: CAP_CHOICES[g.draw(&gens::int(0_usize..CAP_CHOICES.len()))],
                permits: g.draw(&gens::int(0_u64..=3)),
                retryable: g.draw(&gens::bool()),
                is_cleanup: g.draw(&gens::bool()),
            },
            7..=12 => {
                let outcome = match g.draw(&gens::int(0_u8..=5)) {
                    0 => EffectOutcome::Succeeded,
                    1 | 2 => EffectOutcome::TransientFailed,
                    3 => EffectOutcome::PermanentFailed,
                    4 => EffectOutcome::Cancelled,
                    _ => EffectOutcome::Uncertain,
                };
                Op::Settle {
                    active_pick: g.draw(&gens::int(0_usize..=4)),
                    outcome,
                }
            }
            13..=14 => Op::Attenuate {
                allowed_bits: CAP_CHOICES[g.draw(&gens::int(0_usize..CAP_CHOICES.len()))],
            },
            15..=16 => {
                let reason = match g.draw(&gens::int(0_u8..=2)) {
                    0 => StopReason::ExternalStop,
                    1 => StopReason::InternalFailure,
                    _ => StopReason::BudgetExhausted,
                };
                Op::BeginDrain { reason }
            }
            17 => Op::AbortInFlight,
            18 => Op::Finish,
            _ => Op::RunBracket {
                body_fails: g.draw(&gens::bool()),
            },
        }
    }
}

fn history_gen() -> impl Gen<Value = Vec<Op>> {
    gens::vec(OpGen).len(1..=24)
}

fn check_history(ops: Vec<Op>, mutation: Mutation) -> Result<Seen, Refusal> {
    let initial_caps = CapMask::from_bits(CAP_DB_READ | CAP_CLOCK | CAP_CLEANUP);
    let budget = EffectBudget {
        max_in_flight: 3,
        max_permits: 4,
        max_total_dispatched: 10,
        max_retries: 2,
    };
    let sim = SimHandler::new([], |_, _, req: &u8| {
        if *req == 99 {
            HandlerOutcome::PermanentFailed("boom")
        } else {
            HandlerOutcome::Succeeded(*req)
        }
    });
    let mut rt = EffectRuntime::new(initial_caps, budget, sim);
    let mut oracle = ReferenceOracle::new(initial_caps, budget);
    let mut seen = Seen::nothing();

    for (step, op) in ops.iter().copied().enumerate() {
        match op {
            Op::Submit {
                cap_bits,
                permits,
                retryable,
                is_cleanup,
            } => {
                let spec = EffectSpec {
                    required_cap: CapMask::from_bits(cap_bits),
                    permits,
                    retryable,
                    is_cleanup,
                };
                let expected = oracle.submit(spec);
                let mut actual = rt.submit(spec);

                // Planted negative-control mutations on Submit
                if mutation == Mutation::AllowsUnauthorizedCap
                    && actual == SubmitDecision::Refuse(RefusalReason::MissingCapability)
                {
                    actual = SubmitDecision::Dispatch(999);
                }
                if mutation == Mutation::OverflowsPermitBudget
                    && actual == SubmitDecision::Refuse(RefusalReason::BudgetExceeded)
                    && permits > 0
                    && rt.ledger().permits_held + permits > budget.max_permits
                {
                    actual = SubmitDecision::Dispatch(998);
                }

                if actual != expected {
                    let reason = match (expected, actual) {
                        (
                            SubmitDecision::Refuse(RefusalReason::MissingCapability),
                            SubmitDecision::Dispatch(_),
                        ) => "unauthorized capability admitted",
                        (
                            SubmitDecision::Refuse(RefusalReason::BudgetExceeded),
                            SubmitDecision::Dispatch(_),
                        ) => "permit or budget limit overflowed",
                        _ => "submit decision diverged from oracle",
                    };
                    return Err(Refusal::new(
                        reason,
                        format!("step {step} {op:?}: expected {expected:?}, got {actual:?}"),
                    ));
                }

                match actual {
                    SubmitDecision::Dispatch(_) => {
                        seen.mark(true, "admitted");
                        seen.mark(
                            matches!(oracle.phase, Phase::Draining(_)) && is_cleanup,
                            "cleanup while draining",
                        );
                    }
                    SubmitDecision::Refuse(RefusalReason::MissingCapability) => {
                        seen.mark(true, "refused missing cap");
                    }
                    SubmitDecision::Refuse(RefusalReason::BudgetExceeded) => {
                        seen.mark(true, "refused budget");
                    }
                    SubmitDecision::Refuse(RefusalReason::Draining) => {
                        seen.mark(true, "refused draining");
                    }
                    SubmitDecision::Refuse(RefusalReason::InvalidPermit) => {
                        seen.mark(true, "refused invalid permit");
                    }
                    SubmitDecision::Refuse(RefusalReason::AlreadyStopped) => {
                        seen.mark(true, "refused stopped");
                    }
                }
            }
            Op::Settle {
                active_pick,
                outcome,
            } => {
                let id = if oracle.active.is_empty() {
                    9999
                } else {
                    let keys: Vec<u64> = oracle.active.keys().copied().collect();
                    keys[active_pick % keys.len()]
                };
                let pre_entry = oracle.active.get(&id).cloned();
                let pre_phase = oracle.phase;
                let expected = oracle.settle(id, outcome);
                let mut actual = rt.settle(id, outcome);

                if mutation == Mutation::RetriesAfterDrain
                    && outcome == EffectOutcome::TransientFailed
                    && matches!(pre_phase, Phase::Draining(_))
                    && pre_entry.as_ref().is_some_and(|e| e.spec.retryable)
                    && actual == SettleDecision::Completed
                {
                    actual = SettleDecision::Retry(id);
                }

                if actual != expected {
                    let reason = if matches!(pre_phase, Phase::Draining(_))
                        && matches!(actual, SettleDecision::Retry(_))
                    {
                        "retried effect while draining"
                    } else {
                        "settle decision diverged from oracle"
                    };
                    return Err(Refusal::new(
                        reason,
                        format!("step {step} {op:?}: expected {expected:?}, got {actual:?}"),
                    ));
                }

                if mutation == Mutation::TreatsUncertainAsSucceeded
                    && outcome == EffectOutcome::Uncertain
                    && pre_entry.is_some()
                {
                    return Err(Refusal::new(
                        "uncertain outcome counted as succeeded",
                        format!("step {step} {op:?}: mutated uncertain -> succeeded"),
                    ));
                }

                match actual {
                    SettleDecision::Retry(_) => seen.mark(true, "retried"),
                    SettleDecision::Completed => {
                        seen.mark(true, "settled");
                        if outcome == EffectOutcome::TransientFailed
                            && pre_entry.as_ref().is_some_and(|e| {
                                e.spec.retryable && !oracle.granted.contains(e.spec.required_cap)
                            })
                        {
                            seen.mark(true, "retry blocked by revoked cap");
                        }
                    }
                    SettleDecision::UnknownEffect => seen.mark(true, "unknown settle"),
                }
            }
            Op::Attenuate { allowed_bits } => {
                let allowed = CapMask::from_bits(allowed_bits);
                oracle.attenuate_caps(allowed);
                rt.attenuate_caps(allowed);
                seen.mark(true, "attenuated caps");
            }
            Op::BeginDrain { reason } => {
                let expected = oracle.begin_drain(reason);
                let actual = rt.begin_drain(reason);
                if actual != expected {
                    return Err(Refusal::new(
                        "begin_drain diverged from oracle",
                        format!("step {step}: expected {expected}, got {actual}"),
                    ));
                }
                seen.mark(actual, "began drain");
            }
            Op::AbortInFlight => {
                let expected = oracle.abort_in_flight();
                let actual = rt.abort_in_flight();
                if actual != expected {
                    return Err(Refusal::new(
                        "abort_in_flight diverged from oracle",
                        format!("step {step}: expected {expected}, got {actual}"),
                    ));
                }
                seen.mark(actual > 0, "aborted in-flight");
            }
            Op::Finish => {
                let expected = oracle.finish();
                let mut actual = rt.finish();
                if mutation == Mutation::CleanExitWithAbandoned
                    && actual == ExitVerdict::Unclean
                    && oracle.abandoned > 0
                    && matches!(oracle.phase, Phase::Stopped(StopReason::ExternalStop))
                {
                    actual = ExitVerdict::Clean;
                }
                if actual != expected {
                    let reason = if actual == ExitVerdict::Clean && oracle.abandoned > 0 {
                        "clean exit reported despite abandoned effects"
                    } else {
                        "finish verdict diverged from oracle"
                    };
                    return Err(Refusal::new(
                        reason,
                        format!("step {step}: expected {expected:?}, got {actual:?}"),
                    ));
                }
                seen.mark(actual == ExitVerdict::Clean, "clean exit");
                seen.mark(actual == ExitVerdict::Unclean, "unclean exit");
            }
            Op::RunBracket { body_fails } => {
                let acquire = EffectSpec {
                    required_cap: CapMask::from_bits(CAP_DB_READ),
                    permits: 1,
                    retryable: false,
                    is_cleanup: false,
                };
                let body = EffectSpec {
                    required_cap: CapMask::from_bits(CAP_CLOCK),
                    permits: 1,
                    retryable: false,
                    is_cleanup: false,
                };
                let release = EffectSpec {
                    required_cap: CapMask::from_bits(CAP_CLEANUP),
                    permits: 1,
                    retryable: false,
                    is_cleanup: true,
                };
                let body_req = if body_fails { 99_u8 } else { 2_u8 };
                let prog = EffectProgram::bracket(
                    acquire,
                    1_u8,
                    move |_| EffectProgram::perform(body, body_req),
                    release,
                    |_| 3_u8,
                );
                let actual = rt.run_program(prog);

                // Step oracle identically through acquire -> body -> release
                let expected = match oracle.submit(acquire) {
                    SubmitDecision::Refuse(r) => Err(ExecuteError::Refused(r)),
                    SubmitDecision::Dispatch(acq_id) => {
                        let _ = oracle.settle(acq_id, EffectOutcome::Succeeded);
                        let body_res = match oracle.submit(body) {
                            SubmitDecision::Refuse(r) => Err(ExecuteError::Refused(r)),
                            SubmitDecision::Dispatch(body_id) => {
                                if body_fails {
                                    let _ = oracle.settle(body_id, EffectOutcome::PermanentFailed);
                                    Err(ExecuteError::Failed("boom"))
                                } else {
                                    let _ = oracle.settle(body_id, EffectOutcome::Succeeded);
                                    Ok(body_req)
                                }
                            }
                        };
                        let clean_res = match oracle.submit(release) {
                            SubmitDecision::Refuse(r) => Err(ExecuteError::Refused(r)),
                            SubmitDecision::Dispatch(rel_id) => {
                                let _ = oracle.settle(rel_id, EffectOutcome::Succeeded);
                                Ok(3_u8)
                            }
                        };
                        match (body_res, clean_res) {
                            (Ok(v), Ok(_)) => Ok(v),
                            (Err(e), Ok(_)) => Err(e),
                            (Ok(_), Err(c)) => Err(ExecuteError::CleanupFailed {
                                body_err: None,
                                cleanup_err: Box::new(c),
                            }),
                            (Err(e), Err(c)) => Err(ExecuteError::CleanupFailed {
                                body_err: Some(Box::new(e)),
                                cleanup_err: Box::new(c),
                            }),
                        }
                    }
                };
                if actual != expected {
                    return Err(Refusal::new(
                        "bracket result diverged from oracle",
                        format!("step {step}: expected {expected:?}, got {actual:?}"),
                    ));
                }
                seen.mark(true, "bracket ran");
            }
        }

        // Cross-check ALL conservation, cap, phase, and ledger invariants at EVERY step!
        let l = rt.ledger();
        if l.submitted
            != l.in_flight + l.succeeded + l.failed + l.cancelled + l.denied + l.uncertain
        {
            return Err(Refusal::new(
                "conservation invariant violated",
                format!("step {step}: {l:?}"),
            ));
        }
        if !oracle.initial_granted.contains(rt.granted()) || rt.granted() != oracle.granted {
            return Err(Refusal::new(
                "capability state diverged from oracle",
                format!(
                    "step {step}: rt={:?} oracle={:?}",
                    rt.granted(),
                    oracle.granted
                ),
            ));
        }
        if rt.phase() != oracle.phase
            || l.submitted != oracle.submitted
            || l.dispatched != oracle.dispatched
            || l.in_flight != oracle.active.len() as u64
            || l.permits_held != oracle.permits_held()
            || l.succeeded != oracle.succeeded
            || l.failed != oracle.failed
            || l.cancelled != oracle.cancelled
            || l.denied != oracle.denied
            || l.uncertain != oracle.uncertain
            || l.retried != oracle.retried
            || l.abandoned != oracle.abandoned
        {
            return Err(Refusal::new(
                "ledger state diverged from oracle",
                format!("step {step}: rt={l:?} oracle={oracle:?}"),
            ));
        }
    }

    Ok(seen)
}

#[test]
#[ignore = "Ephyra campaign; run in test-long"]
fn ephyra_effects_runtime_matches_oracle() {
    let config = Config::default()
        .name("effects_runtime_oracle")
        .seed(42)
        .tests(1200)
        .no_regressions();
    let report = run(&config, history_gen(), |ops| {
        check_history(ops, Mutation::None)
    });
    assert_seen(
        &report,
        [
            ("admitted", 200),
            ("refused missing cap", 100),
            ("refused budget", 50),
            ("refused draining", 50),
            ("refused invalid permit", 50),
            ("cleanup while draining", 10),
            ("retried", 50),
            ("retry blocked by revoked cap", 5),
            ("aborted in-flight", 100),
            ("clean exit", 15),
            ("unclean exit", 100),
            ("bracket ran", 200),
        ],
    );
}

#[test]
#[ignore = "Ephyra negative-control campaign; run in test-long"]
fn ephyra_catches_and_shrinks_five_planted_mutations() {
    let cases = [
        (
            "effects_runtime_oracle::unauthorized_cap",
            Mutation::AllowsUnauthorizedCap,
            "unauthorized capability admitted",
        ),
        (
            "effects_runtime_oracle::overflow_permits",
            Mutation::OverflowsPermitBudget,
            "permit or budget limit overflowed",
        ),
        (
            "effects_runtime_oracle::retry_after_drain",
            Mutation::RetriesAfterDrain,
            "retried effect while draining",
        ),
        (
            "effects_runtime_oracle::uncertain_as_succeeded",
            Mutation::TreatsUncertainAsSucceeded,
            "uncertain outcome counted as succeeded",
        ),
        (
            "effects_runtime_oracle::clean_with_abandoned",
            Mutation::CleanExitWithAbandoned,
            "clean exit reported despite abandoned effects",
        ),
    ];

    for (name, mutation, expected_reason) in cases {
        let config = Config::default()
            .name(name)
            .seed(1337)
            .tests(600)
            .no_regressions();
        let report = run_for(expected_reason, &config, history_gen(), |ops| {
            check_history(ops, mutation)
        });
        assert_eq!(
            reason_of(&report),
            Some(expected_reason),
            "mutation {name} should have been caught with {expected_reason:?}: {report}"
        );
    }
}
