//! Bounded symbolic Kani proofs for `bitmagnet-effects-core`.
//!
//! Each harness verifies a core invariant of `CapMask` / `EffectKernel` over symbolic inputs
//! with explicit `kani::cover!` reachability checks on every branch.

use super::*;

fn any_stop_reason() -> StopReason {
    match kani::any::<u8>() % 3 {
        0 => StopReason::ExternalStop,
        1 => StopReason::InternalFailure,
        _ => StopReason::BudgetExhausted,
    }
}

fn any_outcome() -> EffectOutcome {
    match kani::any::<u8>() % 5 {
        0 => EffectOutcome::Succeeded,
        1 => EffectOutcome::TransientFailed,
        2 => EffectOutcome::PermanentFailed,
        3 => EffectOutcome::Cancelled,
        _ => EffectOutcome::Uncertain,
    }
}

fn any_spec() -> EffectSpec {
    let permits = u64::from(kani::any::<u8>() & 3);
    EffectSpec {
        required_cap: CapMask::from_bits(u32::from(kani::any::<u8>() & 3)),
        permits,
        retryable: kani::any(),
        is_cleanup: kani::any(),
    }
}

fn assert_kernel_invariants(kernel: &EffectKernel) {
    let l = kernel.ledger();
    let b = kernel.budget();
    assert!(
        l.submitted == l.in_flight + l.succeeded + l.failed + l.cancelled + l.denied + l.uncertain,
        "conservation invariant holds"
    );
    assert!(l.in_flight <= b.max_in_flight, "in_flight within budget");
    assert!(l.permits_held <= b.max_permits, "permits within budget");
    assert!(
        l.dispatched <= b.max_total_dispatched,
        "dispatched within budget"
    );
    let active = kernel.active();
    assert!(
        l.in_flight == active.len() as u64,
        "in_flight matches active length"
    );
    assert!(l.abandoned == l.uncertain, "abandoned tracks uncertain");
    assert!(active.len() <= 2, "bounded test active length");
    let permit_sum = match active {
        [] => 0,
        [a] => {
            assert!(a.spec.permits >= 1, "active permits positive");
            a.spec.permits
        }
        [a, b] => {
            assert!(
                a.spec.permits >= 1 && b.spec.permits >= 1,
                "active permits positive"
            );
            a.spec.permits + b.spec.permits
        }
        _ => unreachable!(),
    };
    assert!(
        l.permits_held == permit_sum,
        "permits_held equals sum of active permits"
    );
}

#[kani::proof]
fn cap_mask_attenuation_is_monotonic_and_never_escalates() {
    let granted = CapMask::from_bits(kani::any());
    let allowed = CapMask::from_bits(kani::any());
    let req = CapMask::from_bits(kani::any());

    let child = granted.attenuate(allowed);
    assert!(
        granted.contains(child),
        "attenuated mask never exceeds parent"
    );
    assert!(
        allowed.contains(child),
        "attenuated mask never exceeds allowed"
    );
    if child.contains(req) {
        assert!(
            granted.contains(req),
            "attenuated mask never authorizes capability missing from parent"
        );
    }

    kani::cover!(child.bits() == 0);
    kani::cover!(child.bits() != 0 && child.bits() != granted.bits());
    kani::cover!(child.bits() == granted.bits() && granted.bits() != 0);
}

#[kani::proof]
#[kani::unwind(2)]
fn submit_enforces_capability_and_budget_bounds() {
    let granted = CapMask::from_bits(u32::from(kani::any::<u8>() & 3));
    let max_in_flight = u64::from(kani::any::<u8>() & 1);
    let max_permits = u64::from(kani::any::<u8>() & 3);
    let max_total_dispatched = u64::from(kani::any::<u8>() & 1);

    let budget = EffectBudget {
        max_in_flight,
        max_permits,
        max_total_dispatched,
        max_retries: 1,
    };
    let mut kernel = EffectKernel::new(granted, budget);

    let s1 = any_spec();
    let d1 = kernel.submit(s1);
    assert!(
        !matches!(
            d1,
            SubmitDecision::Refuse(RefusalReason::AlreadyStopped | RefusalReason::Draining)
        ),
        "running kernel never refuses for phase"
    );
    match d1 {
        SubmitDecision::Dispatch(id) => {
            assert!(id == 1, "first dispatched id is 1");
            assert!(
                granted.contains(s1.required_cap),
                "dispatched effect has granted capability"
            );
            assert!(s1.permits >= 1, "dispatched effect has positive permits");
        }
        SubmitDecision::Refuse(RefusalReason::MissingCapability) => {
            assert!(
                !granted.contains(s1.required_cap),
                "missing capability refusal requires missing bit"
            );
        }
        SubmitDecision::Refuse(RefusalReason::InvalidPermit) => {
            assert!(s1.permits == 0, "invalid permit refusal requires 0 permits");
        }
        SubmitDecision::Refuse(RefusalReason::BudgetExceeded) => {
            assert!(
                max_in_flight == 0 || s1.permits > max_permits || max_total_dispatched == 0,
                "budget refusal has budget cause"
            );
        }
        SubmitDecision::Refuse(RefusalReason::AlreadyStopped | RefusalReason::Draining) => {}
    }
    assert_kernel_invariants(&kernel);

    kani::cover!(matches!(d1, SubmitDecision::Dispatch(_)));
    kani::cover!(matches!(
        d1,
        SubmitDecision::Refuse(RefusalReason::MissingCapability)
    ));
    kani::cover!(matches!(
        d1,
        SubmitDecision::Refuse(RefusalReason::InvalidPermit)
    ));
    kani::cover!(matches!(
        d1,
        SubmitDecision::Refuse(RefusalReason::BudgetExceeded)
    ));
}

#[kani::proof]
#[kani::unwind(2)]
fn draining_blocks_non_cleanup_and_stopped_blocks_all() {
    let granted = CapMask::from_bits(u32::from(kani::any::<u8>() & 3));
    let budget = EffectBudget {
        max_in_flight: 1,
        max_permits: 3,
        max_total_dispatched: 2,
        max_retries: 0,
    };
    let mut kernel = EffectKernel::new(granted, budget);
    let first_reason = any_stop_reason();
    let second_reason = any_stop_reason();

    assert!(kernel.begin_drain(first_reason), "first drain succeeds");
    assert!(
        !kernel.begin_drain(second_reason),
        "second drain is ignored"
    );
    assert!(
        kernel.phase() == Phase::Draining(first_reason),
        "first stop reason wins"
    );

    let spec = any_spec();
    let decision = kernel.submit(spec);
    if !spec.is_cleanup {
        assert!(
            decision == SubmitDecision::Refuse(RefusalReason::Draining),
            "draining refuses non-cleanup effects"
        );
    } else if let SubmitDecision::Dispatch(id) = decision {
        assert!(
            granted.contains(spec.required_cap),
            "draining cleanup dispatch still requires capability"
        );
        let settled = kernel.settle(id, EffectOutcome::Succeeded);
        assert!(settled == SettleDecision::Completed, "cleanup settles");
    }
    assert_kernel_invariants(&kernel);

    let verdict = kernel.finish();
    assert!(verdict != ExitVerdict::StillActive, "idle kernel finishes");
    assert!(
        kernel.phase() == Phase::Stopped(first_reason),
        "stopped preserves first reason"
    );

    let after_stop = kernel.submit(EffectSpec {
        required_cap: granted,
        permits: 1,
        retryable: false,
        is_cleanup: true,
    });
    assert!(
        after_stop == SubmitDecision::Refuse(RefusalReason::AlreadyStopped),
        "stopped kernel refuses even cleanup"
    );
    assert_kernel_invariants(&kernel);

    kani::cover!(decision == SubmitDecision::Refuse(RefusalReason::Draining));
    kani::cover!(matches!(decision, SubmitDecision::Dispatch(_)));
    kani::cover!(after_stop == SubmitDecision::Refuse(RefusalReason::AlreadyStopped));
}

#[kani::proof]
#[kani::unwind(2)]
fn settle_preserves_conservation_and_releases_permits() {
    let budget = EffectBudget {
        max_in_flight: 1,
        max_permits: 4,
        max_total_dispatched: 2,
        max_retries: 0,
    };
    let mut kernel = EffectKernel::new(CapMask::from_bits(CAP_DB_READ), budget);

    let p1 = u64::from((kani::any::<u8>() & 3) + 1);
    let s1 = EffectSpec {
        required_cap: CapMask::from_bits(CAP_DB_READ),
        permits: p1,
        retryable: false,
        is_cleanup: false,
    };

    let SubmitDecision::Dispatch(id1) = kernel.submit(s1) else {
        unreachable!();
    };

    let target = if kani::any() { id1 } else { 99 };
    let outcome = any_outcome();
    let before_succeeded = kernel.ledger().succeeded;
    let decision = kernel.settle(target, outcome);

    if target == 99 {
        assert!(
            decision == SettleDecision::UnknownEffect,
            "unknown id returns UnknownEffect"
        );
    } else {
        assert!(
            decision == SettleDecision::Completed,
            "non-retryable active effect completes"
        );
        if outcome == EffectOutcome::Uncertain {
            assert!(
                kernel.ledger().succeeded == before_succeeded,
                "uncertain outcome never increments succeeded"
            );
            assert!(
                kernel.ledger().uncertain == 1 && kernel.ledger().abandoned == 1,
                "uncertain outcome increments uncertain and abandoned"
            );
        }
    }
    assert_kernel_invariants(&kernel);

    kani::cover!(decision == SettleDecision::UnknownEffect);
    kani::cover!(decision == SettleDecision::Completed && outcome == EffectOutcome::Succeeded);
    kani::cover!(
        decision == SettleDecision::Completed && outcome == EffectOutcome::PermanentFailed
    );
    kani::cover!(decision == SettleDecision::Completed && outcome == EffectOutcome::Cancelled);
    kani::cover!(decision == SettleDecision::Completed && outcome == EffectOutcome::Uncertain);
}

#[kani::proof]
#[kani::unwind(2)]
fn retry_revalidates_phase_capability_and_budget() {
    let max_retries = u32::from(kani::any::<u8>() & 1);
    let max_total_dispatched = u64::from((kani::any::<u8>() & 1) + 1);

    let mut kernel = EffectKernel::new(
        CapMask::from_bits(CAP_NETWORK | CAP_CLEANUP),
        EffectBudget {
            max_in_flight: 1,
            max_permits: 2,
            max_total_dispatched,
            max_retries,
        },
    );
    let retryable: bool = kani::any();
    let spec = EffectSpec {
        required_cap: CapMask::from_bits(CAP_NETWORK),
        permits: 1,
        retryable,
        is_cleanup: false,
    };
    let SubmitDecision::Dispatch(id) = kernel.submit(spec) else {
        unreachable!();
    };

    let revoke_cap: bool = kani::any();
    if revoke_cap {
        kernel.attenuate_caps(CapMask::from_bits(CAP_CLEANUP));
    }
    let start_drain: bool = kani::any();
    if start_drain {
        let _ = kernel.begin_drain(StopReason::ExternalStop);
    }

    let expected_retry =
        !start_drain && retryable && max_retries > 0 && !revoke_cap && max_total_dispatched > 1;
    let decision = kernel.settle(id, EffectOutcome::TransientFailed);

    assert!(
        (decision == SettleDecision::Retry(id)) == expected_retry,
        "retry requires running phase, retryable spec, retry ceiling, granted cap, and dispatch budget"
    );
    assert_kernel_invariants(&kernel);

    kani::cover!(decision == SettleDecision::Retry(id));
    kani::cover!(start_drain && retryable && !revoke_cap && decision == SettleDecision::Completed);
    kani::cover!(!start_drain && retryable && revoke_cap && decision == SettleDecision::Completed);
    kani::cover!(
        !start_drain
            && retryable
            && !revoke_cap
            && !expected_retry
            && decision == SettleDecision::Completed
    );
}

#[kani::proof]
#[kani::unwind(2)]
fn finish_clean_verdict_is_sound_and_abort_marks_uncertain() {
    let mut kernel = EffectKernel::new(
        CapMask::from_bits(CAP_METRICS),
        EffectBudget {
            max_in_flight: 1,
            max_permits: 2,
            max_total_dispatched: 2,
            max_retries: 0,
        },
    );
    let spec = EffectSpec {
        required_cap: CapMask::from_bits(CAP_METRICS),
        permits: 2,
        retryable: false,
        is_cleanup: false,
    };
    let SubmitDecision::Dispatch(id) = kernel.submit(spec) else {
        unreachable!();
    };

    let do_drain: bool = kani::any();
    let drain_reason = any_stop_reason();
    if do_drain {
        let _ = kernel.begin_drain(drain_reason);
    }

    let mode: u8 = kani::any();
    kani::assume(mode < 3);
    if mode == 0 {
        let outcome = any_outcome();
        let _ = kernel.settle(id, outcome);
    } else if mode == 1 {
        let before_succeeded = kernel.ledger().succeeded;
        let aborted = kernel.abort_in_flight();
        assert!(aborted == 1, "abort returns exact in-flight count");
        assert!(
            kernel.ledger().in_flight == 0 && kernel.ledger().permits_held == 0,
            "abort clears active effects and permits"
        );
        assert!(
            kernel.ledger().uncertain == 1 && kernel.ledger().abandoned == 1,
            "abort charges uncertain and abandoned"
        );
        assert!(
            kernel.ledger().succeeded == before_succeeded,
            "abort never increments succeeded"
        );
    }
    assert_kernel_invariants(&kernel);

    let ledger_before = kernel.ledger();
    let verdict = kernel.finish();
    assert_kernel_invariants(&kernel);

    assert!(
        (verdict == ExitVerdict::StillActive) == (ledger_before.in_flight > 0),
        "StillActive iff effects remain in flight"
    );
    let expected_clean = do_drain
        && drain_reason == StopReason::ExternalStop
        && ledger_before.in_flight == 0
        && ledger_before.permits_held == 0
        && ledger_before.abandoned == 0
        && ledger_before.uncertain == 0
        && ledger_before.failed == 0;
    assert!(
        (verdict == ExitVerdict::Clean) == expected_clean,
        "Clean exit iff external stop with zero active, permits, abandoned, uncertain, and failed"
    );

    kani::cover!(verdict == ExitVerdict::StillActive);
    kani::cover!(verdict == ExitVerdict::Clean);
    kani::cover!(mode == 1 && verdict == ExitVerdict::Unclean);
    kani::cover!(
        do_drain && drain_reason == StopReason::InternalFailure && verdict == ExitVerdict::Unclean
    );
    kani::cover!(mode == 0 && ledger_before.failed > 0 && verdict == ExitVerdict::Unclean);
}
