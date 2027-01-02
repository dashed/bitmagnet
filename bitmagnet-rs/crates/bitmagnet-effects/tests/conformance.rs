//! End-to-end integration tests for `EffectRuntime`, higher-order `EffectProgram`,
//! `TracedHandler`, `SimHandler`, `scoped_runtime`, and live conformance against
//! BOTH `spock trace` and `everystate conform`.

use std::path::PathBuf;
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};

use bitmagnet_campaign::everystate::{module, Model};
use bitmagnet_effects::{
    cap_mask_from_name, cap_mask_names, exit_verdict_name, phase_name, stop_reason_name, CapMask,
    EffectBudget, EffectOutcome, EffectProgram, EffectRuntime, EffectSpec, ExecuteError,
    ExitVerdict, HandlerOutcome, MemoryTraceSink, Phase, RefusalReason, SettleDecision, SimHandler,
    StopReason, SubmitDecision, TraceAction, TraceEvent, TraceSink, TracedHandler, CAP_CLEANUP,
    CAP_CLOCK, CAP_DB_READ, CAP_DB_WRITE, CAP_ENQUEUE, CAP_METRICS, CAP_NETWORK,
};
use serde_json::json;

fn repo_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../..")
        .canonicalize()
        .expect("repo root")
}

fn spec_budget() -> EffectBudget {
    EffectBudget {
        max_in_flight: 2,
        max_permits: 3,
        max_total_dispatched: 4,
        max_retries: 1,
    }
}

fn spec_granted() -> CapMask {
    CapMask::from_bits(CAP_DB_READ).union(CapMask::from_bits(CAP_CLEANUP))
}

struct TempDirGuard(PathBuf);

impl TempDirGuard {
    fn new(prefix: &str) -> Self {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let seq = COUNTER.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!("{prefix}-{}-{seq}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("create temp trace dir");
        Self(dir)
    }
}

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn assert_spock_trace(jsonl: &str, expect_ok: bool) {
    let root = repo_root();
    let spec = root.join("docs/dev/rust-rewrite/spec/effects_runtime.spock");
    let temp = TempDirGuard::new("bitmagnet-effects-spock-trace");
    let trace_path = temp
        .0
        .join(if expect_ok { "ok.jsonl" } else { "bad.jsonl" });
    std::fs::write(&trace_path, jsonl).expect("write trace jsonl");

    let output = Command::new("spock")
        .args(["trace", "--model", "driven"])
        .arg(&spec)
        .arg(&trace_path)
        .output()
        .expect("run spock trace");

    if expect_ok {
        assert!(
            output.status.success(),
            "spock trace failed:\nstdout: {}\nstderr: {}\ntrace:\n{jsonl}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
    } else {
        assert!(
            !output.status.success(),
            "expected spock trace to reject corrupted trace, but it passed:\n{jsonl}"
        );
    }
}

fn everystate_model() -> Model<'static> {
    let root = repo_root();
    let tla_dir = root.join("docs/dev/rust-rewrite/spec/effects_runtime");
    let tla_path = tla_dir.join("EffectsRuntime.tla");
    let cfg_path = tla_dir.join("effects_runtime.cfg");
    Model {
        name: "effects-runtime",
        module: PathBuf::from("EffectsRuntime.tla"),
        config: module(&cfg_path),
        files: vec![("EffectsRuntime.tla", module(&tla_path))],
        hidden: 0,
    }
}

#[test]
#[ignore = "requires spock and everystate; run in test-pg"]
fn conformance_clean_shutdown_and_traced_handler() {
    let sim = SimHandler::new(
        [HandlerOutcome::<&'static str, &'static str>::Succeeded(
            "row-1",
        )],
        |_, _, _| HandlerOutcome::Succeeded("fallback"),
    );
    let traced = TracedHandler::new(sim);
    let mut rt = EffectRuntime::with_tracing(spec_granted(), spec_budget(), traced);

    let read_spec = EffectSpec {
        required_cap: CapMask::from_bits(CAP_DB_READ),
        permits: 1,
        retryable: false,
        is_cleanup: false,
    };
    let res = rt.execute(read_spec, &"select-1");
    assert_eq!(res, Ok("row-1"));
    assert!(rt.begin_drain(StopReason::ExternalStop));
    assert_eq!(rt.finish(), ExitVerdict::Clean);

    assert_eq!(rt.handler().calls().len(), 1);
    assert_eq!(rt.handler().calls()[0].outcome, EffectOutcome::Succeeded);
    assert_eq!(rt.handler().inner().dispatched().len(), 1);

    let sink = rt.trace().expect("tracing enabled");
    assert!(!sink.events().is_empty());
    assert_spock_trace(&sink.to_spock_jsonl(), true);
    everystate_model()
        .allows(&sink.to_everystate_values())
        .expect("everystate conform should accept clean shutdown trace");
}

#[test]
#[ignore = "requires spock and everystate; run in test-pg"]
fn conformance_bracket_runs_cleanup_even_during_drain() {
    let sim = SimHandler::new(
        [
            HandlerOutcome::<String, &'static str>::Succeeded("lease-7".to_owned()),
            HandlerOutcome::Succeeded("released".to_owned()),
        ],
        |_, _, _| HandlerOutcome::Succeeded("unexpected".to_owned()),
    );
    let mut rt =
        EffectRuntime::with_tracing(spec_granted(), spec_budget(), TracedHandler::new(sim));

    let acquire_spec = EffectSpec {
        required_cap: CapMask::from_bits(CAP_DB_READ),
        permits: 1,
        retryable: false,
        is_cleanup: false,
    };
    let body_spec = EffectSpec {
        required_cap: CapMask::from_bits(CAP_DB_READ),
        permits: 1,
        retryable: false,
        is_cleanup: false,
    };
    let release_spec = EffectSpec {
        required_cap: CapMask::from_bits(CAP_CLEANUP),
        permits: 1,
        retryable: false,
        is_cleanup: false, // bracket forces is_cleanup = true
    };

    let program = EffectProgram::bracket(
        acquire_spec,
        "acquire".to_owned(),
        move |_lease| {
            EffectProgram::begin_drain(StopReason::ExternalStop)
                .and_then(move |_| EffectProgram::perform(body_spec, "blocked-work".to_owned()))
                .map(|s| format!("done:{s}"))
        },
        release_spec,
        |lease| format!("release:{lease}"),
    );

    let err = rt
        .run_program(program)
        .expect_err("body refused while draining");
    assert_eq!(err, ExecuteError::Refused(RefusalReason::Draining));
    assert_eq!(rt.ledger().denied, 1);
    assert_eq!(rt.ledger().succeeded, 2); // acquire + cleanup!
    assert_eq!(rt.finish(), ExitVerdict::Clean);

    let dispatched = rt.handler().inner().dispatched();
    assert_eq!(dispatched.len(), 2);
    assert_eq!(dispatched[0].2, "acquire");
    assert_eq!(dispatched[1].2, "release:lease-7");
    assert!(dispatched[1].1.is_cleanup);

    let sink = rt.trace().expect("tracing enabled");
    assert_spock_trace(&sink.to_spock_jsonl(), true);
    everystate_model()
        .allows(&sink.to_everystate_values())
        .expect("everystate conform should accept bracket drain cleanup trace");
}

#[test]
#[ignore = "requires spock and everystate; run in test-pg"]
fn conformance_retry_with_capability_revocation_and_uncertain_abort() {
    // Trace 1: submit retryable -> transient retry -> revoke capability -> transient exhausted -> unclean stop
    let mut rt = EffectRuntime::with_tracing(spec_granted(), spec_budget(), ());
    let retry_spec = EffectSpec {
        required_cap: CapMask::from_bits(CAP_DB_READ),
        permits: 2,
        retryable: true,
        is_cleanup: false,
    };
    let SubmitDecision::Dispatch(id) = rt.submit(retry_spec) else {
        panic!("expected dispatch");
    };
    assert_eq!(
        rt.settle(id, EffectOutcome::TransientFailed),
        SettleDecision::Retry(id)
    );
    rt.attenuate_caps(CapMask::from_bits(CAP_CLEANUP));
    assert_eq!(
        rt.settle(id, EffectOutcome::TransientFailed),
        SettleDecision::Completed
    );
    assert!(rt.begin_drain(StopReason::ExternalStop));
    assert_eq!(rt.finish(), ExitVerdict::Unclean);

    let sink = rt.trace().expect("tracing enabled");
    assert_spock_trace(&sink.to_spock_jsonl(), true);
    everystate_model()
        .allows(&sink.to_everystate_values())
        .expect("everystate conform should accept retry + revocation trace");

    // Trace 2: submit two effects -> drain -> abort_in_flight -> unclean stop
    let mut rt2 = EffectRuntime::with_tracing(spec_granted(), spec_budget(), ());
    let spec1 = EffectSpec {
        required_cap: CapMask::from_bits(CAP_DB_READ),
        permits: 1,
        retryable: false,
        is_cleanup: false,
    };
    let spec2 = EffectSpec {
        required_cap: CapMask::from_bits(CAP_CLEANUP),
        permits: 2,
        retryable: false,
        is_cleanup: true,
    };
    assert!(matches!(rt2.submit(spec1), SubmitDecision::Dispatch(_)));
    assert!(matches!(rt2.submit(spec2), SubmitDecision::Dispatch(_)));
    assert!(rt2.begin_drain(StopReason::InternalFailure));
    assert_eq!(rt2.abort_in_flight(), 2);
    assert_eq!(rt2.finish(), ExitVerdict::Unclean);

    let sink2 = rt2.trace().expect("tracing enabled");
    assert_spock_trace(&sink2.to_spock_jsonl(), true);
    everystate_model()
        .allows(&sink2.to_everystate_values())
        .expect("everystate conform should accept uncertain abort trace");

    // Negative control: corrupt trace claiming Clean exit despite abandoned=2 MUST be rejected by BOTH checkers!
    let mut bad_everystate = sink2.to_everystate_values();
    bad_everystate.last_mut().unwrap()["state"]["exit_verdict"] = json!("Clean");
    assert!(
        everystate_model().allows(&bad_everystate).is_err(),
        "everystate conform MUST reject Clean exit with abandoned effects"
    );

    let bad_spock = sink2
        .to_spock_jsonl()
        .replace(r#""exit_verdict":"Unclean""#, r#""exit_verdict":"Clean""#);
    assert_spock_trace(&bad_spock, false);
}

#[tokio::test]
async fn async_program_with_caps_scoped_runtime_and_helpers() {
    let sim = SimHandler::new(
        [
            HandlerOutcome::<u32, &'static str>::TransientFailed("blip"),
            HandlerOutcome::Succeeded(21),
        ],
        |_, _, _| HandlerOutcome::Succeeded(0),
    );
    let granted = CapMask::from_bits(
        CAP_DB_READ
            | CAP_DB_WRITE
            | CAP_ENQUEUE
            | CAP_CLOCK
            | CAP_NETWORK
            | CAP_METRICS
            | CAP_CLEANUP,
    );
    let mut rt = EffectRuntime::new(granted, spec_budget(), TracedHandler::new(sim));

    // Verify scoped_runtime strictly attenuates and clamps budgets
    let child = rt.scoped_runtime(
        CapMask::from_bits(CAP_DB_READ),
        EffectBudget {
            max_in_flight: 100,
            max_permits: 100,
            max_total_dispatched: 100,
            max_retries: 100,
        },
        (),
    );
    assert_eq!(child.granted(), CapMask::from_bits(CAP_DB_READ));
    assert_eq!(child.budget(), spec_budget());
    assert_eq!(child.phase(), Phase::Running);
    assert!(child.active().is_empty());

    // Execute async program with monotonic capability narrowing
    let read_spec = EffectSpec {
        required_cap: CapMask::from_bits(CAP_DB_READ),
        permits: 1,
        retryable: true,
        is_cleanup: false,
    };
    let write_spec = EffectSpec {
        required_cap: CapMask::from_bits(CAP_DB_WRITE),
        permits: 1,
        retryable: false,
        is_cleanup: false,
    };
    let prog = EffectProgram::with_caps(
        CapMask::from_bits(CAP_DB_READ),
        EffectProgram::perform(read_spec, "read-key")
            .map(|n| n * 2)
            .and_then(move |doubled| {
                EffectProgram::pure(doubled).and_then(move |v| {
                    EffectProgram::perform(write_spec, "write-key").map(move |w| v + w)
                })
            }),
    );
    let err = rt
        .run_async_program(prog)
        .await
        .expect_err("write must be refused after with_caps(CAP_DB_READ)");
    assert_eq!(err, ExecuteError::Refused(RefusalReason::MissingCapability));
    assert_eq!(rt.ledger().retried, 1);
    assert_eq!(rt.ledger().succeeded, 1);
    assert_eq!(rt.ledger().denied, 1);

    // Exercise formatting/helper APIs
    assert_eq!(
        cap_mask_from_name("DbRead"),
        CapMask::from_bits(CAP_DB_READ)
    );
    assert_eq!(cap_mask_names(granted).len(), 7);
    assert_eq!(phase_name(Phase::Running), "Running");
    assert_eq!(stop_reason_name(Phase::Running), "NoReason");
    assert_eq!(exit_verdict_name(Some(ExitVerdict::Clean)), "Clean");
    assert!(!err.to_string().is_empty());

    let mut sink = MemoryTraceSink::new();
    sink.record(TraceEvent {
        action: TraceAction::Init,
        snapshot: rt.snapshot(),
    });
    assert!(!sink.to_everystate_jsonl().is_empty());
}
