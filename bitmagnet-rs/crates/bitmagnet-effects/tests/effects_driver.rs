//! Stdio driver for `spock test docs/dev/rust-rewrite/spec/effects_runtime.spock`.
//!
//! Drives the real [`EffectRuntime`] choke point one step at a time and reports
//! its observed state back to `spock test`.

#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::io::{self, BufRead as _, Write as _};

use bitmagnet_effects::{
    cap_mask_from_name, cap_mask_names, ActiveEffect, CapMask, EffectBudget, EffectOutcome,
    EffectRuntime, EffectSpec, ExitVerdict, Phase, SettleDecision, StopReason, SubmitDecision,
    CAP_CLEANUP, CAP_DB_READ, CAP_DB_WRITE,
};
use serde_json::{json, Value};

const SLOTS: [&str; 2] = ["S1", "S2"];
const MAX_SUBMISSIONS: u64 = 3;

#[derive(Clone, Debug, Default)]
struct NoopHandler;

struct Driver {
    runtime: EffectRuntime<NoopHandler>,
    slots: BTreeMap<String, u64>,
    bug: Option<String>,
    bug_escalated_bits: u32,
    bug_leaked_permits: u64,
}

impl Driver {
    fn new(bug: Option<String>) -> Self {
        let granted = CapMask::from_bits(CAP_DB_READ).union(CapMask::from_bits(CAP_CLEANUP));
        let budget = EffectBudget {
            max_in_flight: 2,
            max_permits: 3,
            max_total_dispatched: 4,
            max_retries: 1,
        };
        Self {
            runtime: EffectRuntime::new(granted, budget, NoopHandler),
            slots: BTreeMap::new(),
            bug,
            bug_escalated_bits: 0,
            bug_leaked_permits: 0,
        }
    }

    fn reset(&mut self) {
        let bug = self.bug.clone();
        *self = Self::new(bug);
    }

    fn has_bug(&self, name: &str) -> bool {
        self.bug.as_deref() == Some(name)
    }

    fn step(&mut self, action: &str, args: &[Value]) -> bool {
        if self.has_bug("refuses-everything") {
            return false;
        }
        match action {
            "attenuate_caps" => {
                let allowed = parse_cap_set(&args[0]);
                if self.has_bug("escalate-caps") {
                    self.bug_escalated_bits |= CAP_DB_WRITE;
                    return true;
                }
                let before = self.runtime.granted();
                let narrowed = before.attenuate(allowed);
                if narrowed == before {
                    return false;
                }
                self.runtime.attenuate_caps(allowed);
                true
            }
            "submit_admit" => {
                let slot = args[0].as_str().expect("slot name").to_owned();
                if self.slots.contains_key(&slot)
                    || self.runtime.ledger().submitted >= MAX_SUBMISSIONS
                {
                    return false;
                }
                let spec = EffectSpec {
                    required_cap: parse_cap_set(&args[1]),
                    permits: args[2].as_u64().expect("permits"),
                    retryable: args[3].as_bool().expect("retryable"),
                    is_cleanup: args[4].as_bool().expect("is_cleanup"),
                };
                let mut trial = self.runtime.clone();
                match trial.submit(spec) {
                    SubmitDecision::Dispatch(id) => {
                        self.runtime = trial;
                        self.slots.insert(slot, id);
                        true
                    }
                    SubmitDecision::Refuse(_) => false,
                }
            }
            "submit_refuse" => {
                if self.runtime.ledger().submitted >= MAX_SUBMISSIONS {
                    return false;
                }
                let spec = EffectSpec {
                    required_cap: parse_cap_set(&args[0]),
                    permits: args[1].as_u64().expect("permits"),
                    retryable: false,
                    is_cleanup: args[2].as_bool().expect("is_cleanup"),
                };
                let mut trial = self.runtime.clone();
                match trial.submit(spec) {
                    SubmitDecision::Refuse(_) => {
                        self.runtime = trial;
                        true
                    }
                    SubmitDecision::Dispatch(_) => false,
                }
            }
            "settle_succeeded" => self.settle_terminal(&args[0], EffectOutcome::Succeeded),
            "settle_permanent_failed" => {
                self.settle_terminal(&args[0], EffectOutcome::PermanentFailed)
            }
            "settle_cancelled" => self.settle_terminal(&args[0], EffectOutcome::Cancelled),
            "settle_uncertain" => self.settle_terminal(&args[0], EffectOutcome::Uncertain),
            "settle_retry" => {
                let slot = args[0].as_str().expect("slot name");
                let Some(&id) = self.slots.get(slot) else {
                    return false;
                };
                let mut trial = self.runtime.clone();
                match trial.settle(id, EffectOutcome::TransientFailed) {
                    SettleDecision::Retry(_) => {
                        self.runtime = trial;
                        true
                    }
                    SettleDecision::Completed | SettleDecision::UnknownEffect => false,
                }
            }
            "settle_transient_exhausted" => {
                let slot = args[0].as_str().expect("slot name");
                let Some(&id) = self.slots.get(slot) else {
                    return false;
                };
                let mut trial = self.runtime.clone();
                match trial.settle(id, EffectOutcome::TransientFailed) {
                    SettleDecision::Completed => {
                        self.runtime = trial;
                        self.slots.remove(slot);
                        true
                    }
                    SettleDecision::Retry(_) | SettleDecision::UnknownEffect => false,
                }
            }
            "begin_drain" => {
                let reason = parse_stop_reason(args[0].as_str().expect("stop reason"));
                self.runtime.begin_drain(reason)
            }
            "abort_in_flight" => {
                let aborted = self.runtime.abort_in_flight();
                if aborted > 0 {
                    self.slots.clear();
                    true
                } else {
                    false
                }
            }
            "finish" => {
                if matches!(self.runtime.phase(), Phase::Stopped(_)) {
                    return false;
                }
                !matches!(self.runtime.finish(), ExitVerdict::StillActive)
            }
            other => panic!("unknown action: {other}"),
        }
    }

    fn settle_terminal(&mut self, slot_val: &Value, outcome: EffectOutcome) -> bool {
        let slot = slot_val.as_str().expect("slot name");
        let Some(&id) = self.slots.get(slot) else {
            return false;
        };
        let permits = self.active_for(id).map_or(0, |entry| entry.spec.permits);
        match self.runtime.settle(id, outcome) {
            SettleDecision::Completed => {
                self.slots.remove(slot);
                if self.has_bug("leak-permits") {
                    self.bug_leaked_permits = self.bug_leaked_permits.saturating_add(permits);
                }
                true
            }
            SettleDecision::Retry(_) | SettleDecision::UnknownEffect => false,
        }
    }

    fn active_for(&self, id: u64) -> Option<ActiveEffect> {
        self.runtime
            .active()
            .iter()
            .copied()
            .find(|entry| entry.id == id)
    }

    fn state(&self) -> Value {
        let snap = self.runtime.snapshot();
        let granted = CapMask::from_bits(self.runtime.granted().bits() | self.bug_escalated_bits);
        let permits_held = snap.permits_held.saturating_add(self.bug_leaked_permits);

        let slot_entry = |slot: &str| self.slots.get(slot).and_then(|&id| self.active_for(id));

        let slot_used: Vec<Value> = SLOTS
            .iter()
            .map(|&slot| json!([slot, slot_entry(slot).is_some()]))
            .collect();
        let slot_cap: Vec<Value> = SLOTS
            .iter()
            .map(|&slot| {
                let caps = slot_entry(slot)
                    .map(|e| cap_mask_names(e.spec.required_cap))
                    .unwrap_or_default();
                json!([slot, caps])
            })
            .collect();
        let slot_permits: Vec<Value> = SLOTS
            .iter()
            .map(|&slot| json!([slot, slot_entry(slot).map_or(0, |e| e.spec.permits)]))
            .collect();
        let slot_retryable: Vec<Value> = SLOTS
            .iter()
            .map(|&slot| json!([slot, slot_entry(slot).is_some_and(|e| e.spec.retryable)]))
            .collect();
        let slot_attempts: Vec<Value> = SLOTS
            .iter()
            .map(|&slot| json!([slot, slot_entry(slot).map_or(0, |e| e.attempts)]))
            .collect();

        json!({
            "granted": cap_mask_names(granted),
            "phase": snap.phase,
            "stop_reason": snap.stop_reason,
            "submitted": snap.submitted,
            "dispatched": snap.dispatched,
            "in_flight": snap.in_flight,
            "succeeded": snap.succeeded,
            "failed": snap.failed,
            "cancelled": snap.cancelled,
            "denied": snap.denied,
            "uncertain": snap.uncertain,
            "retried": snap.retried,
            "permits_held": permits_held,
            "abandoned": snap.abandoned,
            "exit_verdict": snap.exit_verdict,
            "slot_used": slot_used,
            "slot_cap": slot_cap,
            "slot_permits": slot_permits,
            "slot_retryable": slot_retryable,
            "slot_attempts": slot_attempts,
        })
    }
}

fn parse_cap_set(val: &Value) -> CapMask {
    let mut mask = CapMask::empty();
    if let Some(arr) = val.as_array() {
        for item in arr {
            if let Some(name) = item.as_str() {
                mask = mask.union(cap_mask_from_name(name));
            }
        }
    }
    mask
}

fn parse_stop_reason(name: &str) -> StopReason {
    match name {
        "ExternalStop" => StopReason::ExternalStop,
        "InternalFailure" => StopReason::InternalFailure,
        "BudgetExhausted" => StopReason::BudgetExhausted,
        other => panic!("unknown stop reason: {other}"),
    }
}

fn main() -> io::Result<()> {
    // `cargo test` runs `harness = false` tests too. Only `drive-effects-runtime.sh` talks to it.
    if std::env::var_os("EFFECTS_SPOCK_DRIVE").is_none() {
        println!("EFFECTS_SPOCK_DRIVE not set: run by spock test");
        return Ok(());
    }
    let bug = std::env::args()
        .skip(1)
        .find_map(|arg| arg.strip_prefix("--bug=").map(str::to_owned));
    let mut driver = Driver::new(bug);
    let stdin = io::stdin();
    let mut stdout = io::stdout().lock();

    for line in stdin.lock().lines() {
        let line = line?;
        if line.trim().is_empty() {
            continue;
        }
        let request: Value = serde_json::from_str(&line).expect("valid spock request JSON");
        let reply = match request["op"].as_str().expect("op field") {
            "reset" => {
                driver.reset();
                json!({ "state": driver.state() })
            }
            "step" => {
                let raw_action = request["action"].as_str().expect("action field");
                let action = raw_action.rsplit("::").next().unwrap_or(raw_action);
                let args = request["args"].as_array().expect("args array");
                let took = driver.step(action, args);
                let outcome = if took { "took" } else { "refused" };
                json!({ "outcome": outcome, "state": driver.state() })
            }
            "quit" => break,
            other => panic!("unknown spock driver op: {other}"),
        };
        writeln!(stdout, "{reply}")?;
        stdout.flush()?;
    }
    Ok(())
}
