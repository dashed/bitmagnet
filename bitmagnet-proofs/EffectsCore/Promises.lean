module
public import EffectsCore.Proof.Sim
/-!
# L5 Implementation Promises for `bitmagnet_effects_core`

Proves the core safety, authority, budget, lifecycle, uncertainty, and conservation
promises directly about the Aeneas-translated Rust `bitmagnet-effects-core` crate.
-/

@[expose] public section

open Aeneas Aeneas.Std Result WP
open Bitmagnet.Effects

namespace bitmagnet_effects_core

/-- **Initialization:** `EffectKernel::new` never panics, begins in `Running` with empty active
effects and zero ledger counters, and establishes `Refines` with `Spec.init`. -/
theorem new_initializes_running_and_empty (granted : CapMask) (budget : EffectBudget) :
    EffectKernel.new granted budget ⦃ k =>
      k.phase = .Running ∧
      k.active.val = [] ∧
      k.ledger.submitted.val = 0 ∧
      k.ledger.in_flight.val = 0 ∧
      k.ledger.permits_held.val = 0 ∧
      Refines k (Spec.init (absCapMask granted) (absBudget budget)) ⦄ := by
  apply spec_mono (EffectKernel.new_spec granted budget)
  intro k hk
  have hp : k.phase = .Running := by
    cases hkp : k.phase <;> have := hk.phase <;> simp [hkp, absPhase, Spec.init] at this ⊢
  have ha : k.active.val = [] := List.length_eq_zero_iff.1 (by simpa [Spec.init] using hk.active_length)
  exact ⟨hp, ha, hk.submitted_val, hk.inFlight_val, hk.permitsHeld_val, hk⟩

/-- **Monotonic capability attenuation:** `attenuate_caps` never panics and never grants any
capability bit that was not already granted or not permitted by `allowed`. -/
theorem attenuate_caps_monotonic {k : EffectKernel} {s : AbsKernel}
    (h : Refines k s) (allowed : CapMask) :
    k.attenuate_caps allowed ⦃ k' =>
      AbsCapMask.Contains (absCapMask k.granted) (absCapMask k'.granted) ∧
      AbsCapMask.Contains (absCapMask allowed) (absCapMask k'.granted) ∧
      AbsCapMask.Contains s.initialGranted (absCapMask k'.granted) ⦄ := by
  apply spec_mono (EffectKernel.attenuate_caps_spec h allowed)
  intro k' hk'
  have hg' : absCapMask k'.granted = AbsCapMask.attenuate (absCapMask k.granted) (absCapMask allowed) := by
    rw [hk'.granted, Spec.step, h.granted]
  rw [hg']
  refine ⟨AbsCapMask.attenuate_contained _ _, AbsCapMask.attenuate_le_allowed _ _, ?_⟩
  rw [← hg', hk'.granted]
  exact hk'.inv.capsMonotone

/-- **Exact fate conservation across `submit`:** `submit` never panics or overflows under headroom,
and preserves `submitted == in_flight + succeeded + failed + cancelled + denied + uncertain`. -/
theorem submit_preserves_conservation {k : EffectKernel} {s : AbsKernel}
    (h : Refines k s) (hroom : HasRoom s) (spec : EffectSpec) :
    k.submit spec ⦃ res =>
      res.2.ledger.submitted.val =
        res.2.ledger.in_flight.val + res.2.ledger.succeeded.val + res.2.ledger.failed.val +
        res.2.ledger.cancelled.val + res.2.ledger.denied.val + res.2.ledger.uncertain.val ⦄ := by
  apply spec_mono (EffectKernel.submit_spec h hroom spec)
  rintro ⟨_, k'⟩ ⟨_, hk'⟩
  rw [hk'.submitted_val, hk'.inFlight_val, hk'.succeeded_val, hk'.failed_val,
      hk'.cancelled_val, hk'.denied_val, hk'.uncertain_val]
  exact hk'.inv.conservation

/-- **Capability authorization:** `submit` dispatches only when `granted` contains
`spec.required_cap`. If the required capability is missing in `Running` (or on cleanup while
`Draining`), `submit` refuses with `MissingCapability`. -/
theorem submit_requires_capability {k : EffectKernel} {s : AbsKernel}
    (h : Refines k s) (hroom : HasRoom s) (spec : EffectSpec) :
    k.submit spec ⦃ res =>
      (∀ id, res.1 = .Dispatch id → AbsCapMask.Contains (absCapMask k.granted) (absCapMask spec.required_cap)) ∧
      ((k.phase = .Running ∨ (∃ r, k.phase = .Draining r ∧ spec.is_cleanup = true)) ∧
       ¬ AbsCapMask.Contains (absCapMask k.granted) (absCapMask spec.required_cap) →
        res.1 = .Refuse .MissingCapability ∧
        res.2.ledger.dispatched.val = k.ledger.dispatched.val ∧
        res.2.ledger.in_flight.val = k.ledger.in_flight.val) ⦄ := by
  apply spec_mono (EffectKernel.submit_spec h hroom spec)
  rintro ⟨d, k'⟩ ⟨hd, hk'⟩
  constructor
  · intro id heq
    subst heq
    cases hcr : Spec.checkRefusal s (absSpec spec) with
    | some r =>
      simp [Spec.step, hcr, absSubmitDecision] at hd
    | none =>
      have hc := ((Spec.checkRefusal_none_iff s (absSpec spec)).1 hcr).2.1
      simpa [h.granted, absSpec] using hc
  · rintro ⟨hph, hnocap⟩
    have hsp : s.phase = .running ∨ (∃ r, s.phase = .draining r ∧ (absSpec spec).isCleanup = true) := by
      rcases hph with hr | ⟨r, hdr, hcl⟩
      · left; rw [← h.phase, hr]; rfl
      · right; exact ⟨absStopReason r, by rw [← h.phase, hdr]; rfl, hcl⟩
    have hcb : AbsCapMask.containsBool s.granted (absSpec spec).requiredCap = false := by
      rw [← h.granted]
      simp [AbsCapMask.containsBool, absSpec, hnocap]
    have hcr : Spec.checkRefusal s (absSpec spec) = some .missingCapability := by
      unfold Spec.checkRefusal
      rcases hsp with hrun | ⟨r, hdr, hcl⟩
      · simp [hrun, hcb]
      · simp [hdr, hcl, hcb]
    simp only [Spec.step, hcr] at hd hk'
    have hd_eq : d = .Refuse .MissingCapability := by
      cases d with
      | Dispatch _ => simp [absSubmitDecision] at hd
      | Refuse rr =>
        cases rr <;> simp [absSubmitDecision, absRefusal] at hd ⊢
    refine ⟨hd_eq, ?_, ?_⟩
    · rw [hk'.dispatched_val, h.dispatched_val]
    · rw [hk'.inFlight_val, h.inFlight_val]

/-- **Lifecycle phase fence on `submit`:** `Draining` refuses every non-cleanup submission with
`Draining`, and `Stopped` refuses every submission (including cleanup) with `AlreadyStopped`. -/
theorem submit_enforces_phase_fence {k : EffectKernel} {s : AbsKernel}
    (h : Refines k s) (hroom : HasRoom s) (spec : EffectSpec) :
    k.submit spec ⦃ res =>
      ((∃ r, k.phase = .Draining r) ∧ spec.is_cleanup = false → res.1 = .Refuse .Draining) ∧
      ((∃ r, k.phase = .Stopped r) → res.1 = .Refuse .AlreadyStopped) ⦄ := by
  apply spec_mono (EffectKernel.submit_spec h hroom spec)
  rintro ⟨d, _⟩ ⟨hd, _⟩
  constructor
  · rintro ⟨⟨r, hdr⟩, hnc⟩
    have hsp : s.phase = .draining (absStopReason r) := by rw [← h.phase, hdr]; rfl
    have hcr : Spec.checkRefusal s (absSpec spec) = some .draining := by
      simp [Spec.checkRefusal, hsp, absSpec, hnc]
    simp only [Spec.step, hcr] at hd
    cases d with
    | Dispatch _ => simp [absSubmitDecision] at hd
    | Refuse rr => cases rr <;> simp [absSubmitDecision, absRefusal] at hd ⊢
  · rintro ⟨r, hst⟩
    have hsp : s.phase = .stopped (absStopReason r) := by rw [← h.phase, hst]; rfl
    have hcr : Spec.checkRefusal s (absSpec spec) = some .alreadyStopped := by
      simp [Spec.checkRefusal, hsp]
    simp only [Spec.step, hcr] at hd
    cases d with
    | Dispatch _ => simp [absSubmitDecision] at hd
    | Refuse rr => cases rr <;> simp [absSubmitDecision, absRefusal] at hd ⊢

/-- **Permit and concurrency budget bounds on `submit`:** `submit` never exceeds `max_in_flight`,
`max_permits`, or `max_total_dispatched`, maintains `in_flight = active.length` and
`permits_held = permitSum(active)`, and never admits zero-permit effects. -/
theorem submit_enforces_budget_bounds {k : EffectKernel} {s : AbsKernel}
    (h : Refines k s) (hroom : HasRoom s) (spec : EffectSpec) :
    k.submit spec ⦃ res =>
      res.2.ledger.in_flight.val ≤ res.2.budget.max_in_flight.val ∧
      res.2.ledger.permits_held.val ≤ res.2.budget.max_permits.val ∧
      res.2.ledger.dispatched.val ≤ res.2.budget.max_total_dispatched.val ∧
      res.2.ledger.in_flight.val = res.2.active.val.length ∧
      res.2.ledger.permits_held.val = permitSum (res.2.active.val.map absActive) ∧
      (∀ id, res.1 = .Dispatch id → 0 < spec.permits.val) ⦄ := by
  apply spec_mono (EffectKernel.submit_spec h hroom spec)
  rintro ⟨d, k'⟩ ⟨hd, hk'⟩
  refine ⟨?_, ?_, ?_, ?_, ?_, ?_⟩
  · rw [hk'.inFlight_val, hk'.maxInFlight_val]; exact hk'.inv.inFlightBound
  · rw [hk'.permitsHeld_val, hk'.maxPermits_val]; exact hk'.inv.permitsBound
  · rw [hk'.dispatched_val, hk'.maxTotalDispatched_val]; exact hk'.inv.dispatchedBound
  · rw [hk'.inFlight_val, hk'.active_length]; exact hk'.inv.inFlightEq
  · rw [hk'.permitsHeld_val, hk'.active]; exact hk'.inv.permitsEq
  · intro id heq
    subst heq
    cases hcr : Spec.checkRefusal s (absSpec spec) with
    | some _ => simp [Spec.step, hcr, absSubmitDecision] at hd
    | none =>
      have hp := ((Spec.checkRefusal_none_iff s (absSpec spec)).1 hcr).2.2.1
      simpa [absSpec] using hp

/-- **Conservation and permit accounting across `settle`:** `settle` never panics or overflows
under retry headroom and preserves exact fate conservation, permit sum equality, and all bounds. -/
theorem settle_preserves_conservation_and_bounds {k : EffectKernel} {s : AbsKernel}
    (h : Refines k s) (hret : s.ledger.retried < U64.max) (id : U64) (outcome : EffectOutcome) :
    k.settle id outcome ⦃ res =>
      res.2.ledger.submitted.val =
        res.2.ledger.in_flight.val + res.2.ledger.succeeded.val + res.2.ledger.failed.val +
        res.2.ledger.cancelled.val + res.2.ledger.denied.val + res.2.ledger.uncertain.val ∧
      res.2.ledger.in_flight.val ≤ res.2.budget.max_in_flight.val ∧
      res.2.ledger.permits_held.val ≤ res.2.budget.max_permits.val ∧
      res.2.ledger.dispatched.val ≤ res.2.budget.max_total_dispatched.val ∧
      res.2.ledger.in_flight.val = res.2.active.val.length ∧
      res.2.ledger.permits_held.val = permitSum (res.2.active.val.map absActive) ⦄ := by
  apply spec_mono (EffectKernel.settle_spec h hret id outcome)
  rintro ⟨_, k'⟩ ⟨_, hk'⟩
  refine ⟨?_, ?_, ?_, ?_, ?_, ?_⟩
  · rw [hk'.submitted_val, hk'.inFlight_val, hk'.succeeded_val, hk'.failed_val,
        hk'.cancelled_val, hk'.denied_val, hk'.uncertain_val]
    exact hk'.inv.conservation
  · rw [hk'.inFlight_val, hk'.maxInFlight_val]; exact hk'.inv.inFlightBound
  · rw [hk'.permitsHeld_val, hk'.maxPermits_val]; exact hk'.inv.permitsBound
  · rw [hk'.dispatched_val, hk'.maxTotalDispatched_val]; exact hk'.inv.dispatchedBound
  · rw [hk'.inFlight_val, hk'.active_length]; exact hk'.inv.inFlightEq
  · rw [hk'.permitsHeld_val, hk'.active]; exact hk'.inv.permitsEq

/-- **Retry authority revalidation:** `settle(id, TransientFailed)` retries iff `id` is active,
the kernel is still `Running` (never `Draining`/`Stopped`), the effect is retryable, attempts
are below `max_retries`, `granted` STILL contains `required_cap`, and dispatch/permit budgets hold. -/
theorem retry_revalidates_authority {k : EffectKernel} {s : AbsKernel}
    (h : Refines k s) (hret : s.ledger.retried < U64.max) (id : U64) :
    k.settle id .TransientFailed ⦃ res =>
      res.1 = .Retry id ↔
        ∃ (idx : Nat) (hi : idx < k.active.val.length),
          findIdxById id.val (k.active.val.map absActive) = some idx ∧
          k.phase = .Running ∧
          (k.active.val[idx]'hi).spec.retryable = true ∧
          (k.active.val[idx]'hi).attempts.val < k.budget.max_retries.val ∧
          AbsCapMask.Contains (absCapMask k.granted) (absCapMask (k.active.val[idx]'hi).spec.required_cap) ∧
          k.ledger.dispatched.val < k.budget.max_total_dispatched.val ∧
          k.ledger.permits_held.val ≤ k.budget.max_permits.val ⦄ := by
  apply spec_mono (EffectKernel.settle_spec h hret id .TransientFailed)
  rintro ⟨d, _⟩ ⟨hd, _⟩
  rw [h.active]
  cases hfind : findIdxById id.val s.active with
  | none =>
    rw [absOutcome, Spec.step_settle_none .transientFailed hfind] at hd
    constructor
    · intro hr; subst hr; simp [absSettleDecision] at hd
    · rintro ⟨_, _, hcontra, _⟩; cases hcontra
  | some idx =>
    have hi_abs : idx < s.active.length := (findIdxById_some hfind).1
    have hi_conc : idx < k.active.val.length := by rw [h.active_length]; exact hi_abs
    have hentry : absActive (k.active.val[idx]'hi_conc) = s.active[idx]'hi_abs := by
      have hget : (k.active.val.map absActive)[idx]'(by simpa using hi_conc) =
          absActive (k.active.val[idx]'hi_conc) := by simp
      exact (by simpa [h.active] using hget : s.active[idx]'hi_abs = absActive (k.active.val[idx]'hi_conc)).symm
    have hrun_iff : k.phase = .Running ↔ s.phase = .running := by
      cases hp : k.phase <;> simp [← h.phase, hp, absPhase]
    dsimp only [absOutcome] at hd
    rw [Spec.step_settle_some_transient hfind] at hd
    dsimp only at hd
    constructor
    · intro hr
      subst hr
      by_cases hcr : Spec.canRetry s (s.active[idx]'hi_abs) = true
      · have ⟨hrun, hre, hatt, hcap, hdisp, hperm⟩ := (Spec.canRetry_true_iff s _).1 hcr
        refine ⟨idx, hi_conc, rfl, hrun_iff.2 hrun, ?_, ?_, ?_, ?_, ?_⟩
        · simpa [← hentry, absActive, absSpec] using hre
        · rw [h.maxRetries_val]; simpa [← hentry, absActive] using hatt
        · rw [h.granted]; simpa [← hentry, absActive, absSpec] using hcap
        · rw [h.dispatched_val, h.maxTotalDispatched_val]; exact hdisp
        · rw [h.permitsHeld_val, h.maxPermits_val]; exact hperm
      · simp [hcr, absSettleDecision] at hd
    · rintro ⟨idx', _, hidx', hrun, hre, hatt, hcap, hdisp, hperm⟩
      cases hidx'
      have hcr : Spec.canRetry s (s.active[idx]'hi_abs) = true := by
        rw [Spec.canRetry_true_iff]
        refine ⟨hrun_iff.1 hrun, ?_, ?_, ?_, ?_, ?_⟩
        · simpa [← hentry, absActive, absSpec] using hre
        · rw [← h.maxRetries_val]; simpa [← hentry, absActive] using hatt
        · rw [← h.granted]; simpa [← hentry, absActive, absSpec] using hcap
        · rw [← h.dispatched_val, ← h.maxTotalDispatched_val]; exact hdisp
        · rw [← h.permitsHeld_val, ← h.maxPermits_val]; exact hperm
      simp only [hcr, ite_true] at hd
      cases d with
      | Completed => simp [absSettleDecision] at hd
      | UnknownEffect => simp [absSettleDecision] at hd
      | Retry id' =>
        simp only [absSettleDecision, AbsSettleDecision.retry.injEq] at hd
        exact congrArg SettleDecision.Retry (UScalar.eq_of_val_eq hd)

/-- **Uncertainty preservation on `settle(Uncertain)`:** settling an active effect as `Uncertain`
increments both `uncertain` and `abandoned` and never increments `succeeded`. -/
theorem settle_uncertain_never_succeeds {k : EffectKernel} {s : AbsKernel}
    (h : Refines k s) (hret : s.ledger.retried < U64.max) (id : U64) :
    k.settle id .Uncertain ⦃ res =>
      res.2.ledger.succeeded.val = k.ledger.succeeded.val ∧
      res.2.ledger.abandoned.val = res.2.ledger.uncertain.val ∧
      (res.1 = .Completed →
        res.2.ledger.uncertain.val = k.ledger.uncertain.val + 1 ∧
        res.2.ledger.abandoned.val = k.ledger.abandoned.val + 1) ⦄ := by
  apply spec_mono (EffectKernel.settle_spec h hret id .Uncertain)
  rintro ⟨d, k'⟩ ⟨hd, hk'⟩
  cases hfind : findIdxById id.val s.active with
  | none =>
    rw [absOutcome, Spec.step_settle_none .uncertain hfind] at hd hk'
    refine ⟨by rw [hk'.succeeded_val, h.succeeded_val],
            by rw [hk'.abandoned_val, hk'.uncertain_val]; exact hk'.inv.abandonedEq, ?_⟩
    intro hc; subst hc; simp [absSettleDecision] at hd
  | some idx =>
    rw [absOutcome, Spec.step_settle_some_uncertain hfind] at hd hk'
    refine ⟨by rw [hk'.succeeded_val, h.succeeded_val],
            by rw [hk'.abandoned_val, hk'.uncertain_val]; exact hk'.inv.abandonedEq, ?_⟩
    intro _
    exact ⟨by rw [hk'.uncertain_val, h.uncertain_val], by rw [hk'.abandoned_val, h.abandoned_val]⟩

/-- **First stop reason wins:** `begin_drain` transitions `Running -> Draining(reason)` returning
`true`, and leaves any `Draining` or `Stopped` phase unchanged returning `false`. -/
theorem begin_drain_first_reason_wins {k : EffectKernel} {s : AbsKernel}
    (h : Refines k s) (reason : StopReason) :
    k.begin_drain reason ⦃ res =>
      (k.phase = .Running → res.1 = true ∧ res.2.phase = .Draining reason) ∧
      (k.phase ≠ .Running → res.1 = false ∧ res.2.phase = k.phase) ⦄ := by
  apply spec_mono (EffectKernel.begin_drain_spec h reason)
  rintro ⟨b, k'⟩ ⟨hb, hk'⟩
  cases hp : k.phase with
  | Running =>
    have hsp : s.phase = .running := by rw [← h.phase, hp]; rfl
    simp only [Spec.step, hsp] at hb hk'
    refine ⟨fun _ => ⟨hb, ?_⟩, fun hne => absurd rfl hne⟩
    have hkp := hk'.phase
    cases hp' : k'.phase with
    | Running => simp [hp', absPhase] at hkp
    | Stopped _ => simp [hp', absPhase] at hkp
    | Draining r' =>
      cases r' <;> cases reason <;> simp [hp', absPhase, absStopReason] at hkp ⊢
  | Draining r =>
    have hsp : s.phase = .draining (absStopReason r) := by rw [← h.phase, hp]; rfl
    simp only [Spec.step, hsp] at hb hk'
    refine ⟨(fun hcontra => by cases hcontra), fun _ => ⟨hb, ?_⟩⟩
    have hkp := hk'.phase
    rw [hsp] at hkp
    cases hp' : k'.phase with
    | Running => simp [hp', absPhase] at hkp
    | Stopped _ => simp [hp', absPhase] at hkp
    | Draining r' =>
      cases r' <;> cases r <;> simp [hp', absPhase, absStopReason] at hkp ⊢
  | Stopped r =>
    have hsp : s.phase = .stopped (absStopReason r) := by rw [← h.phase, hp]; rfl
    simp only [Spec.step, hsp] at hb hk'
    refine ⟨(fun hcontra => by cases hcontra), fun _ => ⟨hb, ?_⟩⟩
    have hkp := hk'.phase
    rw [hsp] at hkp
    cases hp' : k'.phase with
    | Running => simp [hp', absPhase] at hkp
    | Draining _ => simp [hp', absPhase] at hkp
    | Stopped r' =>
      cases r' <;> cases r <;> simp [hp', absPhase, absStopReason] at hkp ⊢

/-- **Abort accounting:** `abort_in_flight` never panics or overflows, clears all active effects
and held permits, charges every aborted effect to `uncertain` and `abandoned`, preserves
conservation, and never increments `succeeded`. -/
theorem abort_in_flight_marks_all_uncertain {k : EffectKernel} {s : AbsKernel} (h : Refines k s) :
    k.abort_in_flight ⦃ res =>
      res.1.val = k.ledger.in_flight.val ∧
      res.2.active.val = [] ∧
      res.2.ledger.in_flight.val = 0 ∧
      res.2.ledger.permits_held.val = 0 ∧
      res.2.ledger.uncertain.val = k.ledger.uncertain.val + k.ledger.in_flight.val ∧
      res.2.ledger.abandoned.val = k.ledger.abandoned.val + k.ledger.in_flight.val ∧
      res.2.ledger.succeeded.val = k.ledger.succeeded.val ∧
      res.2.ledger.submitted.val =
        res.2.ledger.in_flight.val + res.2.ledger.succeeded.val + res.2.ledger.failed.val +
        res.2.ledger.cancelled.val + res.2.ledger.denied.val + res.2.ledger.uncertain.val ⦄ := by
  apply spec_mono (EffectKernel.abort_in_flight_spec h)
  rintro ⟨c, k'⟩ ⟨hc, hk'⟩
  by_cases hz : s.ledger.inFlight = 0
  · simp only [Spec.step, hz, ite_true] at hc hk'
    have hemp : k'.active.val = [] := List.length_eq_zero_iff.1 (by
      rw [hk'.active_length, ← hk'.inv.inFlightEq]; exact hz)
    have hp0 : k'.ledger.permits_held.val = 0 := by
      rw [hk'.permitsHeld_val, hk'.inv.permitsEq, ← hk'.active, hemp]; rfl
    refine ⟨by rw [hc, h.inFlight_val, hz], hemp,
      by rw [hk'.inFlight_val, hz], hp0,
      by rw [hk'.uncertain_val, h.uncertain_val, h.inFlight_val, hz]; simp,
      by rw [hk'.abandoned_val, h.abandoned_val, h.inFlight_val, hz]; simp,
      by rw [hk'.succeeded_val, h.succeeded_val], ?_⟩
    rw [hk'.submitted_val, hk'.inFlight_val, hk'.succeeded_val, hk'.failed_val,
        hk'.cancelled_val, hk'.denied_val, hk'.uncertain_val]
    exact hk'.inv.conservation
  · simp only [Spec.step, hz, ite_false] at hc hk'
    have hemp : k'.active.val = [] := List.length_eq_zero_iff.1 (by simpa using hk'.active_length)
    refine ⟨by rw [hc, h.inFlight_val], hemp,
      hk'.inFlight_val, hk'.permitsHeld_val,
      by rw [hk'.uncertain_val, h.uncertain_val, h.inFlight_val],
      by rw [hk'.abandoned_val, h.abandoned_val, h.inFlight_val],
      by rw [hk'.succeeded_val, h.succeeded_val], ?_⟩
    rw [hk'.submitted_val, hk'.inFlight_val, hk'.succeeded_val, hk'.failed_val,
        hk'.cancelled_val, hk'.denied_val, hk'.uncertain_val]
    exact hk'.inv.conservation

/-- **Clean-exit soundness:** `finish` never panics; it returns `StillActive` iff `in_flight > 0`,
and returns `Clean` iff the kernel was already draining/stopped with `ExternalStop` and has zero
in-flight, held permits, abandoned, uncertain, and failed effects. -/
theorem clean_exit_sound {k : EffectKernel} {s : AbsKernel} (h : Refines k s) :
    k.finish ⦃ res =>
      (res.1 = .StillActive ↔ k.ledger.in_flight.val > 0) ∧
      (res.1 = .Clean ↔
        (k.phase = .Draining .ExternalStop ∨ k.phase = .Stopped .ExternalStop) ∧
        k.ledger.in_flight.val = 0 ∧
        k.ledger.permits_held.val = 0 ∧
        k.ledger.abandoned.val = 0 ∧
        k.ledger.uncertain.val = 0 ∧
        k.ledger.failed.val = 0) ⦄ := by
  apply spec_mono (EffectKernel.finish_spec h)
  rintro ⟨v, _⟩ ⟨hv, _⟩
  by_cases hpos : s.ledger.inFlight > 0
  · simp only [Spec.step, hpos, ite_true] at hv
    have hv_eq : v = .StillActive := by cases v <;> simp [absExitVerdict] at hv ⊢
    rw [hv_eq, h.inFlight_val]
    refine ⟨by simp [hpos], ?_⟩
    constructor
    · intro hc; cases hc
    · rintro ⟨_, h0, _⟩; omega
  · simp only [Spec.step, hpos, ite_false] at hv
    have hvf_ne : ∀ r l, Spec.verdictFor r l ≠ .stillActive := fun r l => by
      unfold Spec.verdictFor; split <;> decide
    have hv_not_sa : v ≠ .StillActive := by
      intro hsa; subst hsa
      exact hvf_ne _ _ hv.symm
    have hv_clean_iff : v = .Clean ↔ absExitVerdict v = .clean := by
      cases v <;> simp [absExitVerdict]
    refine ⟨by rw [h.inFlight_val]; simp [hv_not_sa, hpos], ?_⟩
    rw [hv_clean_iff, hv, Spec.verdictFor_clean_iff,
        h.inFlight_val, h.permitsHeld_val, h.abandoned_val, h.uncertain_val, h.failed_val]
    cases hp : k.phase with
    | Running =>
      have hsp : s.phase = .running := by rw [← h.phase, hp]; rfl
      simp [hsp]
    | Draining r =>
      have hsp : s.phase = .draining (absStopReason r) := by rw [← h.phase, hp]; rfl
      cases r <;> simp [hsp, absStopReason]
    | Stopped r =>
      have hsp : s.phase = .stopped (absStopReason r) := by rw [← h.phase, hp]; rfl
      cases r <;> simp [hsp, absStopReason]

/-- **Non-vacuity witness:** a valid `submit -> settle(Succeeded) -> begin_drain(ExternalStop) -> finish`
sequence dispatches an effect, completes it, and returns `ExitVerdict::Clean`. -/
theorem some_effect_completes_cleanly :
    let granted : CapMask := { bits := 1#u32 }
    let budget : EffectBudget :=
      { max_in_flight := 1#u64, max_permits := 1#u64, max_total_dispatched := 1#u64, max_retries := 0#u32 }
    let spec : EffectSpec :=
      { required_cap := granted, permits := 1#u64, retryable := false, is_cleanup := false }
    let ops : List Op :=
      [.submit spec, .settle 1#u64 .Succeeded, .beginDrain .ExternalStop, .finish]
    (do
      let k0 ← EffectKernel.new granted budget
      k0.execHistory ops) ⦃ res =>
      res.1.map absDecision =
        [.submitted (.dispatch 1), .settled .completed, .drained true, .finished .clean] ⦄ := by
  intro granted budget spec ops
  apply spec_bind (EffectKernel.new_spec granted budget)
  intro k0 hk0
  apply spec_mono (EffectKernel.execHistory_spec hk0 ops
    (by simp [Spec.init, ops]; scalar_tac)
    (by simp [Spec.init, ops]; scalar_tac)
    (by simp [Spec.init, ops]; scalar_tac)
    (by simp [Spec.init, ops]; scalar_tac))
  rintro ⟨ds, _⟩ ⟨hds, _⟩
  rw [hds]
  simp [Spec.run, Spec.step, Spec.init, Spec.checkRefusal, Spec.verdictFor,
    findIdxById, removeAtIdx, absOp, absSpec, absCapMask, absBudget, absOutcome, absStopReason,
    AbsCapMask.containsBool, AbsCapMask.Contains, granted, budget, spec, ops]

end bitmagnet_effects_core
