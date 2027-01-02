module
public import EffectsCore.Translated
public import EffectsCore.Spec
/-!
# Simulation lemmas relating Aeneas-translated `bitmagnet_effects_core` to `Bitmagnet.Effects.Spec`

Defines the abstraction functions from translated Rust types to `Bitmagnet.Effects.*`,
the state refinement relation `Refines`, and exact step specifications for every
function in `bitmagnet-effects-core`.
-/

@[expose] public section

open Aeneas Aeneas.Std Result WP
open Bitmagnet.Effects

namespace bitmagnet_effects_core

/-! ## Abstraction functions -/

def absCapMask (c : CapMask) : AbsCapMask := c.bits.bv

def absSpec (s : EffectSpec) : AbsSpec where
  requiredCap := absCapMask s.required_cap
  permits := s.permits.val
  retryable := s.retryable
  isCleanup := s.is_cleanup

def absBudget (b : EffectBudget) : AbsBudget where
  maxInFlight := b.max_in_flight.val
  maxPermits := b.max_permits.val
  maxTotalDispatched := b.max_total_dispatched.val
  maxRetries := b.max_retries.val

def absStopReason : StopReason → AbsStopReason
  | .ExternalStop => .externalStop
  | .InternalFailure => .internalFailure
  | .BudgetExhausted => .budgetExhausted

def absPhase : Phase → AbsPhase
  | .Running => .running
  | .Draining r => .draining (absStopReason r)
  | .Stopped r => .stopped (absStopReason r)

def absActive (e : ActiveEffect) : AbsActive where
  id := e.id.val
  spec := absSpec e.spec
  attempts := e.attempts.val

def absLedger (l : EffectLedger) : AbsLedger where
  submitted := l.submitted.val
  dispatched := l.dispatched.val
  inFlight := l.in_flight.val
  succeeded := l.succeeded.val
  failed := l.failed.val
  cancelled := l.cancelled.val
  denied := l.denied.val
  uncertain := l.uncertain.val
  retried := l.retried.val
  permitsHeld := l.permits_held.val
  abandoned := l.abandoned.val

def absRefusal : RefusalReason → AbsRefusal
  | .AlreadyStopped => .alreadyStopped
  | .Draining => .draining
  | .MissingCapability => .missingCapability
  | .InvalidPermit => .invalidPermit
  | .BudgetExceeded => .budgetExceeded

def absSubmitDecision : SubmitDecision → AbsSubmitDecision
  | .Dispatch id => .dispatch id.val
  | .Refuse r => .refuse (absRefusal r)

def absOutcome : EffectOutcome → AbsOutcome
  | .Succeeded => .succeeded
  | .TransientFailed => .transientFailed
  | .PermanentFailed => .permanentFailed
  | .Cancelled => .cancelled
  | .Uncertain => .uncertain

def absSettleDecision : SettleDecision → AbsSettleDecision
  | .Completed => .completed
  | .Retry id => .retry id.val
  | .UnknownEffect => .unknownEffect

def absExitVerdict : ExitVerdict → AbsExitVerdict
  | .StillActive => .stillActive
  | .Clean => .clean
  | .Unclean => .unclean

/-- Concrete operation sequence over translated Rust types. -/
inductive Op where
  | attenuateCaps (allowed : CapMask)
  | submit (spec : EffectSpec)
  | settle (id : U64) (outcome : EffectOutcome)
  | beginDrain (reason : StopReason)
  | abortInFlight
  | finish

/-- Concrete observable decision returned by one operation. -/
inductive Decision where
  | attenuated
  | submitted (decision : SubmitDecision)
  | settled (decision : SettleDecision)
  | drained (changed : Bool)
  | aborted (count : U64)
  | finished (verdict : ExitVerdict)

def absOp : Op → AbsOp
  | .attenuateCaps allowed => .attenuateCaps (absCapMask allowed)
  | .submit spec => .submit (absSpec spec)
  | .settle id outcome => .settle id.val (absOutcome outcome)
  | .beginDrain reason => .beginDrain (absStopReason reason)
  | .abortInFlight => .abortInFlight
  | .finish => .finish

def absDecision : Decision → AbsDecision
  | .attenuated => .attenuated
  | .submitted d => .submitted (absSubmitDecision d)
  | .settled d => .settled (absSettleDecision d)
  | .drained b => .drained b
  | .aborted c => .aborted c.val
  | .finished v => .finished (absExitVerdict v)

/-- Execute one concrete operation on the translated Rust `EffectKernel`. -/
def EffectKernel.execOp (k : EffectKernel) : Op → Result (Decision × EffectKernel)
  | .attenuateCaps allowed => do
    let k' ← k.attenuate_caps allowed
    ok (.attenuated, k')
  | .submit spec => do
    let (d, k') ← k.submit spec
    ok (.submitted d, k')
  | .settle id outcome => do
    let (d, k') ← k.settle id outcome
    ok (.settled d, k')
  | .beginDrain reason => do
    let (b, k') ← k.begin_drain reason
    ok (.drained b, k')
  | .abortInFlight => do
    let (c, k') ← k.abort_in_flight
    ok (.aborted c, k')
  | .finish => do
    let (v, k') ← k.finish
    ok (.finished v, k')

/-- Execute a finite operation history on the translated Rust `EffectKernel`. -/
def EffectKernel.execHistory (k : EffectKernel) : List Op → Result (List Decision × EffectKernel)
  | [] => ok ([], k)
  | op :: rest => do
    let (d, k') ← k.execOp op
    let (ds, k'') ← k'.execHistory rest
    ok (d :: ds, k'')

/-! ## Refinement relation -/

/-- State refinement relation tying a concrete translated `EffectKernel` to an abstract `AbsKernel`
satisfying `Spec.Invariant`. -/
structure Refines (k : EffectKernel) (s : AbsKernel) : Prop where
  granted : absCapMask k.granted = s.granted
  budget : absBudget k.budget = s.budget
  phase : absPhase k.phase = s.phase
  nextId : k.next_id.val = s.nextId
  active : k.active.val.map absActive = s.active
  ledger : absLedger k.ledger = s.ledger
  inv : Spec.Invariant s

/-- Machine-word headroom required for exact refinement of a single step without hitting `u64::MAX` / `usize::MAX`. -/
def HasRoom (s : AbsKernel) : Prop :=
  s.ledger.submitted < U64.max ∧
  s.nextId < U64.max ∧
  s.ledger.retried < U64.max ∧
  s.active.length < Usize.max

theorem Refines.active_length {k : EffectKernel} {s : AbsKernel} (h : Refines k s) :
    k.active.val.length = s.active.length := by
  have := congrArg List.length h.active
  simpa using this

theorem Refines.inFlight_val {k : EffectKernel} {s : AbsKernel} (h : Refines k s) :
    k.ledger.in_flight.val = s.ledger.inFlight := by
  have := congrArg AbsLedger.inFlight h.ledger; simpa [absLedger] using this

theorem Refines.submitted_val {k : EffectKernel} {s : AbsKernel} (h : Refines k s) :
    k.ledger.submitted.val = s.ledger.submitted := by
  have := congrArg AbsLedger.submitted h.ledger; simpa [absLedger] using this

theorem Refines.dispatched_val {k : EffectKernel} {s : AbsKernel} (h : Refines k s) :
    k.ledger.dispatched.val = s.ledger.dispatched := by
  have := congrArg AbsLedger.dispatched h.ledger; simpa [absLedger] using this

theorem Refines.succeeded_val {k : EffectKernel} {s : AbsKernel} (h : Refines k s) :
    k.ledger.succeeded.val = s.ledger.succeeded := by
  have := congrArg AbsLedger.succeeded h.ledger; simpa [absLedger] using this

theorem Refines.failed_val {k : EffectKernel} {s : AbsKernel} (h : Refines k s) :
    k.ledger.failed.val = s.ledger.failed := by
  have := congrArg AbsLedger.failed h.ledger; simpa [absLedger] using this

theorem Refines.cancelled_val {k : EffectKernel} {s : AbsKernel} (h : Refines k s) :
    k.ledger.cancelled.val = s.ledger.cancelled := by
  have := congrArg AbsLedger.cancelled h.ledger; simpa [absLedger] using this

theorem Refines.denied_val {k : EffectKernel} {s : AbsKernel} (h : Refines k s) :
    k.ledger.denied.val = s.ledger.denied := by
  have := congrArg AbsLedger.denied h.ledger; simpa [absLedger] using this

theorem Refines.uncertain_val {k : EffectKernel} {s : AbsKernel} (h : Refines k s) :
    k.ledger.uncertain.val = s.ledger.uncertain := by
  have := congrArg AbsLedger.uncertain h.ledger; simpa [absLedger] using this

theorem Refines.retried_val {k : EffectKernel} {s : AbsKernel} (h : Refines k s) :
    k.ledger.retried.val = s.ledger.retried := by
  have := congrArg AbsLedger.retried h.ledger; simpa [absLedger] using this

theorem Refines.permitsHeld_val {k : EffectKernel} {s : AbsKernel} (h : Refines k s) :
    k.ledger.permits_held.val = s.ledger.permitsHeld := by
  have := congrArg AbsLedger.permitsHeld h.ledger; simpa [absLedger] using this

theorem Refines.abandoned_val {k : EffectKernel} {s : AbsKernel} (h : Refines k s) :
    k.ledger.abandoned.val = s.ledger.abandoned := by
  have := congrArg AbsLedger.abandoned h.ledger; simpa [absLedger] using this

theorem Refines.maxInFlight_val {k : EffectKernel} {s : AbsKernel} (h : Refines k s) :
    k.budget.max_in_flight.val = s.budget.maxInFlight := by
  have := congrArg AbsBudget.maxInFlight h.budget; simpa [absBudget] using this

theorem Refines.maxPermits_val {k : EffectKernel} {s : AbsKernel} (h : Refines k s) :
    k.budget.max_permits.val = s.budget.maxPermits := by
  have := congrArg AbsBudget.maxPermits h.budget; simpa [absBudget] using this

theorem Refines.maxTotalDispatched_val {k : EffectKernel} {s : AbsKernel} (h : Refines k s) :
    k.budget.max_total_dispatched.val = s.budget.maxTotalDispatched := by
  have := congrArg AbsBudget.maxTotalDispatched h.budget; simpa [absBudget] using this

theorem Refines.maxRetries_val {k : EffectKernel} {s : AbsKernel} (h : Refines k s) :
    k.budget.max_retries.val = s.budget.maxRetries := by
  have := congrArg AbsBudget.maxRetries h.budget; simpa [absBudget] using this

/-! ## Pure primitive specifications -/

private theorem u64_eq_zero_iff (x : U64) : x = 0#u64 ↔ x.val = 0 :=
  ⟨fun h => by rw [h]; rfl, fun h => UScalar.eq_of_val_eq h⟩

theorem CapMask.contains_spec (self required : CapMask) :
    self.contains required ⦃ b => b = AbsCapMask.containsBool (absCapMask self) (absCapMask required) ⦄ := by
  unfold CapMask.contains
  step as ⟨i, _, hbv⟩
  simp only [AbsCapMask.containsBool, AbsCapMask.Contains, absCapMask]
  congr 1
  exact propext ⟨fun h => by rw [← hbv, h], fun h => UScalar.eq_of_val_eq (congrArg BitVec.toNat (hbv.trans h))⟩

theorem CapMask.attenuate_spec (self allowed : CapMask) :
    self.attenuate allowed ⦃ r => absCapMask r = AbsCapMask.attenuate (absCapMask self) (absCapMask allowed) ⦄ := by
  unfold CapMask.attenuate
  step as ⟨i, _, hbv⟩
  exact hbv

theorem fits_add_spec (current delta limit : U64) :
    fits_add current delta limit ⦃ b => b = decide (current.val ≤ limit.val ∧ current.val + delta.val ≤ limit.val) ⦄ := by
  unfold fits_add
  by_cases hle : current ≤ limit
  · have hle' : current.val ≤ limit.val := by scalar_tac
    simp only [hle, ite_true]
    step as ⟨diff, hdiff⟩
    congr 1
    exact propext ⟨fun h => ⟨hle', by scalar_tac⟩, fun ⟨_, h⟩ => by scalar_tac⟩
  · have hgt : ¬ current.val ≤ limit.val := by scalar_tac
    simp only [hle, ite_false, spec_ok]
    exact (decide_eq_false (fun h => hgt h.1)).symm

theorem is_running_spec (phase : Phase) :
    is_running phase ⦃ b => b = match absPhase phase with | .running => true | _ => false ⦄ := by
  cases phase <;> simp [is_running, absPhase, spec_ok]

theorem verdict_for_spec (reason : StopReason) (ledger : EffectLedger) :
    verdict_for reason ledger ⦃ v => absExitVerdict v = Spec.verdictFor (absStopReason reason) (absLedger ledger) ⦄ := by
  unfold verdict_for Spec.verdictFor
  cases reason with
  | InternalFailure => simp [absStopReason, absExitVerdict, spec_ok]
  | BudgetExhausted => simp [absStopReason, absExitVerdict, spec_ok]
  | ExternalStop =>
    simp only [absStopReason, absLedger]
    by_cases h1 : ledger.in_flight = 0#u64 <;>
    by_cases h2 : ledger.permits_held = 0#u64 <;>
    by_cases h3 : ledger.abandoned = 0#u64 <;>
    by_cases h4 : ledger.uncertain = 0#u64 <;>
    by_cases h5 : ledger.failed = 0#u64
    all_goals
      have h1' := (u64_eq_zero_iff ledger.in_flight)
      have h2' := (u64_eq_zero_iff ledger.permits_held)
      have h3' := (u64_eq_zero_iff ledger.abandoned)
      have h4' := (u64_eq_zero_iff ledger.uncertain)
      have h5' := (u64_eq_zero_iff ledger.failed)
      simp_all [absExitVerdict, spec_ok]

/-! ## Slice search and removal loops -/

private theorem findIdxById_drop_eq {id : Nat} {xs : List AbsActive} {i : Nat}
    (hi : i ≤ xs.length) (hprev : ∀ j (hj : j < i), (xs[j]'(Nat.lt_of_lt_of_le hj hi)).id ≠ id) :
    findIdxById id xs = (findIdxById id (xs.drop i)).map (· + i) := by
  induction xs generalizing i with
  | nil =>
    have : i = 0 := by simpa using hi
    subst this; simp [findIdxById]
  | cons x xs ih =>
    cases i with
    | zero => simp [findIdxById]
    | succ k =>
      have hk : k ≤ xs.length := Nat.le_of_succ_le_succ hi
      have hx : x.id ≠ id := hprev 0 (Nat.zero_lt_succ k)
      have hprev' : ∀ j (hj : j < k), (xs[j]'(Nat.lt_of_lt_of_le hj hk)).id ≠ id := fun j hj =>
        hprev (j + 1) (Nat.succ_lt_succ hj)
      conv_lhs => unfold findIdxById
      simp only [hx, ite_false, List.drop_succ_cons]
      rw [ih hk hprev']
      cases findIdxById id (xs.drop k) with
      | none => rfl
      | some m => simp [Nat.add_assoc]

theorem find_active_index_spec (active : Slice ActiveEffect) (id : U64) :
    find_active_index active id ⦃ r => r.map (·.val) = findIdxById id.val (active.val.map absActive) ⦄ := by
  unfold find_active_index find_active_index_loop
  apply loop.spec_decr_nat (fun i => active.val.length - i.val)
    (fun i => ∃ hle : i.val ≤ active.val.length,
      ∀ j (hj : j < i.val), (active.val[j]'(Nat.lt_of_lt_of_le hj hle)).id.val ≠ id.val)
  · rintro i ⟨hle, hprev⟩
    unfold find_active_index_loop.body
    by_cases hlt : i < Slice.len active
    · have hi : i.val < active.val.length := by scalar_tac
      simp only [hlt, ite_true]
      step as ⟨ae, hae⟩
      by_cases heq : ae.id = id
      · simp only [heq, ite_true, spec_ok, Option.map_some]
        have hdrop := findIdxById_drop_eq (id := id.val) (xs := active.val.map absActive)
          (i := i.val) (by simpa using hle) (fun j hj => by
            simp only [List.getElem_map, absActive]
            exact hprev j hj)
        rw [hdrop]
        have hsplit : (active.val.map absActive).drop i.val =
            absActive ae :: (active.val.map absActive).drop (i.val + 1) := by
          rw [← List.map_drop, List.drop_eq_getElem_cons hi, List.map_cons, List.map_drop, ← hae]
        rw [hsplit, findIdxById]
        simp [absActive, heq]
      · simp only [heq, ite_false]
        step as ⟨i1, hi1⟩
        refine ⟨⟨by scalar_tac, fun j hj => ?_⟩, by scalar_tac⟩
        have hjl : j < i.val + 1 := by omega
        rcases Nat.lt_succ_iff_lt_or_eq.1 hjl with hj' | rfl
        · exact hprev j hj'
        · rw [← hae]
          intro hval
          exact heq (UScalar.eq_of_val_eq hval)
    · have hge : active.val.length ≤ i.val := by scalar_tac
      simp only [hlt, ite_false, spec_ok, Option.map_none]
      have hdrop := findIdxById_drop_eq (id := id.val) (xs := active.val.map absActive)
        (i := i.val) (by simpa using hle) (fun j hj => by
          simp only [List.getElem_map, absActive]
          exact hprev j hj)
      rw [hdrop, List.drop_eq_nil_of_le (by simpa using hge)]
      rfl
  · exact ⟨by scalar_tac, fun _ hj => by scalar_tac⟩

private theorem removeAtIdx_take_append {α : Type} (xs : List α) (idx k : Nat) (hk : k ≤ xs.length) :
    removeAtIdx (xs.take k) idx =
      if k ≤ idx then xs.take k
      else xs.take idx ++ (xs.drop (idx + 1)).take (k - idx - 1) := by
  induction xs generalizing idx k with
  | nil =>
    have : k = 0 := by simpa using hk
    subst this; cases idx <;> simp [removeAtIdx]
  | cons x xs ih =>
    cases k with
    | zero => simp [removeAtIdx]
    | succ k' =>
      cases idx with
      | zero => simp [removeAtIdx]
      | succ idx' =>
        have hk' : k' ≤ xs.length := Nat.le_of_succ_le_succ hk
        simp only [List.take_succ_cons, removeAtIdx, ih idx' k' hk', Nat.succ_le_succ_iff,
          List.drop_succ_cons, Nat.succ_sub_succ_eq_sub]
        split <;> rfl

private theorem removeAtIdx_take_step {α : Type} {xs : List α} {idx k : Nat} (hk : k < xs.length) :
    removeAtIdx (xs.take (k + 1)) idx =
      if k = idx then removeAtIdx (xs.take k) idx
      else removeAtIdx (xs.take k) idx ++ [xs[k]'hk] := by
  rw [removeAtIdx_take_append xs idx (k + 1) (Nat.succ_le_of_lt hk),
      removeAtIdx_take_append xs idx k (Nat.le_of_lt hk)]
  by_cases heq : k = idx
  · subst heq
    simp only [ite_true, Nat.le_refl, show ¬ (k + 1 ≤ k) by omega, ite_false,
      Nat.add_sub_cancel_left, Nat.sub_self, List.take_zero, List.append_nil]
  · simp only [heq, ite_false]
    by_cases hlt : k < idx
    · have h1 : k + 1 ≤ idx := Nat.succ_le_of_lt hlt
      have h2 : k ≤ idx := Nat.le_of_lt hlt
      simp only [h1, h2, ite_true]
      exact List.take_succ_eq_append_getElem hk
    · have hgt : idx < k := by omega
      have h1 : ¬ (k + 1 ≤ idx) := by omega
      have h2 : ¬ (k ≤ idx) := by omega
      simp only [h1, h2, ite_false, List.append_assoc]
      congr 1
      have hlen : k - idx - 1 < (xs.drop (idx + 1)).length := by simp; omega
      have hstep := List.take_succ_eq_append_getElem hlen
      have heq_sub : k + 1 - idx - 1 = (k - idx - 1) + 1 := by omega
      rw [heq_sub, hstep]
      congr 1
      simp only [List.getElem_drop, show idx + 1 + (k - idx - 1) = k by omega]

theorem remove_at_spec (active : Slice ActiveEffect) (remove_index : Usize) :
    remove_at active remove_index ⦃ v => v.val = removeAtIdx active.val remove_index.val ⦄ := by
  unfold remove_at remove_at_loop
  apply loop.spec_decr_nat (fun x => active.val.length - x.2.val)
    (fun x => x.2.val ≤ active.val.length ∧ x.1.val = removeAtIdx (active.val.take x.2.val) remove_index.val)
  · rintro ⟨next, i⟩ ⟨hle, heq⟩
    simp only at hle heq ⊢
    unfold remove_at_loop.body
    by_cases hlt : i < Slice.len active
    · have hi : i.val < active.val.length := by scalar_tac
      simp only [hlt, ite_true]
      have hstep := removeAtIdx_take_step (idx := remove_index.val) hi
      by_cases hne : i = remove_index
      · subst hne
        simp only [bne_self_eq_false, Bool.false_eq_true, ite_false]
        step as ⟨i1, hi1⟩
        refine ⟨by scalar_tac, ?_, by scalar_tac⟩
        rw [hi1, hstep, ite_eq_left rfl, ← heq]
      · have hne_val : i.val ≠ remove_index.val := fun h => hne (UScalar.eq_of_val_eq h)
        simp only [bne_iff_ne, ne_eq, hne, not_false_eq_true, ite_true]
        step as ⟨ae, hae⟩
        have hroom : next.val.length < Usize.max := by
          have hlen_le : (removeAtIdx (active.val.take i.val) remove_index.val).length ≤ i.val := by
            by_cases hri : remove_index.val < (active.val.take i.val).length
            · rw [removeAtIdx_length hri]; simp
            · rw [removeAtIdx_take_append active.val remove_index.val i.val hle,
                ite_eq_left (by simp at hri; omega)]
              simp
          have hactive_max : active.val.length ≤ Usize.max := by scalar_tac
          rw [heq]; omega
        apply spec_bind (alloc.vec.Vec.push_spec next ae (by scalar_tac))
        intro next1 hnext1
        step as ⟨i1, hi1⟩
        refine ⟨by scalar_tac, ?_, by scalar_tac⟩
        rw [hnext1, hi1, hstep, ite_eq_right hne_val, ← heq, ← hae]
    · have hge : active.val.length ≤ i.val := by scalar_tac
      have heq_len : i.val = active.val.length := by omega
      simp only [hlt, ite_false, spec_ok]
      rw [heq, heq_len, List.take_length]
  · exact ⟨by scalar_tac, by simp [alloc.vec.Vec.new, removeAtIdx]⟩

theorem removeAtIdx_map {α β : Type} (f : α → β) (xs : List α) (idx : Nat) :
    (removeAtIdx xs idx).map f = removeAtIdx (xs.map f) idx := by
  induction xs generalizing idx with
  | nil => simp [removeAtIdx]
  | cons x xs ih =>
    cases idx with
    | zero => simp [removeAtIdx]
    | succ k => simp [removeAtIdx, ih]

theorem setAtIdx_map {α β : Type} (f : α → β) (xs : List α) (idx : Nat) (v : α) :
    (setAtIdx xs idx v).map f = setAtIdx (xs.map f) idx (f v) := by
  induction xs generalizing idx with
  | nil => simp [setAtIdx]
  | cons x xs ih =>
    cases idx with
    | zero => simp [setAtIdx]
    | succ k => simp [setAtIdx, ih]

private theorem list_set_eq_setAtIdx {α : Type} (xs : List α) (idx : Nat) (v : α) :
    xs.set idx v = setAtIdx xs idx v := by
  induction xs generalizing idx with
  | nil => simp [setAtIdx]
  | cons x xs ih =>
    cases idx with
    | zero => simp [setAtIdx]
    | succ k => simp [setAtIdx, ih]

/-! ## EffectKernel operation specifications -/

theorem EffectKernel.new_spec (granted : CapMask) (budget : EffectBudget) :
    EffectKernel.new granted budget ⦃ k =>
      Refines k (Spec.init (absCapMask granted) (absBudget budget)) ⦄ := by
  unfold EffectKernel.new EffectLedger.empty
  apply spec_bind ((spec_ok _).2 rfl)
  rintro el rfl
  apply (spec_ok _).2
  exact
    { granted := rfl
      budget := rfl
      phase := rfl
      nextId := rfl
      active := rfl
      ledger := rfl
      inv := Spec.init_invariant (absCapMask granted) (absBudget budget) }

theorem EffectKernel.attenuate_caps_spec {k : EffectKernel} {s : AbsKernel}
    (h : Refines k s) (allowed : CapMask) :
    k.attenuate_caps allowed ⦃ k' =>
      Refines k' (Spec.step s (.attenuateCaps (absCapMask allowed))).2 ⦄ := by
  unfold EffectKernel.attenuate_caps
  apply spec_bind (CapMask.attenuate_spec k.granted allowed)
  intro cm hcm
  apply (spec_ok _).2
  exact
    { granted := by rw [hcm, h.granted]; rfl
      budget := h.budget
      phase := h.phase
      nextId := h.nextId
      active := h.active
      ledger := h.ledger
      inv := Spec.step_preserves_invariant h.inv (.attenuateCaps (absCapMask allowed)) }

private theorem u64_max_val : core.num.U64.MAX.val = U64.max := by
  simp [core.num.U64.MAX, U64.rMax, U64.max, U64.numBits]

theorem EffectKernel.record_refusal_spec {k : EffectKernel} {s : AbsKernel}
    (h : Refines k s) (hsub : s.ledger.submitted < U64.max) :
    k.record_refusal ⦃ k' =>
      absCapMask k'.granted = s.granted ∧
      absBudget k'.budget = s.budget ∧
      absPhase k'.phase = s.phase ∧
      k'.next_id.val = s.nextId ∧
      k'.active.val.map absActive = s.active ∧
      absLedger k'.ledger = { s.ledger with
        submitted := s.ledger.submitted + 1
        denied := s.ledger.denied + 1 } ⦄ := by
  have hmax := u64_max_val
  have hsub_val := h.submitted_val
  have hden_val := h.denied_val
  have hden_le : s.ledger.denied ≤ s.ledger.submitted := by have := h.inv.conservation; omega
  have h1 : k.ledger.submitted < core.num.U64.MAX := by scalar_tac
  have h2 : k.ledger.denied < core.num.U64.MAX := by scalar_tac
  unfold EffectKernel.record_refusal
  simp only [h1, h2, ite_true]
  step as ⟨i, hi⟩
  step as ⟨i1, hi1⟩
  refine ⟨h.granted, h.budget, h.phase, h.nextId, h.active, ?_⟩
  have hl := h.ledger
  cases hl_eq : k.ledger
  rw [hl_eq] at hl hi hi1 hsub_val hden_val
  simp only [absLedger] at hl ⊢
  rw [← hl]
  simp [hi, hi1]

theorem EffectKernel.check_refusal_spec {k : EffectKernel} {s : AbsKernel}
    (h : Refines k s) (spec : EffectSpec)
    (hsub : s.ledger.submitted < U64.max) (hnid : s.nextId < U64.max) :
    k.check_refusal spec ⦃ r => r.map absRefusal = Spec.checkRefusal s (absSpec spec) ⦄ := by
  have hmax := u64_max_val
  have hinf := h.inFlight_val
  have hmaxf := h.maxInFlight_val
  have hph := h.permitsHeld_val
  have hmaxp := h.maxPermits_val
  have hdisp := h.dispatched_val
  have hmaxd := h.maxTotalDispatched_val
  have hsub_val := h.submitted_val
  have hnid_val := h.nextId
  have hple : s.ledger.permitsHeld ≤ s.budget.maxPermits := h.inv.permitsBound
  have hsub_ne : k.ledger.submitted ≠ core.num.U64.MAX := by scalar_tac
  have hnid_ne : k.next_id ≠ core.num.U64.MAX := by scalar_tac
  have hcore :
      (do
        let b ← CapMask.contains k.granted spec.required_cap
        if b then
          if spec.permits = 0#u64 then ok (some RefusalReason.InvalidPermit)
          else if k.ledger.in_flight ≥ k.budget.max_in_flight then ok (some RefusalReason.BudgetExceeded)
          else
            let b1 ← fits_add k.ledger.permits_held spec.permits k.budget.max_permits
            if b1 then
              if k.ledger.dispatched ≥ k.budget.max_total_dispatched then ok (some RefusalReason.BudgetExceeded)
              else if k.ledger.submitted = core.num.U64.MAX then ok (some RefusalReason.BudgetExceeded)
              else if k.next_id = core.num.U64.MAX then ok (some RefusalReason.BudgetExceeded)
              else ok none
            else ok (some RefusalReason.BudgetExceeded)
        else ok (some RefusalReason.MissingCapability))
      ⦃ r => r.map absRefusal =
        if !AbsCapMask.containsBool s.granted (absSpec spec).requiredCap then some .missingCapability
        else if (absSpec spec).permits = 0 then some .invalidPermit
        else if s.ledger.inFlight ≥ s.budget.maxInFlight then some .budgetExceeded
        else if s.ledger.permitsHeld + (absSpec spec).permits > s.budget.maxPermits then some .budgetExceeded
        else if s.ledger.dispatched ≥ s.budget.maxTotalDispatched then some .budgetExceeded
        else none ⦄ := by
    apply spec_bind (CapMask.contains_spec k.granted spec.required_cap)
    intro b hb
    rw [h.granted] at hb
    cases hb_eq : AbsCapMask.containsBool s.granted (absCapMask spec.required_cap)
    · rw [hb_eq] at hb; subst hb
      simp [hb_eq, absSpec, absRefusal, spec_ok]
    · rw [hb_eq] at hb; subst hb
      simp only [ite_true, absSpec, hb_eq, Bool.not_true, Bool.false_eq_true, ite_false]
      by_cases hz : spec.permits = 0#u64
      · simp [hz, absRefusal, spec_ok]
      · have hz' : spec.permits.val ≠ 0 := fun e => hz (UScalar.eq_of_val_eq e)
        simp only [hz, hz', ite_false]
        by_cases hif : k.ledger.in_flight ≥ k.budget.max_in_flight
        · have hif' : s.ledger.inFlight ≥ s.budget.maxInFlight := by scalar_tac
          simp [hif, hif', absRefusal, spec_ok]
        · have hif' : ¬ s.ledger.inFlight ≥ s.budget.maxInFlight := by scalar_tac
          simp only [hif, hif', ite_false]
          apply spec_bind (fits_add_spec k.ledger.permits_held spec.permits k.budget.max_permits)
          intro b1 hb1
          by_cases hfits : s.ledger.permitsHeld + spec.permits.val > s.budget.maxPermits
          · have hb1' : b1 = false := by rw [hb1]; simp [decide_eq_false_iff_not]; omega
            simp [hb1', hfits, absRefusal, spec_ok]
          · have hb1' : b1 = true := by rw [hb1]; simp [decide_eq_true_eq]; omega
            simp only [hb1', hfits, ite_true, ite_false]
            by_cases hd : k.ledger.dispatched ≥ k.budget.max_total_dispatched
            · have hd' : s.ledger.dispatched ≥ s.budget.maxTotalDispatched := by scalar_tac
              simp [hd, hd', absRefusal, spec_ok]
            · have hd' : ¬ s.ledger.dispatched ≥ s.budget.maxTotalDispatched := by scalar_tac
              simp [hd, hd', hsub_ne, hnid_ne, spec_ok]
  unfold EffectKernel.check_refusal Spec.checkRefusal
  cases hp : k.phase with
  | Running =>
    have hsp : s.phase = .running := by rw [← h.phase, hp]; rfl
    rw [hsp]; exact hcore
  | Stopped r =>
    have hsp : s.phase = .stopped (absStopReason r) := by rw [← h.phase, hp]; rfl
    rw [hsp]; simp [absRefusal, spec_ok]
  | Draining r =>
    have hsp : s.phase = .draining (absStopReason r) := by rw [← h.phase, hp]; rfl
    rw [hsp]
    cases hcl : spec.is_cleanup
    · simp [absSpec, hcl, absRefusal, spec_ok]
    · simp only [ite_true, absSpec, hcl, Bool.not_true, Bool.false_eq_true, ite_false]
      exact hcore

theorem EffectKernel.submit_spec {k : EffectKernel} {s : AbsKernel}
    (h : Refines k s) (hroom : HasRoom s) (spec : EffectSpec) :
    k.submit spec ⦃ res =>
      absSubmitDecision res.1 =
        (match (Spec.step s (.submit (absSpec spec))).1 with
        | .submitted d => d
        | _ => .refuse .budgetExceeded) ∧
      Refines res.2 (Spec.step s (.submit (absSpec spec))).2 ⦄ := by
  unfold EffectKernel.submit
  apply spec_bind (EffectKernel.check_refusal_spec h spec hroom.1 hroom.2.1)
  intro o ho
  cases o with
  | some reason =>
    have hspec_cr : Spec.checkRefusal s (absSpec spec) = some (absRefusal reason) := by
      simpa using ho.symm
    apply spec_bind (EffectKernel.record_refusal_spec h hroom.1)
    intro k1 ⟨hg, hb, hp, hnid, hact, hl⟩
    apply (spec_ok _).2
    simp only [Spec.step, hspec_cr, absSubmitDecision]
    exact ⟨trivial, ⟨hg, hb, hp, hnid, hact, hl, by
      have := Spec.step_preserves_invariant h.inv (.submit (absSpec spec))
      simpa [Spec.step, hspec_cr] using this⟩⟩
  | none =>
    have hspec_cr : Spec.checkRefusal s (absSpec spec) = none := by
      simpa using ho.symm
    have ⟨_, _, _, hinf_lt, hperm_le, hdisp_lt⟩ := (Spec.checkRefusal_none_iff s (absSpec spec)).1 hspec_cr
    have hnid_val := h.nextId
    have hsub_val := h.submitted_val
    have hdisp_val := h.dispatched_val
    have hinf_val := h.inFlight_val
    have hph_val := h.permitsHeld_val
    have hmaxf_val := h.maxInFlight_val
    have hmaxp_val := h.maxPermits_val
    have hmaxd_val := h.maxTotalDispatched_val
    have hact_len := h.active_length
    have hsub_room : k.ledger.submitted.val < U64.max := by have := hroom.1; omega
    have hnid_room : k.next_id.val < U64.max := by have := hroom.2.1; omega
    have hact_room : k.active.val.length < Usize.max := by have := hroom.2.2.2; omega
    have hdisp_room : k.ledger.dispatched.val < U64.max := by
      have : k.budget.max_total_dispatched.val ≤ U64.max := by scalar_tac
      omega
    have hinf_room : k.ledger.in_flight.val < U64.max := by
      have : k.budget.max_in_flight.val ≤ U64.max := by scalar_tac
      omega
    have hperm_room : k.ledger.permits_held.val + spec.permits.val ≤ U64.max := by
      have : k.budget.max_permits.val ≤ U64.max := by scalar_tac
      simp [absSpec] at hperm_le; omega
    step as ⟨i, hi⟩
    apply spec_bind (alloc.vec.Vec.push_spec k.active ⟨k.next_id, spec, 0#u32⟩ (by scalar_tac))
    intro v hv
    step as ⟨i1, hi1⟩
    step as ⟨i2, hi2⟩
    step as ⟨i3, hi3⟩
    step as ⟨i4, hi4⟩
    simp only [Spec.step, hspec_cr, absSubmitDecision]
    refine ⟨by rw [hnid_val], ?_⟩
    refine
      { granted := h.granted
        budget := h.budget
        phase := h.phase
        nextId := by rw [hi, hnid_val]
        active := by rw [hv, List.map_append, h.active]; simp [absActive, hnid_val]
        ledger := ?_
        inv := by
          have := Spec.step_preserves_invariant h.inv (.submit (absSpec spec))
          simpa [Spec.step, hspec_cr] using this }
    have hl := h.ledger
    cases hl_eq : k.ledger
    rw [hl_eq] at hl hi1 hi2 hi3 hi4 hsub_val hdisp_val hinf_val hph_val
    simp only [absLedger] at hl ⊢
    rw [← hl]
    simp [absSpec, hi1, hi2, hi3, hi4]

theorem EffectKernel.can_retry_spec {k : EffectKernel} {s : AbsKernel}
    (h : Refines k s) (hret : s.ledger.retried < U64.max) (entry : ActiveEffect) :
    k.can_retry entry ⦃ b => b = Spec.canRetry s (absActive entry) ⦄ := by
  have hmax := u64_max_val
  have hmaxr := h.maxRetries_val
  have hdisp := h.dispatched_val
  have hmaxd := h.maxTotalDispatched_val
  have hret_val := h.retried_val
  have hph := h.permitsHeld_val
  have hmaxp := h.maxPermits_val
  have hret_ne : k.ledger.retried ≠ core.num.U64.MAX := by scalar_tac
  unfold EffectKernel.can_retry Spec.canRetry
  apply spec_bind (is_running_spec k.phase)
  intro br hbr
  rw [h.phase] at hbr
  cases hp : s.phase with
  | draining _ => simp [hp] at hbr; subst hbr; simp [spec_ok]
  | stopped _ => simp [hp] at hbr; subst hbr; simp [spec_ok]
  | running =>
    simp [hp] at hbr; subst hbr
    simp only [ite_true, Bool.true_and]
    cases hretry : entry.spec.retryable
    · simp [absActive, absSpec, hretry, spec_ok]
    · simp only [ite_true, absActive, absSpec, hretry, Bool.true_and]
      by_cases hatt : entry.attempts ≥ k.budget.max_retries
      · have hatt' : ¬ entry.attempts.val < s.budget.maxRetries := by scalar_tac
        simp [hatt, hatt', spec_ok]
      · have hatt' : entry.attempts.val < s.budget.maxRetries := by scalar_tac
        simp only [hatt, hatt', decide_true, Bool.true_and, ite_false]
        apply spec_bind (CapMask.contains_spec k.granted entry.spec.required_cap)
        intro bc hbc
        rw [h.granted] at hbc
        cases hbc_eq : AbsCapMask.containsBool s.granted (absCapMask entry.spec.required_cap)
        · rw [hbc_eq] at hbc; subst hbc; simp [spec_ok]
        · rw [hbc_eq] at hbc; subst hbc
          simp only [ite_true, Bool.true_and]
          by_cases hd : k.ledger.dispatched ≥ k.budget.max_total_dispatched
          · have hd' : ¬ s.ledger.dispatched < s.budget.maxTotalDispatched := by scalar_tac
            simp [hd, hd', spec_ok]
          · have hd' : s.ledger.dispatched < s.budget.maxTotalDispatched := by scalar_tac
            simp only [hd, hd', decide_true, Bool.true_and, ite_false, hret_ne, spec_ok]
            congr 1
            exact propext ⟨fun hle => by scalar_tac, fun hle => by scalar_tac⟩

theorem EffectKernel.release_active_spec {k : EffectKernel} {s : AbsKernel}
    (h : Refines k s) {idx : Usize} (hi : idx.val < k.active.val.length)
    {permits : U64} (hperm_le : permits.val ≤ s.ledger.permitsHeld) :
    k.release_active idx permits ⦃ k' =>
      absCapMask k'.granted = s.granted ∧
      absBudget k'.budget = s.budget ∧
      absPhase k'.phase = s.phase ∧
      k'.next_id.val = s.nextId ∧
      k'.active.val.map absActive = removeAtIdx s.active idx.val ∧
      absLedger k'.ledger = { s.ledger with
        inFlight := s.ledger.inFlight - 1
        permitsHeld := s.ledger.permitsHeld - permits.val } ⦄ := by
  have hinf_val := h.inFlight_val
  have hph_val := h.permitsHeld_val
  have hact_len := h.active_length
  have hinf_pos : 1 ≤ k.ledger.in_flight.val := by have := h.inv.inFlightEq; omega
  have hperm_ge : permits.val ≤ k.ledger.permits_held.val := by omega
  unfold EffectKernel.release_active
  apply spec_bind (remove_at_spec (alloc.vec.Vec.deref k.active) idx)
  intro v hv
  step as ⟨i, hi_sub⟩
  step as ⟨i1, hi1_sub⟩
  refine ⟨h.granted, h.budget, h.phase, h.nextId, ?_, ?_⟩
  · rw [hv, removeAtIdx_map, show (alloc.vec.Vec.deref k.active).val = k.active.val by simp [alloc.vec.Vec.deref], h.active]
  · have hl := h.ledger
    cases hl_eq : k.ledger
    rw [hl_eq] at hl hi_sub hi1_sub hinf_val hph_val
    simp only [absLedger] at hl ⊢
    rw [← hl]
    simp [hi_sub, hi1_sub]

theorem EffectKernel.settle_spec {k : EffectKernel} {s : AbsKernel}
    (h : Refines k s) (hret : s.ledger.retried < U64.max) (id : U64) (outcome : EffectOutcome) :
    k.settle id outcome ⦃ res =>
      absSettleDecision res.1 =
        (match (Spec.step s (.settle id.val (absOutcome outcome))).1 with
        | .settled d => d
        | _ => .unknownEffect) ∧
      Refines res.2 (Spec.step s (.settle id.val (absOutcome outcome))).2 ⦄ := by
  unfold EffectKernel.settle
  apply spec_bind (find_active_index_spec (alloc.vec.Vec.deref k.active) id)
  intro o ho
  have ho' : o.map (·.val) = findIdxById id.val s.active := by
    simpa [alloc.vec.Vec.deref, h.active] using ho
  cases o with
  | none =>
    have hfind : findIdxById id.val s.active = none := by simpa using ho'.symm
    have hstep : Spec.step s (.settle id.val (absOutcome outcome)) = (.settled .unknownEffect, s) := by
      dsimp only [Spec.step]; split
      · rfl
      · rename_i idx' hfind'; rw [hfind] at hfind'; cases hfind'
    rw [hstep]
    exact (spec_ok _).2 ⟨rfl, h⟩
  | some idx =>
    have hfind : findIdxById id.val s.active = some idx.val := by simpa using ho'.symm
    have hi_abs : idx.val < s.active.length := (findIdxById_some hfind).1
    have hi_conc : idx.val < k.active.val.length := by rw [h.active_length]; exact hi_abs
    step as ⟨entry, hentry⟩
    have hentry_abs : absActive entry = s.active[idx.val]'hi_abs := by
      have hget : (k.active.val.map absActive)[idx.val]'(by simpa using hi_conc) = absActive entry := by
        simp [hentry]
      exact (by simpa [h.active] using hget : s.active[idx.val]'hi_abs = absActive entry).symm
    have hperm_le : entry.spec.permits.val ≤ s.ledger.permitsHeld := by
      have hsum := permitSum_removeAtIdx hi_abs
      have hp : entry.spec.permits.val = (s.active[idx.val]'hi_abs).spec.permits := by
        rw [← hentry_abs]; rfl
      rw [h.inv.permitsEq, ← hsum, ← hp]; omega
    have hsub_bound : s.ledger.submitted ≤ U64.max := by
      rw [← h.submitted_val]; scalar_tac
    have hinf_pos : 0 < s.ledger.inFlight := by rw [h.inv.inFlightEq]; omega
    have hcons := h.inv.conservation
    have hab := h.inv.abandonedEq
    cases outcome with
    | Succeeded =>
      apply spec_bind (EffectKernel.release_active_spec h hi_conc hperm_le)
      intro k1 ⟨hg, hb, hp, hnid, hact, hl1⟩
      have hsuc_val : k1.ledger.succeeded.val = s.ledger.succeeded := by
        have := congrArg AbsLedger.succeeded hl1; simpa [absLedger] using this
      have hsuc_room : k1.ledger.succeeded.val < U64.max := by omega
      step as ⟨i, hi_add⟩
      have hstep : Spec.step s (.settle id.val .succeeded) =
          (.settled .completed,
            { s with
              active := removeAtIdx s.active idx.val
              ledger := { s.ledger with
                inFlight := s.ledger.inFlight - 1
                permitsHeld := s.ledger.permitsHeld - (s.active[idx.val]'hi_abs).spec.permits
                succeeded := s.ledger.succeeded + 1 } }) := by
        dsimp only [Spec.step]; split
        · rename_i hn; rw [hfind] at hn; cases hn
        · rename_i idx' hfind'; rw [hfind, Option.some.injEq] at hfind'; subst hfind'; rfl
      rw [absOutcome, hstep]
      refine ⟨rfl, ⟨hg, hb, hp, hnid, hact, ?_, ?_⟩⟩
      · cases hl_eq : k1.ledger
        rw [hl_eq] at hl1 hi_add hsuc_val
        simp only [absLedger] at hl1 ⊢
        have hp_eq : entry.spec.permits.val = (s.active[idx.val]'hi_abs).spec.permits := by
          rw [← hentry_abs]; rfl
        rw [hp_eq] at hl1
        have h1 := congrArg AbsLedger.submitted hl1
        have h2 := congrArg AbsLedger.dispatched hl1
        have h3 := congrArg AbsLedger.inFlight hl1
        have h4 := congrArg AbsLedger.failed hl1
        have h5 := congrArg AbsLedger.cancelled hl1
        have h6 := congrArg AbsLedger.denied hl1
        have h7 := congrArg AbsLedger.uncertain hl1
        have h8 := congrArg AbsLedger.retried hl1
        have h9 := congrArg AbsLedger.permitsHeld hl1
        have h10 := congrArg AbsLedger.abandoned hl1
        simp only at h1 h2 h3 h4 h5 h6 h7 h8 h9 h10
        ext <;> simp [h1, h2, h3, h4, h5, h6, h7, h8, h9, h10, hi_add, hsuc_val]
      · have := Spec.step_preserves_invariant h.inv (.settle id.val .succeeded)
        rwa [hstep] at this
    | PermanentFailed =>
      apply spec_bind (EffectKernel.release_active_spec h hi_conc hperm_le)
      intro k1 ⟨hg, hb, hp, hnid, hact, hl1⟩
      have hfail_val : k1.ledger.failed.val = s.ledger.failed := by
        have := congrArg AbsLedger.failed hl1; simpa [absLedger] using this
      have hfail_room : k1.ledger.failed.val < U64.max := by omega
      step as ⟨i, hi_add⟩
      have hstep : Spec.step s (.settle id.val .permanentFailed) =
          (.settled .completed,
            { s with
              active := removeAtIdx s.active idx.val
              ledger := { s.ledger with
                inFlight := s.ledger.inFlight - 1
                permitsHeld := s.ledger.permitsHeld - (s.active[idx.val]'hi_abs).spec.permits
                failed := s.ledger.failed + 1 } }) := by
        dsimp only [Spec.step]; split
        · rename_i hn; rw [hfind] at hn; cases hn
        · rename_i idx' hfind'; rw [hfind, Option.some.injEq] at hfind'; subst hfind'; rfl
      rw [absOutcome, hstep]
      refine ⟨rfl, ⟨hg, hb, hp, hnid, hact, ?_, ?_⟩⟩
      · cases hl_eq : k1.ledger
        rw [hl_eq] at hl1 hi_add hfail_val
        simp only [absLedger] at hl1 ⊢
        have hp_eq : entry.spec.permits.val = (s.active[idx.val]'hi_abs).spec.permits := by
          rw [← hentry_abs]; rfl
        rw [hp_eq] at hl1
        have h1 := congrArg AbsLedger.submitted hl1
        have h2 := congrArg AbsLedger.dispatched hl1
        have h3 := congrArg AbsLedger.inFlight hl1
        have h4 := congrArg AbsLedger.succeeded hl1
        have h5 := congrArg AbsLedger.cancelled hl1
        have h6 := congrArg AbsLedger.denied hl1
        have h7 := congrArg AbsLedger.uncertain hl1
        have h8 := congrArg AbsLedger.retried hl1
        have h9 := congrArg AbsLedger.permitsHeld hl1
        have h10 := congrArg AbsLedger.abandoned hl1
        simp only at h1 h2 h3 h4 h5 h6 h7 h8 h9 h10
        ext <;> simp [h1, h2, h3, h4, h5, h6, h7, h8, h9, h10, hi_add, hfail_val]
      · have := Spec.step_preserves_invariant h.inv (.settle id.val .permanentFailed)
        rwa [hstep] at this
    | Cancelled =>
      apply spec_bind (EffectKernel.release_active_spec h hi_conc hperm_le)
      intro k1 ⟨hg, hb, hp, hnid, hact, hl1⟩
      have hcan_val : k1.ledger.cancelled.val = s.ledger.cancelled := by
        have := congrArg AbsLedger.cancelled hl1; simpa [absLedger] using this
      have hcan_room : k1.ledger.cancelled.val < U64.max := by omega
      step as ⟨i, hi_add⟩
      have hstep : Spec.step s (.settle id.val .cancelled) =
          (.settled .completed,
            { s with
              active := removeAtIdx s.active idx.val
              ledger := { s.ledger with
                inFlight := s.ledger.inFlight - 1
                permitsHeld := s.ledger.permitsHeld - (s.active[idx.val]'hi_abs).spec.permits
                cancelled := s.ledger.cancelled + 1 } }) := by
        dsimp only [Spec.step]; split
        · rename_i hn; rw [hfind] at hn; cases hn
        · rename_i idx' hfind'; rw [hfind, Option.some.injEq] at hfind'; subst hfind'; rfl
      rw [absOutcome, hstep]
      refine ⟨rfl, ⟨hg, hb, hp, hnid, hact, ?_, ?_⟩⟩
      · cases hl_eq : k1.ledger
        rw [hl_eq] at hl1 hi_add hcan_val
        simp only [absLedger] at hl1 ⊢
        have hp_eq : entry.spec.permits.val = (s.active[idx.val]'hi_abs).spec.permits := by
          rw [← hentry_abs]; rfl
        rw [hp_eq] at hl1
        have h1 := congrArg AbsLedger.submitted hl1
        have h2 := congrArg AbsLedger.dispatched hl1
        have h3 := congrArg AbsLedger.inFlight hl1
        have h4 := congrArg AbsLedger.succeeded hl1
        have h5 := congrArg AbsLedger.failed hl1
        have h6 := congrArg AbsLedger.denied hl1
        have h7 := congrArg AbsLedger.uncertain hl1
        have h8 := congrArg AbsLedger.retried hl1
        have h9 := congrArg AbsLedger.permitsHeld hl1
        have h10 := congrArg AbsLedger.abandoned hl1
        simp only at h1 h2 h3 h4 h5 h6 h7 h8 h9 h10
        ext <;> simp [h1, h2, h3, h4, h5, h6, h7, h8, h9, h10, hi_add, hcan_val]
      · have := Spec.step_preserves_invariant h.inv (.settle id.val .cancelled)
        rwa [hstep] at this
    | Uncertain =>
      apply spec_bind (EffectKernel.release_active_spec h hi_conc hperm_le)
      intro k1 ⟨hg, hb, hp, hnid, hact, hl1⟩
      have hunc_val : k1.ledger.uncertain.val = s.ledger.uncertain := by
        have := congrArg AbsLedger.uncertain hl1; simpa [absLedger] using this
      have hab_val : k1.ledger.abandoned.val = s.ledger.abandoned := by
        have := congrArg AbsLedger.abandoned hl1; simpa [absLedger] using this
      have hunc_room : k1.ledger.uncertain.val < U64.max := by omega
      have hab_room : k1.ledger.abandoned.val < U64.max := by omega
      step as ⟨i, hi_add⟩
      step as ⟨i1, hi1_add⟩
      have hstep : Spec.step s (.settle id.val .uncertain) =
          (.settled .completed,
            { s with
              active := removeAtIdx s.active idx.val
              ledger := { s.ledger with
                inFlight := s.ledger.inFlight - 1
                permitsHeld := s.ledger.permitsHeld - (s.active[idx.val]'hi_abs).spec.permits
                uncertain := s.ledger.uncertain + 1
                abandoned := s.ledger.abandoned + 1 } }) := by
        dsimp only [Spec.step]; split
        · rename_i hn; rw [hfind] at hn; cases hn
        · rename_i idx' hfind'; rw [hfind, Option.some.injEq] at hfind'; subst hfind'; rfl
      rw [absOutcome, hstep]
      refine ⟨rfl, ⟨hg, hb, hp, hnid, hact, ?_, ?_⟩⟩
      · cases hl_eq : k1.ledger
        rw [hl_eq] at hl1 hi_add hi1_add hunc_val hab_val
        simp only [absLedger] at hl1 ⊢
        have hp_eq : entry.spec.permits.val = (s.active[idx.val]'hi_abs).spec.permits := by
          rw [← hentry_abs]; rfl
        rw [hp_eq] at hl1
        have h1 := congrArg AbsLedger.submitted hl1
        have h2 := congrArg AbsLedger.dispatched hl1
        have h3 := congrArg AbsLedger.inFlight hl1
        have h4 := congrArg AbsLedger.succeeded hl1
        have h5 := congrArg AbsLedger.failed hl1
        have h6 := congrArg AbsLedger.cancelled hl1
        have h7 := congrArg AbsLedger.denied hl1
        have h8 := congrArg AbsLedger.retried hl1
        have h9 := congrArg AbsLedger.permitsHeld hl1
        simp only at h1 h2 h3 h4 h5 h6 h7 h8 h9
        ext <;> simp [h1, h2, h3, h4, h5, h6, h7, h8, h9, hi_add, hi1_add, hunc_val, hab_val]
      · have := Spec.step_preserves_invariant h.inv (.settle id.val .uncertain)
        rwa [hstep] at this
    | TransientFailed =>
      apply spec_bind (EffectKernel.can_retry_spec h hret entry)
      intro b hb
      rw [hentry_abs] at hb
      cases hcr : Spec.canRetry s (s.active[idx.val]'hi_abs)
      · rw [hcr] at hb; subst hb
        simp only [Bool.false_eq_true, ite_false]
        apply spec_bind (EffectKernel.release_active_spec h hi_conc hperm_le)
        intro k1 ⟨hg, hb', hp, hnid, hact, hl1⟩
        have hfail_val : k1.ledger.failed.val = s.ledger.failed := by
          have := congrArg AbsLedger.failed hl1; simpa [absLedger] using this
        have hfail_room : k1.ledger.failed.val < U64.max := by omega
        step as ⟨i, hi_add⟩
        have hstep : Spec.step s (.settle id.val .transientFailed) =
            (.settled .completed,
              { s with
                active := removeAtIdx s.active idx.val
                ledger := { s.ledger with
                  inFlight := s.ledger.inFlight - 1
                  permitsHeld := s.ledger.permitsHeld - (s.active[idx.val]'hi_abs).spec.permits
                  failed := s.ledger.failed + 1 } }) := by
          dsimp only [Spec.step]; split
          · rename_i hn; rw [hfind] at hn; cases hn
          · rename_i idx' hfind'; rw [hfind, Option.some.injEq] at hfind'; subst hfind'
            simp [hcr]
        rw [absOutcome, hstep]
        refine ⟨rfl, ⟨hg, hb', hp, hnid, hact, ?_, ?_⟩⟩
        · cases hl_eq : k1.ledger
          rw [hl_eq] at hl1 hi_add hfail_val
          simp only [absLedger] at hl1 ⊢
          have hp_eq : entry.spec.permits.val = (s.active[idx.val]'hi_abs).spec.permits := by
            rw [← hentry_abs]; rfl
          rw [hp_eq] at hl1
          have h1 := congrArg AbsLedger.submitted hl1
          have h2 := congrArg AbsLedger.dispatched hl1
          have h3 := congrArg AbsLedger.inFlight hl1
          have h4 := congrArg AbsLedger.succeeded hl1
          have h5 := congrArg AbsLedger.cancelled hl1
          have h6 := congrArg AbsLedger.denied hl1
          have h7 := congrArg AbsLedger.uncertain hl1
          have h8 := congrArg AbsLedger.retried hl1
          have h9 := congrArg AbsLedger.permitsHeld hl1
          have h10 := congrArg AbsLedger.abandoned hl1
          simp only at h1 h2 h3 h4 h5 h6 h7 h8 h9 h10
          ext <;> simp [h1, h2, h3, h4, h5, h6, h7, h8, h9, h10, hi_add, hfail_val]
        · have := Spec.step_preserves_invariant h.inv (.settle id.val .transientFailed)
          rwa [hstep] at this
      · rw [hcr] at hb; subst hb
        simp only [ite_true]
        have ⟨_, _, hatt_lt, _, hdisp_lt, _⟩ := (Spec.canRetry_true_iff s (s.active[idx.val]'hi_abs)).1 hcr
        have hatt_eq : entry.attempts.val = (s.active[idx.val]'hi_abs).attempts := by
          rw [← hentry_abs]; rfl
        have hmaxr := h.maxRetries_val
        have hdisp_val := h.dispatched_val
        have hmaxd := h.maxTotalDispatched_val
        have hret_val := h.retried_val
        have hatt_room : entry.attempts.val < U32.max := by
          have : k.budget.max_retries.val ≤ U32.max := by scalar_tac
          omega
        have hdisp_room : k.ledger.dispatched.val < U64.max := by
          have : k.budget.max_total_dispatched.val ≤ U64.max := by scalar_tac
          omega
        have hret_room : k.ledger.retried.val < U64.max := by omega
        step as ⟨i, hi_att⟩
        step as ⟨_, idx_back, _, hback⟩
        step as ⟨i1, hi1⟩
        step as ⟨i2, hi2⟩
        have hstep : Spec.step s (.settle id.val .transientFailed) =
            (.settled (.retry id.val),
              { s with
                active := setAtIdx s.active idx.val
                  { (s.active[idx.val]'hi_abs) with attempts := (s.active[idx.val]'hi_abs).attempts + 1 }
                ledger := { s.ledger with
                  dispatched := s.ledger.dispatched + 1
                  retried := s.ledger.retried + 1 } }) := by
          dsimp only [Spec.step]; split
          · rename_i hn; rw [hfind] at hn; cases hn
          · rename_i idx' hfind'; rw [hfind, Option.some.injEq] at hfind'; subst hfind'
            simp [hcr]
        rw [absOutcome, hstep]
        refine ⟨rfl, ⟨h.granted, h.budget, h.phase, h.nextId, ?_, ?_, ?_⟩⟩
        · rw [hback]
          have hv : (k.active.set idx { entry with attempts := i }).val =
              k.active.val.set idx.val { entry with attempts := i } := by
            simp [alloc.vec.Vec.set]
          rw [hv, list_set_eq_setAtIdx, setAtIdx_map, h.active]
          congr 1
          have : absActive { entry with attempts := i } =
              { (s.active[idx.val]'hi_abs) with attempts := (s.active[idx.val]'hi_abs).attempts + 1 } := by
            have := hentry_abs
            cases hae_eq : s.active[idx.val]'hi_abs
            rw [hae_eq] at this
            simp only [absActive] at this ⊢
            have h1 := congrArg AbsActive.id this
            have h2 := congrArg AbsActive.spec this
            have h3 := congrArg AbsActive.attempts this
            simp only at h1 h2 h3
            ext <;> simp [h1, h2, h3, hi_att]
          exact this
        · have hl := h.ledger
          cases hl_eq : k.ledger
          rw [hl_eq] at hl hi1 hi2 hdisp_val hret_val
          simp only [absLedger] at hl ⊢
          rw [← hl]
          simp [hi1, hi2]
        · have := Spec.step_preserves_invariant h.inv (.settle id.val .transientFailed)
          rwa [hstep] at this

theorem EffectKernel.begin_drain_spec {k : EffectKernel} {s : AbsKernel}
    (h : Refines k s) (reason : StopReason) :
    k.begin_drain reason ⦃ res =>
      res.1 = (match (Spec.step s (.beginDrain (absStopReason reason))).1 with
              | .drained b => b
              | _ => false) ∧
      Refines res.2 (Spec.step s (.beginDrain (absStopReason reason))).2 ⦄ := by
  unfold EffectKernel.begin_drain Spec.step
  cases hp : k.phase with
  | Running =>
    have hsp : s.phase = .running := by rw [← h.phase, hp]; rfl
    rw [hsp]
    refine (spec_ok _).2 ⟨rfl, ?_⟩
    refine
      { granted := h.granted
        budget := h.budget
        phase := rfl
        nextId := h.nextId
        active := h.active
        ledger := h.ledger
        inv := by
          have := Spec.step_preserves_invariant h.inv (.beginDrain (absStopReason reason))
          simpa [Spec.step, hsp] using this }
  | Draining r =>
    have hsp : s.phase = .draining (absStopReason r) := by rw [← h.phase, hp]; rfl
    rw [hsp]
    exact (spec_ok _).2 ⟨rfl, h⟩
  | Stopped r =>
    have hsp : s.phase = .stopped (absStopReason r) := by rw [← h.phase, hp]; rfl
    rw [hsp]
    exact (spec_ok _).2 ⟨rfl, h⟩

theorem EffectKernel.abort_in_flight_spec {k : EffectKernel} {s : AbsKernel} (h : Refines k s) :
    k.abort_in_flight ⦃ res =>
      res.1.val = (match (Spec.step s .abortInFlight).1 with
                  | .aborted c => c
                  | _ => 0) ∧
      Refines res.2 (Spec.step s .abortInFlight).2 ⦄ := by
  have hinf_val := h.inFlight_val
  have hunc_val := h.uncertain_val
  have hab_val := h.abandoned_val
  have hsub_val := h.submitted_val
  unfold EffectKernel.abort_in_flight Spec.step
  by_cases hz : k.ledger.in_flight = 0#u64
  · have hz' : s.ledger.inFlight = 0 := by rw [← hinf_val, hz]; rfl
    simp [hz, hz', h, spec_ok]
  · have hz' : s.ledger.inFlight ≠ 0 := fun e => hz (UScalar.eq_of_val_eq (hinf_val.trans e))
    simp only [hz, hz', ite_false]
    have hsub_bound : s.ledger.submitted ≤ U64.max := by rw [← hsub_val]; scalar_tac
    have hcons := h.inv.conservation
    have hab := h.inv.abandonedEq
    have hunc_room : k.ledger.uncertain.val + k.ledger.in_flight.val ≤ U64.max := by omega
    have hab_room : k.ledger.abandoned.val + k.ledger.in_flight.val ≤ U64.max := by omega
    step as ⟨i, hi⟩
    step as ⟨i1, hi1⟩
    refine ⟨hinf_val, ?_⟩
    refine
      { granted := h.granted
        budget := h.budget
        phase := h.phase
        nextId := h.nextId
        active := rfl
        ledger := ?_
        inv := by
          have := Spec.step_preserves_invariant h.inv .abortInFlight
          simpa [Spec.step, hz'] using this }
    have hl := h.ledger
    cases hl_eq : k.ledger
    rw [hl_eq] at hl hi hi1 hinf_val hunc_val hab_val
    simp only [absLedger] at hl ⊢
    rw [← hl]
    simp [hi, hi1]

theorem EffectKernel.finish_spec {k : EffectKernel} {s : AbsKernel} (h : Refines k s) :
    k.finish ⦃ res =>
      absExitVerdict res.1 = (match (Spec.step s .finish).1 with
                             | .finished v => v
                             | _ => .unclean) ∧
      Refines res.2 (Spec.step s .finish).2 ⦄ := by
  have hinf_val := h.inFlight_val
  unfold EffectKernel.finish Spec.step
  by_cases hpos : k.ledger.in_flight > 0#u64
  · have hpos' : s.ledger.inFlight > 0 := by scalar_tac
    simp [hpos, hpos', absExitVerdict, h, spec_ok]
  · have hpos' : ¬ s.ledger.inFlight > 0 := by scalar_tac
    simp only [hpos, hpos', ite_false]
    cases hp : k.phase with
    | Running =>
      have hsp : s.phase = .running := by rw [← h.phase, hp]; rfl
      rw [hsp]
      apply spec_bind ((spec_ok _).2 rfl)
      rintro ⟨sr, reason⟩ hpair
      cases hpair
      apply spec_bind (verdict_for_spec .InternalFailure k.ledger)
      intro ev hev
      refine (spec_ok _).2 ⟨by rw [hev, h.ledger]; rfl, ?_⟩
      exact
        { granted := h.granted
          budget := h.budget
          phase := rfl
          nextId := h.nextId
          active := h.active
          ledger := h.ledger
          inv := by
            have := Spec.step_preserves_invariant h.inv .finish
            simpa [Spec.step, hpos', hsp] using this }
    | Draining r =>
      have hsp : s.phase = .draining (absStopReason r) := by rw [← h.phase, hp]; rfl
      rw [hsp]
      apply spec_bind ((spec_ok _).2 rfl)
      rintro ⟨sr, reason⟩ hpair
      cases hpair
      apply spec_bind (verdict_for_spec r k.ledger)
      intro ev hev
      refine (spec_ok _).2 ⟨by rw [hev, h.ledger], ?_⟩
      exact
        { granted := h.granted
          budget := h.budget
          phase := rfl
          nextId := h.nextId
          active := h.active
          ledger := h.ledger
          inv := by
            have := Spec.step_preserves_invariant h.inv .finish
            simpa [Spec.step, hpos', hsp] using this }
    | Stopped r =>
      have hsp : s.phase = .stopped (absStopReason r) := by rw [← h.phase, hp]; rfl
      rw [hsp]
      apply spec_bind ((spec_ok _).2 rfl)
      rintro ⟨sr, reason⟩ hpair
      cases hpair
      apply spec_bind (verdict_for_spec r k.ledger)
      intro ev hev
      refine (spec_ok _).2 ⟨by rw [hev, h.ledger], ?_⟩
      exact
        { granted := h.granted
          budget := h.budget
          phase := rfl
          nextId := h.nextId
          active := h.active
          ledger := h.ledger
          inv := by
            have := Spec.step_preserves_invariant h.inv .finish
            simpa [Spec.step, hpos', hsp] using this }

theorem EffectKernel.execOp_spec {k : EffectKernel} {s : AbsKernel}
    (h : Refines k s) (hroom : HasRoom s) (op : Op) :
    k.execOp op ⦃ res =>
      absDecision res.1 = (Spec.step s (absOp op)).1 ∧
      Refines res.2 (Spec.step s (absOp op)).2 ⦄ := by
  cases op with
  | attenuateCaps allowed =>
    unfold EffectKernel.execOp
    apply spec_bind (EffectKernel.attenuate_caps_spec h allowed)
    intro k' hk'
    exact (spec_ok _).2 ⟨rfl, hk'⟩
  | submit spec =>
    unfold EffectKernel.execOp
    apply spec_bind (EffectKernel.submit_spec h hroom spec)
    rintro ⟨d, k'⟩ ⟨hd, hk'⟩
    refine (spec_ok _).2 ⟨?_, hk'⟩
    simp only [absDecision, absOp]
    cases hcr : Spec.checkRefusal s (absSpec spec) <;> simpa [Spec.step, hcr] using hd
  | settle id outcome =>
    unfold EffectKernel.execOp
    apply spec_bind (EffectKernel.settle_spec h hroom.2.2.1 id outcome)
    rintro ⟨d, k'⟩ ⟨hd, hk'⟩
    refine (spec_ok _).2 ⟨?_, hk'⟩
    simp only [absDecision, absOp]
    obtain ⟨d', hd'⟩ := Spec.step_settle_is_settled s id.val (absOutcome outcome)
    rw [hd'] at hd ⊢
    exact congrArg AbsDecision.settled hd
  | beginDrain reason =>
    unfold EffectKernel.execOp
    apply spec_bind (EffectKernel.begin_drain_spec h reason)
    rintro ⟨b, k'⟩ ⟨hb, hk'⟩
    refine (spec_ok _).2 ⟨?_, hk'⟩
    simp only [absDecision, absOp]
    cases hp : s.phase <;> simpa [Spec.step, hp] using hb
  | abortInFlight =>
    unfold EffectKernel.execOp
    apply spec_bind (EffectKernel.abort_in_flight_spec h)
    rintro ⟨c, k'⟩ ⟨hc, hk'⟩
    refine (spec_ok _).2 ⟨?_, hk'⟩
    simp only [absDecision, absOp]
    by_cases hz : s.ledger.inFlight = 0 <;> simpa [Spec.step, hz] using hc
  | finish =>
    unfold EffectKernel.execOp
    apply spec_bind (EffectKernel.finish_spec h)
    rintro ⟨v, k'⟩ ⟨hv, hk'⟩
    refine (spec_ok _).2 ⟨?_, hk'⟩
    simp only [absDecision, absOp]
    by_cases hpos : s.ledger.inFlight > 0 <;> simpa [Spec.step, hpos] using hv

theorem EffectKernel.execHistory_spec {k : EffectKernel} {s : AbsKernel}
    (h : Refines k s) (ops : List Op)
    (hsub : s.ledger.submitted + ops.length ≤ U64.max)
    (hnid : s.nextId + ops.length ≤ U64.max)
    (hret : s.ledger.retried + ops.length ≤ U64.max)
    (hact : s.active.length + ops.length ≤ Usize.max) :
    k.execHistory ops ⦃ res =>
      res.1.map absDecision = (Spec.run s (ops.map absOp)).1 ∧
      Refines res.2 (Spec.run s (ops.map absOp)).2 ⦄ := by
  induction ops generalizing k s with
  | nil => exact (spec_ok _).2 ⟨rfl, h⟩
  | cons op rest ih =>
    unfold EffectKernel.execHistory
    have hroom : HasRoom s := ⟨by simp at hsub; omega, by simp at hnid; omega,
      by simp at hret; omega, by simp at hact; omega⟩
    apply spec_bind (EffectKernel.execOp_spec h hroom op)
    rintro ⟨d, k'⟩ ⟨hd, hk'⟩
    have ⟨g1, g2, g3, g4⟩ := Spec.step_growth s (absOp op)
    simp only [List.length_cons] at hsub hnid hret hact
    apply spec_bind (ih hk' (by omega) (by omega) (by omega) (by omega))
    rintro ⟨ds, k''⟩ ⟨hds, hk''⟩
    refine (spec_ok _).2 ⟨?_, hk''⟩
    simp only [List.map_cons, Spec.run, hd, hds]

end bitmagnet_effects_core
