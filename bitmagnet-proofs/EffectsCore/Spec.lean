module
/-!
# Independent abstract specification of the BitMagnet Effects System

Written purely in Lean 4 without importing `EffectsCore.Translated` or Aeneas.
Every counter, permit weight, and identifier is an unbounded natural number (`Nat`),
and capabilities are 32-bit bitmasks (`BitVec 32`) governed by bitwise inclusion
and monotonic attenuation.

`EffectsCore/Refinement.lean` proves that the Aeneas-translated Rust `EffectKernel`
crate forward-simulates `Spec.init`, `Spec.step`, and `Spec.run` with identical
observable decisions and state abstraction on every finite operation history within
machine word capacity.
-/

@[expose] public section

namespace Bitmagnet.Effects

/-- Abstract 32-bit capability mask. -/
abbrev AbsCapMask := BitVec 32

namespace AbsCapMask

/-- `granted` authorizes `required` iff every bit of `required` is set in `granted`. -/
def Contains (granted required : AbsCapMask) : Prop :=
  (granted &&& required) = required

instance (granted required : AbsCapMask) : Decidable (Contains granted required) :=
  inferInstanceAs (Decidable ((granted &&& required) = required))

/-- Decidable boolean check for capability authorization. -/
def containsBool (granted required : AbsCapMask) : Bool :=
  decide (Contains granted required)

/-- Monotonic capability narrowing: `granted & allowed` never grants new bits. -/
def attenuate (granted allowed : AbsCapMask) : AbsCapMask :=
  granted &&& allowed

theorem contains_refl (m : AbsCapMask) : Contains m m := by
  simp [Contains]

theorem contains_trans {a b c : AbsCapMask} (hab : Contains a b) (hbc : Contains b c) :
    Contains a c := by
  unfold Contains at hab hbc ⊢
  calc
    a &&& c = a &&& (b &&& c) := by rw [hbc]
    _ = (a &&& b) &&& c := by rw [BitVec.and_assoc]
    _ = b &&& c := by rw [hab]
    _ = c := hbc

theorem attenuate_contained (granted allowed : AbsCapMask) :
    Contains granted (attenuate granted allowed) := by
  unfold Contains attenuate
  rw [← BitVec.and_assoc, BitVec.and_self]

theorem attenuate_le_allowed (granted allowed : AbsCapMask) :
    Contains allowed (attenuate granted allowed) := by
  unfold Contains attenuate
  calc
    allowed &&& (granted &&& allowed) = (allowed &&& granted) &&& allowed := by
      rw [BitVec.and_assoc]
    _ = (granted &&& allowed) &&& allowed := by rw [BitVec.and_comm allowed granted]
    _ = granted &&& (allowed &&& allowed) := by rw [BitVec.and_assoc]
    _ = granted &&& allowed := by rw [BitVec.and_self]

end AbsCapMask

/-- Abstract descriptor of a submitted effect. -/
structure AbsSpec where
  requiredCap : AbsCapMask
  permits : Nat
  retryable : Bool
  isCleanup : Bool
deriving DecidableEq, Repr

/-- Abstract concurrency, permit, dispatch, and retry limits. -/
structure AbsBudget where
  maxInFlight : Nat
  maxPermits : Nat
  maxTotalDispatched : Nat
  maxRetries : Nat
deriving DecidableEq, Repr

/-- Why the runtime began draining or stopped. -/
inductive AbsStopReason where
  | externalStop
  | internalFailure
  | budgetExhausted
deriving DecidableEq, Repr

/-- Enclosing lifecycle phase of the effects kernel. -/
inductive AbsPhase where
  | running
  | draining (reason : AbsStopReason)
  | stopped (reason : AbsStopReason)
deriving DecidableEq, Repr

/-- One active in-flight effect tracked by the abstract specification. -/
@[ext]
structure AbsActive where
  id : Nat
  spec : AbsSpec
  attempts : Nat
deriving DecidableEq, Repr

/-- Exact conservation ledger over unbounded natural numbers. -/
@[ext]
structure AbsLedger where
  submitted : Nat := 0
  dispatched : Nat := 0
  inFlight : Nat := 0
  succeeded : Nat := 0
  failed : Nat := 0
  cancelled : Nat := 0
  denied : Nat := 0
  uncertain : Nat := 0
  retried : Nat := 0
  permitsHeld : Nat := 0
  abandoned : Nat := 0
deriving DecidableEq, Repr

/-- Why `submit` refused an effect. -/
inductive AbsRefusal where
  | alreadyStopped
  | draining
  | missingCapability
  | invalidPermit
  | budgetExceeded
deriving DecidableEq, Repr

/-- Observable decision returned by `submit`. -/
inductive AbsSubmitDecision where
  | dispatch (id : Nat)
  | refuse (reason : AbsRefusal)
deriving DecidableEq, Repr

/-- Observed outcome of one dispatched attempt. -/
inductive AbsOutcome where
  | succeeded
  | transientFailed
  | permanentFailed
  | cancelled
  | uncertain
deriving DecidableEq, Repr

/-- Observable decision returned by `settle`. -/
inductive AbsSettleDecision where
  | completed
  | retry (id : Nat)
  | unknownEffect
deriving DecidableEq, Repr

/-- Final exit verdict returned by `finish`. -/
inductive AbsExitVerdict where
  | stillActive
  | clean
  | unclean
deriving DecidableEq, Repr

/-- Abstract effects kernel state. -/
structure AbsKernel where
  initialGranted : AbsCapMask
  granted : AbsCapMask
  budget : AbsBudget
  phase : AbsPhase
  nextId : Nat
  active : List AbsActive
  ledger : AbsLedger
deriving DecidableEq, Repr

/-- Abstract kernel operation. -/
inductive AbsOp where
  | attenuateCaps (allowed : AbsCapMask)
  | submit (spec : AbsSpec)
  | settle (id : Nat) (outcome : AbsOutcome)
  | beginDrain (reason : AbsStopReason)
  | abortInFlight
  | finish
deriving DecidableEq, Repr

/-- Observable decision produced by one operation. -/
inductive AbsDecision where
  | attenuated
  | submitted (decision : AbsSubmitDecision)
  | settled (decision : AbsSettleDecision)
  | drained (changed : Bool)
  | aborted (count : Nat)
  | finished (verdict : AbsExitVerdict)
deriving DecidableEq, Repr

/-- Sum of permit weights across active effects. -/
def permitSum : List AbsActive → Nat
  | [] => 0
  | e :: es => e.spec.permits + permitSum es

theorem permitSum_append (xs ys : List AbsActive) :
    permitSum (xs ++ ys) = permitSum xs + permitSum ys := by
  induction xs with
  | nil => simp [permitSum]
  | cons x xs ih => simp [permitSum, ih, Nat.add_assoc]

/-- Index of the first active effect with `id`, if any. -/
def findIdxById (id : Nat) : List AbsActive → Option Nat
  | [] => none
  | e :: es =>
    if e.id = id then some 0
    else (findIdxById id es).map (· + 1)

/-- Remove the element at position `idx` from a list. -/
def removeAtIdx {α : Type} : List α → Nat → List α
  | [], _ => []
  | _ :: xs, 0 => xs
  | x :: xs, n + 1 => x :: removeAtIdx xs n

/-- Replace the element at position `idx` in a list. -/
def setAtIdx {α : Type} : List α → Nat → α → List α
  | [], _, _ => []
  | _ :: xs, 0, v => v :: xs
  | x :: xs, n + 1, v => x :: setAtIdx xs n v

theorem findIdxById_some {id : Nat} {xs : List AbsActive} {idx : Nat}
    (h : findIdxById id xs = some idx) :
    ∃ (hi : idx < xs.length), (xs[idx]'hi).id = id ∧
      ∀ j (hj : j < idx), (xs[j]'(Nat.lt_trans hj hi)).id ≠ id := by
  induction xs generalizing idx with
  | nil => simp [findIdxById] at h
  | cons e es ih =>
    unfold findIdxById at h
    by_cases he : e.id = id
    · simp only [he, ite_true, Option.some.injEq] at h
      subst h
      exact ⟨Nat.zero_lt_succ _, he, fun _ hj => absurd hj (Nat.not_lt_zero _)⟩
    · simp only [he, ite_false, Option.map_eq_some_iff] at h
      obtain ⟨k, hk, rfl⟩ := h
      obtain ⟨hi, hid, hprev⟩ := ih hk
      refine ⟨Nat.succ_lt_succ hi, hid, fun j hj => ?_⟩
      cases j with
      | zero => exact he
      | succ j' => exact hprev j' (Nat.lt_of_succ_lt_succ hj)

theorem findIdxById_none {id : Nat} {xs : List AbsActive}
    (h : findIdxById id xs = none) :
    ∀ e ∈ xs, e.id ≠ id := by
  induction xs with
  | nil => intro _ hm; cases hm
  | cons e es ih =>
    unfold findIdxById at h
    by_cases he : e.id = id
    · simp [he] at h
    · simp only [he, ite_false, Option.map_eq_none_iff] at h
      intro x hx
      rcases List.mem_cons.1 hx with rfl | hx'
      · exact he
      · exact ih h x hx'

theorem removeAtIdx_length {α : Type} {xs : List α} {idx : Nat} (hi : idx < xs.length) :
    (removeAtIdx xs idx).length = xs.length - 1 := by
  induction xs generalizing idx with
  | nil => simp at hi
  | cons x xs ih =>
    cases idx with
    | zero => simp [removeAtIdx]
    | succ k =>
      have hk : k < xs.length := Nat.lt_of_succ_lt_succ hi
      have hpos : 0 < xs.length := Nat.lt_of_le_of_lt (Nat.zero_le k) hk
      simp [removeAtIdx, ih hk]
      omega

theorem removeAtIdx_mem {α : Type} {xs : List α} {idx : Nat} {x : α}
    (hx : x ∈ removeAtIdx xs idx) : x ∈ xs := by
  induction xs generalizing idx with
  | nil => simp [removeAtIdx] at hx
  | cons y ys ih =>
    cases idx with
    | zero => exact List.mem_cons_of_mem y hx
    | succ k =>
      simp only [removeAtIdx, List.mem_cons] at hx
      rcases hx with rfl | hx'
      · exact List.mem_cons_self
      · exact List.mem_cons_of_mem y (ih hx')

theorem permitSum_removeAtIdx {xs : List AbsActive} {idx : Nat} (hi : idx < xs.length) :
    permitSum (removeAtIdx xs idx) + (xs[idx]'hi).spec.permits = permitSum xs := by
  induction xs generalizing idx with
  | nil => simp at hi
  | cons x xs ih =>
    cases idx with
    | zero => simp [removeAtIdx, permitSum, Nat.add_comm]
    | succ k =>
      have hk : k < xs.length := Nat.lt_of_succ_lt_succ hi
      simp only [removeAtIdx, permitSum, List.getElem_cons_succ]
      have := ih hk
      omega

theorem setAtIdx_length {α : Type} (xs : List α) (idx : Nat) (v : α) :
    (setAtIdx xs idx v).length = xs.length := by
  induction xs generalizing idx with
  | nil => simp [setAtIdx]
  | cons x xs ih =>
    cases idx with
    | zero => simp [setAtIdx]
    | succ k => simp [setAtIdx, ih]

theorem setAtIdx_mem {α : Type} {xs : List α} {idx : Nat} {v x : α}
    (hx : x ∈ setAtIdx xs idx v) : x = v ∨ x ∈ xs := by
  induction xs generalizing idx with
  | nil => simp [setAtIdx] at hx
  | cons y ys ih =>
    cases idx with
    | zero =>
      simp only [setAtIdx, List.mem_cons] at hx
      rcases hx with rfl | hx'
      · exact .inl rfl
      · exact .inr (List.mem_cons_of_mem y hx')
    | succ k =>
      simp only [setAtIdx, List.mem_cons] at hx
      rcases hx with rfl | hx'
      · exact .inr List.mem_cons_self
      · rcases ih hx' with rfl | hm
        · exact .inl rfl
        · exact .inr (List.mem_cons_of_mem y hm)

theorem permitSum_setAtIdx_same_permits {xs : List AbsActive} {idx : Nat} {v : AbsActive}
    (hi : idx < xs.length) (hp : v.spec.permits = (xs[idx]'hi).spec.permits) :
    permitSum (setAtIdx xs idx v) = permitSum xs := by
  induction xs generalizing idx with
  | nil => simp at hi
  | cons x xs ih =>
    cases idx with
    | zero => simp [setAtIdx, permitSum, hp]
    | succ k =>
      have hk : k < xs.length := Nat.lt_of_succ_lt_succ hi
      simp only [setAtIdx, permitSum]
      rw [ih hk hp]

namespace Spec

/-- Initial abstract kernel state for granted capabilities and budget bounds. -/
def init (granted : AbsCapMask) (budget : AbsBudget) : AbsKernel where
  initialGranted := granted
  granted := granted
  budget := budget
  phase := .running
  nextId := 1
  active := []
  ledger := {}

/-- Whether `submit` must refuse `spec` in state `s`, and for which reason. -/
def checkRefusal (s : AbsKernel) (spec : AbsSpec) : Option AbsRefusal :=
  match s.phase with
  | .stopped _ => some .alreadyStopped
  | .draining _ =>
    if !spec.isCleanup then some .draining
    else if !AbsCapMask.containsBool s.granted spec.requiredCap then some .missingCapability
    else if spec.permits = 0 then some .invalidPermit
    else if s.ledger.inFlight ≥ s.budget.maxInFlight then some .budgetExceeded
    else if s.ledger.permitsHeld + spec.permits > s.budget.maxPermits then some .budgetExceeded
    else if s.ledger.dispatched ≥ s.budget.maxTotalDispatched then some .budgetExceeded
    else none
  | .running =>
    if !AbsCapMask.containsBool s.granted spec.requiredCap then some .missingCapability
    else if spec.permits = 0 then some .invalidPermit
    else if s.ledger.inFlight ≥ s.budget.maxInFlight then some .budgetExceeded
    else if s.ledger.permitsHeld + spec.permits > s.budget.maxPermits then some .budgetExceeded
    else if s.ledger.dispatched ≥ s.budget.maxTotalDispatched then some .budgetExceeded
    else none

/-- Whether an active entry may be retried on `transientFailed`. -/
def canRetry (s : AbsKernel) (entry : AbsActive) : Bool :=
  (match s.phase with | .running => true | _ => false) &&
  entry.spec.retryable &&
  decide (entry.attempts < s.budget.maxRetries) &&
  AbsCapMask.containsBool s.granted entry.spec.requiredCap &&
  decide (s.ledger.dispatched < s.budget.maxTotalDispatched) &&
  decide (s.ledger.permitsHeld ≤ s.budget.maxPermits)

/-- Exit verdict for a stop reason and final ledger. -/
def verdictFor (reason : AbsStopReason) (ledger : AbsLedger) : AbsExitVerdict :=
  if reason = .externalStop &&
     ledger.inFlight = 0 &&
     ledger.permitsHeld = 0 &&
     ledger.abandoned = 0 &&
     ledger.uncertain = 0 &&
     ledger.failed = 0
  then .clean
  else .unclean

/-- Single-step abstract transition function. -/
def step (s : AbsKernel) : AbsOp → AbsDecision × AbsKernel
  | .attenuateCaps allowed =>
    (.attenuated, { s with granted := AbsCapMask.attenuate s.granted allowed })
  | .submit spec =>
    match checkRefusal s spec with
    | some reason =>
      (.submitted (.refuse reason),
        { s with ledger := { s.ledger with
            submitted := s.ledger.submitted + 1
            denied := s.ledger.denied + 1 } })
    | none =>
      let id := s.nextId
      (.submitted (.dispatch id),
        { s with
          nextId := s.nextId + 1
          active := s.active ++ [{ id, spec, attempts := 0 }]
          ledger := { s.ledger with
            submitted := s.ledger.submitted + 1
            dispatched := s.ledger.dispatched + 1
            inFlight := s.ledger.inFlight + 1
            permitsHeld := s.ledger.permitsHeld + spec.permits } })
  | .settle id outcome =>
    match hfind : findIdxById id s.active with
    | none => (.settled .unknownEffect, s)
    | some idx =>
      have hi : idx < s.active.length := (findIdxById_some hfind).1
      let entry := s.active[idx]'hi
      match outcome with
      | .transientFailed =>
        if canRetry s entry then
          let updated : AbsActive := { entry with attempts := entry.attempts + 1 }
          (.settled (.retry id),
            { s with
              active := setAtIdx s.active idx updated
              ledger := { s.ledger with
                dispatched := s.ledger.dispatched + 1
                retried := s.ledger.retried + 1 } })
        else
          (.settled .completed,
            { s with
              active := removeAtIdx s.active idx
              ledger := { s.ledger with
                inFlight := s.ledger.inFlight - 1
                permitsHeld := s.ledger.permitsHeld - entry.spec.permits
                failed := s.ledger.failed + 1 } })
      | .succeeded =>
        (.settled .completed,
          { s with
            active := removeAtIdx s.active idx
            ledger := { s.ledger with
              inFlight := s.ledger.inFlight - 1
              permitsHeld := s.ledger.permitsHeld - entry.spec.permits
              succeeded := s.ledger.succeeded + 1 } })
      | .permanentFailed =>
        (.settled .completed,
          { s with
            active := removeAtIdx s.active idx
            ledger := { s.ledger with
              inFlight := s.ledger.inFlight - 1
              permitsHeld := s.ledger.permitsHeld - entry.spec.permits
              failed := s.ledger.failed + 1 } })
      | .cancelled =>
        (.settled .completed,
          { s with
            active := removeAtIdx s.active idx
            ledger := { s.ledger with
              inFlight := s.ledger.inFlight - 1
              permitsHeld := s.ledger.permitsHeld - entry.spec.permits
              cancelled := s.ledger.cancelled + 1 } })
      | .uncertain =>
        (.settled .completed,
          { s with
            active := removeAtIdx s.active idx
            ledger := { s.ledger with
              inFlight := s.ledger.inFlight - 1
              permitsHeld := s.ledger.permitsHeld - entry.spec.permits
              uncertain := s.ledger.uncertain + 1
              abandoned := s.ledger.abandoned + 1 } })
  | .beginDrain reason =>
    match s.phase with
    | .running => (.drained true, { s with phase := .draining reason })
    | .draining _ | .stopped _ => (.drained false, s)
  | .abortInFlight =>
    if s.ledger.inFlight = 0 then
      (.aborted 0, s)
    else
      let count := s.ledger.inFlight
      (.aborted count,
        { s with
          active := []
          ledger := { s.ledger with
            inFlight := 0
            permitsHeld := 0
            uncertain := s.ledger.uncertain + count
            abandoned := s.ledger.abandoned + count } })
  | .finish =>
    if s.ledger.inFlight > 0 then
      (.finished .stillActive, s)
    else
      let reason :=
        match s.phase with
        | .running => AbsStopReason.internalFailure
        | .draining r => r
        | .stopped r => r
      (.finished (verdictFor reason s.ledger), { s with phase := .stopped reason })

/-- Execute a finite operation history in the abstract specification. -/
def run (s : AbsKernel) : List AbsOp → List AbsDecision × AbsKernel
  | [] => ([], s)
  | op :: rest =>
    let (d, s') := step s op
    let (ds, s'') := run s' rest
    (d :: ds, s'')

/-- Complete abstract safety invariant of `AbsKernel`. -/
structure Invariant (s : AbsKernel) : Prop where
  conservation :
    s.ledger.submitted =
      s.ledger.inFlight + s.ledger.succeeded + s.ledger.failed +
      s.ledger.cancelled + s.ledger.denied + s.ledger.uncertain
  capsMonotone : AbsCapMask.Contains s.initialGranted s.granted
  inFlightEq : s.ledger.inFlight = s.active.length
  inFlightBound : s.ledger.inFlight ≤ s.budget.maxInFlight
  permitsEq : s.ledger.permitsHeld = permitSum s.active
  permitsBound : s.ledger.permitsHeld ≤ s.budget.maxPermits
  dispatchedBound : s.ledger.dispatched ≤ s.budget.maxTotalDispatched
  abandonedEq : s.ledger.abandoned = s.ledger.uncertain
  activeValid : ∀ e ∈ s.active, 0 < e.spec.permits ∧ e.attempts ≤ s.budget.maxRetries ∧ e.id < s.nextId
  stoppedEmpty : ∀ r, s.phase = .stopped r → s.active = [] ∧ s.ledger.inFlight = 0 ∧ s.ledger.permitsHeld = 0
  nextIdPos : 1 ≤ s.nextId

theorem init_invariant (granted : AbsCapMask) (budget : AbsBudget) :
    Invariant (init granted budget) where
  conservation := rfl
  capsMonotone := AbsCapMask.contains_refl granted
  inFlightEq := rfl
  inFlightBound := Nat.zero_le _
  permitsEq := rfl
  permitsBound := Nat.zero_le _
  dispatchedBound := Nat.zero_le _
  abandonedEq := rfl
  activeValid := fun _ hm => by cases hm
  stoppedEmpty := fun _ h => by cases h
  nextIdPos := Nat.le_refl 1

theorem checkRefusal_none_iff (s : AbsKernel) (spec : AbsSpec) :
    checkRefusal s spec = none ↔
      (s.phase = .running ∨ (∃ r, s.phase = .draining r ∧ spec.isCleanup = true)) ∧
      AbsCapMask.Contains s.granted spec.requiredCap ∧
      0 < spec.permits ∧
      s.ledger.inFlight < s.budget.maxInFlight ∧
      s.ledger.permitsHeld + spec.permits ≤ s.budget.maxPermits ∧
      s.ledger.dispatched < s.budget.maxTotalDispatched := by
  unfold checkRefusal
  cases hp : s.phase with
  | stopped r => simp
  | running =>
    by_cases hc : AbsCapMask.Contains s.granted spec.requiredCap <;>
    by_cases hz : spec.permits = 0 <;>
    by_cases hf : s.ledger.inFlight ≥ s.budget.maxInFlight <;>
    by_cases hm : s.ledger.permitsHeld + spec.permits > s.budget.maxPermits <;>
    by_cases hd : s.ledger.dispatched ≥ s.budget.maxTotalDispatched <;>
    simp [AbsCapMask.containsBool, hc, hz, hf, hm, hd] <;> omega
  | draining r =>
    cases hcl : spec.isCleanup
    · simp
    · by_cases hc : AbsCapMask.Contains s.granted spec.requiredCap <;>
      by_cases hz : spec.permits = 0 <;>
      by_cases hf : s.ledger.inFlight ≥ s.budget.maxInFlight <;>
      by_cases hm : s.ledger.permitsHeld + spec.permits > s.budget.maxPermits <;>
      by_cases hd : s.ledger.dispatched ≥ s.budget.maxTotalDispatched <;>
      simp [AbsCapMask.containsBool, hc, hz, hf, hm, hd] <;> omega

theorem canRetry_true_iff (s : AbsKernel) (entry : AbsActive) :
    canRetry s entry = true ↔
      s.phase = .running ∧
      entry.spec.retryable = true ∧
      entry.attempts < s.budget.maxRetries ∧
      AbsCapMask.Contains s.granted entry.spec.requiredCap ∧
      s.ledger.dispatched < s.budget.maxTotalDispatched ∧
      s.ledger.permitsHeld ≤ s.budget.maxPermits := by
  unfold canRetry
  cases hp : s.phase <;> simp [AbsCapMask.containsBool, and_assoc]

theorem verdictFor_clean_iff (reason : AbsStopReason) (ledger : AbsLedger) :
    verdictFor reason ledger = .clean ↔
      reason = .externalStop ∧
      ledger.inFlight = 0 ∧
      ledger.permitsHeld = 0 ∧
      ledger.abandoned = 0 ∧
      ledger.uncertain = 0 ∧
      ledger.failed = 0 := by
  unfold verdictFor
  simp [and_assoc]

theorem step_preserves_invariant {s : AbsKernel} (h : Invariant s) (op : AbsOp) :
    Invariant (step s op).2 := by
  cases op with
  | attenuateCaps allowed =>
    exact { h with
      capsMonotone := AbsCapMask.contains_trans h.capsMonotone (AbsCapMask.attenuate_contained s.granted allowed) }
  | submit spec =>
    dsimp only [step]
    cases hcr : checkRefusal s spec with
    | some reason =>
      refine { h with
        conservation := by have := h.conservation; dsimp only; omega }
    | none =>
      have ⟨hph, _, hperm, hinf, hmaxp, hdisp⟩ := (checkRefusal_none_iff s spec).1 hcr
      refine
        { conservation := by have := h.conservation; dsimp only; omega
          capsMonotone := h.capsMonotone
          inFlightEq := by dsimp only; simp [h.inFlightEq]
          inFlightBound := by dsimp only; omega
          permitsEq := by dsimp only; simp [permitSum_append, permitSum, h.permitsEq]
          permitsBound := by dsimp only; exact hmaxp
          dispatchedBound := by dsimp only; omega
          abandonedEq := h.abandonedEq
          activeValid := fun e he => by
            dsimp only at he
            simp only [List.mem_append, List.mem_singleton] at he
            rcases he with he | rfl
            · have ⟨hp, ha, hid⟩ := h.activeValid e he
              exact ⟨hp, ha, by dsimp only; omega⟩
            · exact ⟨hperm, Nat.zero_le _, by dsimp only; omega⟩
          stoppedEmpty := fun r hr => by
            dsimp only at hr
            rcases hph with hrun | ⟨r', hdr, _⟩
            · rw [hrun] at hr; cases hr
            · rw [hdr] at hr; cases hr
          nextIdPos := by have := h.nextIdPos; dsimp only; omega }
  | settle id outcome =>
    dsimp only [step]
    split
    · exact h
    · rename_i idx hfind
      have hi : idx < s.active.length := (findIdxById_some hfind).1
      let entry := s.active[idx]'hi
      have hmem : entry ∈ s.active := List.getElem_mem hi
      have hpsum := permitSum_removeAtIdx hi
      have hlen := removeAtIdx_length hi
      have hinf_pos : 0 < s.ledger.inFlight := by rw [h.inFlightEq]; omega
      have hperm_ge : entry.spec.permits ≤ s.ledger.permitsHeld := by
        dsimp only [entry]; rw [h.permitsEq, ← hpsum]; omega
      cases outcome with
      | transientFailed =>
        dsimp only
        split
        · rename_i hr
          have ⟨hrun, _, hatt, _, hdisp, _⟩ := (canRetry_true_iff s (s.active[idx]'hi)).1 hr
          refine
            { conservation := by have := h.conservation; dsimp only; omega
              capsMonotone := h.capsMonotone
              inFlightEq := by dsimp only; simp [setAtIdx_length, h.inFlightEq]
              inFlightBound := h.inFlightBound
              permitsEq := by rw [h.permitsEq]; exact (permitSum_setAtIdx_same_permits hi (by rfl)).symm
              permitsBound := h.permitsBound
              dispatchedBound := by dsimp only; omega
              abandonedEq := h.abandonedEq
              activeValid := fun e he => by
                dsimp only at he
                rcases setAtIdx_mem he with rfl | hm
                · have ⟨hp, _, hid⟩ := h.activeValid (s.active[idx]'hi) hmem
                  exact ⟨hp, by dsimp only; omega, hid⟩
                · exact h.activeValid e hm
              stoppedEmpty := fun r hst => by dsimp only at hst; rw [hrun] at hst; cases hst
              nextIdPos := h.nextIdPos }
        · refine
            { conservation := by have := h.conservation; dsimp only; omega
              capsMonotone := h.capsMonotone
              inFlightEq := by dsimp only; rw [hlen, h.inFlightEq]
              inFlightBound := by have := h.inFlightBound; dsimp only; omega
              permitsEq := by dsimp only; rw [h.permitsEq, ← hpsum]; omega
              permitsBound := by have := h.permitsBound; dsimp only; omega
              dispatchedBound := h.dispatchedBound
              abandonedEq := h.abandonedEq
              activeValid := fun e he => h.activeValid e (removeAtIdx_mem he)
              stoppedEmpty := fun r hst => by
                have ⟨hemp, _, _⟩ := h.stoppedEmpty r hst
                rw [hemp] at hi; simp at hi
              nextIdPos := h.nextIdPos }
      | succeeded =>
        refine
          { conservation := by have := h.conservation; dsimp only; omega
            capsMonotone := h.capsMonotone
            inFlightEq := by dsimp only; rw [hlen, h.inFlightEq]
            inFlightBound := by have := h.inFlightBound; dsimp only; omega
            permitsEq := by dsimp only; rw [h.permitsEq, ← hpsum]; omega
            permitsBound := by have := h.permitsBound; dsimp only; omega
            dispatchedBound := h.dispatchedBound
            abandonedEq := h.abandonedEq
            activeValid := fun e he => h.activeValid e (removeAtIdx_mem he)
            stoppedEmpty := fun r hst => by
              have ⟨hemp, _, _⟩ := h.stoppedEmpty r hst
              rw [hemp] at hi; simp at hi
            nextIdPos := h.nextIdPos }
      | permanentFailed =>
        refine
          { conservation := by have := h.conservation; dsimp only; omega
            capsMonotone := h.capsMonotone
            inFlightEq := by dsimp only; rw [hlen, h.inFlightEq]
            inFlightBound := by have := h.inFlightBound; dsimp only; omega
            permitsEq := by dsimp only; rw [h.permitsEq, ← hpsum]; omega
            permitsBound := by have := h.permitsBound; dsimp only; omega
            dispatchedBound := h.dispatchedBound
            abandonedEq := h.abandonedEq
            activeValid := fun e he => h.activeValid e (removeAtIdx_mem he)
            stoppedEmpty := fun r hst => by
              have ⟨hemp, _, _⟩ := h.stoppedEmpty r hst
              rw [hemp] at hi; simp at hi
            nextIdPos := h.nextIdPos }
      | cancelled =>
        refine
          { conservation := by have := h.conservation; dsimp only; omega
            capsMonotone := h.capsMonotone
            inFlightEq := by dsimp only; rw [hlen, h.inFlightEq]
            inFlightBound := by have := h.inFlightBound; dsimp only; omega
            permitsEq := by dsimp only; rw [h.permitsEq, ← hpsum]; omega
            permitsBound := by have := h.permitsBound; dsimp only; omega
            dispatchedBound := h.dispatchedBound
            abandonedEq := h.abandonedEq
            activeValid := fun e he => h.activeValid e (removeAtIdx_mem he)
            stoppedEmpty := fun r hst => by
              have ⟨hemp, _, _⟩ := h.stoppedEmpty r hst
              rw [hemp] at hi; simp at hi
            nextIdPos := h.nextIdPos }
      | uncertain =>
        refine
          { conservation := by have := h.conservation; dsimp only; omega
            capsMonotone := h.capsMonotone
            inFlightEq := by dsimp only; rw [hlen, h.inFlightEq]
            inFlightBound := by have := h.inFlightBound; dsimp only; omega
            permitsEq := by dsimp only; rw [h.permitsEq, ← hpsum]; omega
            permitsBound := by have := h.permitsBound; dsimp only; omega
            dispatchedBound := h.dispatchedBound
            abandonedEq := by have := h.abandonedEq; dsimp only; omega
            activeValid := fun e he => h.activeValid e (removeAtIdx_mem he)
            stoppedEmpty := fun r hst => by
              have ⟨hemp, _, _⟩ := h.stoppedEmpty r hst
              rw [hemp] at hi; simp at hi
            nextIdPos := h.nextIdPos }
  | beginDrain reason =>
    dsimp only [step]
    cases hp : s.phase with
    | running =>
      exact { h with stoppedEmpty := fun _ hr => by cases hr }
    | draining _ => exact h
    | stopped _ => exact h
  | abortInFlight =>
    dsimp only [step]
    by_cases hz : s.ledger.inFlight = 0
    · simp only [hz, ite_true]; exact h
    · simp only [hz, ite_false]
      refine
        { conservation := by have := h.conservation; dsimp only; omega
          capsMonotone := h.capsMonotone
          inFlightEq := rfl
          inFlightBound := Nat.zero_le _
          permitsEq := rfl
          permitsBound := Nat.zero_le _
          dispatchedBound := h.dispatchedBound
          abandonedEq := by have := h.abandonedEq; dsimp only; omega
          activeValid := fun _ hm => by cases hm
          stoppedEmpty := fun _ _ => ⟨rfl, rfl, rfl⟩
          nextIdPos := h.nextIdPos }
  | finish =>
    dsimp only [step]
    by_cases hpos : s.ledger.inFlight > 0
    · simp only [hpos, ite_true]; exact h
    · simp only [hpos, ite_false]
      have hzero : s.ledger.inFlight = 0 := by omega
      have hemp : s.active = [] := List.length_eq_zero_iff.1 (by rw [← h.inFlightEq, hzero])
      have hperm0 : s.ledger.permitsHeld = 0 := by rw [h.permitsEq, hemp]; rfl
      refine { h with stoppedEmpty := fun _ _ => ⟨hemp, hzero, hperm0⟩ }

theorem run_preserves_invariant {s : AbsKernel} (h : Invariant s) (ops : List AbsOp) :
    Invariant (run s ops).2 := by
  induction ops generalizing s with
  | nil => exact h
  | cons op rest ih => exact ih (step_preserves_invariant h op)

/-- Growth bounds on counters over a single step, used to establish machine-word fit on finite histories. -/
theorem step_growth (s : AbsKernel) (op : AbsOp) :
    let s' := (step s op).2
    s'.ledger.submitted ≤ s.ledger.submitted + 1 ∧
    s'.nextId ≤ s.nextId + 1 ∧
    s'.ledger.retried ≤ s.ledger.retried + 1 ∧
    s'.active.length ≤ s.active.length + 1 := by
  cases op with
  | attenuateCaps allowed => simp [step]
  | submit spec =>
    dsimp only [step]
    cases checkRefusal s spec <;> simp
  | settle id outcome =>
    dsimp only [step]
    split
    · simp
    · rename_i idx hfind
      have hi : idx < s.active.length := (findIdxById_some hfind).1
      have hlen := removeAtIdx_length hi
      cases outcome with
      | transientFailed =>
        dsimp only
        by_cases hr : canRetry s (s.active[idx]'hi) = true
        · simp [hr, setAtIdx_length]
        · simp [hr, hlen]; omega
      | succeeded => simp [hlen]; omega
      | permanentFailed => simp [hlen]; omega
      | cancelled => simp [hlen]; omega
      | uncertain => simp [hlen]; omega
  | beginDrain reason =>
    dsimp only [step]
    cases s.phase <;> simp
  | abortInFlight =>
    dsimp only [step]
    by_cases hz : s.ledger.inFlight = 0 <;> simp [hz]
  | finish =>
    dsimp only [step]
    by_cases hpos : s.ledger.inFlight > 0 <;> simp [hpos]

theorem step_settle_is_settled (s : AbsKernel) (id : Nat) (outcome : AbsOutcome) :
    ∃ d, (step s (.settle id outcome)).1 = .settled d := by
  dsimp only [step]
  split
  · exact ⟨_, rfl⟩
  · cases outcome with
    | transientFailed => dsimp only; split <;> exact ⟨_, rfl⟩
    | succeeded => exact ⟨_, rfl⟩
    | permanentFailed => exact ⟨_, rfl⟩
    | cancelled => exact ⟨_, rfl⟩
    | uncertain => exact ⟨_, rfl⟩

theorem step_settle_none {s : AbsKernel} {id : Nat} (outcome : AbsOutcome)
    (h : findIdxById id s.active = none) :
    step s (.settle id outcome) = (.settled .unknownEffect, s) := by
  dsimp only [step]; split
  · rfl
  · rename_i idx h'; rw [h] at h'; cases h'

theorem step_settle_some_transient {s : AbsKernel} {id idx : Nat}
    (h : findIdxById id s.active = some idx) :
    have hi : idx < s.active.length := (findIdxById_some h).1
    let entry := s.active[idx]'hi
    step s (.settle id .transientFailed) =
      if canRetry s entry then
        (.settled (.retry id),
          { s with
            active := setAtIdx s.active idx { entry with attempts := entry.attempts + 1 }
            ledger := { s.ledger with
              dispatched := s.ledger.dispatched + 1
              retried := s.ledger.retried + 1 } })
      else
        (.settled .completed,
          { s with
            active := removeAtIdx s.active idx
            ledger := { s.ledger with
              inFlight := s.ledger.inFlight - 1
              permitsHeld := s.ledger.permitsHeld - entry.spec.permits
              failed := s.ledger.failed + 1 } }) := by
  dsimp only [step]; split
  · rename_i h'; rw [h] at h'; cases h'
  · rename_i idx' h'; rw [h, Option.some.injEq] at h'; subst h'; rfl

theorem step_settle_some_uncertain {s : AbsKernel} {id idx : Nat}
    (h : findIdxById id s.active = some idx) :
    have hi : idx < s.active.length := (findIdxById_some h).1
    let entry := s.active[idx]'hi
    step s (.settle id .uncertain) =
      (.settled .completed,
        { s with
          active := removeAtIdx s.active idx
          ledger := { s.ledger with
            inFlight := s.ledger.inFlight - 1
            permitsHeld := s.ledger.permitsHeld - entry.spec.permits
            uncertain := s.ledger.uncertain + 1
            abandoned := s.ledger.abandoned + 1 } }) := by
  dsimp only [step]; split
  · rename_i h'; rw [h] at h'; cases h'
  · rename_i idx' h'; rw [h, Option.some.injEq] at h'; subst h'; rfl

end Spec

end Bitmagnet.Effects
