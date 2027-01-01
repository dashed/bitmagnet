/-!
# Bounded, non-blocking handover of discovered DHT nodes

Unbounded proofs over arbitrary `Nat` capacities (`maxHandovers`, `queueCap`)
and arbitrary finite operation histories:

1. Bounded concurrency: active handover tasks never exceed `maxHandovers`.
2. Exact conservation:
   `offered = queued + droppedFull + droppedTimedOut + droppedClosed + droppedStopped + inFlight`.
3. Clean drain on stop and receiver closure: `inFlight = 0` and `activeHandovers = 0`.
4. Monotonicity of cumulative disposition counters across every step and trace.
5. Decidable runtime trace conformance (`Snapshot.fits`, `Snapshot.follows`) proved
   sound with respect to conservation, bounded concurrency, and drain.
-/

namespace Bitmagnet.Crawler.NodeHandover

structure State where
  maxHandovers : Nat
  queueCap : Nat
  queue : Nat
  receiverClosed : Bool
  stopped : Bool
  active : List Nat
  offered : Nat
  queued : Nat
  droppedFull : Nat
  droppedTimedOut : Nat
  droppedClosed : Nat
  droppedStopped : Nat
  deriving Repr, DecidableEq

def State.inFlight (s : State) : Nat := s.active.sum

def State.activeHandovers (s : State) : Nat := s.active.length

def State.init (maxHandovers queueCap : Nat) : State := {
  maxHandovers := maxHandovers
  queueCap := queueCap
  queue := 0
  receiverClosed := false
  stopped := false
  active := []
  offered := 0
  queued := 0
  droppedFull := 0
  droppedTimedOut := 0
  droppedClosed := 0
  droppedStopped := 0
}

inductive Op where
  | offer (batch : Nat)
  | deliver (idx : Nat)
  | drain
  | timeout (idx : Nat)
  | closeReceiver
  | stop
  deriving Repr, DecidableEq

/-- Remove the element at `idx`, returning the element and the remaining list. -/
def removeAt : List Nat → Nat → Option (Nat × List Nat)
  | [], _ => none
  | x :: xs, 0 => some (x, xs)
  | x :: xs, idx + 1 =>
    match removeAt xs idx with
    | none => none
    | some (y, rest) => some (y, x :: rest)

/-- Decrement the element at `idx` by 1, removing it if it reaches 0. -/
def deliverAt : List Nat → Nat → Option (List Nat)
  | [], _ => none
  | x :: xs, 0 =>
    if x = 0 then none
    else if x = 1 then some xs
    else some ((x - 1) :: xs)
  | x :: xs, idx + 1 =>
    match deliverAt xs idx with
    | none => none
    | some rest => some (x :: rest)

private theorem removeAt_len_sum {xs : List Nat} {idx y : Nat} {rest : List Nat}
    (h : removeAt xs idx = some (y, rest)) :
    rest.length + 1 = xs.length ∧ rest.sum + y = xs.sum := by
  induction xs generalizing idx rest with
  | nil => cases h
  | cons x xs ih =>
    cases idx with
    | zero =>
      simp only [removeAt, Option.some.injEq, Prod.mk.injEq] at h
      rcases h with ⟨rfl, rfl⟩
      exact ⟨by simp, by simp [Nat.add_comm]⟩
    | succ k =>
      simp only [removeAt] at h
      cases hrem : removeAt xs k with
      | none => simp [hrem] at h
      | some p =>
        rcases p with ⟨y', rest'⟩
        simp only [hrem, Option.some.injEq, Prod.mk.injEq] at h
        rcases h with ⟨rfl, rfl⟩
        have ⟨hlen, hsum⟩ := ih hrem
        exact ⟨by simp; omega, by simp; omega⟩

private theorem removeAt_pos {xs : List Nat} {idx y : Nat} {rest : List Nat}
    (h : removeAt xs idx = some (y, rest)) (hpos : ∀ z ∈ xs, z > 0) :
    ∀ z ∈ rest, z > 0 := by
  induction xs generalizing idx rest with
  | nil => cases h
  | cons x xs ih =>
    cases idx with
    | zero =>
      simp only [removeAt, Option.some.injEq, Prod.mk.injEq] at h
      rcases h with ⟨rfl, rfl⟩
      exact fun z hz => hpos z (by simp [hz])
    | succ k =>
      simp only [removeAt] at h
      cases hrem : removeAt xs k with
      | none => simp [hrem] at h
      | some p =>
        rcases p with ⟨y', rest'⟩
        simp only [hrem, Option.some.injEq, Prod.mk.injEq] at h
        rcases h with ⟨rfl, rfl⟩
        intro z hz
        simp only [List.mem_cons] at hz
        rcases hz with rfl | hz
        · exact hpos z (by simp)
        · exact ih hrem (fun w hw => hpos w (by simp [hw])) z hz

private theorem deliverAt_props {xs : List Nat} {idx : Nat} {rest : List Nat}
    (h : deliverAt xs idx = some rest) (hpos : ∀ z ∈ xs, z > 0) :
    rest.length ≤ xs.length ∧ rest.sum + 1 = xs.sum ∧ (∀ z ∈ rest, z > 0) := by
  induction xs generalizing idx rest with
  | nil => cases h
  | cons x xs ih =>
    cases idx with
    | zero =>
      simp only [deliverAt] at h
      by_cases hx0 : x = 0
      · simp [hx0] at h
      · by_cases hx1 : x = 1
        · simp [hx1] at h
          subst h
          refine ⟨by simp, by simp; omega, fun z hz => hpos z (by simp [hz])⟩
        · simp [hx0, hx1] at h
          subst h
          refine ⟨by simp, by simp; omega, ?_⟩
          intro z hz
          simp only [List.mem_cons] at hz
          rcases hz with rfl | hz
          · omega
          · exact hpos z (by simp [hz])
    | succ k =>
      simp only [deliverAt] at h
      cases hdel : deliverAt xs k with
      | none => simp [hdel] at h
      | some rest' =>
        simp only [hdel, Option.some.injEq] at h
        subst h
        have ⟨hlen, hsum, hpos'⟩ := ih hdel (fun w hw => hpos w (by simp [hw]))
        refine ⟨by simp; omega, by simp; omega, ?_⟩
        intro z hz
        simp only [List.mem_cons] at hz
        rcases hz with rfl | hz
        · exact hpos z (by simp)
        · exact hpos' z hz

def step (s : State) : Op → State
  | .offer n =>
    if n = 0 then s
    else if s.stopped then
      { s with offered := s.offered + n, droppedStopped := s.droppedStopped + n }
    else if s.active.length ≥ s.maxHandovers then
      { s with offered := s.offered + n, droppedFull := s.droppedFull + n }
    else if s.receiverClosed then
      { s with offered := s.offered + n, droppedClosed := s.droppedClosed + n }
    else
      { s with offered := s.offered + n, active := s.active ++ [n] }
  | .deliver idx =>
    if s.stopped || s.receiverClosed || s.queue ≥ s.queueCap then s
    else
      match deliverAt s.active idx with
      | none => s
      | some rest =>
        { s with queue := s.queue + 1, queued := s.queued + 1, active := rest }
  | .drain =>
    if s.queue = 0 then s
    else { s with queue := s.queue - 1 }
  | .timeout idx =>
    if s.stopped then s
    else
      match removeAt s.active idx with
      | none => s
      | some (rem, rest) =>
        { s with droppedTimedOut := s.droppedTimedOut + rem, active := rest }
  | .closeReceiver =>
    if s.receiverClosed then s
    else
      { s with
        receiverClosed := true
        droppedClosed := s.droppedClosed + s.active.sum
        active := [] }
  | .stop =>
    if s.stopped then s
    else
      { s with
        stopped := true
        droppedStopped := s.droppedStopped + s.active.sum
        active := [] }

def run (s : State) (ops : List Op) : State :=
  ops.foldl step s

/-- Core safety invariant across arbitrary `maxHandovers`, `queueCap`, and operation histories. -/
def Inv (s : State) : Prop :=
  s.activeHandovers ≤ s.maxHandovers ∧
  s.queue ≤ s.queueCap ∧
  (∀ x ∈ s.active, x > 0) ∧
  s.offered = s.queued + s.droppedFull + s.droppedTimedOut + s.droppedClosed + s.droppedStopped + s.inFlight ∧
  (s.stopped = true → s.active = []) ∧
  (s.receiverClosed = true → s.active = [])

theorem init_inv (maxHandovers queueCap : Nat) :
    Inv (State.init maxHandovers queueCap) := by
  simp [Inv, State.init, State.activeHandovers, State.inFlight]

theorem step_preserves_inv (s : State) (op : Op) (h : Inv s) :
    Inv (step s op) := by
  rcases h with ⟨hbound, hq, hpos, hcons, hstop, hclosed⟩
  cases op with
  | offer n =>
    simp only [step]
    by_cases hn : n = 0
    · simp only [hn, ↓reduceIte]
      exact ⟨hbound, hq, hpos, hcons, hstop, hclosed⟩
    · simp only [hn, ↓reduceIte]
      by_cases hs : s.stopped = true
      · simp only [hs, ↓reduceIte, Inv, State.activeHandovers, State.inFlight] at *
        refine ⟨hbound, hq, hpos, by omega, hstop, hclosed⟩
      · simp only [hs, Bool.false_eq_true, ↓reduceIte]
        by_cases hfull : s.active.length ≥ s.maxHandovers
        · simp only [hfull, ↓reduceIte, Inv, State.activeHandovers, State.inFlight] at *
          refine ⟨hbound, hq, hpos, by omega, by simp, hclosed⟩
        · simp only [hfull, ↓reduceIte]
          by_cases hrc : s.receiverClosed = true
          · simp only [hrc, ↓reduceIte, Inv, State.activeHandovers, State.inFlight] at *
            refine ⟨hbound, hq, hpos, by omega, by simp, hclosed⟩
          · simp only [hrc, Bool.false_eq_true, ↓reduceIte, Inv, State.activeHandovers, State.inFlight] at *
            refine ⟨by simp; omega, hq, ?_, by simp; omega, by simp, by simp⟩
            intro x hx
            simp only [List.mem_append, List.mem_singleton] at hx
            rcases hx with hx | rfl
            · exact hpos x hx
            · omega
  | deliver idx =>
    simp only [step]
    by_cases hguard : (s.stopped || s.receiverClosed || decide (s.queue ≥ s.queueCap)) = true
    · simp only [hguard, ↓reduceIte]
      exact ⟨hbound, hq, hpos, hcons, hstop, hclosed⟩
    · simp only [hguard, Bool.false_eq_true, ↓reduceIte]
      cases hdel : deliverAt s.active idx with
      | none =>
        exact ⟨hbound, hq, hpos, hcons, hstop, hclosed⟩
      | some rest =>
        have ⟨hlen, hsum, hpos'⟩ := deliverAt_props hdel hpos
        simp only [Bool.or_eq_true, decide_eq_true_eq, not_or] at hguard
        rcases hguard with ⟨⟨hsf, hcf⟩, hqlt⟩
        simp only [Inv, State.activeHandovers, State.inFlight] at *
        refine ⟨by omega, by omega, hpos', by omega, ?_, ?_⟩
        · intro hst; exact absurd hst hsf
        · intro hcl; exact absurd hcl hcf
  | drain =>
    simp only [step]
    by_cases hq0 : s.queue = 0
    · simp only [hq0, ↓reduceIte]
      exact ⟨hbound, hq, hpos, hcons, hstop, hclosed⟩
    · simp only [hq0, ↓reduceIte, Inv, State.activeHandovers, State.inFlight] at *
      exact ⟨hbound, by omega, hpos, hcons, hstop, hclosed⟩
  | timeout idx =>
    simp only [step]
    by_cases hs : s.stopped = true
    · simp only [hs, ↓reduceIte]
      exact ⟨hbound, hq, hpos, hcons, hstop, hclosed⟩
    · simp only [hs, Bool.false_eq_true, ↓reduceIte]
      cases hrem : removeAt s.active idx with
      | none =>
        exact ⟨hbound, hq, hpos, hcons, hstop, hclosed⟩
      | some p =>
        rcases p with ⟨rem, rest⟩
        have ⟨hlen, hsum⟩ := removeAt_len_sum hrem
        have hpos' := removeAt_pos hrem hpos
        simp only [Inv, State.activeHandovers, State.inFlight] at *
        refine ⟨by omega, hq, hpos', by omega, by simp, ?_⟩
        intro hcl
        have hempty := hclosed hcl
        rw [hempty] at hrem
        cases hrem
  | closeReceiver =>
    simp only [step]
    by_cases hrc : s.receiverClosed = true
    · simp only [hrc, ↓reduceIte]
      exact ⟨hbound, hq, hpos, hcons, hstop, hclosed⟩
    · simp only [hrc, Bool.false_eq_true, ↓reduceIte, Inv, State.activeHandovers, State.inFlight] at *
      refine ⟨by simp, hq, by simp, by simp; omega, fun _ => trivial, fun _ => trivial⟩
  | stop =>
    simp only [step]
    by_cases hs : s.stopped = true
    · simp only [hs, ↓reduceIte]
      exact ⟨hbound, hq, hpos, hcons, hstop, hclosed⟩
    · simp only [hs, Bool.false_eq_true, ↓reduceIte, Inv, State.activeHandovers, State.inFlight] at *
      refine ⟨by simp, hq, by simp, by simp; omega, fun _ => trivial, fun _ => trivial⟩

theorem run_preserves_inv (s : State) (ops : List Op) (h : Inv s) :
    Inv (run s ops) := by
  induction ops generalizing s with
  | nil => exact h
  | cons op rest ih => exact ih (step s op) (step_preserves_inv s op h)

/-- Exact node conservation holds for arbitrary bounds and arbitrary operation sequences. -/
theorem run_conservation (maxHandovers queueCap : Nat) (ops : List Op) :
    let final := run (State.init maxHandovers queueCap) ops
    final.offered =
      final.queued + final.droppedFull + final.droppedTimedOut +
      final.droppedClosed + final.droppedStopped + final.inFlight := by
  have h := run_preserves_inv (State.init maxHandovers queueCap) ops (init_inv maxHandovers queueCap)
  exact h.2.2.2.1

/-- Active concurrent handover tasks never exceed `maxHandovers` for any bound or trace. -/
theorem run_bounded_concurrency (maxHandovers queueCap : Nat) (ops : List Op) :
    (run (State.init maxHandovers queueCap) ops).activeHandovers ≤ maxHandovers := by
  have h := run_preserves_inv (State.init maxHandovers queueCap) ops (init_inv maxHandovers queueCap)
  have hmax : ∀ (s : State) (os : List Op), (run s os).maxHandovers = s.maxHandovers := by
    intro s os
    induction os generalizing s with
    | nil => rfl
    | cons o tl ih =>
      rw [run, List.foldl_cons]
      have hs : (step s o).maxHandovers = s.maxHandovers := by
        cases o with
        | offer n =>
          simp only [step]
          split <;> try rfl
          split <;> try rfl
          split <;> try rfl
          split <;> rfl
        | deliver idx =>
          simp only [step]
          split <;> try rfl
          cases deliverAt s.active idx <;> rfl
        | drain =>
          simp only [step]
          split <;> rfl
        | timeout idx =>
          simp only [step]
          split <;> try rfl
          cases removeAt s.active idx <;> rfl
        | closeReceiver =>
          simp only [step]
          split <;> rfl
        | stop =>
          simp only [step]
          split <;> rfl
      simpa [run, hs] using ih (step s o)
  have hm := hmax (State.init maxHandovers queueCap) ops
  have hb := h.1
  rw [hm] at hb
  exact hb

/-- Stopping drains every active handover and accounts for every offered node with zero in-flight. -/
theorem stop_drains_all (s : State) (h : Inv s) :
    let stopped := step s .stop
    stopped.inFlight = 0 ∧ stopped.activeHandovers = 0 ∧
    stopped.offered =
      stopped.queued + stopped.droppedFull + stopped.droppedTimedOut +
      stopped.droppedClosed + stopped.droppedStopped := by
  have h' := step_preserves_inv s .stop h
  have hst : (step s .stop).stopped = true := by
    simp only [step]
    by_cases hs : s.stopped = true
    · simp [hs]
    · simp [hs]
  have hempty : (step s .stop).active = [] := h'.2.2.2.2.1 hst
  have hcons := h'.2.2.2.1
  simp only [State.inFlight, State.activeHandovers, hempty, List.sum_nil, List.length_nil,
    Nat.add_zero] at hcons ⊢
  exact ⟨trivial, trivial, hcons⟩

/-- Stopping (including with zero active handovers) retains the stop for every
subsequent offer: nothing is queued, nothing becomes active or in-flight, and
every offered node is accounted in `droppedStopped`. -/
theorem stop_retains_for_late_offers (s : State) (n : Nat) (h : Inv s) :
    let afterStop := step s .stop
    let afterOffer := step afterStop (.offer n)
    afterOffer.queued = afterStop.queued ∧
    afterOffer.activeHandovers = 0 ∧
    afterOffer.inFlight = 0 ∧
    afterOffer.droppedStopped = afterStop.droppedStopped + n := by
  have h' := step_preserves_inv s .stop h
  have hst : (step s .stop).stopped = true := by
    simp only [step]
    by_cases hs : s.stopped = true
    · simp [hs]
    · simp [hs]
  have hempty : (step s .stop).active = [] := h'.2.2.2.2.1 hst
  dsimp only
  generalize step s .stop = afterStop at hst hempty ⊢
  simp only [step]
  by_cases hn : n = 0
  · subst hn
    simp [State.activeHandovers, State.inFlight, hempty]
  · simp [hn, hst, State.activeHandovers, State.inFlight, hempty]

/-- Closing the discovery receiver drains every active handover immediately. -/
theorem close_drains_all (s : State) (h : Inv s) :
    let closed := step s .closeReceiver
    closed.inFlight = 0 ∧ closed.activeHandovers = 0 := by
  have h' := step_preserves_inv s .closeReceiver h
  have hrc : (step s .closeReceiver).receiverClosed = true := by
    simp only [step]
    by_cases hc : s.receiverClosed = true
    · simp [hc]
    · simp [hc]
  have hempty : (step s .closeReceiver).active = [] := h'.2.2.2.2.2 hrc
  simp [State.inFlight, State.activeHandovers, hempty]

/-- Monotone cumulative disposition counters across a single step. -/
def Monotone (a b : State) : Prop :=
  a.offered ≤ b.offered ∧
  a.queued ≤ b.queued ∧
  a.droppedFull ≤ b.droppedFull ∧
  a.droppedTimedOut ≤ b.droppedTimedOut ∧
  a.droppedClosed ≤ b.droppedClosed ∧
  a.droppedStopped ≤ b.droppedStopped

theorem step_monotone (s : State) (op : Op) : Monotone s (step s op) := by
  cases op with
  | offer n =>
    simp only [step, Monotone]
    split
    · exact ⟨Nat.le_refl _, Nat.le_refl _, Nat.le_refl _, Nat.le_refl _, Nat.le_refl _, Nat.le_refl _⟩
    · split
      · exact ⟨Nat.le_add_right _ _, Nat.le_refl _, Nat.le_refl _, Nat.le_refl _, Nat.le_refl _, Nat.le_add_right _ _⟩
      · split
        · exact ⟨Nat.le_add_right _ _, Nat.le_refl _, Nat.le_add_right _ _, Nat.le_refl _, Nat.le_refl _, Nat.le_refl _⟩
        · split
          · exact ⟨Nat.le_add_right _ _, Nat.le_refl _, Nat.le_refl _, Nat.le_refl _, Nat.le_add_right _ _, Nat.le_refl _⟩
          · exact ⟨Nat.le_add_right _ _, Nat.le_refl _, Nat.le_refl _, Nat.le_refl _, Nat.le_refl _, Nat.le_refl _⟩
  | deliver idx =>
    simp only [step, Monotone]
    split
    · exact ⟨Nat.le_refl _, Nat.le_refl _, Nat.le_refl _, Nat.le_refl _, Nat.le_refl _, Nat.le_refl _⟩
    · cases deliverAt s.active idx with
      | none => exact ⟨Nat.le_refl _, Nat.le_refl _, Nat.le_refl _, Nat.le_refl _, Nat.le_refl _, Nat.le_refl _⟩
      | some _ => exact ⟨Nat.le_refl _, Nat.le_add_right _ _, Nat.le_refl _, Nat.le_refl _, Nat.le_refl _, Nat.le_refl _⟩
  | drain =>
    simp only [step, Monotone]
    split <;> exact ⟨Nat.le_refl _, Nat.le_refl _, Nat.le_refl _, Nat.le_refl _, Nat.le_refl _, Nat.le_refl _⟩
  | timeout idx =>
    simp only [step, Monotone]
    split
    · exact ⟨Nat.le_refl _, Nat.le_refl _, Nat.le_refl _, Nat.le_refl _, Nat.le_refl _, Nat.le_refl _⟩
    · cases removeAt s.active idx with
      | none => exact ⟨Nat.le_refl _, Nat.le_refl _, Nat.le_refl _, Nat.le_refl _, Nat.le_refl _, Nat.le_refl _⟩
      | some _ => exact ⟨Nat.le_refl _, Nat.le_refl _, Nat.le_refl _, Nat.le_add_right _ _, Nat.le_refl _, Nat.le_refl _⟩
  | closeReceiver =>
    simp only [step, Monotone]
    split
    · exact ⟨Nat.le_refl _, Nat.le_refl _, Nat.le_refl _, Nat.le_refl _, Nat.le_refl _, Nat.le_refl _⟩
    · exact ⟨Nat.le_refl _, Nat.le_refl _, Nat.le_refl _, Nat.le_refl _, Nat.le_add_right _ _, Nat.le_refl _⟩
  | stop =>
    simp only [step, Monotone]
    split
    · exact ⟨Nat.le_refl _, Nat.le_refl _, Nat.le_refl _, Nat.le_refl _, Nat.le_refl _, Nat.le_refl _⟩
    · exact ⟨Nat.le_refl _, Nat.le_refl _, Nat.le_refl _, Nat.le_refl _, Nat.le_refl _, Nat.le_add_right _ _⟩

/-!
## Executable conformance checking over runtime JSON snapshots
-/

structure Snapshot where
  maxHandovers : Nat
  queueCap : Nat
  queue : Nat
  receiverClosed : Bool
  stopped : Bool
  activeHandovers : Nat
  inFlight : Nat
  offered : Nat
  queued : Nat
  droppedFull : Nat
  droppedTimedOut : Nat
  droppedClosed : Nat
  droppedStopped : Nat
  deriving Repr, DecidableEq

def Snapshot.fits (drained : Bool) (s : Snapshot) : Bool :=
  decide (
    s.activeHandovers ≤ s.maxHandovers ∧
    s.queue ≤ s.queueCap ∧
    (s.activeHandovers = 0 → s.inFlight = 0) ∧
    (s.inFlight = 0 → s.activeHandovers = 0) ∧
    s.activeHandovers ≤ s.inFlight ∧
    s.offered = s.queued + s.droppedFull + s.droppedTimedOut + s.droppedClosed + s.droppedStopped + s.inFlight ∧
    (s.stopped = true → s.activeHandovers = 0 ∧ s.inFlight = 0) ∧
    (s.receiverClosed = true → s.activeHandovers = 0 ∧ s.inFlight = 0) ∧
    (drained = true → s.activeHandovers = 0 ∧ s.inFlight = 0)
  )

def Snapshot.follows (a b : Snapshot) : Bool :=
  decide (
    a.maxHandovers = b.maxHandovers ∧
    a.queueCap = b.queueCap ∧
    a.offered ≤ b.offered ∧
    a.queued ≤ b.queued ∧
    a.droppedFull ≤ b.droppedFull ∧
    a.droppedTimedOut ≤ b.droppedTimedOut ∧
    a.droppedClosed ≤ b.droppedClosed ∧
    a.droppedStopped ≤ b.droppedStopped ∧
    (a.stopped = true → b.stopped = true ∧ a.queued = b.queued) ∧
    (a.receiverClosed = true → b.receiverClosed = true ∧ a.queued = b.queued)
  )

theorem Snapshot.fits_implies_conserved (drained : Bool) (s : Snapshot)
    (ok : s.fits drained = true) :
    s.activeHandovers ≤ s.maxHandovers ∧
    s.offered = s.queued + s.droppedFull + s.droppedTimedOut + s.droppedClosed + s.droppedStopped + s.inFlight ∧
    (drained = true → s.inFlight = 0 ∧ s.activeHandovers = 0) := by
  simp only [Snapshot.fits, decide_eq_true_eq] at ok
  rcases ok with ⟨hb, _, _, _, _, hcons, _, _, hdrain⟩
  refine ⟨hb, hcons, fun hd => ?_⟩
  have ⟨ha, hi⟩ := hdrain hd
  exact ⟨hi, ha⟩

def checkHistory (drained : Bool) : List Snapshot → Bool
  | [] => false
  | [s] => s.fits drained
  | s :: t :: rest => s.fits false && s.follows t && checkHistory drained (t :: rest)

theorem checkHistory_sound (drained : Bool) (xs : List Snapshot)
    (ok : checkHistory drained xs = true) :
    ∀ s ∈ xs, s.activeHandovers ≤ s.maxHandovers ∧
      s.offered = s.queued + s.droppedFull + s.droppedTimedOut + s.droppedClosed + s.droppedStopped + s.inFlight := by
  induction xs with
  | nil => simp [checkHistory] at ok
  | cons s rest ih =>
    cases rest with
    | nil =>
      simp only [checkHistory] at ok
      have h := Snapshot.fits_implies_conserved drained s ok
      intro x hx
      simp only [List.mem_singleton] at hx
      subst hx
      exact ⟨h.1, h.2.1⟩
    | cons t tl =>
      simp only [checkHistory, Bool.and_eq_true] at ok
      rcases ok with ⟨⟨hfit, _⟩, hrest⟩
      have h := Snapshot.fits_implies_conserved false s hfit
      intro x hx
      simp only [List.mem_cons] at hx
      rcases hx with rfl | hx
      · exact ⟨h.1, h.2.1⟩
      · exact ih hrest x (List.mem_cons.mpr hx)

end Bitmagnet.Crawler.NodeHandover
