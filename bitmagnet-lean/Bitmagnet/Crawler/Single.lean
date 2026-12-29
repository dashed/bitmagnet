import Bitmagnet.Crawler.Flow

/-!
One original label in a settled crawler with one request per item.
An occupied stage in this fixture is visible at a question. The scripted
torrent and source tables start empty and have room for this one label.
-/

namespace Bitmagnet.Crawler.Single
open Bitmagnet.Crawler.Flow

structure View where
  p : Pipeline
  offered : List Nat
  asks : List (List Nat)
  causes : List (List Nat)
  rows : List (List Nat)

namespace View

/-- Each stage's terminal counts are its named reasons, drops and uncertainties. -/
def valid (v : View) (drained : Bool) : Bool :=
  v.p.valid drained &&
    decide (v.offered.length = v.p.triage.received ∧
      v.asks.map List.length = v.p.stages.map Stage.asked ∧
      v.p.stages.map Stage.asked = v.p.stages.map Stage.inside ∧
      v.causes.map List.sum = v.p.stages.map Stage.left) &&
    (v.asks ++ v.rows).all (fun ids => decide (ids = [] ∨ ids = v.offered))

/-- Closed intake. The shape of each stage's list of causes is fixed. -/
def follows (a b : View) : Bool :=
  a.p.followsWithSaves b.p &&
    decide (a.offered = b.offered ∧ a.causes.map List.length = b.causes.map List.length) &&
    exitsGrow a.causes.flatten b.causes.flatten

def owns (v : View) (key : Nat) : Prop :=
  v.offered = [key] ∧ ∀ ids ∈ v.asks ++ v.rows, ids = [] ∨ ids = [key]

def done (v : View) : Prop :=
  v.asks.flatten = [] ∧
  (v.p.stages.map Stage.left).filter (· != 0) = [1] ∧
  v.causes.flatten.filter (· != 0) = [1]

def one (v : View) (key : Nat) : Prop :=
  v.owns key ∧ ((v.asks.flatten = [key] ∧ v.causes.flatten.sum = 0) ∨ v.done)

private theorem flatten_sum (xs : List (List Nat)) :
    xs.flatten.sum = (xs.map List.sum).sum := by
  induction xs with
  | nil => rfl
  | cons _ _ ih => simp [ih]

private theorem positive (xs : List Nat) (small : xs.sum ≤ 1) :
    xs.filter (· != 0) = if xs.sum = 0 then [] else [1] := by
  induction xs with
  | nil => rfl
  | cons x xs ih =>
    rw [List.sum_cons] at small ⊢
    rw [List.filter_cons, ih (by omega)]
    by_cases zero : x = 0
    · simp [zero]
    have h : x = 1 ∧ xs.sum = 0 := by omega
    simp [h.1, h.2]

private theorem balance (v : View) (key : Nat) (drained : Bool)
    (start : v.offered = [key]) (ok : v.valid drained = true) :
    v.owns key ∧ v.p.triage.received = 1 ∧
    v.asks.flatten.length = (v.p.stages.map Stage.inside).sum ∧
    v.causes.flatten.sum = (v.p.stages.map Stage.left).sum ∧
    v.asks.flatten.length + v.causes.flatten.sum = 1 ∧
    (drained = true → v.causes.flatten.sum = 1) := by
  simp only [valid, Bool.and_eq_true, decide_eq_true_eq, List.all_eq_true] at ok
  obtain ⟨⟨pipeline, link, visible, settled, reasons⟩, ids⟩ := ok
  have single : v.p.triage.received = 1 := by rw [← link, start]; rfl
  have owns : v.owns key := by
    refine ⟨start, ?_⟩
    simpa only [start] using ids
  have active : v.asks.flatten.length = (v.p.stages.map Stage.inside).sum := by
    rw [List.length_flatten, visible, settled]
  have totals : v.causes.flatten.sum = (v.p.stages.map Stage.left).sum := by
    rw [flatten_sum, reasons]
  simp only [Pipeline.valid, Bool.and_eq_true] at pipeline
  have count := counted _ _ _ pipeline.1
  refine ⟨owns, single, active, totals, ?_, ?_⟩
  · rw [active, totals, ← count.1, single]
  · intro endNow
    rw [totals, ← count.2 endNow, single]

/-- At every accepted one-item observation exactly one question carries
the offered label, or one stage has one terminal count in one slot.
Drain requires the second alternative. All visible rows have that same label. -/
theorem accounted (v : View) (key : Nat) (drained : Bool)
    (start : v.offered = [key]) (ok : v.valid drained = true) :
    v.one key ∧ (drained = true → v.done) := by
  obtain ⟨owner, _, _, totals, sum, closed⟩ := balance v key drained start ok
  have terminal (last : v.causes.flatten.sum = 1) : v.done := by
    have stages : (v.p.stages.map Stage.left).sum = 1 := totals ▸ last
    exact ⟨List.eq_nil_of_length_eq_zero (by omega),
      by rw [positive _ (by omega), stages]; rfl,
      by rw [positive _ (by omega), last]; rfl⟩
  refine ⟨⟨owner, ?_⟩, fun h => terminal (closed h)⟩
  by_cases over : v.causes.flatten.sum = 1
  · exact Or.inr (terminal over)
  left
  obtain ⟨x, seen⟩ := List.length_eq_one_iff.mp
    (show v.asks.flatten.length = 1 by omega)
  have present : x ∈ v.asks.flatten := by simp [seen]
  obtain ⟨ids, atDesk, here⟩ := List.mem_flatten.mp present
  have atOwner := owner.2 ids (List.mem_append_left _ atDesk)
  have same : x = key := by
    rcases atOwner with empty | item
    · simp [empty] at here
    simpa [item] using here
  exact ⟨by rw [seen, same], by omega⟩

/-- A cutoff interrupts the pending lookup or write. In these settled
single-item scripts no answer intervenes between the stop and cutoff. -/
def interrupted (a b : Pipeline) : Bool := decide (
  (0 < a.triage.asked ∧ 0 < b.triage.dropped) ∨
  (0 < a.torrent.asked ∧ 0 < b.torrent.unsure) ∨
  (0 < a.source.asked ∧ 0 < b.source.unsure))

/-- The matching positive counts suffice. The original question ends
here, once, and no other stage accounts for it. -/
theorem at_cut (a b : View) (key : Nat) (start : a.offered = [key])
    (first : a.valid false = true) (next : a.follows b = true) (last : b.valid false = true)
    (cut : interrupted a.p b.p = true) :
    a.asks.flatten = [key] ∧ b.done ∧
    a.p.triage.asked = b.p.triage.dropped ∧
    a.p.torrent.asked = b.p.torrent.unsure ∧ a.p.source.asked = b.p.source.unsure := by
  simp only [follows, Bool.and_eq_true, decide_eq_true_eq] at next
  have label : b.offered = [key] := next.1.2.1.symm.trans start
  have pending : a.asks.flatten.length = (a.p.stages.map Stage.asked).sum := by
    simp only [valid, Bool.and_eq_true, decide_eq_true_eq] at first
    rw [List.length_flatten, first.1.2.2.1]
  obtain ⟨_, _, _, totals, sum, _⟩ := balance b key false label last
  rw [totals] at sum
  simp only [Pipeline.stages, List.map_cons, List.map_nil, List.sum_cons, List.sum_nil,
    Stage.left] at pending sum
  simp only [interrupted, decide_eq_true_eq] at cut
  have active := (accounted a key false start first).1.2.resolve_right (by
    intro done
    rw [done.1, List.length_nil] at pending
    omega)
  have done := (accounted b key false label last).1.2.resolve_left (by
    intro active
    rw [active.1, List.length_singleton] at sum
    omega)
  rw [active.1, List.length_singleton] at pending
  exact ⟨active.1, done, by omega⟩

private def walk (drained : Bool) : View → List View → Bool
  | v, [] => v.valid drained
  | v, w :: tail => v.valid false && v.follows w && walk drained w tail

/-- Only the first settled observation carries the external comparison.
Later labels must be the same by the adjacent-state check. -/
def history (key : Nat) (drained : Bool) : List View → Bool
  | [] => false
  | start :: tail => start.offered == [key] && walk drained start tail

/-- The executable history check binds every item visible on the tape
to the original offer. A claimed drain must close that exact occurrence. -/
theorem history_accounts (key : Nat) (drained : Bool) (views : List View)
    (ok : history key drained views = true) :
    (∀ v ∈ views, v.one key) ∧ ∃ final, views.getLast? = some final ∧
      (drained = true → final.done) := by
  cases views with
  | nil => contradiction
  | cons start tail =>
    simp only [history, Bool.and_eq_true, beq_iff_eq] at ok
    induction tail generalizing start with
    | nil =>
      have here := accounted start key drained ok.1 ok.2
      exact ⟨by simpa only [List.mem_singleton, forall_eq] using here.1, start, rfl, here.2⟩
    | cons mid rest ih =>
      rw [walk] at ok
      simp only [Bool.and_eq_true] at ok
      obtain ⟨first, ⟨validStart, next⟩, after⟩ := ok
      simp only [follows, Bool.and_eq_true, decide_eq_true_eq] at next
      have later := ih mid ⟨next.1.2.1.symm.trans first, after⟩
      refine ⟨?_, by rw [List.getLast?_cons_cons]; exact later.2⟩
      intro v member
      rcases List.mem_cons.mp member with early | late
      · rw [early]
        exact (accounted start key false first validStart).1
      exact later.1 v late

private theorem fixed_count (xs ys : List Nat) (grow : exitsGrow xs ys = true) :
    xs.sum ≤ ys.sum ∧ (xs.sum = ys.sum → xs = ys) := by
  unfold exitsGrow at grow
  induction xs generalizing ys with
  | nil =>
    cases ys with
    | nil => exact ⟨Nat.le_refl _, fun _ => rfl⟩
    | cons => contradiction
  | cons x xs ih =>
    cases ys with
    | nil => contradiction
    | cons y ys =>
      simp only [List.isEqv_cons_cons, Bool.and_eq_true, decide_eq_true_eq] at grow
      obtain ⟨less, same⟩ := ih ys grow.2
      simp only [List.sum_cons]
      have h := grow.1
      refine ⟨by omega, fun _ => ?_⟩
      rw [show x = y by omega, same (by omega)]

private theorem first (v : Nat → View) (key : Nat) (start : (v 0).offered = [key])
    (chain : ∀ i, (v i).follows (v (i+1)) = true) (i : Nat) : (v i).offered = [key] := by
  induction i with
  | zero => exact start
  | succ i ih =>
    have step := chain i
    simp only [follows, Bool.and_eq_true, decide_eq_true_eq] at step
    exact step.1.2.1.symm.trans ih

/-- A terminal result cannot be reassigned to any other stage or cause.
The active label and any recorded row stay anchored to the original offer. -/
theorem irreversible (v : Nat → View) (key : Nat) (start : (v 0).offered = [key])
    (validSteps : ∀ i, (v i).valid false = true)
    (chain : ∀ i, (v i).follows (v (i+1)) = true)
    {i j : Nat} (later : i ≤ j) (over : (v i).done) :
    (v j).owns key ∧ (v j).done ∧
    (v i).causes.map List.length = (v j).causes.map List.length ∧
    (v i).causes.flatten = (v j).causes.flatten := by
  have atTime (t : Nat) := (accounted (v t) key false (first v key start chain t) (validSteps t)).1
  induction later with
  | refl => exact ⟨(atTime i).1, over, rfl, rfl⟩
  | @step n _ ih =>
    have step := chain n
    simp only [follows, Bool.and_eq_true, decide_eq_true_eq] at step
    obtain ⟨less, same⟩ := fixed_count _ _ step.2
    have prev := (balance (v n) key false (first v key start chain n) (validSteps n)).2.2.2.2.1
    have next := (balance (v (n+1)) key false (first v key start chain (n+1)) (validSteps _)).2.2.2.2.1
    rw [ih.2.1.1, List.length_nil] at prev
    refine ⟨(atTime _).1, ?_, ih.2.2.1.trans step.1.2.2, ih.2.2.2.trans (same (by omega))⟩
    exact (atTime (n+1)).2.resolve_left (by intro h; have := h.2; omega)

/-- Conditional progress through any closed one-input sequence, including
arbitrarily many repeated settled observations. The worker fairness
condition is precisely the one needed by Pipeline.drains. -/
theorem eventually_done (v : Nat → View) (key : Nat) (start : (v 0).offered = [key])
    (validSteps : ∀ i, (v i).valid false = true)
    (chain : ∀ i, (v i).follows (v (i+1)) = true)
    (fair : ∀ i, 0 < ((v i).p.stages.map Stage.inside).sum →
      ∃ j, i < j ∧ (v i).p.moves < (v j).p.moves) :
    (∀ i, (v i).one key) ∧ ∃ t, ∀ j, t ≤ j →
      (v j).done ∧ (v t).causes.flatten = (v j).causes.flatten := by
  have atTime (i : Nat) := (accounted _ _ _ (first v key start chain i) (validSteps i)).1
  have inputs (i : Nat) := (balance _ _ _ (first v key start chain i) (validSteps i)).2.1
  have validP (i : Nat) : (v i).p.valid false = true := by
    have ok := validSteps i
    simp only [valid, Bool.and_eq_true] at ok
    exact ok.1.1
  have sorted (i : Nat) : (v i).p.follows (v (i+1)).p = true := by
    have step := chain i
    simp only [follows, Pipeline.followsWithSaves, Bool.and_eq_true] at step
    exact step.1.1.1
  obtain ⟨t, endState⟩ := Pipeline.drains (fun k => (v k).p) 1 inputs validP sorted fair
  have stop := (endState t (Nat.le_refl _)).1
  have eq := (balance _ _ _ (first v key start chain t) (validSteps t)).2.2.1
  have over : (v t).done := (atTime t).2.resolve_left (by
    intro active
    rw [active.1, stop] at eq
    contradiction)
  exact ⟨atTime, t, fun _ later =>
    let same := irreversible v key start validSteps chain later over
    ⟨same.2.1, same.2.2.2⟩⟩

/-- The two tables in this script start empty. The writer inserts an item on
both Saved and Unheard. It can only be asked about the one offered item. -/
def records (v : View) (torrentUnheard sourceSaved sourceUnheard : Nat) : Bool :=
  decide (v.rows.map List.length = [v.p.saved + torrentUnheard, sourceSaved + sourceUnheard])

/-- The counts and the identity check together fix both tables exactly.
This is the scripted writer's contract, including what its lost replies mean. -/
theorem observed_rows (v : View) (key : Nat) (drained : Bool) (start : v.offered = [key])
    (validView : v.valid drained = true) (lost saved unheard : Nat)
    (checked : v.records lost saved unheard = true) :
    v.p.saved + lost ≤ 1 ∧ saved + unheard ≤ 1 ∧
    v.rows = [List.replicate (v.p.saved + lost) key, List.replicate (saved + unheard) key] := by
  have owns := (accounted v key drained start validView).1.1
  have table (xs : List Nat) (present : xs ∈ v.rows) :
      xs.length ≤ 1 ∧ xs = List.replicate xs.length key := by
    rcases owns.2 xs (List.mem_append_right _ present) with rfl | rfl <;> exact ⟨by simp, rfl⟩
  simp only [records, decide_eq_true_eq] at checked
  match eq : v.rows with
  | [ts, ss] =>
    rw [eq] at checked
    have t := table ts (by simp [eq])
    have s := table ss (by simp [eq])
    simp only [List.map_cons, List.map_nil, List.cons.injEq, and_true] at checked
    rw [← checked.1, ← checked.2]
    exact ⟨t.1, s.1, by rw [← t.2, ← s.2]⟩
  | [] | [_] | _ :: _ :: _ :: _ => simp [eq] at checked

end View
end Bitmagnet.Crawler.Single
