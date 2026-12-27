module
public import StageLedger.Proof.Loop
public import StageLedger.Translated
/-! What `next` says, in every case, as a function of the stage of `Spec.lean`. -/

@[expose] public section

open Aeneas Aeneas.Std Result WP
open Bitmagnet.Stage Bitmagnet.Stage.Stage

namespace bitmagnet_stage_ledger

variable {limit full : Nat} {t : Ledger} {s : Stage}

/-- Nobody sends any more, and the stage has nothing left. -/
def IsThrough (s : Stage) : Prop := s.nobodySends = true ∧ s.items.count .filling = 0 ∧ s.tasks = 0

instance (s : Stage) : Decidable (IsThrough s) := inferInstanceAs (Decidable (_ ∧ _))

def howEnded (s : Stage) : Ended :=
  if s.hasPanicked = true then .Panicked else if s.isTimeUp = true ∨ s.isClosed = true then .TimeIsUp else .Done

def waitsFor (s : Stage) : Wait :=
  if s.nobodySends = true then .Task
  else if 0 < s.items.count .filling then if 0 < s.tasks then .ItemOrDueOrTask else .ItemOrDue
  else if 0 < s.tasks then .ItemOrTask else .Item

def nextOf (limit full : Nat) (s : Stage) : Next :=
  if IsThrough s then .End (howEnded s)
  else if s.isClosed = true then .Wait (waitsFor s)
  else if s.isTimeUp = true ∨ s.hasPanicked = true then .Close
  else if ¬ s.batches.length < limit then .Wait .Task
  else if s.IsReady full then .Start
  else .Wait (waitsFor s)

theorem is_zero (x : U64) : x = 0#u64 ↔ x.val = 0 := by constructor <;> intro e <;> scalar_tac
theorem is_positive (x : U64) : x > 0#u64 ↔ 0 < x.val := by constructor <;> intro e <;> scalar_tac
theorem is_at_least (x y : U64) : x ≥ y ↔ y.val ≤ x.val := by constructor <;> intro e <;> scalar_tac

theorem next_eq (h : Shows limit full t s) : t.next = ok (nextOf limit full s) := by
  have hp := h.places
  have k := h.told
  have hf : t.counts.filling.val = s.items.count .filling := h.each.2.2.2.2.2.1
  have h1 : t.counts.free = 0#u64 ↔ ¬ s.batches.length < limit := by rw [is_zero]; omega
  have h2 : t.counts.filling > 0#u64 ↔ 0 < s.items.count .filling := by rw [is_positive, hf]
  have h3 : t.counts.filling = 0#u64 ↔ s.items.count .filling = 0 := by rw [is_zero, hf]
  have h4 : t.counts.filling ≥ t.size ↔ full ≤ s.items.count .filling := by rw [is_at_least, hf, k.size]
  have h5 : t.tasks > 0#u64 ↔ 0 < s.tasks := by rw [is_positive, k.tasks]
  have h6 : t.tasks = 0#u64 ↔ s.tasks = 0 := by rw [is_zero, k.tasks]
  have left : t.has_nothing_left = ok (decide (IsThrough s)) := by
    simp only [Ledger.has_nothing_left, h3, h6, k.nobodySends, IsThrough]
    repeat' split
    all_goals simp_all
  have ended : t.how_it_ended = ok (howEnded s) := by
    simp only [Ledger.how_it_ended, k.hasPanicked, k.isTimeUp, h.closed, howEnded]
    repeat' split
    all_goals simp_all
  have ready : t.is_ready = ok (decide (s.IsReady full)) := by
    simp only [Ledger.is_ready, h2, h4, k.isDue, k.nobodySends, Stage.IsReady]
    repeat' split
    all_goals simp_all
  have waits : t.what_can_happen = ok (waitsFor s) := by
    simp only [Ledger.what_can_happen, h2, h5, k.nobodySends, waitsFor]
    repeat' split
    all_goals rfl
  simp only [Ledger.next, left, ended, ready, waits, h1, h.closed, k.isTimeUp, k.hasPanicked, nextOf]
  repeat' split
  all_goals simp_all

end bitmagnet_stage_ledger
