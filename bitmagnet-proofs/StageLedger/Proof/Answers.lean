module
public import StageLedger.Proof.Next
/-! What the stage is like after each answer of `next`. -/

@[expose] public section

open Aeneas Aeneas.Std Result WP
open Bitmagnet.Stage Bitmagnet.Stage.Stage

namespace bitmagnet_stage_ledger

variable {limit full : Nat} {t : Ledger} {s : Stage}

theorem at_start (h : nextOf limit full s = .Start) : s.Starts limit full := by
  unfold nextOf at h
  repeat' split at h
  all_goals try (cases h; done)
  rename_i h1 h2 h3 h4 h5
  exact ⟨⟨by simpa using h2, by simp_all, by simp_all⟩, by simpa using h4, h5⟩

theorem next_is_start (h : s.Starts limit full) : nextOf limit full s = .Start := by
  have h1 : ¬ IsThrough s := fun e => by have := h.2.2.1; have := e.2.1; omega
  simp [nextOf, h1, h.1.1, h.1.2.1, h.1.2.2, h.2.1, h.2.2]

theorem at_close (h : nextOf limit full s = .Close) :
    s.isClosed = false ∧ (s.isTimeUp = true ∨ s.hasPanicked = true) := by
  unfold nextOf at h
  repeat' split at h
  all_goals try (cases h; done)
  rename_i h1 h2 h3
  exact ⟨by simpa using h2, h3⟩

theorem at_end {how : Ended} (h : nextOf limit full s = .End how) : IsThrough s ∧ how = howEnded s := by
  unfold nextOf at h
  repeat' split at h
  all_goals try (cases h; done)
  rename_i h1
  exact ⟨h1, by simpa using h.symm⟩

/-- What the loop waits for is all that can happen now, and something can. -/
structure Fits (limit full : Nat) (s : Stage) (w : Wait) : Prop where
  task : w.is_for_a_task = ok (decide (0 < s.tasks))
  item : w.is_for_an_item = ok (decide (s.nobodySends = false ∧ (s.isClosed = true ∨ s.batches.length < limit)))
  due : w.is_until_due = ok (decide (s.nobodySends = false ∧ 0 < s.items.count .filling ∧ s.batches.length < limit))
  open_ : s.isClosed = true ∨ s.GoesOn ∧ (s.batches.length < limit → ¬ s.IsReady full)
  something : 0 < s.tasks ∨ s.nobodySends = false ∧ (s.isClosed = true ∨ s.batches.length < limit)

theorem at_wait (hs : s.Sound limit) (hl : 0 < limit) {w : Wait} (h : nextOf limit full s = .Wait w) :
    Fits limit full s w := by
  have h8 := hs.closed; have h9 := hs.tasks
  unfold nextOf at h
  repeat' split at h
  all_goals try (cases h; done)
  all_goals cases h
  · rename_i h1 h2
    have h8 := h8 h2
    have h1 : s.nobodySends = true → 0 < s.tasks := fun e => by
      have : ¬ s.tasks = 0 := fun e' => h1 ⟨e, h8, e'⟩
      omega
    cases hn : s.nobodySends <;> by_cases ht : 0 < s.tasks <;>
      first
      | exact absurd (h1 hn) ht
      | constructor <;> simp [waitsFor, hn, ht, h8, h2, Wait.is_for_a_task, Wait.is_for_an_item, Wait.is_until_due]
  · rename_i h1 h2 h3 h4
    have ht : 0 < s.tasks := by omega
    have h2 : s.isClosed = false := by simpa using h2
    constructor <;> simp [ht, h2, h4, Wait.is_for_a_task, Wait.is_for_an_item, Wait.is_until_due]
    exact ⟨h2, by simp_all, by simp_all⟩
  · rename_i h1 h2 h3 h4 h5
    have h2 : s.isClosed = false := by simpa using h2
    have h4 : s.batches.length < limit := by simpa using h4
    have goes : s.GoesOn := ⟨h2, by simp_all, by simp_all⟩
    cases hn : s.nobodySends with
    | false =>
      by_cases ht : 0 < s.tasks <;> by_cases hf : 0 < s.items.count .filling <;> constructor <;>
        simp [waitsFor, hn, ht, hf, h2, h4, h5, goes, Wait.is_for_a_task, Wait.is_for_an_item, Wait.is_until_due]
    | true =>
      have hf : s.items.count .filling = 0 := by
        have : ¬ 0 < s.items.count .filling := fun e => h5 ⟨e, .inr (.inr hn)⟩
        omega
      have ht : 0 < s.tasks := by
        have : ¬ s.tasks = 0 := fun e' => h1 ⟨hn, hf, e'⟩
        omega
      constructor <;>
        simp [waitsFor, hn, ht, hf, h2, h4, h5, goes, Wait.is_for_a_task, Wait.is_for_an_item, Wait.is_until_due]

end bitmagnet_stage_ledger
