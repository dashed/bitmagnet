module
public import StageLedger.Proof.Leave
/-! What becomes of a batch that ends. -/

@[expose] public section

open Aeneas Aeneas.Std Result WP
open Bitmagnet.Stage Bitmagnet.Stage.Stage

namespace bitmagnet_stage_ledger

variable {limit full : Nat} {t : Ledger} {s : Stage} {e : Entry} {b : Nat} {a : Batch}

/-- What the place of a batch did last makes no difference after its end. -/
theorem finish_put {how : Bitmagnet.Stage.Ending} (hb : s.batch b = some a) :
    ((s.put b { a with place := .handsOn }).step limit full (.finish b how)).2 = (s.step limit full (.finish b how)).2 := by
  have same (l : List (Nat × Batch)) (y : Batch) :
      ((l.map fun x => if x.1 = b then (b, y) else x).filter fun x => x.1 ≠ b) = l.filter fun x => x.1 ≠ b := by
    induction l with
    | nil => rfl
    | cons x l ih => by_cases h : x.1 = b <;> simp [h] <;> simpa using ih
  simp only [step, batch_put hb, hb, ite_true]
  simp only [Stage.put, same]

theorem end_spec (h : Shows limit full t s) (he : Of e s b a) (hb : s.batch b = some a) (how : Ending)
    (room : s.size < U64.max) :
    t.end e how ⦃ x => Shows limit full x (s.step limit full (.finish b how.meant)).2 ⦄ := by
  unfold Ledger.end
  apply spec_bind (only_hands_on_spec h he hb room)
  rintro ⟨t', e'⟩ ⟨h', he'⟩
  rw [← finish_put hb]
  have hb' := batch_put (y := { a with place := .handsOn }) hb b
  have room' : (s.put b { a with place := .handsOn }).size < U64.max := by simpa [Stage.put, size] using room
  simp only [step, hb] at h' he'
  simp only [ite_true] at hb'
  -- From here on, only the batch that hands on matters.
  have hx : ({ a with place := .handsOn } : Batch).place = .handsOn := rfl
  generalize ({ a with place := .handsOn } : Batch) = y at *
  generalize s.put b y = s' at *
  clear h he hb room
  have ⟨n1, n2, n3⟩ := numbers_sum s'
  have hp := places_sum h'.sound
  have c := h'.each
  have hi := he'.items
  have hw := he'.waiting
  have ha := he'.acts
  have hle := count_le_atWork s'.items b
  have hle' := count_le_waiting s'.results b
  have hn : s'.numbers.atWork = s'.items.countP Item.isAtWork := rfl
  have hn' : s'.numbers.waiting = s'.results.countP Found.isWaiting := rfl
  have hd : s'.numbers.actsDropped = s'.actsDropped := rfl
  have hs := sound_step (full := full) h'.sound (.finish b how.meant)
  have hl := length_filter_batch h'.sound hb'
  have ho := countP_end (fun x => x.place = .handsOn) h'.sound hb'
  have hn'' : s'.numbers.handingOn = s'.batches.countP fun x => x.2.place = .handsOn := rfl
  have hr := h'.places
  have hm := h'.limit
  have hz := reasons_le s'
  have told {t'' : Ledger} (h1 : t''.size = t'.size ∧ t''.tasks = t'.tasks ∧
      t''.nobody_sends = t'.nobody_sends ∧ t''.is_due = t'.is_due ∧ t''.is_time_up = t'.is_time_up ∧
      t''.has_panicked = t'.has_panicked) : Told full t'' (s'.step limit full (.finish b how.meant)).2 :=
    h'.told.keep h1 (by simp [step, hb'])
  simp only [hx, decide_true, ite_true] at ho
  step as ⟨i, hi⟩
  step as ⟨j, hj⟩
  step as ⟨k, hk⟩
  step as ⟨l, hl⟩
  step as ⟨m, hm⟩
  cases how with
  | Left r =>
    cases hy : y.acts
    · simp only [ha, hy, Ending.meant, Bool.false_eq_true, ite_false] at hs told ⊢
      have hq := h'.reason r.val
      have hlen := length_left t'.counts.left
      have hz' := hz.2.2 r.val
      step as ⟨w, hw⟩
      by_cases h8 : reasons ≤ r.val
      · simp only [show ¬ r < REASONS from fun e => by have := (reason_exists r).2 h8; scalar_tac, ite_false]
        step as ⟨u, hu⟩
        refine ⟨hs, ?_, by simp only [step, hb']; omega, h'.limit, by simpa [step, hb'] using h'.closed,
          told ⟨rfl, rfl, rfl, rfl, rfl, rfl⟩⟩
        simp only [step, hb']
        rw [numbers_finish h'.sound hb', ← h'.counts]
        have h9 (c : Nat) : ¬ (r.val = c ∧ c < reasons) := by rintro ⟨e, _⟩; omega
        simp [Counts.shown, fate, hx, hy, Item.isWorked, Item.isUnexplained, h8, h9]
        omega
      · have hr' : r.val < 8 := by simpa [reasons] using h8
        simp only [show r < REASONS from by
          by_contra e; exact h8 ((reason_exists r).1 (by scalar_tac)), ite_true]
        step as ⟨v, hv⟩
        have hv' : v.val = s'.numbers.left r.val := by
          rw [← hq, hv]; simp [hlen, hr']
        step as ⟨u, hu⟩
        step as ⟨z, hz⟩
        refine ⟨hs, ?_, by simp only [step, hb']; omega, h'.limit, by simpa [step, hb'] using h'.closed,
          told ⟨rfl, rfl, rfl, rfl, rfl, rfl⟩⟩
        simp only [step, hb']
        rw [numbers_finish h'.sound hb', ← h'.counts]
        simp only [Counts.shown, fate, hx, hy, Item.isWorked, Item.isUnexplained, h8, Numbers.mk.injEq,
          reduceCtorEq, Bool.false_eq_true, decide_false, ite_false, ite_true, Item.left.injEq, Nat.sub_zero,
          Nat.add_zero, true_and, false_and]
        refine ⟨by omega, by omega, by omega, funext fun c => ?_, by omega, by omega⟩
        rw [hz, left_set _ _ _ hr']
        by_cases hc : r.val = c
        · subst hc; simp only [ite_true, true_and, show r.val < reasons by omega]; omega
        · simp [hc]
    · simp only [ha, hy, Ending.meant, ite_true] at hs told ⊢
      step as ⟨u, hu⟩
      step as ⟨v, hv⟩
      refine ⟨hs, ?_, by simp only [step, hb']; omega, h'.limit, by simpa [step, hb'] using h'.closed,
        told ⟨rfl, rfl, rfl, rfl, rfl, rfl⟩⟩
      simp only [step, hb']
      rw [numbers_finish h'.sound hb', ← h'.counts]
      simp [Counts.shown, fate, hx, hy, Item.isWorked, Item.isUnexplained]
      omega
  | _ =>
    cases hy : y.acts <;>
      simp only [ha, hy, Ending.meant, Bool.false_eq_true, ite_false, ite_true] at hs told ⊢ <;>
      (repeat (step as ⟨m, hm⟩)) <;>
      refine ⟨hs, ?_, by simp only [step, hb']; omega, h'.limit, by simpa [step, hb'] using h'.closed,
        told ⟨rfl, rfl, rfl, rfl, rfl, rfl⟩⟩ <;>
      simp only [step, hb'] <;> rw [numbers_finish h'.sound hb', ← h'.counts] <;>
      simp [Counts.shown, fate, hx, hy, Item.isWorked, Item.isUnexplained] <;> omega

end bitmagnet_stage_ledger
