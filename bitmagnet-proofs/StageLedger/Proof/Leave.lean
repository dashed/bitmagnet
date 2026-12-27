module
public import StageLedger.Proof.Batch
/-! What the functions of the translated code do with which items leave a batch. -/

@[expose] public section

open Aeneas Aeneas.Std Result WP
open Bitmagnet.Stage Bitmagnet.Stage.Stage

namespace bitmagnet_stage_ledger

variable {limit full : Nat} {t : Ledger} {s : Stage} {e : Entry} {b : Nat} {a : Batch}

theorem length_left (a : Array U64 8#usize) : a.val.length = 8 := by simp

/-- One of the reasons gets another number. -/
theorem left_set (a : Array U64 8#usize) (r : Usize) (x : U64) (hr : r.val < 8) (c : Nat) :
    ((a.set r x).val[c]!).val = if r.val = c then x.val else (a.val[c]!).val := by
  have := length_left a
  rw [Array.set_val_eq]
  by_cases h : r.val = c
  · subst h; simp [this, hr]
  · simp [h]

theorem reason_exists (r : Usize) : r ≥ REASONS ↔ reasons ≤ r.val := by
  have : REASONS.val = 8 := by simp [global_simps]
  simp only [reasons, ← this]
  constructor <;> intro h <;> scalar_tac

theorem leave_spec (h : Shows limit full t s) (he : Of e s b a) (hb : s.batch b = some a) (n : U64) (r : Usize) :
    t.leave e n r ⦃ x => x.1 = (s.step limit full (.leave b n.val r.val)).1 ∧
      Shows limit full x.2.1 (s.step limit full (.leave b n.val r.val)).2 ∧
      Of x.2.2 (s.step limit full (.leave b n.val r.val)).2 b a ⦄ := by
  have ⟨n1, n2, n3⟩ := numbers_sum s
  have c := h.each
  have hi := he.items
  have hle := count_le_atWork s.items b
  have hn : s.numbers.atWork = s.items.countP Item.isAtWork := rfl
  have hs := sound_step (full := full) h.sound (.leave b n.val r.val)
  have ht : t.counts.taken.val ≤ U64.max := by scalar_tac
  unfold Ledger.leave
  by_cases h0 : s.items.count (.atWork b) < n.val
  · have : n > e.items := by scalar_tac
    simp only [this, ite_true, spec_ok, step, hb, h0, true_or]
    exact ⟨trivial, h, he⟩
  · have h1 : ¬ n > e.items := by scalar_tac
    simp only [h1, ite_false]
    by_cases hr : reasons ≤ r.val
    · simp only [(reason_exists r).2 hr, ite_true, spec_ok, step, hb, hr, or_true]
      exact ⟨trivial, h, he⟩
    · have hr' : r.val < 8 := by simpa [reasons] using hr
      have hno : ¬ (s.items.count (.atWork b) < n.val ∨ reasons ≤ r.val) := by simp only [not_or]; exact ⟨h0, hr⟩
      have hw := (reasons_le s).2.2 r.val
      have hq := h.reason r.val
      have hlen := length_left t.counts.left
      -- Before the steps, because one of them needs it to know that its sum fits.
      have hin : r.val < t.counts.left.val.length := by omega
      have hr0 : (t.counts.left.val[r.val]).val = s.numbers.left r.val := by
        rw [← hq]; simp [hlen, hr']
      simp only [show ¬ r ≥ REASONS from fun e => hr ((reason_exists r).1 e), ite_false]
      step as ⟨i, hi⟩
      step as ⟨j, hj⟩
      step as ⟨k, hk⟩
      step as ⟨l, hl⟩
      have hl' : l.val = s.numbers.left r.val := by
        rw [hl]; exact hr0
      step as ⟨m, hm⟩
      step as ⟨z, hz⟩
      refine ⟨by simp [step, hb, hno], ⟨hs, ?_, by simpa [step, hb, hno] using h.places, h.limit,
        by simpa [step, hb, hno] using h.closed, h.told.keep ⟨rfl, rfl, rfl, rfl, rfl, rfl⟩ (by simp [step, hb, hno])⟩, he.acts, he.place, ?_, by simpa [step, hb, hno] using he.waiting⟩
      · simp only [step, hb, hno, ite_false]
        rw [numbers_leave (by omega) (by omega), ← h.counts]
        simp only [Counts.shown, Numbers.mk.injEq, true_and, and_true]
        refine ⟨by omega, by omega, funext fun c => ?_⟩
        rw [hz, left_set _ _ _ hr']
        by_cases hc : r.val = c
        · subst hc; simp only [ite_true]; omega
        · simp [hc]
      · simp only [step, hb, hno, ite_false]
        rw [items_of_same rfl (by omega)]; omega

theorem pass_spec (h : Shows limit full t s) (he : Of e s b a) (hb : s.batch b = some a) :
    t.pass e ⦃ x => x.1 = (s.step limit full (.pass b)).1 ∧
      Shows limit full x.2.1 (s.step limit full (.pass b)).2 ∧
      Of x.2.2 (s.step limit full (.pass b)).2 b a ⦄ := by
  have ⟨n1, n2, n3⟩ := numbers_sum s
  have c := h.each
  have hi := he.items
  have hle := count_le_atWork s.items b
  have hn : s.numbers.atWork = s.items.countP Item.isAtWork := rfl
  have hs := sound_step (full := full) h.sound (.pass b)
  have ht : t.counts.taken.val ≤ U64.max := by scalar_tac
  have hw := (reasons_le s).1
  unfold Ledger.pass
  by_cases h0 : e.items = 0#u64
  · have hz : s.items.count (.atWork b) = 0 := by rw [← hi, h0]; rfl
    simp only [h0, ite_true, spec_ok, step, hb, hz]
    exact ⟨trivial, h, he⟩
  · have hz : ¬ s.items.count (.atWork b) = 0 := by rw [← hi]; intro h'; exact h0 (by scalar_tac)
    simp only [h0, ite_false]
    step as ⟨i, hi⟩
    step as ⟨j, hj⟩
    step as ⟨k, hk⟩
    step as ⟨l, hl⟩
    refine ⟨by simp [step, hb, hz], ⟨hs, ?_, by simpa [step, hb, hz] using h.places, h.limit,
      by simpa [step, hb, hz] using h.closed, h.told.keep ⟨rfl, rfl, rfl, rfl, rfl, rfl⟩ (by simp [step, hb, hz])⟩, he.acts, he.place, ?_, by simpa [step, hb, hz] using he.waiting⟩
    · simp only [step, hb, hz, ite_false]
      rw [numbers_pass (by omega), ← h.counts]
      simp [Counts.shown]; omega
    · simp only [step, hb, hz, ite_false]
      rw [items_of_same rfl (by omega)]; omega

end bitmagnet_stage_ledger
