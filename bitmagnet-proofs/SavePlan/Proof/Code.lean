module
public import SavePlan.Batch
public import SavePlan.Proof.Rule
/-! Each function of the translated code says what the specification says. -/

@[expose] public section

open Aeneas Aeneas.Std Result WP
open Bitmagnet.SavePlan (Find Before verdict_cases)

namespace bitmagnet_save_plan

theorem byte_inj {x y : U8} : byte x = byte y ↔ x = y := by
  constructor
  · intro h
    have h : x.bv = y.bv := congrArg UInt8.toBitVec h
    cases x; cases y; cases h; rfl
  · rintro rfl; rfl

theorem bytes_length {n : Usize} (h : Array U8 n) : (bytes h).length = n.val := by simp [bytes]

/-- Two lists of bytes are the same if they are the same at each place. -/
theorem same_bytes {k : Nat} {l m : List U8} (hl : k ≤ l.length) (hm : m.length = k) :
    (l.map byte).take k = m.map byte ↔ ∀ j (h : j < k), l[j] = m[j] := by
  constructor
  · intro e j h
    have : ((l.map byte).take k)[j]'(by simp; omega) = (m.map byte)[j]'(by simp; omega) := by simp only [e]
    simpa [byte_inj] using this
  · intro h
    apply List.ext_getElem (by simp; omega)
    intro j h1 h2
    have : j < k := by simp at h2; omega
    simp [h j this]

theorem is_same_spec (a b : Array U8 20#usize) : names.is_same a b ⦃ r => r = decide (bytes a = bytes b) ⦄ := by
  have ha : a.val.length = 20 := by simp
  have hb : b.val.length = 20 := by simp
  have same : bytes a = bytes b ↔ ∀ j (h : j < 20), a.val[j] = b.val[j] := by
    rw [← same_bytes (by omega) hb, List.take_of_length_le (by simp)]; rfl
  unfold names.is_same names.is_same_loop
  apply loop.spec_decr_nat (fun i => 20 - i.val) (fun i => i.val ≤ 20 ∧ ∀ j (h : j < 20), j < i.val →
    a.val[j] = b.val[j])
  · rintro i ⟨top, so_far⟩
    unfold names.is_same_loop.body
    by_cases more : i < 20#usize
    · have hi : i.val < 20 := by scalar_tac
      simp only [more, ite_true]
      apply spec_bind (Array.index_usize_spec a i (by simp; omega))
      intro x hx
      apply spec_bind (Array.index_usize_spec b i (by simp; omega))
      intro y hy
      by_cases differ : x = y
      · simp only [differ, bne_self_eq_false, Bool.false_eq_true, ite_false]
        apply spec_bind (Usize.add_spec (x := i) (y := 1#usize) (by scalar_tac))
        intro next hnext
        have hnext : next.val = i.val + 1 := hnext
        refine (spec_ok _).2 ⟨⟨by omega, fun j hj below => ?_⟩, by omega⟩
        rcases Nat.lt_succ_iff_lt_or_eq.1 (by omega : j < i.val + 1) with h | rfl
        · exact so_far j hj h
        · rw [← hx, ← hy, differ]
      · simp only [bne_iff_ne, ne_eq, differ, not_false_eq_true, ite_true, spec_ok]
        symm
        rw [decide_eq_false_iff_not, same]
        intro all
        exact differ (by rw [hx, hy]; exact all i.val hi)
    · have hi : i.val = 20 := by scalar_tac
      simp only [more, ite_false, spec_ok]
      symm
      rw [decide_eq_true_eq, same]
      exact fun j hj => so_far j hj (by omega)
  · exact ⟨by simp, fun j _ h => by simp at h⟩

theorem is_same_full_spec (a b : Array U8 32#usize) :
    names.is_same_full a b ⦃ r => r = decide (bytes a = bytes b) ⦄ := by
  have ha : a.val.length = 32 := by simp
  have hb : b.val.length = 32 := by simp
  have same : bytes a = bytes b ↔ ∀ j (h : j < 32), a.val[j] = b.val[j] := by
    rw [← same_bytes (by omega) hb, List.take_of_length_le (by simp)]; rfl
  unfold names.is_same_full names.is_same_full_loop
  apply loop.spec_decr_nat (fun i => 32 - i.val) (fun i => i.val ≤ 32 ∧ ∀ j (h : j < 32), j < i.val →
    a.val[j] = b.val[j])
  · rintro i ⟨top, so_far⟩
    unfold names.is_same_full_loop.body
    by_cases more : i < 32#usize
    · have hi : i.val < 32 := by scalar_tac
      simp only [more, ite_true]
      apply spec_bind (Array.index_usize_spec a i (by simp; omega))
      intro x hx
      apply spec_bind (Array.index_usize_spec b i (by simp; omega))
      intro y hy
      by_cases differ : x = y
      · simp only [differ, bne_self_eq_false, Bool.false_eq_true, ite_false]
        apply spec_bind (Usize.add_spec (x := i) (y := 1#usize) (by scalar_tac))
        intro next hnext
        have hnext : next.val = i.val + 1 := hnext
        refine (spec_ok _).2 ⟨⟨by omega, fun j hj below => ?_⟩, by omega⟩
        rcases Nat.lt_succ_iff_lt_or_eq.1 (by omega : j < i.val + 1) with h | rfl
        · exact so_far j hj h
        · rw [← hx, ← hy, differ]
      · simp only [bne_iff_ne, ne_eq, differ, not_false_eq_true, ite_true, spec_ok]
        symm
        rw [decide_eq_false_iff_not, same]
        intro all
        exact differ (by rw [hx, hy]; exact all i.val hi)
    · have hi : i.val = 32 := by scalar_tac
      simp only [more, ite_false, spec_ok]
      symm
      rw [decide_eq_true_eq, same]
      exact fun j hj => so_far j hj (by omega)
  · exact ⟨by simp, fun j _ h => by simp at h⟩

theorem begins_with_spec (a : Array U8 32#usize) (b : Array U8 20#usize) :
    names.begins_with a b ⦃ r => r = decide ((bytes a).take 20 = bytes b) ⦄ := by
  have ha : a.val.length = 32 := by simp
  have hb : b.val.length = 20 := by simp
  have same : (bytes a).take 20 = bytes b ↔ ∀ j (h : j < 20), a.val[j] = b.val[j] :=
    same_bytes (by omega) hb
  unfold names.begins_with names.begins_with_loop
  apply loop.spec_decr_nat (fun i => 20 - i.val) (fun i => i.val ≤ 20 ∧ ∀ j (h : j < 20), j < i.val →
    a.val[j] = b.val[j])
  · rintro i ⟨top, so_far⟩
    unfold names.begins_with_loop.body
    by_cases more : i < 20#usize
    · have hi : i.val < 20 := by scalar_tac
      simp only [more, ite_true]
      apply spec_bind (Array.index_usize_spec a i (by simp; omega))
      intro x hx
      apply spec_bind (Array.index_usize_spec b i (by simp; omega))
      intro y hy
      by_cases differ : x = y
      · simp only [differ, bne_self_eq_false, Bool.false_eq_true, ite_false]
        apply spec_bind (Usize.add_spec (x := i) (y := 1#usize) (by scalar_tac))
        intro next hnext
        have hnext : next.val = i.val + 1 := hnext
        refine (spec_ok _).2 ⟨⟨by omega, fun j hj below => ?_⟩, by omega⟩
        rcases Nat.lt_succ_iff_lt_or_eq.1 (by omega : j < i.val + 1) with h | rfl
        · exact so_far j hj h
        · rw [← hx, ← hy, differ]
      · simp only [bne_iff_ne, ne_eq, differ, not_false_eq_true, ite_true, spec_ok]
        symm
        rw [decide_eq_false_iff_not, same]
        intro all
        exact differ (by rw [hx, hy]; exact all i.val hi)
    · have hi : i.val = 20 := by scalar_tac
      simp only [more, ite_false, spec_ok]
      symm
      rw [decide_eq_true_eq, same]
      exact fun j hj => so_far j hj (by omega)
  · exact ⟨by simp, fun j _ h => by simp at h⟩

end bitmagnet_save_plan
