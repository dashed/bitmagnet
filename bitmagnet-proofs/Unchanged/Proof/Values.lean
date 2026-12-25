module
public import Unchanged.Translated
public import Unchanged.Proof.Rules
/-! What the values of the code stand for, and what its comparisons and its search find. -/

@[expose] public section

open Aeneas Aeneas.Std Result WP
open Bitmagnet

namespace bitmagnet_unchanged

/-- 20 bytes, as the code has them. -/
abbrev RawHash := Array U8 20#usize

/-! ## What the values of the Rust code stand for -/

def Version.means (v : Version) : Unchanged.Version (List U8) := ⟨v.torrent.val, v.hint.val, v.contents.val⟩

def Hold.means : Hold → Unchanged.Hold
  | .Save => .save
  | .Delete => .delete

def Found.means : Found → Unchanged.Found
  | .Unchanged => .unchanged
  | .Changed => .changed
  | .Gone => .gone

/-- A list of torrents with their versions. -/
def meaning (l : List (RawHash × Version)) : List (RawHash × Unchanged.Version (List U8)) :=
  l.map fun x => (x.1, x.2.means)

/-! ## Comparing -/

theorem is_same_hash_spec (a b : RawHash) : is_same_hash a b ⦃ r => r = decide (a = b) ⦄ := by
  unfold is_same_hash is_same_hash_loop
  apply loop.spec_decr_nat (fun i => 20 - i.val)
    (fun i => i.val ≤ 20 ∧ ∀ j, ∀ hj : j < 20, j < i.val →
      a.val[j]'(by simp; omega) = b.val[j]'(by simp; omega))
  · rintro i ⟨top, same⟩
    unfold is_same_hash_loop.body
    by_cases more : i < 20#usize
    · have hi : i.val < 20 := by scalar_tac
      simp only [more, ite_true]
      step as ⟨x, hx⟩
      step as ⟨y, hy⟩
      by_cases differ : x = y
      · simp only [differ, bne_self_eq_false, Bool.false_eq_true, ite_false]
        step as ⟨next, hnext⟩
        refine ⟨by scalar_tac, fun j hj below => ?_, by scalar_tac⟩
        rcases Nat.lt_succ_iff_lt_or_eq.1 (by omega : j < i.val + 1) with h | rfl
        · exact same j hj h
        · rw [← hx, ← hy, differ]
      · simp only [bne_iff_ne, ne_eq, differ, not_false_eq_true, ite_true, spec_ok]
        symm; rw [decide_eq_false_iff_not]
        rintro rfl
        exact differ (by rw [hx, hy])
    · simp only [more, ite_false, spec_ok]
      symm; rw [decide_eq_true_eq, Std.Array.eq_iff]
      apply List.ext_getElem (by simp)
      intro j h1 _
      have hj : j < 20 := by simpa using h1
      exact same j hj (by scalar_tac)
  · exact ⟨by scalar_tac, fun j _ h => by scalar_tac⟩

theorem take_succ_eq {α : Type} {l : List α} {i : Nat} (hi : i < l.length) :
    l.take (i + 1) = l.take i ++ [l[i]] := by
  rw [List.take_add_one, List.getElem?_eq_getElem hi]; rfl

theorem is_same_text_spec (a b : Slice U8) : is_same_text a b ⦃ r => r = decide (a.val = b.val) ⦄ := by
  unfold is_same_text
  simp only
  by_cases size : Slice.len a = Slice.len b
  · have size : a.val.length = b.val.length := by scalar_tac
    simp only [*, bne_self_eq_false, Bool.false_eq_true, ite_false]
    unfold is_same_text_loop
    apply loop.spec_decr_nat (fun i => a.val.length - i.val)
      (fun i => i.val ≤ a.val.length ∧ a.val.take i.val = b.val.take i.val)
    · rintro i ⟨top, same⟩
      unfold is_same_text_loop.body
      simp only
      by_cases more : i < Slice.len a
      · have ha : i.val < a.val.length := by scalar_tac
        have hb : i.val < b.val.length := by omega
        simp only [more, ite_true]
        step as ⟨x, hx⟩
        step as ⟨y, hy⟩
        by_cases differ : x = y
        · simp only [differ, bne_self_eq_false, Bool.false_eq_true, ite_false]
          step as ⟨next, hnext⟩
          refine ⟨by scalar_tac, ?_, by scalar_tac⟩
          rw [hnext, take_succ_eq ha, take_succ_eq hb, same, ← hx, ← hy, differ]
        · simp only [bne_iff_ne, ne_eq, differ, not_false_eq_true, ite_true, spec_ok]
          symm; rw [decide_eq_false_iff_not]
          intro all
          exact differ (by rw [hx, hy]; simp only [all])
      · have hi : i.val = a.val.length := by scalar_tac
        simp only [more, ite_false, spec_ok]
        symm; rw [decide_eq_true_eq]
        rw [hi, List.take_length, size, List.take_length] at same
        exact same
    · exact ⟨by scalar_tac, by simp⟩
  · simp only [bne_iff_ne, ne_eq, size, not_false_eq_true, ite_true, spec_ok]
    symm; rw [decide_eq_false_iff_not]
    intro all
    exact size (by have := congrArg List.length all; scalar_tac)

theorem is_same_spec (a b : Version) : is_same a b ⦃ r => r = decide (a.means = b.means) ⦄ := by
  unfold is_same
  simp only
  apply spec_bind (is_same_text_spec _ _)
  rintro _ rfl
  by_cases t : a.torrent.val = b.torrent.val
  · simp only [alloc.vec.Vec.deref, t, decide_true, ite_true]
    apply spec_bind (is_same_text_spec _ _)
    rintro _ rfl
    by_cases h : a.hint.val = b.hint.val
    · simp only [h, decide_true, ite_true]
      apply spec_mono (is_same_text_spec _ _)
      rintro _ rfl
      simp [Version.means, t, h]
    · simp [h, spec_ok, Version.means]
  · simp [alloc.vec.Vec.deref, t, spec_ok, Version.means]

theorem is_locked_spec (locked now : Version) (hold : Hold) :
    is_locked locked now hold ⦃ r => r = decide (hold.means.Covers locked.means now.means) ⦄ := by
  unfold is_locked
  cases hold
  · simp only
    apply spec_bind (is_same_text_spec _ _)
    rintro _ rfl
    by_cases t : locked.torrent.val = now.torrent.val
    · simp only [alloc.vec.Vec.deref, t, decide_true, ite_true]
      apply spec_mono (is_same_text_spec _ _)
      rintro _ rfl
      simp [Unchanged.Hold.Covers, Hold.means, Version.means, t]
    · simp [alloc.vec.Vec.deref, t, spec_ok, Unchanged.Hold.Covers, Hold.means, Version.means]
  · simp only
    apply spec_mono (is_same_spec _ _)
    rintro _ rfl
    refine decide_eq_decide.2 ?_
    simp only [Unchanged.Hold.Covers, Hold.means, Version.means, Unchanged.Version.mk.injEq, forall_const]
    constructor <;> rintro ⟨x, y, z⟩ <;> exact ⟨x, z, y⟩

end bitmagnet_unchanged
