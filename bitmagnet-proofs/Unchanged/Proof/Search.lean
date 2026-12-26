module
public import Unchanged.Proof.Values
/-! Finding a torrent in a list, and what the code says about one torrent. -/

@[expose] public section

open Aeneas Aeneas.Std Result WP
open Bitmagnet

namespace bitmagnet_unchanged

/-- The place of the first entry about a torrent, and the length of the list if there is none. -/
def placeOf (l : List (RawHash × Version)) (h : RawHash) : Nat := l.findIdx fun x => decide (x.1 = h)

theorem version_meaning (l : List (RawHash × Version)) (h : RawHash) :
    Unchanged.version (meaning l) h = (l[placeOf l h]?).map fun x => x.2.means := by
  induction l with
  | nil => rfl
  | cons x l ih =>
    simp only [placeOf, Unchanged.version, meaning, List.map_cons, List.find?_cons, List.findIdx_cons] at ih ⊢
    by_cases here : x.1 = h
    · simp [here]
    · simpa [here] using ih

theorem placeOf_le (l : List (RawHash × Version)) (h : RawHash) : placeOf l h ≤ l.length := List.findIdx_le_length

theorem find_spec (all : Slice (RawHash × Version)) (h : RawHash) :
    find all h ⦃ i => i.val = placeOf all.val h ⦄ := by
  unfold find find_loop
  apply loop.spec_decr_nat (fun i => all.val.length - i.val)
    (fun i => i.val ≤ all.val.length ∧ ∀ j, (hj : j < all.val.length) → j < i.val → all.val[j].1 ≠ h)
  · rintro i ⟨top, before⟩
    unfold find_loop.body
    simp only
    by_cases more : i < Slice.len all
    · have hi : i.val < all.val.length := by scalar_tac
      simp only [more, ite_true]
      apply spec_bind (Slice.index_usize_spec all i (by scalar_tac))
      rintro ⟨x, v⟩ hx
      have hx : all.val[i.val] = (x, v) := hx.symm
      apply spec_bind (is_same_hash_spec x h)
      rintro _ rfl
      by_cases eq : x = h
      · simp only [eq, decide_true, ite_true, spec_ok]
        symm; rw [placeOf, List.findIdx_eq hi]
        refine ⟨by simp [hx, eq], fun j below => ?_⟩
        simpa using before j (by omega) below
      · simp only [eq, decide_false, Bool.false_eq_true, ite_false]
        step as ⟨next, hnext⟩
        refine ⟨by scalar_tac, fun j hj below => ?_, by scalar_tac⟩
        rcases Nat.lt_succ_iff_lt_or_eq.1 (by omega : j < i.val + 1) with h' | rfl
        · exact before j hj h'
        · rw [hx]; exact eq
    · have hi : i.val = all.val.length := by scalar_tac
      simp only [more, ite_false, spec_ok]
      symm; rw [placeOf, hi, List.findIdx_eq_length]
      intro x hx
      obtain ⟨j, hj, rfl⟩ := List.getElem_of_mem hx
      simpa using before j hj (by omega)
  · exact ⟨by scalar_tac, fun j _ below => by scalar_tac⟩

/-- **What the code says about a torrent is the verdict of the specification.** -/
theorem found_spec (read : RawHash × Version) (hold : Hold) (locked current : Slice (RawHash × Version)) :
    found read hold locked current ⦃ f => f.means = Unchanged.verdict hold.means read.2.means
      (Unchanged.version (meaning locked.val) read.1) (Unchanged.version (meaning current.val) read.1) ⦄ := by
  obtain ⟨h, v⟩ := read
  unfold found
  simp only [version_meaning]
  apply spec_bind (find_spec current h)
  intro now hnow
  have near := placeOf_le current.val h
  by_cases gone : now = Slice.len current
  · have : placeOf current.val h = current.val.length := by rw [← hnow, gone]; scalar_tac
    simp [gone, spec_ok, this, Found.means, Unchanged.verdict]
  · have hn : placeOf current.val h < current.val.length := by
      rcases Nat.lt_or_ge (placeOf current.val h) current.val.length with h' | h'
      · exact h'
      · exact absurd (UScalar.eq_of_val_eq (by rw [hnow]; scalar_tac)) gone
    simp only [gone, ite_false]
    apply spec_bind (find_spec locked h)
    intro place hplace
    have near := placeOf_le locked.val h
    rw [List.getElem?_eq_getElem hn]
    by_cases absent : place = Slice.len locked
    · have : placeOf locked.val h = locked.val.length := by rw [← hplace, absent]; scalar_tac
      simp [absent, spec_ok, this, Found.means, Unchanged.verdict]
    · have hl : placeOf locked.val h < locked.val.length := by
        rcases Nat.lt_or_ge (placeOf locked.val h) locked.val.length with h' | h'
        · exact h'
        · exact absurd (UScalar.eq_of_val_eq (by rw [hplace]; scalar_tac)) absent
      simp only [absent, ite_false]
      rw [List.getElem?_eq_getElem hl]
      apply spec_bind (Slice.index_usize_spec current now (by scalar_tac))
      rintro ⟨x, n⟩ hx
      have hx : current.val[placeOf current.val h] = (x, n) := by rw [hx]; simp only [hnow]
      apply spec_bind (is_same_spec n v)
      rintro _ rfl
      simp only [hx, Option.map_some, Unchanged.verdict]
      by_cases same : n.means = v.means
      · simp only [same, decide_true, ite_true, true_and]
        apply spec_bind (Slice.index_usize_spec locked place (by scalar_tac))
        rintro ⟨y, l⟩ hy
        have hy : locked.val[placeOf locked.val h] = (y, l) := by rw [hy]; simp only [hplace]
        apply spec_bind (is_locked_spec l n hold)
        rintro _ rfl
        rw [hy, same]
        by_cases all : hold.means.Covers l.means v.means <;> simp [all, spec_ok, Found.means]
      · simp [same, spec_ok, Found.means]

theorem same_found_spec (a b : Found) :
    Found.Insts.CoreCmpPartialEqFound.eq a b ⦃ r => r = decide (a.means = b.means) ⦄ := by
  unfold Found.Insts.CoreCmpPartialEqFound.eq
  cases a <;> cases b <;> simp [spec_ok, Found.read_discriminant, Found.means]

end bitmagnet_unchanged
